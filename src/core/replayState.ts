/**
 * core/replayState.ts
 * The bookkeeping half of WorkflowContext (context.ts holds the public `ctx` API on top of it).
 *
 * It owns three jobs:
 *  1. Command matching. Every ctx call gets the next command id (1, 2, 3, ...). issue() checks that
 *     history holds the SAME kind of command at that id (else NonDeterminismError), or, when the
 *     code has gone past the end of history, queues the command in `newEvents` to be recorded.
 *  2. Results. apply() feeds history events in order; each completion settles the promise the
 *     code is awaiting for that command id. Promises for commands without a result stay pending,
 *     which is how a workflow "suspends" until a later workflow task.
 *  3. Signals. Signals are delivered to waiters in arrival order, or buffered until code waits.
 */
import { ActivityFailure, ChildWorkflowFailure, NonDeterminismError } from "./errors.ts";
import { COMMAND_EVENT_TYPES, describeEvent, type HistoryEvent, type NewEvent } from "./events.ts";

type Settled = { ok: true; value: unknown } | { ok: false; error: unknown };
type Waiter = { resolve(v: unknown): void; reject(e: unknown): void };

export class ReplayState {
  /** Events this workflow task wants appended: new commands, markers. The replayer adds the outcome. */
  readonly newEvents: NewEvent[] = [];
  /** Set as soon as divergence is found; the replayer stops and reports it. */
  fatal: NonDeterminismError | null = null;

  protected nextCmdId = 1;
  protected readonly recordedCommands = new Map<number, HistoryEvent>();
  protected readonly maxRecordedCmdId: number;
  protected readonly versionMarkers = new Map<string, number>();
  protected appliedCount = 0;
  protected currentTimeMs: number;
  private readonly issued = new Set<number>();
  private readonly results = new Map<number, Settled>();
  private readonly waiters = new Map<number, Waiter>();
  private readonly signalBuffer = new Map<string, unknown[]>();
  private readonly signalWaiters: { cmdId: number; name: string }[] = [];
  private readonly recordedTimeouts = new Set<number>();

  constructor(
    readonly runId: string,
    readonly workflowType: string,
    protected readonly history: readonly HistoryEvent[],
  ) {
    const started = history[0];
    if (!started || started.type !== "WorkflowStarted") throw new Error("history must begin with WorkflowStarted");
    this.currentTimeMs = started.createdAt.getTime();
    for (const e of history) {
      if (COMMAND_EVENT_TYPES.has(e.type)) this.recordedCommands.set((e.payload as { cmdId: number }).cmdId, e);
      if (e.type === "VersionMarker") this.versionMarkers.set(e.payload.changeId, e.payload.version);
      if (e.type === "SignalWaitTimedOut") this.recordedTimeouts.add(e.payload.cmdId);
    }
    this.maxRecordedCmdId = Math.max(0, ...this.recordedCommands.keys());
  }

  /** Feeds one history event into the running code (resolving whatever it was waiting on). */
  apply(e: HistoryEvent): void {
    this.appliedCount++;
    this.currentTimeMs = e.createdAt.getTime();
    switch (e.type) {
      case "ActivityCompleted":
      case "ChildWorkflowCompleted":
        this.settle(e.payload.cmdId, { ok: true, value: e.payload.result });
        break;
      case "ActivityFailed": {
        const scheduled = this.recordedCommands.get(e.payload.cmdId);
        const name = scheduled?.type === "ActivityScheduled" ? scheduled.payload.name : "?";
        this.settle(e.payload.cmdId, { ok: false, error: new ActivityFailure(name, e.payload.error) });
        break;
      }
      case "ChildWorkflowFailed":
        this.settle(e.payload.cmdId, {
          ok: false,
          error: new ChildWorkflowFailure(e.payload.childRunId, e.payload.error),
        });
        break;
      case "TimerFired": {
        const started = this.recordedCommands.get(e.payload.cmdId);
        if (started?.type === "TimerStarted" && started.payload.purpose === "signalTimeout") {
          this.timeOutSignalWait(e.payload.cmdId, started.payload.signalName ?? "");
        } else {
          this.settle(e.payload.cmdId, { ok: true, value: undefined });
        }
        break;
      }
      case "SignalReceived":
        this.deliverSignal(e.payload.name, e.payload.payload);
        break;
      default:
        break; // command events and markers were indexed in the constructor
    }
  }

  /** After replaying all of history: every recorded command must have been issued again. */
  checkAllRecordedCommandsReissued(): void {
    for (const [cmdId, event] of this.recordedCommands) {
      if (!this.issued.has(cmdId)) {
        this.setFatal(cmdId, event, null);
        return;
      }
    }
  }

  /** Number of command ids handed out so far (used in error reports). */
  get commandCount(): number {
    return this.nextCmdId - 1;
  }

  /** Allocates the next command id and either matches it against history or records it as new. */
  protected issue(label: string, matches: (e: HistoryEvent) => boolean, build: (cmdId: number) => NewEvent): number {
    const cmdId = this.nextCmdId++;
    this.issued.add(cmdId);
    const recorded = this.recordedCommands.get(cmdId);
    if (recorded) {
      if (!matches(recorded)) this.diverge(cmdId, recorded, label);
    } else if (cmdId <= this.maxRecordedCmdId) {
      this.diverge(cmdId, null, label); // history skipped this id, but the code now does something here
    } else if (!this.fatal) {
      this.newEvents.push(build(cmdId));
    }
    return cmdId;
  }

  /** For commands that write nothing to history (a signal wait with no timeout). */
  protected issueUnrecorded(label: string): number {
    const cmdId = this.nextCmdId++;
    this.issued.add(cmdId);
    const recorded = this.recordedCommands.get(cmdId);
    if (recorded) this.diverge(cmdId, recorded, label);
    return cmdId;
  }

  protected setFatal(cmdId: number, recorded: HistoryEvent | null, newCommand: string | null): NonDeterminismError {
    this.fatal ??= new NonDeterminismError({
      runId: this.runId,
      cmdId,
      historyEvent: recorded ? describeEvent(recorded) : null,
      historySeq: recorded?.seq ?? null,
      newCommand,
    });
    return this.fatal;
  }

  protected diverge(cmdId: number, recorded: HistoryEvent | null, newCommand: string): never {
    throw this.setFatal(cmdId, recorded, newCommand);
  }

  protected promiseFor<T>(cmdId: number): Promise<T> {
    const p = new Promise<T>((resolve, reject) => {
      const done = this.results.get(cmdId);
      if (!done) this.waiters.set(cmdId, { resolve: resolve as (v: unknown) => void, reject });
      else if (done.ok) resolve(done.value as T);
      else reject(done.error);
    });
    // Mark as handled: code may await this promise later than it rejects (e.g. in Promise.all after
    // another await). Without this, Node would treat it as an unhandled rejection and crash.
    p.catch(() => undefined);
    return p;
  }

  /** Signal wait: take a buffered signal if one already arrived, otherwise queue as a waiter. */
  protected waitForSignalCommand(cmdId: number, name: string): void {
    const buffered = this.signalBuffer.get(name);
    if (buffered && buffered.length > 0) this.settle(cmdId, { ok: true, value: buffered.shift() });
    else this.signalWaiters.push({ cmdId, name });
  }

  private settle(cmdId: number, value: Settled): void {
    if (this.results.has(cmdId)) return;
    this.results.set(cmdId, value);
    const waiter = this.waiters.get(cmdId);
    if (!waiter) return;
    this.waiters.delete(cmdId);
    if (value.ok) waiter.resolve(value.value);
    else waiter.reject(value.error);
  }

  private deliverSignal(name: string, payload: unknown): void {
    const idx = this.signalWaiters.findIndex((w) => w.name === name);
    if (idx >= 0) {
      const [w] = this.signalWaiters.splice(idx, 1);
      this.settle(w!.cmdId, { ok: true, value: payload });
    } else {
      const queue = this.signalBuffer.get(name) ?? [];
      queue.push(payload);
      this.signalBuffer.set(name, queue);
    }
  }

  private timeOutSignalWait(cmdId: number, signalName: string): void {
    const idx = this.signalWaiters.findIndex((w) => w.cmdId === cmdId);
    if (idx < 0) return; // the signal won the race; the timer firing later is ignored
    this.signalWaiters.splice(idx, 1);
    this.settle(cmdId, { ok: true, value: null });
    if (!this.recordedTimeouts.has(cmdId)) {
      this.newEvents.push({ type: "SignalWaitTimedOut", payload: { cmdId, signalName } });
    }
  }
}
