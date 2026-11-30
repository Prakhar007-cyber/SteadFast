/**
 * core/context.ts
 * WorkflowContext: the `ctx` object workflow code talks to. This is the heart of deterministic replay.
 *
 * How it works, in plain English:
 *  - Every ctx call that does something (activity, sleep, waitForSignal, childWorkflow, onFailure)
 *    gets the next command id: 1, 2, 3, ... The numbering depends only on the order of calls in the
 *    code, so the same code walking the same history produces the same ids.
 *  - If history already holds a command at that id, we check it is the *same kind* of command
 *    (same activity name, etc.). If not, the code has changed under a running workflow and we
 *    raise NonDeterminismError instead of guessing.
 *  - If history has no command at that id, the code has reached new ground: we add the command
 *    to `newEvents` and return a promise that stays pending for this workflow task (the workflow
 *    "suspends" there). The worker records the command; when the result arrives, a later task
 *    replays again and this time the promise resolves from history.
 *  - Results (ActivityCompleted, TimerFired, SignalReceived, ...) are fed in by the replayer in
 *    history order via apply(), so code observes completions in the order they really happened.
 *  - ctx.now() is the timestamp of the history event being replayed, and ctx.random() is a PRNG
 *    seeded from WorkflowStarted. Both are therefore the same on every replay.
 */
import { ActivityFailure, ChildWorkflowFailure, NonDeterminismError, toErrorInfo } from "./errors.ts";
import { COMMAND_EVENT_TYPES, describeEvent, type ErrorInfo, type HistoryEvent, type NewEvent } from "./events.ts";
import { resolveActivityOptions, type ActivityCallOptions } from "./retry.ts";

type Settled = { ok: true; value: unknown } | { ok: false; error: unknown };
type Waiter = { resolve(v: unknown): void; reject(e: unknown): void };

/** getVersion() returns this for runs that started before the change was introduced. */
export const DEFAULT_VERSION = 0;

/** Small, fast, seedable PRNG (mulberry32). Same seed -> same sequence, on every replay. */
function seededRandom(seed: number): () => number {
  let a = seed >>> 0;
  return () => {
    a = (a + 0x6d2b79f5) >>> 0;
    let t = a;
    t = Math.imul(t ^ (t >>> 15), t | 1);
    t ^= t + Math.imul(t ^ (t >>> 7), t | 61);
    return ((t ^ (t >>> 14)) >>> 0) / 4294967296;
  };
}

export class WorkflowContext {
  /** Events this workflow task wants appended: new commands, markers. The replayer adds the outcome. */
  readonly newEvents: NewEvent[] = [];
  /** Set as soon as divergence is found; the replayer stops and reports it. */
  fatal: NonDeterminismError | null = null;

  private nextCmdId = 1;
  private readonly recordedCommands = new Map<number, HistoryEvent>();
  private readonly maxRecordedCmdId: number;
  private readonly issued = new Set<number>();
  private readonly results = new Map<number, Settled>();
  private readonly waiters = new Map<number, Waiter>();
  private readonly signalBuffer = new Map<string, unknown[]>();
  private readonly signalWaiters: { cmdId: number; name: string }[] = [];
  private readonly versionMarkers = new Map<string, number>();
  private readonly recordedTimeouts = new Set<number>();
  private readonly compensations: { cmdId: number; fn: () => Promise<unknown> }[] = [];
  /** cmdId of the compensation currently running (tags its activities for the explain tool). */
  private compensating: number | null = null;
  private appliedCount = 0;
  private currentTimeMs: number;
  private readonly rng: () => number;

  constructor(
    readonly runId: string,
    readonly workflowType: string,
    private readonly history: readonly HistoryEvent[],
  ) {
    const started = history[0];
    if (!started || started.type !== "WorkflowStarted") throw new Error("history must begin with WorkflowStarted");
    this.rng = seededRandom(started.payload.randomSeed);
    this.currentTimeMs = started.createdAt.getTime();
    for (const e of history) {
      if (COMMAND_EVENT_TYPES.has(e.type)) this.recordedCommands.set((e.payload as { cmdId: number }).cmdId, e);
      if (e.type === "VersionMarker") this.versionMarkers.set(e.payload.changeId, e.payload.version);
      if (e.type === "SignalWaitTimedOut") this.recordedTimeouts.add(e.payload.cmdId);
    }
    this.maxRecordedCmdId = Math.max(0, ...this.recordedCommands.keys());
  }

  // ---------------------------------------------------------------- public workflow API

  /** Runs a named activity on a worker. Resolves with its result, or rejects with ActivityFailure. */
  activity<T = any>(name: string, input?: unknown, options?: ActivityCallOptions): Promise<T> {
    const opts = resolveActivityOptions(options);
    const cmdId = this.issue(
      `activity "${name}"`,
      (e) => e.type === "ActivityScheduled" && e.payload.name === name,
      (id) => ({
        type: "ActivityScheduled",
        payload: { cmdId: id, name, input: input ?? null, options: opts, ...(this.compensating !== null ? { compensationFor: this.compensating } : {}) },
      }),
    );
    return this.promiseFor<T>(cmdId);
  }

  /** Durable timer: survives crashes and restarts because it is a row in the task table. */
  sleep(durationMs: number): Promise<void> {
    const cmdId = this.issue(
      `sleep(${durationMs})`,
      (e) => e.type === "TimerStarted" && e.payload.purpose === "sleep",
      (id) => ({ type: "TimerStarted", payload: { cmdId: id, durationMs, purpose: "sleep" } }),
    );
    return this.promiseFor<void>(cmdId);
  }

  /** Waits for an external signal. With timeoutMs, resolves to null if none arrives in time. */
  waitForSignal<T = unknown>(name: string, opts: { timeoutMs?: number } = {}): Promise<T | null> {
    const label = `waitForSignal("${name}")`;
    const cmdId =
      opts.timeoutMs === undefined
        ? this.issueUnrecorded(label)
        : this.issue(
            label,
            (e) => e.type === "TimerStarted" && e.payload.purpose === "signalTimeout" && e.payload.signalName === name,
            (id) => ({
              type: "TimerStarted",
              payload: { cmdId: id, durationMs: opts.timeoutMs!, purpose: "signalTimeout", signalName: name },
            }),
          );
    const buffered = this.signalBuffer.get(name);
    if (buffered && buffered.length > 0) this.settle(cmdId, { ok: true, value: buffered.shift() });
    else this.signalWaiters.push({ cmdId, name });
    return this.promiseFor<T | null>(cmdId);
  }

  /** Starts another workflow as a child and waits for its result. */
  childWorkflow<T = any>(workflowType: string, input?: unknown): Promise<T> {
    const cmdId = this.issue(
      `childWorkflow "${workflowType}"`,
      (e) => e.type === "ChildWorkflowStarted" && e.payload.workflowType === workflowType,
      (id) => ({
        type: "ChildWorkflowStarted",
        payload: { cmdId: id, childRunId: `${this.runId}:child-${id}`, workflowType, input: input ?? null },
      }),
    );
    return this.promiseFor<T>(cmdId);
  }

  /** Saga step: registers an undo action. If the workflow later fails, undo actions run in reverse. */
  onFailure(compensation: () => Promise<unknown>): void {
    const cmdId = this.issue(
      "onFailure(...)",
      (e) => e.type === "CompensationRegistered",
      (id) => ({ type: "CompensationRegistered", payload: { cmdId: id } }),
    );
    this.compensations.push({ cmdId, fn: compensation });
  }

  /** Deterministic clock: the time of the history event currently being replayed. */
  now(): number {
    return this.currentTimeMs;
  }

  /** Deterministic random number in [0, 1), seeded per run. */
  random(): number {
    return this.rng();
  }

  /**
   * Safe code changes. Returns the recorded version if this run passed here before; for a run
   * that is still replaying code written before the change, returns DEFAULT_VERSION (0); for new
   * execution, records maxSupported and returns it. Does NOT consume a command id, so adding a
   * getVersion call never shifts the ids of later commands.
   */
  getVersion(changeId: string, minSupported: number, maxSupported: number): number {
    const recorded = this.versionMarkers.get(changeId);
    const label = `getVersion("${changeId}", ${minSupported}, ${maxSupported})`;
    if (recorded !== undefined) {
      if (recorded < minSupported || recorded > maxSupported) this.diverge(this.nextCmdId, null, `${label} but run recorded version ${recorded}`);
      return recorded;
    }
    // Still inside history that was written before this getVersion existed -> old code path.
    const replayingOldCode = this.appliedCount < this.history.length || this.nextCmdId <= this.maxRecordedCmdId;
    if (replayingOldCode) {
      if (minSupported > DEFAULT_VERSION) this.diverge(this.nextCmdId, null, `${label}: run predates the change and the old path was removed`);
      return DEFAULT_VERSION;
    }
    this.versionMarkers.set(changeId, maxSupported);
    this.newEvents.push({ type: "VersionMarker", payload: { changeId, version: maxSupported } });
    return maxSupported;
  }

  /** Logs only during live execution, not while replaying old history (avoids duplicate log lines). */
  log(...args: unknown[]): void {
    if (this.appliedCount >= this.history.length) console.log(`[${this.workflowType} ${this.runId}]`, ...args);
  }

  // ---------------------------------------------------------------- used by the replayer

  get hasCompensations(): boolean {
    return this.compensations.length > 0;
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
        this.settle(e.payload.cmdId, { ok: false, error: new ChildWorkflowFailure(e.payload.childRunId, e.payload.error) });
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

  /** Runs registered compensations in reverse order. Each one is itself durable (activities). */
  async runCompensations(): Promise<void> {
    for (const comp of [...this.compensations].reverse()) {
      let ok = true;
      let error: ErrorInfo | undefined;
      this.compensating = comp.cmdId;
      try {
        await comp.fn();
      } catch (err) {
        if (err instanceof NonDeterminismError) throw err;
        ok = false;
        error = toErrorInfo(err);
      } finally {
        this.compensating = null;
      }
      this.issue(
        `compensation done for #${comp.cmdId}`,
        (e) => e.type === "CompensationCompleted" && e.payload.compensationOf === comp.cmdId,
        (id) => ({
          type: "CompensationCompleted",
          payload: { cmdId: id, compensationOf: comp.cmdId, ok, ...(error ? { error } : {}) },
        }),
      );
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

  // ---------------------------------------------------------------- internals

  /** Allocates the next command id and either matches it against history or records it as new. */
  private issue(label: string, matches: (e: HistoryEvent) => boolean, build: (cmdId: number) => NewEvent): number {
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
  private issueUnrecorded(label: string): number {
    const cmdId = this.nextCmdId++;
    this.issued.add(cmdId);
    const recorded = this.recordedCommands.get(cmdId);
    if (recorded) this.diverge(cmdId, recorded, label);
    return cmdId;
  }

  private setFatal(cmdId: number, recorded: HistoryEvent | null, newCommand: string | null): NonDeterminismError {
    this.fatal ??= new NonDeterminismError({
      runId: this.runId,
      cmdId,
      historyEvent: recorded ? describeEvent(recorded) : null,
      historySeq: recorded?.seq ?? null,
      newCommand,
    });
    return this.fatal;
  }

  private diverge(cmdId: number, recorded: HistoryEvent | null, newCommand: string): never {
    throw this.setFatal(cmdId, recorded, newCommand);
  }

  private promiseFor<T>(cmdId: number): Promise<T> {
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
