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
 *  - ctx.now() is the timestamp of the history event being replayed, and ctx.random() is a PRNG
 *    seeded from WorkflowStarted. Both are therefore the same on every replay.
 * The matching/settling machinery lives in replayState.ts; this file is the public API on top.
 */
import { NonDeterminismError, toErrorInfo } from "./errors.ts";
import type { ErrorInfo, HistoryEvent } from "./events.ts";
import { ReplayState } from "./replayState.ts";
import { resolveActivityOptions, type ActivityCallOptions } from "./retry.ts";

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

export class WorkflowContext extends ReplayState {
  private readonly compensations: { cmdId: number; fn: () => Promise<unknown> }[] = [];
  /** cmdId of the compensation currently running (tags its activities for the explain tool). */
  private compensating: number | null = null;
  private readonly rng: () => number;

  constructor(runId: string, workflowType: string, history: readonly HistoryEvent[]) {
    super(runId, workflowType, history);
    const started = history[0]!;
    this.rng = seededRandom(started.type === "WorkflowStarted" ? started.payload.randomSeed : 0);
  }

  /** Runs a named activity on a worker. Resolves with its result, or rejects with ActivityFailure. */
  activity<T = any>(name: string, input?: unknown, options?: ActivityCallOptions): Promise<T> {
    const opts = resolveActivityOptions(options);
    const cmdId = this.issue(
      `activity "${name}"`,
      (e) => e.type === "ActivityScheduled" && e.payload.name === name,
      (id) => ({
        type: "ActivityScheduled",
        payload: {
          cmdId: id,
          name,
          input: input ?? null,
          options: opts,
          ...(this.compensating !== null ? { compensationFor: this.compensating } : {}),
        },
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
    this.waitForSignalCommand(cmdId, name);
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
      if (recorded < minSupported || recorded > maxSupported)
        this.diverge(this.nextCmdId, null, `${label} but run recorded version ${recorded}`);
      return recorded;
    }
    // Still inside history that was written before this getVersion existed -> old code path.
    const replayingOldCode = this.appliedCount < this.history.length || this.nextCmdId <= this.maxRecordedCmdId;
    if (replayingOldCode) {
      if (minSupported > DEFAULT_VERSION)
        this.diverge(this.nextCmdId, null, `${label}: run predates the change and the old path was removed`);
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
}
