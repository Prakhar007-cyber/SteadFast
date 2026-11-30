/**
 * core/crashPoints.ts
 * Named places in the worker where a crash would be "interesting": every transaction boundary
 * and the gap between doing a side effect and recording it. The engine calls the configured
 * CrashHook at each one. In production the hook is a no-op. `steadfast verify` installs a hook
 * that throws SimulatedCrash at exactly one chosen point, which makes the worker die right there
 * (no cleanup, no lease release), the same as `kill -9` from the database's point of view.
 *
 * The hook exists from Phase 3 onward, so verification tests the real code paths, not a copy.
 */

export const CRASH_POINTS = [
  "workflowTask.afterLoad", // history read, nothing decided yet
  "workflowTask.beforeCommit", // new events written inside the transaction, not committed
  "workflowTask.afterCommit", // committed; worker dies before claiming its next task
  "activity.beforeExecute", // claimed, side effect not started
  "activity.afterExecute", // side effect DONE, result not recorded (forces at-least-once re-run)
  "activity.beforeCommit", // result written inside the transaction, not committed
  "activity.afterCommit", // result recorded and task acknowledged in the same commit
  "timer.beforeCommit",
  "timer.afterCommit",
] as const;

export type CrashPointName = (typeof CRASH_POINTS)[number];

export interface CrashPointInfo {
  point: CrashPointName;
  runId: string;
  cmdId?: number | null;
  /** e.g. the activity name; makes verify's report readable. */
  label?: string;
}

/** Called at every crash point. Throwing SimulatedCrash kills the worker at that spot. */
export type CrashHook = (info: CrashPointInfo) => void;

export const noCrashes: CrashHook = () => undefined;
