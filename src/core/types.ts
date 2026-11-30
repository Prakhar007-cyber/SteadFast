/**
 * core/types.ts
 * The public shapes a developer works with: a workflow function, an activity function,
 * and the registry that maps names to them. Kept separate so every module can import the
 * types without pulling in the engine.
 */
import type { WorkflowContext } from "./context.ts";

/** A workflow is an ordinary async function. It must be deterministic (see `steadfast lint`). */
export type WorkflowFn<I = any, O = any> = (ctx: WorkflowContext, input: I) => Promise<O>;

/** What an activity handler receives besides its input. */
export interface ActivityContext {
  runId: string;
  cmdId: number;
  attempt: number;
  /** `${runId}:${cmdId}:${attempt}` - pass it to downstream APIs so they can drop duplicates. */
  idempotencyKey: string;
  /** Aborted when the start-to-close timeout fires. Long activities should check it. */
  signal: AbortSignal;
  /** Records progress and proves liveness. The details are visible to the next attempt. */
  heartbeat(details?: unknown): Promise<void>;
  /** Details from the last heartbeat of a previous attempt (resume support), if any. */
  lastHeartbeat: unknown;
}

/** Activities do the real side effects (HTTP, DB, email). They run on workers, at least once. */
export type ActivityFn<I = any, O = any> = (input: I, ctx: ActivityContext) => Promise<O>;

export interface Registry {
  workflows: Record<string, WorkflowFn>;
  activities: Record<string, ActivityFn>;
}
