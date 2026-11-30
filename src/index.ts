/**
 * index.ts
 * Public library surface for embedded mode: `import { createEngine } from "steadfast"`.
 * Everything a host application needs, and nothing internal.
 */
export { createEngine, Engine, type EngineOptions, type StartRunOptions } from "./engine/engine.ts";
export { Worker, type WorkerOptions } from "./engine/worker.ts";
export { WorkflowContext, DEFAULT_VERSION } from "./core/context.ts";
export type { WorkflowFn, ActivityFn, ActivityContext, Registry } from "./core/types.ts";
export type { HistoryEvent, ErrorInfo, RetryPolicy } from "./core/events.ts";
export type { ActivityCallOptions } from "./core/retry.ts";
export {
  WorkflowError,
  NonRetryableError,
  ActivityFailure,
  ChildWorkflowFailure,
  NonDeterminismError,
} from "./core/errors.ts";
export { migrate } from "./db/migrate.ts";
export { createApp } from "./api/routes.ts";
