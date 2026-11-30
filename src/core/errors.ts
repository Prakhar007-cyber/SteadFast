/**
 * core/errors.ts
 * Error classes with a specific meaning to the engine. Errors cross process boundaries as
 * plain JSON (ErrorInfo), so each class can be converted to and from that shape.
 */
import type { ErrorInfo } from "./events.ts";

/** Thrown by workflow code for a business failure ("order not approved"). Fails the run. */
export class WorkflowError extends Error {
  override name = "WorkflowError";
}

/** Thrown by an activity to say "retrying will not help" (e.g. card declined). */
export class NonRetryableError extends Error {
  override name = "NonRetryableError";
}

/** What workflow code receives when an activity has failed for good (retries exhausted). */
export class ActivityFailure extends Error {
  override name = "ActivityFailure";
  constructor(
    readonly activityName: string,
    readonly failure: ErrorInfo,
  ) {
    super(`Activity "${activityName}" failed: ${failure.name}: ${failure.message}`);
  }
}

export class ChildWorkflowFailure extends Error {
  override name = "ChildWorkflowFailure";
  constructor(
    readonly childRunId: string,
    readonly failure: ErrorInfo,
  ) {
    super(`Child workflow ${childRunId} failed: ${failure.message}`);
  }
}

export class ActivityTimeoutError extends Error {
  override name = "TimeoutError";
  constructor(ms: number) {
    super(`activity exceeded start-to-close timeout of ${ms}ms`);
  }
}

export interface DivergenceDetails {
  runId: string;
  cmdId: number;
  /** What the recorded history says happened at this point (null = nothing recorded). */
  historyEvent: string | null;
  historySeq: number | null;
  /** What the current code tried to do instead (null = code did nothing here). */
  newCommand: string | null;
}

/**
 * The workflow code no longer matches its recorded history, so replay cannot continue safely.
 * The run is NOT failed: it stays blocked until a code fix (usually ctx.getVersion) is deployed.
 */
export class NonDeterminismError extends Error {
  override name = "NonDeterminismError";
  constructor(readonly details: DivergenceDetails) {
    const recorded = details.historyEvent
      ? `history has ${details.historyEvent} (event seq ${details.historySeq})`
      : "history has nothing recorded here";
    const now = details.newCommand ? `the code now issues ${details.newCommand}` : "the code issued nothing here";
    super(
      `Non-determinism in run ${details.runId} at command #${details.cmdId}: ${recorded}, but ${now}. ` +
        `If this change is intentional, wrap it in ctx.getVersion("<change-id>", 0, 1) so old runs keep the old path.`,
    );
  }
}

/** Raised by an injected CrashPoint hook to simulate the worker process dying right there. */
export class SimulatedCrash extends Error {
  override name = "SimulatedCrash";
}

/** The task's lease was taken over by another worker; our result must not be recorded. */
export class LeaseLostError extends Error {
  override name = "LeaseLostError";
}

export function toErrorInfo(err: unknown): ErrorInfo {
  if (err instanceof Error) {
    return {
      name: err.name,
      message: err.message,
      ...(err instanceof NonRetryableError ? { nonRetryable: true } : {}),
    };
  }
  return { name: "Error", message: String(err) };
}
