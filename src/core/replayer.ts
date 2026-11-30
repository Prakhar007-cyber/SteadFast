/**
 * core/replayer.ts
 * Runs a workflow function against a recorded history and reports what should happen next.
 * It is a pure function of (code, history): no database, no clock, no side effects. That is
 * what lets the worker, `check-compat` (dry-run replay of real histories) and unit tests all
 * share it.
 *
 * Algorithm:
 *  1. Build a WorkflowContext from the history, apply WorkflowStarted, call the workflow function.
 *  2. Let all pending microtasks run (drainMicrotasks). The code now runs until it awaits
 *     something whose result is not known yet.
 *  3. Apply the next history event (e.g. ActivityCompleted #2), drain again, and repeat.
 *  4. When history is exhausted the code is either finished (completed/failed) or blocked.
 *     Whatever new commands it issued along the way become `newEvents` for the worker to record.
 *
 * Why draining works: workflow code may only await ctx promises (enforced by `steadfast lint`),
 * and those are resolved synchronously by apply(). Promise callbacks are microtasks, and Node
 * runs every queued microtask before a setImmediate callback, so one setImmediate is enough to
 * let the code run as far as it possibly can.
 */
import { WorkflowContext } from "./context.ts";
import { NonDeterminismError, toErrorInfo } from "./errors.ts";
import { describeEvent, TERMINAL_EVENT_TYPES, type ErrorInfo, type HistoryEvent, type NewEvent } from "./events.ts";
import type { WorkflowFn } from "./types.ts";

export type ReplayOutcome =
  | { status: "completed"; result: unknown }
  | { status: "failed"; error: ErrorInfo; compensated: boolean };

export interface ReplayResult {
  /** null means the workflow is blocked, waiting for a future event. */
  outcome: ReplayOutcome | null;
  /** Events to append now: new commands, then the final outcome if it just finished. */
  newEvents: NewEvent[];
  nonDeterminism: NonDeterminismError | null;
}

const drainMicrotasks = () => new Promise<void>((resolve) => setImmediate(resolve));

/** Main body plus saga handling: on failure, run compensations, then rethrow. */
async function runMain(fn: WorkflowFn, ctx: WorkflowContext, input: unknown): Promise<unknown> {
  try {
    return await fn(ctx, input);
  } catch (err) {
    if (err instanceof NonDeterminismError) throw err;
    await ctx.runCompensations();
    throw err;
  }
}

export async function replay(
  fn: WorkflowFn,
  history: readonly HistoryEvent[],
  opts: { runId: string; workflowType: string },
): Promise<ReplayResult> {
  const ctx = new WorkflowContext(opts.runId, opts.workflowType, history);
  const started = history[0]!;
  if (started.type !== "WorkflowStarted") throw new Error("history must begin with WorkflowStarted");

  let outcome: ReplayOutcome | null = null;
  ctx.apply(started);
  void runMain(fn, ctx, started.payload.input).then(
    (result) => {
      outcome = { status: "completed", result };
    },
    (err) => {
      if (!(err instanceof NonDeterminismError)) {
        outcome = { status: "failed", error: toErrorInfo(err), compensated: ctx.hasCompensations };
      }
    },
  );
  await drainMicrotasks();

  for (let i = 1; i < history.length && !ctx.fatal; i++) {
    ctx.apply(history[i]!);
    await drainMicrotasks();
  }
  if (!ctx.fatal) ctx.checkAllRecordedCommandsReissued();

  // A finished run must finish the same way when replayed (matters for check-compat dry runs).
  const terminal = history.find((e) => TERMINAL_EVENT_TYPES.has(e.type));
  const finalOutcome = outcome as ReplayOutcome | null;
  if (!ctx.fatal && terminal && terminal.type !== "WorkflowCancelled") {
    const expected = terminal.type === "WorkflowCompleted" ? "completed" : "failed";
    if (finalOutcome?.status !== expected) {
      ctx.fatal = new NonDeterminismError({
        runId: opts.runId,
        cmdId: ctx.commandCount,
        historyEvent: describeEvent(terminal),
        historySeq: terminal.seq,
        newCommand: finalOutcome ? `workflow ${finalOutcome.status}` : "workflow still waiting",
      });
    }
  }
  if (ctx.fatal) return { outcome: null, newEvents: [], nonDeterminism: ctx.fatal };

  const newEvents = [...ctx.newEvents];
  if (finalOutcome && !terminal) {
    newEvents.push(
      finalOutcome.status === "completed"
        ? { type: "WorkflowCompleted", payload: { result: finalOutcome.result ?? null } }
        : { type: "WorkflowFailed", payload: { error: finalOutcome.error, compensated: finalOutcome.compensated } },
    );
  }
  return { outcome: finalOutcome, newEvents, nonDeterminism: null };
}
