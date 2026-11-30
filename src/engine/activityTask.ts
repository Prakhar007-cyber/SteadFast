/**
 * engine/activityTask.ts
 * Executes one activity attempt and records the outcome.
 *
 * Delivery guarantee, honestly stated:
 *  - Execution is AT LEAST ONCE. If the worker dies after the handler ran but before the result
 *    committed ("activity.afterExecute"), the lease expires and another worker runs it again.
 *    The handler gets an idempotency key (runId:cmdId:attempt) so downstream systems can dedupe.
 *    A crash re-run keeps the same attempt number, so the key is stable across crashes.
 *  - Recording is EXACTLY ONCE. The result is appended and the task deleted in one transaction,
 *    and the delete only succeeds if we still own the lease (see queue.completeTask).
 */
import { ActivityTimeoutError, NonRetryableError, toErrorInfo } from "../core/errors.ts";
import type { ActivityOptions, ErrorInfo } from "../core/events.ts";
import { backoffDelayMs, shouldRetry } from "../core/retry.ts";
import type { ActivityContext } from "../core/types.ts";
import { withTx } from "../db/pool.ts";
import { appendEvents, lockRun } from "./eventStore.ts";
import { completeTask, enqueueWorkflowTask, recordHeartbeat, rescheduleTask, type TaskRow } from "./queue.ts";
import type { TaskDeps } from "./worker.ts";

interface ActivityPayload {
  name: string;
  input: unknown;
  options: ActivityOptions;
}

type Outcome = { ok: true; result: unknown } | { ok: false; error: ErrorInfo };

export async function runActivityTask(deps: TaskDeps, task: TaskRow): Promise<void> {
  const { name, input, options } = task.payload as ActivityPayload;
  const cmdId = task.cmd_id!;
  const point = { runId: task.run_id, cmdId, label: name };
  const startedAt = new Date().toISOString();

  deps.crash({ point: "activity.beforeExecute", ...point });
  const outcome = await execute(deps, task, name, input, options);
  deps.metrics.activityExecutions++;
  deps.crash({ point: "activity.afterExecute", ...point });

  await withTx(deps.pool, async (tx) => {
    const run = await lockRun(tx, task.run_id);
    if (!run || run.status !== "running") {
      await completeTask(tx, task, deps.workerId); // run was cancelled/closed meanwhile: drop the result
      return;
    }
    if (outcome.ok) {
      await appendEvents(tx, run, [
        {
          type: "ActivityCompleted",
          payload: { cmdId, result: outcome.result ?? null, attempt: task.attempt, startedAt },
        },
      ]);
      await completeTask(tx, task, deps.workerId);
      await enqueueWorkflowTask(tx, run.run_id, run.tenant_id);
    } else if (shouldRetry(options.retry, outcome.error, task.attempt)) {
      const delayMs = backoffDelayMs(options.retry, task.attempt);
      await appendEvents(tx, run, [
        {
          type: "ActivityRetryScheduled",
          payload: { cmdId, error: outcome.error, attempt: task.attempt, delayMs, startedAt },
        },
      ]);
      await rescheduleTask(tx, task, deps.workerId, task.attempt + 1, delayMs);
      deps.metrics.activityRetries++;
    } else {
      await appendEvents(tx, run, [
        { type: "ActivityFailed", payload: { cmdId, error: outcome.error, attempt: task.attempt, startedAt } },
      ]);
      await completeTask(tx, task, deps.workerId);
      await enqueueWorkflowTask(tx, run.run_id, run.tenant_id);
      deps.metrics.activityFailures++;
    }
    deps.crash({ point: "activity.beforeCommit", ...point });
  });
  deps.crash({ point: "activity.afterCommit", ...point });
}

/** Runs the handler with a start-to-close timeout. Never throws; returns ok/error. */
async function execute(
  deps: TaskDeps,
  task: TaskRow,
  name: string,
  input: unknown,
  options: ActivityOptions,
): Promise<Outcome> {
  const handler = deps.registry.activities[name];
  if (!handler)
    return { ok: false, error: toErrorInfo(new NonRetryableError(`no activity registered with name "${name}"`)) };

  const controller = new AbortController();
  const ctx: ActivityContext = {
    runId: task.run_id,
    cmdId: task.cmd_id!,
    attempt: task.attempt,
    idempotencyKey: `${task.run_id}:${task.cmd_id}:${task.attempt}`,
    signal: controller.signal,
    lastHeartbeat: task.heartbeat_details ?? null,
    heartbeat: (details) => recordHeartbeat(deps.pool, task, deps.workerId, details, deps.leaseMs),
  };

  let timer: NodeJS.Timeout | undefined;
  const timeout = new Promise<never>((_, reject) => {
    timer = setTimeout(() => {
      controller.abort();
      reject(new ActivityTimeoutError(options.startToCloseTimeoutMs));
    }, options.startToCloseTimeoutMs);
  });
  try {
    // Note: JavaScript cannot kill a running promise. On timeout we stop waiting and abort the
    // signal; a handler that ignores the signal may keep running in the background.
    const result = await Promise.race([handler(input, ctx), timeout]);
    return { ok: true, result };
  } catch (err) {
    return { ok: false, error: toErrorInfo(err) };
  } finally {
    clearTimeout(timer);
  }
}
