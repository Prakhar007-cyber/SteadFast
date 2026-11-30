/**
 * engine/workflowTask.ts
 * Executes one workflow task: load history -> replay the code -> record what it decided.
 *
 * The replay happens OUTSIDE any transaction (it can take a while and holds no locks). Then a
 * single transaction re-locks the run and checks that history did not grow in the meantime
 * (optimistic concurrency). If an activity completed or a signal arrived while we were
 * replaying, our decision was based on stale history: we discard it and put the task back so
 * the next attempt sees everything. Otherwise we append the new events, create the follow-up
 * tasks (activities, timers, child runs), close the run if it finished, and delete our task.
 * All of that commits together or not at all.
 */
import { replay } from "../core/replayer.ts";
import { withTx, type Tx } from "../db/pool.ts";
import type { NewEvent } from "../core/events.ts";
import { appendEvents, getRun, loadHistory, lockRun, type RunRow } from "./eventStore.ts";
import { completeTask, insertTask, releaseTask, type TaskRow } from "./queue.ts";
import { closeRun, createRun } from "./runs.ts";
import type { TaskDeps } from "./worker.ts";

/** Backoff for a run blocked by a NonDeterminismError or an unknown workflow type. */
const BLOCKED_RETRY_MS = 10_000;

export async function runWorkflowTask(deps: TaskDeps, task: TaskRow): Promise<void> {
  const { pool, workerId } = deps;
  const run = await getRun(pool, task.run_id);
  if (!run || run.status !== "running") {
    await withTx(pool, (tx) => completeTask(tx, task, workerId)); // nothing left to do
    return;
  }

  const history = await loadHistory(pool, run.run_id);
  deps.crash({ point: "workflowTask.afterLoad", runId: run.run_id });

  const fn = deps.registry.workflows[run.workflow_type];
  if (!fn) {
    await blockRun(deps, task, run, `no workflow registered with type "${run.workflow_type}"`);
    return;
  }

  const started = performance.now();
  const result = await replay(fn, history, { runId: run.run_id, workflowType: run.workflow_type });
  deps.metrics.replays++;
  deps.metrics.replayedEvents += history.length;

  if (result.nonDeterminism) {
    // Do not fail the run: the history is fine, the code is wrong. Keep retrying slowly so a
    // fixed deployment picks it up; surface the reason in workflow_runs.last_error.
    deps.metrics.nonDeterminismErrors++;
    await blockRun(deps, task, run, result.nonDeterminism.message);
    return;
  }

  const loadedLastSeq = history[history.length - 1]!.seq;
  await withTx(pool, async (tx) => {
    const parent = run.parent_run_id ? await lockRun(tx, run.parent_run_id) : null; // parent before child
    const locked = await lockRun(tx, run.run_id);
    if (!locked || locked.status !== "running") {
      await completeTask(tx, task, workerId);
      return;
    }
    if (locked.last_seq !== loadedLastSeq) {
      deps.metrics.staleWorkflowTasks++;
      await releaseTask(tx, task, workerId, 0); // replay again with the newer history
      return;
    }
    await applyNewEvents(tx, deps, locked, parent, result.newEvents);
    if (locked.last_error)
      await tx.query("UPDATE workflow_runs SET last_error = NULL WHERE run_id = $1", [locked.run_id]);
    await completeTask(tx, task, workerId);
    deps.crash({ point: "workflowTask.beforeCommit", runId: run.run_id });
  });
  deps.crash({ point: "workflowTask.afterCommit", runId: run.run_id });

  if (result.outcome) deps.metrics.recordWorkflowLatency(Date.now() - history[0]!.createdAt.getTime());
  deps.log?.(
    `replayed ${run.workflow_type} ${run.run_id} (${history.length} events, ${Math.round(performance.now() - started)}ms)`,
  );
}

/** Appends the decided events and turns each command into its side effect in the same transaction. */
async function applyNewEvents(tx: Tx, deps: TaskDeps, run: RunRow, parent: RunRow | null, events: NewEvent[]) {
  const appended = await appendEvents(tx, run, events);
  for (const e of appended) {
    switch (e.type) {
      case "ActivityScheduled":
        await insertTask(tx, {
          kind: "activity_task",
          runId: run.run_id,
          tenantId: run.tenant_id,
          cmdId: e.payload.cmdId,
          payload: { name: e.payload.name, input: e.payload.input, options: e.payload.options },
        });
        break;
      case "TimerStarted":
        await insertTask(tx, {
          kind: "timer",
          runId: run.run_id,
          tenantId: run.tenant_id,
          cmdId: e.payload.cmdId,
          delayMs: e.payload.durationMs * deps.timerScale,
        });
        break;
      case "ChildWorkflowStarted":
        await createRun(tx, {
          runId: e.payload.childRunId,
          workflowType: e.payload.workflowType,
          input: e.payload.input,
          tenantId: run.tenant_id,
          parentRunId: run.run_id,
          parentCmdId: e.payload.cmdId,
        });
        break;
      case "WorkflowCompleted":
        await closeRun(tx, run, parent, { status: "completed", result: e.payload.result });
        break;
      case "WorkflowFailed":
        await closeRun(tx, run, parent, { status: "failed", error: e.payload.error });
        break;
      default:
        break; // markers and compensation bookkeeping need no follow-up task
    }
  }
}

async function blockRun(deps: TaskDeps, task: TaskRow, run: RunRow, reason: string): Promise<void> {
  deps.log?.(`run ${run.run_id} blocked: ${reason}`);
  await deps.pool.query("UPDATE workflow_runs SET last_error = $2, updated_at = now() WHERE run_id = $1", [
    run.run_id,
    reason,
  ]);
  await releaseTask(deps.pool, task, deps.workerId, BLOCKED_RETRY_MS);
}
