/**
 * engine/timerTask.ts
 * A durable timer is just a task row with run_at = fire time. Nothing lives in memory, so a
 * timer survives any number of worker restarts. When it becomes due, a worker claims it,
 * appends TimerFired and wakes the workflow, in one transaction.
 */
import { withTx } from "../db/pool.ts";
import { appendEvents, lockRun } from "./eventStore.ts";
import { completeTask, enqueueWorkflowTask, type TaskRow } from "./queue.ts";
import type { TaskDeps } from "./worker.ts";

export async function runTimerTask(deps: TaskDeps, task: TaskRow): Promise<void> {
  const point = { runId: task.run_id, cmdId: task.cmd_id, label: "timer" };
  await withTx(deps.pool, async (tx) => {
    const run = await lockRun(tx, task.run_id);
    if (run && run.status === "running") {
      await appendEvents(tx, run, [{ type: "TimerFired", payload: { cmdId: task.cmd_id! } }]);
      await enqueueWorkflowTask(tx, run.run_id, run.tenant_id);
    }
    await completeTask(tx, task, deps.workerId);
    deps.crash({ point: "timer.beforeCommit", ...point });
  });
  deps.crash({ point: "timer.afterCommit", ...point });
}
