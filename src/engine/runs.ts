/**
 * engine/runs.ts
 * Run lifecycle: start (idempotently), signal, cancel (cascading to children), close (notify the
 * parent), list and retry. All writes go through the run-row lock described in eventStore.ts,
 * locking parents before children so concurrent transactions cannot deadlock each other.
 */
import { randomInt, randomUUID } from "node:crypto";
import type { ErrorInfo } from "../core/events.ts";
import { withTx, type Pool, type Queryable, type Tx } from "../db/pool.ts";
import { appendEvents, getRun, lockRun, type RunRow } from "./eventStore.ts";
import { enqueueWorkflowTask } from "./queue.ts";

export const DEFAULT_TENANT = "default";

export interface StartOptions {
  workflowType: string;
  input?: unknown;
  tenantId?: string;
  idempotencyKey?: string | null;
  runId?: string;
  parentRunId?: string | null;
  parentCmdId?: number | null;
  retryOf?: string | null;
}

/**
 * Inserts the run row, its WorkflowStarted event and its first workflow task, all in the caller's
 * transaction. Returns null if the idempotency key was already used (the caller looks it up).
 */
export async function createRun(tx: Tx, o: StartOptions): Promise<RunRow | null> {
  const runId = o.runId ?? randomUUID();
  const tenantId = o.tenantId ?? DEFAULT_TENANT;
  const res = await tx.query<RunRow>(
    `INSERT INTO workflow_runs (run_id, tenant_id, workflow_type, status, input, parent_run_id, parent_cmd_id, idempotency_key, retry_of)
     VALUES ($1, $2, $3, 'running', $4, $5, $6, $7, $8)
     ON CONFLICT (tenant_id, idempotency_key) WHERE idempotency_key IS NOT NULL DO NOTHING
     RETURNING *`,
    [
      runId,
      tenantId,
      o.workflowType,
      JSON.stringify(o.input ?? null),
      o.parentRunId ?? null,
      o.parentCmdId ?? null,
      o.idempotencyKey ?? null,
      o.retryOf ?? null,
    ],
  );
  const run = res.rows[0];
  if (!run) return null;
  await appendEvents(tx, run, [
    {
      type: "WorkflowStarted",
      payload: {
        workflowType: o.workflowType,
        input: o.input ?? null,
        randomSeed: randomInt(2 ** 31),
        parentRunId: o.parentRunId ?? null,
      },
    },
  ]);
  await enqueueWorkflowTask(tx, run.run_id, tenantId);
  return run;
}

/** Starts a workflow. With an idempotency key, repeating the call returns the original run. */
export async function startWorkflow(pool: Pool, o: StartOptions): Promise<{ runId: string; created: boolean }> {
  return withTx(pool, async (tx) => {
    const run = await createRun(tx, o);
    if (run) return { runId: run.run_id, created: true };
    const existing = await tx.query<{ run_id: string }>(
      "SELECT run_id FROM workflow_runs WHERE tenant_id = $1 AND idempotency_key = $2",
      [o.tenantId ?? DEFAULT_TENANT, o.idempotencyKey],
    );
    return { runId: existing.rows[0]!.run_id, created: false };
  });
}

export type CloseOutcome = { status: "completed"; result: unknown } | { status: "failed"; error: ErrorInfo };

/**
 * Called inside the workflow task transaction after WorkflowCompleted/Failed was appended.
 * Updates the projection row, drops leftover timers/activities, tells the parent, and cancels any
 * children still running (parent-close policy: terminate).
 */
export async function closeRun(tx: Tx, run: RunRow, parent: RunRow | null, outcome: CloseOutcome): Promise<void> {
  await tx.query(
    `UPDATE workflow_runs SET status = $2, result = $3, error = $4, closed_at = now(), updated_at = now(), last_error = NULL
     WHERE run_id = $1`,
    [
      run.run_id,
      outcome.status,
      outcome.status === "completed" ? JSON.stringify(outcome.result ?? null) : null,
      outcome.status === "failed" ? JSON.stringify(outcome.error) : null,
    ],
  );
  run.status = outcome.status;
  // The current workflow task is acknowledged by the caller; everything else for this run is obsolete.
  await tx.query("DELETE FROM tasks WHERE run_id = $1 AND kind <> 'workflow_task'", [run.run_id]);
  if (parent && parent.status === "running" && run.parent_cmd_id !== null) {
    await appendEvents(tx, parent, [
      outcome.status === "completed"
        ? {
            type: "ChildWorkflowCompleted",
            payload: { cmdId: run.parent_cmd_id, childRunId: run.run_id, result: outcome.result ?? null },
          }
        : {
            type: "ChildWorkflowFailed",
            payload: { cmdId: run.parent_cmd_id, childRunId: run.run_id, error: outcome.error },
          },
    ]);
    await enqueueWorkflowTask(tx, parent.run_id, parent.tenant_id);
  }
  await cancelChildren(tx, run, "parent closed");
}

async function cancelChildren(tx: Tx, run: RunRow, reason: string): Promise<void> {
  const children = await tx.query<{ run_id: string }>(
    "SELECT run_id FROM workflow_runs WHERE parent_run_id = $1 AND status = 'running' ORDER BY run_id",
    [run.run_id],
  );
  for (const { run_id } of children.rows) {
    const child = await lockRun(tx, run_id);
    if (child) await cancelLockedRun(tx, child, run, reason, false);
  }
}

/** Cancels a run whose row (and parent row, if any) the caller has locked. Recurses into children. */
async function cancelLockedRun(tx: Tx, run: RunRow, parent: RunRow | null, reason: string, notifyParent: boolean) {
  if (run.status !== "running") return;
  await appendEvents(tx, run, [{ type: "WorkflowCancelled", payload: { reason } }]);
  await tx.query(
    "UPDATE workflow_runs SET status = 'cancelled', closed_at = now(), updated_at = now() WHERE run_id = $1",
    [run.run_id],
  );
  run.status = "cancelled";
  // Deleting the tasks is what stops the run. An activity already executing on some worker will
  // finish, but its completeTask() finds no row, so its result is discarded.
  await tx.query("DELETE FROM tasks WHERE run_id = $1", [run.run_id]);
  if (notifyParent && parent && parent.status === "running" && run.parent_cmd_id !== null) {
    await appendEvents(tx, parent, [
      {
        type: "ChildWorkflowFailed",
        payload: {
          cmdId: run.parent_cmd_id,
          childRunId: run.run_id,
          error: { name: "CancelledError", message: reason },
        },
      },
    ]);
    await enqueueWorkflowTask(tx, parent.run_id, parent.tenant_id);
  }
  await cancelChildren(tx, run, `parent ${run.run_id} cancelled`);
}

/** Public cancel. Returns false if the run was not running. */
export async function cancelRun(pool: Pool, runId: string, reason = "cancelled by user"): Promise<boolean> {
  const snapshot = await getRun(pool, runId);
  if (!snapshot) throw new NotFoundError(`run ${runId} not found`);
  return withTx(pool, async (tx) => {
    const parent = snapshot.parent_run_id ? await lockRun(tx, snapshot.parent_run_id) : null; // parent first
    const run = (await lockRun(tx, runId))!;
    if (run.status !== "running") return false;
    await cancelLockedRun(tx, run, parent, reason, true);
    return true;
  });
}

/** Delivers a signal: append SignalReceived and wake the workflow. */
export async function signalRun(pool: Pool, runId: string, name: string, payload: unknown): Promise<void> {
  await withTx(pool, async (tx) => {
    const run = await lockRun(tx, runId);
    if (!run) throw new NotFoundError(`run ${runId} not found`);
    if (run.status !== "running")
      throw new ConflictError(`run ${runId} is ${run.status}; signals need a running workflow`);
    await appendEvents(tx, run, [{ type: "SignalReceived", payload: { name, payload: payload ?? null } }]);
    await enqueueWorkflowTask(tx, run.run_id, run.tenant_id);
  });
}

/** "Retry failed": starts a fresh run with the same type and input, linked via retry_of. */
export async function retryFailedRun(pool: Pool, runId: string): Promise<{ runId: string }> {
  const run = await getRun(pool, runId);
  if (!run) throw new NotFoundError(`run ${runId} not found`);
  if (run.status !== "failed")
    throw new ConflictError(`run ${runId} is ${run.status}; only failed runs can be retried`);
  const started = await startWorkflow(pool, {
    workflowType: run.workflow_type,
    input: run.input,
    tenantId: run.tenant_id,
    retryOf: run.run_id,
  });
  return { runId: started.runId };
}

export interface ListFilter {
  tenantId?: string;
  status?: string;
  workflowType?: string;
  limit?: number;
}

export async function listRuns(db: Queryable, f: ListFilter = {}): Promise<RunRow[]> {
  const res = await db.query<RunRow>(
    `SELECT * FROM workflow_runs
     WHERE ($1::text IS NULL OR tenant_id = $1) AND ($2::text IS NULL OR status = $2) AND ($3::text IS NULL OR workflow_type = $3)
     ORDER BY created_at DESC LIMIT $4`,
    [f.tenantId ?? null, f.status ?? null, f.workflowType ?? null, f.limit ?? 50],
  );
  return res.rows;
}

export class NotFoundError extends Error {
  override name = "NotFoundError";
}
export class ConflictError extends Error {
  override name = "ConflictError";
}
