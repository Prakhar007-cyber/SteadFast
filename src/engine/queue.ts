/**
 * engine/queue.ts
 * The task queue, built on a plain Postgres table.
 *
 * Claiming: `SELECT ... FOR UPDATE SKIP LOCKED` lets many workers look for work at once
 * without blocking each other: a row another worker is claiming is simply skipped. The claimed
 * row gets a lease (lease_owner + lease_expires_at). A live worker keeps renewing the lease; if
 * the worker dies, the lease expires and the reaper puts the task back in the queue.
 *
 * Finishing: a task is deleted in the SAME transaction that records its result, and the delete
 * only matches if we still own the lease. If another worker took the task over (because our lease
 * expired while we were slow), the delete matches 0 rows, we throw LeaseLostError, and the whole
 * transaction rolls back. That is what makes "record the result exactly once" true.
 *
 * Fairness / multi-tenancy: a task is only claimable if its tenant has fewer leased tasks than its
 * limit, and tenants with fewer tasks in flight are served first.
 */
import { LeaseLostError } from "../core/errors.ts";
import { withTx, type Pool, type Queryable, type Tx } from "../db/pool.ts";

export type TaskKind = "workflow_task" | "activity_task" | "timer";
export const ALL_TASK_KINDS: TaskKind[] = ["workflow_task", "activity_task", "timer"];

export interface TaskRow {
  task_id: string;
  kind: TaskKind;
  run_id: string;
  tenant_id: string;
  cmd_id: number | null;
  payload: any;
  attempt: number;
  run_at: Date;
  lease_owner: string | null;
  lease_expires_at: Date | null;
  heartbeat_details: unknown;
  /** How long the task waited between becoming due and being claimed. */
  schedule_to_start_ms: number;
}

export interface NewTask {
  kind: TaskKind;
  runId: string;
  tenantId: string;
  cmdId?: number | null;
  payload?: unknown;
  delayMs?: number;
}

/** Inserts a task. Duplicate tasks (same run's workflow task, same command) are silently ignored. */
export async function insertTask(tx: Queryable, t: NewTask): Promise<void> {
  await tx.query(
    `INSERT INTO tasks (kind, run_id, tenant_id, cmd_id, payload, run_at)
     VALUES ($1, $2, $3, $4, $5, now() + $6::float8 * interval '1 millisecond')
     ON CONFLICT DO NOTHING`,
    [t.kind, t.runId, t.tenantId, t.cmdId ?? null, JSON.stringify(t.payload ?? {}), t.delayMs ?? 0],
  );
}

/** "Something happened to this run, replay it." At most one is pending per run (unique index). */
export function enqueueWorkflowTask(tx: Queryable, runId: string, tenantId: string): Promise<void> {
  return insertTask(tx, { kind: "workflow_task", runId, tenantId });
}

export interface ClaimOptions {
  workerId: string;
  leaseMs: number;
  kinds: TaskKind[];
  tenantId: string | null;
  defaultTenantLimit: number;
}

/**
 * Claims one task in a short transaction:
 *  1. pick a candidate: due, unleased, its tenant under its limit, least-busy tenant first,
 *     skipping rows other workers have locked (SKIP LOCKED);
 *  2. if the tenant has an EXPLICIT limit (a row in `tenants`), take a per-tenant advisory lock
 *     and RE-COUNT that tenant's leases. Step 1 alone is racy: two workers could both see
 *     "0 of 1 in use" and both claim. The advisory lock serialises the check-then-lease for that
 *     tenant, so explicit limits are exact. Tenants on the default limit skip this step (it would
 *     serialise every claim of a busy tenant through one lock, which the benchmark showed kills
 *     scaling); for them the default limit is a soft guard that concurrent claims can overshoot
 *     by at most the number of workers claiming at the same instant;
 *  3. set the lease and commit.
 */
export async function claimTask(pool: Pool, o: ClaimOptions): Promise<TaskRow | null> {
  return withTx(pool, async (tx) => {
    const picked = await tx.query<{ task_id: string; tenant_id: string; lim: number; explicit: boolean }>(
      `WITH busy AS (
         SELECT tenant_id, count(*)::int AS n FROM tasks WHERE lease_owner IS NOT NULL GROUP BY tenant_id
       )
       SELECT t.task_id, t.tenant_id, coalesce(tn.max_concurrency, $3)::int AS lim, tn.tenant_id IS NOT NULL AS explicit
       FROM tasks t
       LEFT JOIN busy b ON b.tenant_id = t.tenant_id
       LEFT JOIN tenants tn ON tn.tenant_id = t.tenant_id
       WHERE t.lease_owner IS NULL
         AND t.run_at <= now()
         AND ($1::text IS NULL OR t.tenant_id = $1 OR t.tenant_id LIKE $1)
         AND t.kind = ANY($2::text[])
         AND coalesce(b.n, 0) < coalesce(tn.max_concurrency, $3)
       ORDER BY coalesce(b.n, 0), t.run_at, t.task_id
       LIMIT 1
       FOR UPDATE OF t SKIP LOCKED`,
      [o.tenantId, o.kinds, o.defaultTenantLimit],
    );
    const candidate = picked.rows[0];
    if (!candidate) return null;
    if (candidate.explicit) {
      await tx.query("SELECT pg_advisory_xact_lock(hashtext('steadfast-tenant:' || $1))", [candidate.tenant_id]);
      const inUse = await tx.query<{ n: number }>(
        "SELECT count(*)::int AS n FROM tasks WHERE tenant_id = $1 AND lease_owner IS NOT NULL",
        [candidate.tenant_id],
      );
      if (inUse.rows[0]!.n >= candidate.lim) return null; // lost the race for the last slot
    }
    const res = await tx.query<TaskRow>(
      `UPDATE tasks SET lease_owner = $2, lease_expires_at = now() + $3::float8 * interval '1 millisecond'
       WHERE task_id = $1
       RETURNING *, (extract(epoch FROM (clock_timestamp() - run_at)) * 1000)::float8 AS schedule_to_start_ms`,
      [candidate.task_id, o.workerId, o.leaseMs],
    );
    return res.rows[0] ?? null;
  });
}

/** Acknowledges (deletes) a task we own. Must run inside the transaction that records the result. */
export async function completeTask(tx: Tx, task: TaskRow, workerId: string): Promise<void> {
  const res = await tx.query("DELETE FROM tasks WHERE task_id = $1 AND lease_owner = $2", [task.task_id, workerId]);
  if (res.rowCount === 0) throw new LeaseLostError(`lost lease on task ${task.task_id} (${task.kind})`);
}

/** Puts a task we own back in the queue, optionally after a delay (backoff). */
export async function releaseTask(db: Queryable, task: TaskRow, workerId: string, delayMs = 0): Promise<void> {
  await db.query(
    `UPDATE tasks SET lease_owner = NULL, lease_expires_at = NULL,
            run_at = now() + $3::float8 * interval '1 millisecond'
     WHERE task_id = $1 AND lease_owner = $2`,
    [task.task_id, workerId, delayMs],
  );
}

/** Activity retry: same task row, next attempt number, due after the backoff delay. */
export async function rescheduleTask(
  tx: Tx,
  task: TaskRow,
  workerId: string,
  attempt: number,
  delayMs: number,
): Promise<void> {
  const res = await tx.query(
    `UPDATE tasks SET lease_owner = NULL, lease_expires_at = NULL, attempt = $3,
            run_at = now() + $4::float8 * interval '1 millisecond'
     WHERE task_id = $1 AND lease_owner = $2`,
    [task.task_id, workerId, attempt, delayMs],
  );
  if (res.rowCount === 0) throw new LeaseLostError(`lost lease on task ${task.task_id} (${task.kind})`);
}

/** Called periodically by a live worker for every task it holds. */
export async function renewLeases(db: Queryable, workerId: string, taskIds: string[], leaseMs: number): Promise<void> {
  if (taskIds.length === 0) return;
  await db.query(
    `UPDATE tasks SET lease_expires_at = now() + $3::float8 * interval '1 millisecond'
     WHERE task_id = ANY($1::bigint[]) AND lease_owner = $2`,
    [taskIds, workerId, leaseMs],
  );
}

/** Activity heartbeat: store progress details and extend the lease. */
export async function recordHeartbeat(
  db: Queryable,
  task: TaskRow,
  workerId: string,
  details: unknown,
  leaseMs: number,
) {
  await db.query(
    `UPDATE tasks SET heartbeat_details = $3, lease_expires_at = now() + $4::float8 * interval '1 millisecond'
     WHERE task_id = $1 AND lease_owner = $2`,
    [task.task_id, workerId, JSON.stringify(details ?? null), leaseMs],
  );
}

/** The reaper: tasks whose owner stopped renewing (crashed, frozen, partitioned) become claimable again. */
export async function reapExpiredLeases(db: Queryable): Promise<number> {
  const res = await db.query(
    `UPDATE tasks SET lease_owner = NULL, lease_expires_at = NULL
     WHERE lease_owner IS NOT NULL AND lease_expires_at < now()`,
  );
  return res.rowCount ?? 0;
}
