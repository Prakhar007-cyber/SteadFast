/**
 * engine/scheduler.ts
 * Durable cron schedules. Every worker calls tickSchedules() periodically; that is the whole
 * "scheduler service".
 *
 * No double fire, even across restarts and with many workers:
 *  - due schedules are claimed with FOR UPDATE SKIP LOCKED, so only one worker handles each;
 *  - the run is started with idempotency key "schedule:<id>:<fire time>", so even a replayed tick
 *    cannot start the same fire twice;
 *  - next_run_at is advanced in the same transaction that starts the run.
 * Missed fires (all workers were down): we fire once on recovery, then jump to the next future
 * time instead of starting a burst of catch-up runs. This is a deliberate, documented choice.
 */
import { randomUUID } from "node:crypto";
import { nextFireTime } from "../core/cron.ts";
import { withTx, type Pool, type Queryable } from "../db/pool.ts";
import { createRun, DEFAULT_TENANT, NotFoundError } from "./runs.ts";

export interface ScheduleInput {
  scheduleId?: string;
  tenantId?: string;
  cron: string;
  workflowType: string;
  input?: unknown;
  enabled?: boolean;
}

export interface ScheduleRow {
  schedule_id: string;
  tenant_id: string;
  cron: string;
  workflow_type: string;
  input: unknown;
  enabled: boolean;
  next_run_at: Date;
  last_run_at: Date | null;
  last_run_id: string | null;
  created_at: Date;
}

export async function createSchedule(db: Queryable, s: ScheduleInput): Promise<ScheduleRow> {
  const next = nextFireTime(s.cron, new Date()); // also validates the expression
  const res = await db.query<ScheduleRow>(
    `INSERT INTO schedules (schedule_id, tenant_id, cron, workflow_type, input, enabled, next_run_at)
     VALUES ($1, $2, $3, $4, $5, $6, $7) RETURNING *`,
    [
      s.scheduleId ?? `sched-${randomUUID().slice(0, 8)}`,
      s.tenantId ?? DEFAULT_TENANT,
      s.cron,
      s.workflowType,
      JSON.stringify(s.input ?? null),
      s.enabled ?? true,
      next,
    ],
  );
  return res.rows[0]!;
}

export async function listSchedules(db: Queryable, tenantId?: string): Promise<ScheduleRow[]> {
  const res = await db.query<ScheduleRow>(
    "SELECT * FROM schedules WHERE ($1::text IS NULL OR tenant_id = $1) ORDER BY created_at",
    [tenantId ?? null],
  );
  return res.rows;
}

export async function updateSchedule(
  db: Queryable,
  id: string,
  patch: Partial<ScheduleInput> & { enabled?: boolean },
): Promise<ScheduleRow> {
  const next = patch.cron ? nextFireTime(patch.cron, new Date()) : null;
  const res = await db.query<ScheduleRow>(
    `UPDATE schedules SET
       cron = coalesce($2, cron), workflow_type = coalesce($3, workflow_type),
       input = coalesce($4, input), enabled = coalesce($5, enabled), next_run_at = coalesce($6, next_run_at)
     WHERE schedule_id = $1 RETURNING *`,
    [
      id,
      patch.cron ?? null,
      patch.workflowType ?? null,
      patch.input === undefined ? null : JSON.stringify(patch.input),
      patch.enabled ?? null,
      next,
    ],
  );
  if (!res.rows[0]) throw new NotFoundError(`schedule ${id} not found`);
  return res.rows[0];
}

export async function deleteSchedule(db: Queryable, id: string): Promise<boolean> {
  const res = await db.query("DELETE FROM schedules WHERE schedule_id = $1", [id]);
  return (res.rowCount ?? 0) > 0;
}

/** Starts a run for every due schedule. Returns how many runs were started. */
export async function tickSchedules(pool: Pool): Promise<number> {
  return withTx(pool, async (tx) => {
    const due = await tx.query<ScheduleRow & { db_now: Date }>(
      `SELECT *, now() AS db_now FROM schedules WHERE enabled AND next_run_at <= now()
       ORDER BY next_run_at LIMIT 20 FOR UPDATE SKIP LOCKED`,
    );
    let started = 0;
    for (const s of due.rows) {
      const run = await createRun(tx, {
        workflowType: s.workflow_type,
        input: s.input,
        tenantId: s.tenant_id,
        idempotencyKey: `schedule:${s.schedule_id}:${s.next_run_at.toISOString()}`,
      });
      if (run) started++;
      const after = s.db_now > s.next_run_at ? s.db_now : s.next_run_at; // skip missed fires
      await tx.query(
        "UPDATE schedules SET next_run_at = $2, last_run_at = $3, last_run_id = coalesce($4, last_run_id) WHERE schedule_id = $1",
        [s.schedule_id, nextFireTime(s.cron, after), s.next_run_at, run?.run_id ?? null],
      );
    }
    return started;
  });
}
