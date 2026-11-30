/**
 * engine/eventStore.ts
 * Reading and appending workflow histories, plus the run-row lock that serialises writers.
 *
 * Locking rule (important for correctness): every transaction that appends events to a run
 * first locks that run's row with SELECT ... FOR UPDATE. The next seq is then last_seq + 1,
 * computed while holding the lock, so two concurrent writers (say an activity completing
 * while a signal arrives) can never pick the same seq. The (run_id, seq) primary key is a
 * second safety net. When a parent and child are both locked, the parent is locked first,
 * so lock order is always ancestor -> descendant and transactions cannot deadlock on each other.
 */
import type { Queryable, Tx } from "../db/pool.ts";
import type { HistoryEvent, NewEvent } from "../core/events.ts";

export interface RunRow {
  run_id: string;
  tenant_id: string;
  workflow_type: string;
  status: "running" | "completed" | "failed" | "cancelled";
  input: unknown;
  result: unknown;
  error: unknown;
  parent_run_id: string | null;
  parent_cmd_id: number | null;
  idempotency_key: string | null;
  retry_of: string | null;
  last_seq: number;
  last_error: string | null;
  created_at: Date;
  updated_at: Date;
  closed_at: Date | null;
}

interface EventRow {
  seq: number;
  type: string;
  payload: unknown;
  created_at: Date;
}

export async function loadHistory(db: Queryable, runId: string): Promise<HistoryEvent[]> {
  const res = await db.query<EventRow>(
    "SELECT seq, type, payload, created_at FROM workflow_events WHERE run_id = $1 ORDER BY seq",
    [runId],
  );
  return res.rows.map(
    (r) => ({ seq: r.seq, type: r.type, payload: r.payload, createdAt: r.created_at }) as HistoryEvent,
  );
}

export async function getRun(db: Queryable, runId: string): Promise<RunRow | null> {
  const res = await db.query<RunRow>("SELECT * FROM workflow_runs WHERE run_id = $1", [runId]);
  return res.rows[0] ?? null;
}

/** Locks the run row for the rest of the transaction. Returns null if the run does not exist. */
export async function lockRun(tx: Tx, runId: string): Promise<RunRow | null> {
  const res = await tx.query<RunRow>("SELECT * FROM workflow_runs WHERE run_id = $1 FOR UPDATE", [runId]);
  return res.rows[0] ?? null;
}

/**
 * Appends events after run.last_seq. The caller must hold the run lock (lockRun).
 * Mutates run.last_seq so several appends in one transaction keep counting correctly.
 */
export async function appendEvents(tx: Tx, run: RunRow, events: NewEvent[]): Promise<HistoryEvent[]> {
  if (events.length === 0) return [];
  const seqs = events.map((_, i) => run.last_seq + 1 + i);
  const res = await tx.query<EventRow>(
    `INSERT INTO workflow_events (run_id, seq, type, payload)
     SELECT $1, s, t, p FROM unnest($2::int[], $3::text[], $4::jsonb[]) AS x(s, t, p)
     RETURNING seq, type, payload, created_at`,
    [run.run_id, seqs, events.map((e) => e.type), events.map((e) => JSON.stringify(e.payload))],
  );
  run.last_seq = seqs[seqs.length - 1]!;
  await tx.query("UPDATE workflow_runs SET last_seq = $2, updated_at = now() WHERE run_id = $1", [
    run.run_id,
    run.last_seq,
  ]);
  return res.rows
    .sort((a, b) => a.seq - b.seq)
    .map((r) => ({ seq: r.seq, type: r.type, payload: r.payload, createdAt: r.created_at }) as HistoryEvent);
}
