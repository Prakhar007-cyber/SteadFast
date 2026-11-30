/**
 * engine/metrics.ts
 * In-process counters and latency samples, plus a few numbers read straight from Postgres.
 * Counters are per process (like a Prometheus client); DB numbers are global. /metrics
 * combines both. No external metrics system is needed.
 */
import type { Queryable } from "../db/pool.ts";

const MAX_SAMPLES = 10_000;

export class Metrics {
  replays = 0;
  replayedEvents = 0;
  activityExecutions = 0;
  activityRetries = 0;
  activityFailures = 0;
  nonDeterminismErrors = 0;
  staleWorkflowTasks = 0;
  workerCrashes = 0;
  private scheduleToStart: number[] = [];
  private workflowLatency: number[] = [];

  recordScheduleToStart(ms: number): void {
    push(this.scheduleToStart, ms);
  }

  recordWorkflowLatency(ms: number): void {
    push(this.workflowLatency, ms);
  }

  snapshot() {
    return {
      replays: this.replays,
      replayedEvents: this.replayedEvents,
      activityExecutions: this.activityExecutions,
      activityRetries: this.activityRetries,
      activityFailures: this.activityFailures,
      nonDeterminismErrors: this.nonDeterminismErrors,
      staleWorkflowTasks: this.staleWorkflowTasks,
      workerCrashes: this.workerCrashes,
      scheduleToStartMs: { p50: percentile(this.scheduleToStart, 50), p99: percentile(this.scheduleToStart, 99) },
      workflowLatencyMs: { p50: percentile(this.workflowLatency, 50), p99: percentile(this.workflowLatency, 99) },
    };
  }
}

function push(arr: number[], v: number): void {
  arr.push(v);
  if (arr.length > MAX_SAMPLES) arr.shift();
}

/** Nearest-rank percentile. Returns null when there are no samples. */
export function percentile(values: number[], p: number): number | null {
  if (values.length === 0) return null;
  const sorted = [...values].sort((a, b) => a - b);
  const idx = Math.min(sorted.length - 1, Math.max(0, Math.ceil((p / 100) * sorted.length) - 1));
  return Math.round(sorted[idx]! * 100) / 100;
}

/** Global numbers from the database. */
export async function dbMetrics(db: Queryable) {
  const res = await db.query<{
    queue_depth: number;
    leased: number;
    running: number;
    completed: number;
    failed: number;
    retries: number;
  }>(`SELECT
        (SELECT count(*)::int FROM tasks WHERE lease_owner IS NULL AND run_at <= now()) AS queue_depth,
        (SELECT count(*)::int FROM tasks WHERE lease_owner IS NOT NULL) AS leased,
        (SELECT count(*)::int FROM workflow_runs WHERE status = 'running') AS running,
        (SELECT count(*)::int FROM workflow_runs WHERE status = 'completed') AS completed,
        (SELECT count(*)::int FROM workflow_runs WHERE status = 'failed') AS failed,
        (SELECT count(*)::int FROM workflow_events WHERE type = 'ActivityRetryScheduled') AS retries`);
  return res.rows[0]!;
}
