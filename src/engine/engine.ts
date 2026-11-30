/**
 * engine/engine.ts
 * createEngine(): the one entry point for using Steadfast as a library ("embedded mode").
 * Give it a Postgres connection string plus your workflows and activities. It runs migrations
 * (advisory-locked, so several app instances can boot at once), and returns an object to start,
 * signal, cancel and inspect runs and to start in-process workers. No separate server is needed:
 * the REST API (src/api) and the CLI are themselves just users of this object.
 */
import type { CrashHook } from "../core/crashPoints.ts";
import type { HistoryEvent } from "../core/events.ts";
import type { ActivityFn, Registry, WorkflowFn } from "../core/types.ts";
import { migrate } from "../db/migrate.ts";
import { createPool, type Pool } from "../db/pool.ts";
import { getRun, loadHistory, type RunRow } from "./eventStore.ts";
import { dbMetrics, Metrics } from "./metrics.ts";
import { cancelRun, listRuns, retryFailedRun, signalRun, startWorkflow, type ListFilter } from "./runs.ts";
import * as schedules from "./scheduler.ts";
import { Worker, type WorkerOptions } from "./worker.ts";

export interface EngineOptions {
  connectionString?: string;
  /** Use an existing pool instead (it will not be closed by engine.close()). */
  pool?: Pool;
  poolSize?: number;
  workflows: Record<string, WorkflowFn>;
  activities: Record<string, ActivityFn>;
  /** Run migrations on startup (default true). */
  migrate?: boolean;
  leaseMs?: number;
  pollMs?: number;
  timerScale?: number;
  defaultTenantConcurrency?: number;
  crashHook?: CrashHook;
  log?: (msg: string) => void;
}

export interface StartRunOptions {
  tenantId?: string;
  idempotencyKey?: string;
  runId?: string;
}

export class Engine {
  readonly metrics = new Metrics();
  readonly registry: Registry;
  private readonly workers = new Set<Worker>();

  constructor(
    readonly pool: Pool,
    private readonly opts: EngineOptions,
    private readonly ownsPool: boolean,
  ) {
    this.registry = { workflows: opts.workflows, activities: opts.activities };
  }

  start(workflowType: string, input?: unknown, o: StartRunOptions = {}) {
    if (!this.registry.workflows[workflowType]) throw new Error(`unknown workflow type "${workflowType}"`);
    return startWorkflow(this.pool, { workflowType, input, ...o });
  }

  signal(runId: string, name: string, payload?: unknown): Promise<void> {
    return signalRun(this.pool, runId, name, payload);
  }

  cancel(runId: string, reason?: string): Promise<boolean> {
    return cancelRun(this.pool, runId, reason);
  }

  retryFailed(runId: string) {
    return retryFailedRun(this.pool, runId);
  }

  getRun(runId: string): Promise<RunRow | null> {
    return getRun(this.pool, runId);
  }

  history(runId: string): Promise<HistoryEvent[]> {
    return loadHistory(this.pool, runId);
  }

  list(filter?: ListFilter): Promise<RunRow[]> {
    return listRuns(this.pool, filter);
  }

  /** Polls until the run is no longer running. Handy in tests, scripts and request handlers. */
  async waitForResult(runId: string, timeoutMs = 30_000, pollMs = 25): Promise<RunRow> {
    const deadline = Date.now() + timeoutMs;
    for (;;) {
      const run = await getRun(this.pool, runId);
      if (!run) throw new Error(`run ${runId} not found`);
      if (run.status !== "running") return run;
      if (Date.now() > deadline)
        throw new Error(`run ${runId} still running after ${timeoutMs}ms (last_error: ${run.last_error ?? "none"})`);
      await new Promise((r) => setTimeout(r, pollMs));
    }
  }

  /** Starts a worker inside this process. Call as many times as you like. */
  startWorker(o: Partial<Omit<WorkerOptions, "pool" | "registry">> & { runScheduler?: boolean } = {}): Worker {
    const { runScheduler = true, ...rest } = o;
    const worker = new Worker({
      pool: this.pool,
      registry: this.registry,
      leaseMs: this.opts.leaseMs,
      pollMs: this.opts.pollMs,
      timerScale: this.opts.timerScale,
      defaultTenantLimit: this.opts.defaultTenantConcurrency,
      crashHook: this.opts.crashHook,
      metrics: this.metrics,
      log: this.opts.log,
      periodic: runScheduler ? [() => schedules.tickSchedules(this.pool)] : [],
      ...rest,
    });
    this.workers.add(worker);
    return worker.start();
  }

  readonly schedules = {
    create: (s: schedules.ScheduleInput) => schedules.createSchedule(this.pool, s),
    list: (tenantId?: string) => schedules.listSchedules(this.pool, tenantId),
    update: (id: string, patch: Partial<schedules.ScheduleInput> & { enabled?: boolean }) =>
      schedules.updateSchedule(this.pool, id, patch),
    remove: (id: string) => schedules.deleteSchedule(this.pool, id),
    tick: () => schedules.tickSchedules(this.pool),
  };

  async setTenantLimit(tenantId: string, maxConcurrency: number): Promise<void> {
    await this.pool.query(
      `INSERT INTO tenants (tenant_id, max_concurrency) VALUES ($1, $2)
       ON CONFLICT (tenant_id) DO UPDATE SET max_concurrency = EXCLUDED.max_concurrency`,
      [tenantId, maxConcurrency],
    );
  }

  async metricsSnapshot() {
    return { ...(await dbMetrics(this.pool)), ...this.metrics.snapshot() };
  }

  /** Graceful shutdown: stop all workers (finishing in-flight tasks), then close the pool. */
  async close(): Promise<void> {
    await Promise.all([...this.workers].map((w) => w.stop()));
    this.workers.clear();
    if (this.ownsPool) await this.pool.end();
  }
}

export async function createEngine(opts: EngineOptions): Promise<Engine> {
  const ownsPool = !opts.pool;
  const pool =
    opts.pool ??
    createPool(
      opts.connectionString ?? process.env.DATABASE_URL ?? "postgres://steadfast:steadfast@localhost:5433/steadfast",
      opts.poolSize ?? 20,
    );
  if (opts.migrate !== false) await migrate(pool);
  return new Engine(pool, opts, ownsPool);
}
