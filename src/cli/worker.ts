/**
 * cli/worker.ts
 * `steadfast worker`: a standalone worker process (what you would run N copies of in production,
 * and what the chaos script kills with SIGKILL). With --fake-log-db, every fake activity execution
 * is written to fake_activity_log so executions can be counted across processes.
 */
import { loadConfig } from "../config.ts";
import { createFakeActivities } from "../activities/fake.ts";
import { createPool } from "../db/pool.ts";
import { createEngine } from "../engine/engine.ts";
import type { CliOptions } from "./index.ts";
import { loadRegistry } from "./registry.ts";

export async function runWorkerProcess(opts: CliOptions): Promise<number> {
  const config = loadConfig();
  const pool = createPool(config.DATABASE_URL, 10);
  const registry = await loadRegistry(opts.workflows);
  const activities = opts["fake-log-db"]
    ? createFakeActivities(async (activity, ctx) => {
        await pool.query("INSERT INTO fake_activity_log (run_id, activity, idempotency_key) VALUES ($1, $2, $3)", [
          ctx.runId,
          activity,
          ctx.idempotencyKey,
        ]);
      })
    : registry.activities;

  const engine = await createEngine({
    pool,
    workflows: registry.workflows,
    activities,
    leaseMs: config.LEASE_MS,
    pollMs: config.POLL_MS,
    timerScale: config.TIMER_SCALE,
    defaultTenantConcurrency: config.DEFAULT_TENANT_CONCURRENCY,
    log: (m) => console.log(`[worker ${process.pid}] ${m}`),
  });
  const worker = engine.startWorker({
    concurrency: Number(opts.concurrency ?? config.WORKER_CONCURRENCY),
    tenantId: opts.tenant ?? null,
  });
  console.log(`[worker ${process.pid}] ${worker.id} started`);

  const shutdown = async () => {
    console.log(`[worker ${process.pid}] graceful shutdown`);
    await engine.close();
    await pool.end();
    process.exit(0);
  };
  process.on("SIGINT", () => void shutdown());
  process.on("SIGTERM", () => void shutdown());
  return 0;
}
