/**
 * api/server.ts
 * `npm run dev` / `npm start`: a REST server plus (by default) an in-process worker, using the
 * sample workflows. Shuts down gracefully on SIGINT/SIGTERM: stop accepting HTTP, let workers
 * finish in-flight tasks, close the pool.
 */
import { loadConfig } from "../config.ts";
import { createEngine } from "../engine/engine.ts";
import { activities, workflows } from "../workflows/index.ts";
import { createApp } from "./routes.ts";

async function main() {
  const config = loadConfig();
  const engine = await createEngine({
    connectionString: config.DATABASE_URL,
    workflows,
    activities,
    leaseMs: config.LEASE_MS,
    pollMs: config.POLL_MS,
    timerScale: config.TIMER_SCALE,
    defaultTenantConcurrency: config.DEFAULT_TENANT_CONCURRENCY,
    log: (m) => console.log(`[steadfast] ${m}`),
  });
  if (config.RUN_WORKER) engine.startWorker({ concurrency: config.WORKER_CONCURRENCY });

  const server = createApp(engine).listen(config.PORT, () => {
    console.log(`[steadfast] API on http://localhost:${config.PORT} (worker: ${config.RUN_WORKER ? "on" : "off"})`);
  });

  let closing = false;
  const shutdown = async (signal: string) => {
    if (closing) return;
    closing = true;
    console.log(`[steadfast] ${signal}: shutting down gracefully`);
    server.close();
    await engine.close();
    process.exit(0);
  };
  process.on("SIGINT", () => void shutdown("SIGINT"));
  process.on("SIGTERM", () => void shutdown("SIGTERM"));
}

main().catch((err) => {
  console.error(err);
  process.exit(1);
});
