/**
 * scripts/chaos.ts  (npm run chaos)
 * Random kill -9 of real worker PROCESSES under load, then a full invariant check.
 *
 *  1. Spawns WORKERS separate `steadfast worker` processes (fake activities log every real
 *     execution to fake_activity_log, so executions can be counted across processes).
 *  2. Starts RUNS orderWorkflows (some with flaky charges, some risky and auto-approved by signal).
 *  3. Every 200-700ms, SIGKILLs a random worker (TerminateProcess on Windows: no cleanup at all)
 *     and starts a replacement.
 *  4. Stops the chaos once every run has finished (or the time limit is hit), then checks:
 *     all runs completed with the exact expected output; no history gaps or duplicates; no
 *     activity result recorded twice; no orphaned tasks. Reports how many side effects really
 *     ran more than once (at-least-once) versus how many results were recorded (exactly once).
 * Env: CHAOS_WORKERS (default 3), CHAOS_RUNS (default 40), CHAOS_SECONDS (default 120), LEASE_MS (default 1000).
 */
import { spawn, type ChildProcess } from "node:child_process";
import { randomUUID } from "node:crypto";
import { loadConfig } from "../src/config.ts";
import { migrate } from "../src/db/migrate.ts";
import { createPool } from "../src/db/pool.ts";
import { startWorkflow, signalRun } from "../src/engine/runs.ts";
import { checkInvariants } from "../src/tools/verify.ts";

const WORKERS = Number(process.env.CHAOS_WORKERS ?? 3);
const RUNS = Number(process.env.CHAOS_RUNS ?? 40);
const LIMIT_MS = Number(process.env.CHAOS_SECONDS ?? 120) * 1000;
const LEASE_MS = process.env.LEASE_MS ?? "1000";
const config = loadConfig();
const pool = createPool(config.DATABASE_URL, 5);
await migrate(pool);
const tenant = `chaos-${randomUUID().slice(0, 8)}`;
const sleep = (ms: number) => new Promise((r) => setTimeout(r, ms));

function spawnWorker(): ChildProcess {
  const child = spawn(
    process.execPath,
    ["--import", "tsx", "src/cli/index.ts", "worker", "--fake-log-db", "--tenant", tenant, "--concurrency", "4"],
    {
      env: { ...process.env, LEASE_MS, TIMER_SCALE: "0.001", POLL_MS: "20" },
      stdio: "ignore",
    },
  );
  return child;
}

console.log(`chaos: tenant ${tenant}, ${WORKERS} worker processes, ${RUNS} orderWorkflows, lease ${LEASE_MS}ms`);
const workers = Array.from({ length: WORKERS }, spawnWorker);
await sleep(1500); // let them boot

const expected = new Map<string, unknown>();
for (let i = 0; i < RUNS; i++) {
  const order = {
    id: `o-${i}`,
    sku: `sku-${i % 7}`,
    amount: 10 + i,
    userId: i % 5 === 0 ? `risky-${i}` : `user-${i}`,
    inject: i % 3 === 0 ? { chargeCard: { failAttempts: 1 }, bookCourier: { failAttempts: 2 } } : undefined,
  };
  const { runId } = await startWorkflow(pool, { workflowType: "orderWorkflow", input: order, tenantId: tenant });
  if (order.userId.startsWith("risky")) await signalRun(pool, runId, "manualApproval", { approved: true });
  expected.set(runId, {
    stock: { reservationId: `res-${order.sku}`, sku: order.sku },
    payment: { chargeId: `ch-${order.amount}`, amount: order.amount },
    child: { label: `LBL-${order.id}`, pickup: `PICKUP-${order.id}` },
  });
}

const started = Date.now();
let kills = 0;
const running = async () =>
  (
    await pool.query<{ n: number }>(
      "SELECT count(*)::int AS n FROM workflow_runs WHERE tenant_id = $1 AND status = 'running'",
      [tenant],
    )
  ).rows[0]!.n;

while ((await running()) > 0 && Date.now() - started < LIMIT_MS) {
  await sleep(200 + Math.random() * 500);
  const victim = Math.floor(Math.random() * workers.length);
  workers[victim]!.kill("SIGKILL");
  kills++;
  workers[victim] = spawnWorker();
}
const chaosMs = Date.now() - started;
for (let i = 0; i < 200 && (await running()) > 0; i++) await sleep(100); // grace period, no more kills
workers.forEach((w) => w.kill("SIGTERM"));

// ---------------------------------------------------------------- invariants
const violations = await checkInvariants(pool, tenant);
const runs = (
  await pool.query("SELECT run_id, status, result FROM workflow_runs WHERE tenant_id = $1 AND parent_run_id IS NULL", [
    tenant,
  ])
).rows;
const canonical = (v: unknown) =>
  JSON.stringify(v, (_k, x) =>
    x && typeof x === "object" && !Array.isArray(x) ? Object.fromEntries(Object.entries(x).sort()) : x,
  );
for (const r of runs) {
  if (r.status !== "completed") violations.push(`${r.run_id} ended ${r.status}`);
  else if (canonical(r.result) !== canonical(expected.get(r.run_id)))
    violations.push(`${r.run_id} output differs from expected`);
}
const exec = (
  await pool.query<{ executions: number; keys: number; reexecuted: number }>(
    `SELECT sum(n)::int AS executions, count(*)::int AS keys, count(*) FILTER (WHERE n > 1)::int AS reexecuted FROM (
       SELECT l.idempotency_key, count(*) AS n FROM fake_activity_log l
       JOIN workflow_runs r ON r.run_id = l.run_id WHERE r.tenant_id = $1 GROUP BY l.idempotency_key) x`,
    [tenant],
  )
).rows[0]!;
const recorded = (
  await pool.query<{ n: number }>(
    `SELECT count(*)::int AS n FROM workflow_events e JOIN workflow_runs r ON r.run_id = e.run_id
     WHERE r.tenant_id = $1 AND e.type IN ('ActivityCompleted', 'ActivityRetryScheduled', 'ActivityFailed')`,
    [tenant],
  )
).rows[0]!.n;

console.log(`
chaos finished in ${(chaosMs / 1000).toFixed(1)}s with ${kills} SIGKILLs
runs:                         ${runs.length} root runs, ${runs.filter((r) => r.status === "completed").length} completed
activity attempts recorded:   ${recorded} (each attempt's outcome written exactly once)
real activity executions:     ${exec.executions} across ${exec.keys} idempotency keys
re-executed after a crash:    ${exec.reexecuted} keys ran more than once (at-least-once; dedupe downstream by key)
invariant violations:         ${violations.length}`);
violations.slice(0, 20).forEach((v) => console.log(`  - ${v}`));
console.log(violations.length === 0 ? "PASS" : "FAIL");
await pool.end();
process.exit(violations.length === 0 ? 0 : 1);
