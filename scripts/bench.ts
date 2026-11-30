/**
 * scripts/bench.ts  (npm run bench)
 * Measures, on this machine, and writes the raw results plus machine specs to docs/benchmarks.md:
 *  1. throughput: workflows/second with 1, 2 and 4 worker PROCESSES (3-activity workflow);
 *  2. schedule-to-start latency p50/p99 under a steady load (measured with Postgres's own clock);
 *  3. replay cost versus history length (10, 100, 1000 events), pure CPU;
 *  4. crash recovery time (worker killed after a side effect, until the result is recorded);
 *  5. `verify` runtime per crash point.
 * Only measured numbers are reported. Activities are no-ops, so this measures engine overhead.
 */
import { spawn, type ChildProcess } from "node:child_process";
import { randomUUID } from "node:crypto";
import { writeFileSync } from "node:fs";
import os from "node:os";
import { loadConfig } from "../src/config.ts";
import { SimulatedCrash } from "../src/core/errors.ts";
import type { HistoryEvent, NewEvent } from "../src/core/events.ts";
import { replay } from "../src/core/replayer.ts";
import { resolveActivityOptions } from "../src/core/retry.ts";
import { createEngine } from "../src/engine/engine.ts";
import { startWorkflow } from "../src/engine/runs.ts";
import { verifyWorkflow } from "../src/tools/verify.ts";
import { activities as fakeActivities, workflows as sampleWorkflows } from "../src/workflows/index.ts";
import { activities, chainWorkflow, workflows } from "./bench/workflows.ts";

const config = loadConfig();
const sleep = (ms: number) => new Promise((r) => setTimeout(r, ms));
const results: Record<string, unknown> = {};
const log = (s: string) => console.log(s);
const engine = await createEngine({
  connectionString: config.DATABASE_URL,
  workflows,
  activities,
  poolSize: 20,
  pollMs: 10,
});
const pool = engine.pool;

// ---------------------------------------------------------------- 1. throughput (processes)
function spawnWorker(tenant: string): Promise<ChildProcess> {
  const child = spawn(
    process.execPath,
    [
      "--import",
      "tsx",
      "src/cli/index.ts",
      "worker",
      "--workflows",
      "scripts/bench/workflows.ts",
      "--tenant",
      tenant,
      "--concurrency",
      "8",
    ],
    {
      env: { ...process.env, POLL_MS: "10" },
      stdio: ["ignore", "pipe", "inherit"],
    },
  );
  return new Promise((resolve) =>
    child.stdout!.on("data", (d: Buffer) => d.toString().includes("started") && resolve(child)),
  );
}

const RUNS = Number(process.env.BENCH_RUNS ?? 300);
const throughput: Array<{ workers: number; runs: number; seconds: number; workflowsPerSec: number }> = [];
for (const n of [1, 2, 4]) {
  const tenant = `bench-${n}-${randomUUID().slice(0, 6)}`;
  const procs = await Promise.all(Array.from({ length: n }, () => spawnWorker(tenant)));
  await Promise.all(
    Array.from({ length: RUNS }, (_, i) =>
      startWorkflow(pool, { workflowType: "benchWorkflow", input: { n: i }, tenantId: tenant }),
    ),
  );
  for (;;) {
    const r = await pool.query<{ n: number }>(
      "SELECT count(*)::int AS n FROM workflow_runs WHERE tenant_id = $1 AND status = 'running'",
      [tenant],
    );
    if (r.rows[0]!.n === 0) break;
    await sleep(50);
  }
  const span = await pool.query<{ s: number }>(
    "SELECT extract(epoch FROM max(closed_at) - min(created_at))::float8 AS s FROM workflow_runs WHERE tenant_id = $1",
    [tenant],
  );
  const seconds = span.rows[0]!.s;
  throughput.push({
    workers: n,
    runs: RUNS,
    seconds: Math.round(seconds * 100) / 100,
    workflowsPerSec: Math.round(RUNS / seconds),
  });
  log(
    `throughput: ${n} worker process(es): ${RUNS} workflows in ${seconds.toFixed(2)}s = ${Math.round(RUNS / seconds)} wf/s`,
  );
  procs.forEach((p) => p.kill("SIGTERM"));
}
results.throughput = throughput;

// ---------------------------------------------------------------- 2. latency under steady load
{
  const tenant = `bench-lat-${randomUUID().slice(0, 6)}`;
  const w = [
    engine.startWorker({ tenantId: tenant, concurrency: 4, runScheduler: false }),
    engine.startWorker({ tenantId: tenant, concurrency: 4, runScheduler: false }),
  ];
  const ids: string[] = [];
  const rate = 20;
  const seconds = 10;
  for (let i = 0; i < rate * seconds; i++) {
    ids.push((await startWorkflow(pool, { workflowType: "benchWorkflow", input: { n: i }, tenantId: tenant })).runId);
    await sleep(1000 / rate);
  }
  await Promise.all(ids.map((id) => engine.waitForResult(id, 60_000)));
  await Promise.all(w.map((x) => x.stop()));
  const snap = engine.metrics.snapshot();
  results.latency = {
    load: `${rate} workflows/s for ${seconds}s, 2 in-process workers x 4 slots`,
    scheduleToStartMs: snap.scheduleToStartMs,
    endToEndWorkflowMs: snap.workflowLatencyMs,
  };
  log(
    `latency: schedule-to-start p50 ${snap.scheduleToStartMs.p50}ms p99 ${snap.scheduleToStartMs.p99}ms; end-to-end 3-step workflow p50 ${snap.workflowLatencyMs.p50}ms p99 ${snap.workflowLatencyMs.p99}ms`,
  );
}

// ---------------------------------------------------------------- 3. replay cost vs history length
{
  const rows: Array<{ events: number; iterations: number; msPerReplay: number; usPerEvent: number }> = [];
  for (const target of [10, 100, 1000]) {
    const steps = (target - 2) / 2; // WorkflowStarted + 2 per activity + WorkflowCompleted
    const events: NewEvent[] = [
      {
        type: "WorkflowStarted",
        payload: { workflowType: "chainWorkflow", input: { steps }, randomSeed: 1, parentRunId: null },
      },
    ];
    for (let i = 1; i <= steps; i++) {
      events.push({
        type: "ActivityScheduled",
        payload: { cmdId: i, name: "noop", input: i - 1, options: resolveActivityOptions() },
      });
      events.push({
        type: "ActivityCompleted",
        payload: { cmdId: i, result: i - 1, attempt: 1, startedAt: new Date().toISOString() },
      });
    }
    events.push({ type: "WorkflowCompleted", payload: { result: (steps * (steps - 1)) / 2 } });
    const history = events.map((e, i) => ({ ...e, seq: i + 1, createdAt: new Date() }) as HistoryEvent);
    const iterations = target === 1000 ? 20 : target === 100 ? 100 : 500;
    for (let i = 0; i < 5; i++) await replay(chainWorkflow, history, { runId: "b", workflowType: "chainWorkflow" }); // warm-up
    const t = performance.now();
    for (let i = 0; i < iterations; i++)
      await replay(chainWorkflow, history, { runId: "b", workflowType: "chainWorkflow" });
    const msPer = (performance.now() - t) / iterations;
    rows.push({
      events: history.length,
      iterations,
      msPerReplay: Math.round(msPer * 1000) / 1000,
      usPerEvent: Math.round((msPer * 1000) / history.length),
    });
    log(`replay: ${history.length} events: ${msPer.toFixed(3)}ms per full replay`);
  }
  results.replay = rows;
}

// ---------------------------------------------------------------- 4. crash recovery time
{
  const rows: Array<{ leaseMs: number; trials: number; meanMs: number; minMs: number; maxMs: number }> = [];
  for (const leaseMs of [1000, 3000]) {
    const samples: number[] = [];
    for (let trial = 0; trial < 5; trial++) {
      const tenant = `bench-crash-${randomUUID().slice(0, 6)}`;
      let crashAt = 0;
      const e2 = await createEngine({ pool, migrate: false, workflows, activities, leaseMs, pollMs: 10 });
      const { runId } = await startWorkflow(pool, { workflowType: "benchWorkflow", input: { n: 1 }, tenantId: tenant });
      const w1 = e2.startWorker({
        tenantId: tenant,
        concurrency: 1,
        runScheduler: false,
        crashHook: (i) => {
          if (i.point === "activity.afterExecute" && crashAt === 0) {
            crashAt = Date.now();
            throw new SimulatedCrash(i.point);
          }
        },
      });
      while (!w1.dead) await sleep(5);
      const w2 = e2.startWorker({ tenantId: tenant, concurrency: 1, runScheduler: false }); // default reaper interval (1s)
      while (!(await e2.history(runId)).some((e) => e.type === "ActivityCompleted")) await sleep(5);
      samples.push(Date.now() - crashAt);
      await w2.stop();
      await e2.waitForResult(runId).catch(() => undefined);
    }
    rows.push({
      leaseMs,
      trials: samples.length,
      meanMs: Math.round(samples.reduce((a, b) => a + b) / samples.length),
      minMs: Math.min(...samples),
      maxMs: Math.max(...samples),
    });
    log(
      `recovery: lease ${leaseMs}ms -> mean ${rows.at(-1)!.meanMs}ms (min ${Math.min(...samples)}, max ${Math.max(...samples)})`,
    );
  }
  results.crashRecovery = rows;
}

// ---------------------------------------------------------------- 5. verify runtime per crash point
{
  const rows: Array<{ parallel: number; crashPoints: number; totalMs: number; msPerPoint: number; passed: boolean }> =
    [];
  const input = { id: "o-1", sku: "lamp", amount: 42, userId: "alice" };
  for (const parallel of [1, 4]) {
    const r = await verifyWorkflow({
      pool,
      registry: { workflows: sampleWorkflows, activities: fakeActivities },
      workflowType: "orderWorkflow",
      input,
      parallel,
    });
    rows.push({
      parallel,
      crashPoints: r.scenarios.length,
      totalMs: r.totalMs,
      msPerPoint: Math.round(r.totalMs / r.scenarios.length),
      passed: r.passed,
    });
    log(
      `verify orderWorkflow: ${r.scenarios.length} crash points, parallel ${parallel}: ${(r.totalMs / 1000).toFixed(1)}s (${Math.round(r.totalMs / r.scenarios.length)}ms/point), passed=${r.passed}`,
    );
  }
  results.verify = rows;
}

// ---------------------------------------------------------------- report
const pg = (await pool.query<{ v: string }>("SELECT version() AS v")).rows[0]!.v;
const specs = {
  cpu: os.cpus()[0]?.model.trim(),
  logicalCores: os.cpus().length,
  memoryGB: Math.round(os.totalmem() / 1024 ** 3),
  os: `${os.type()} ${os.release()} (${os.platform()} ${os.arch()})`,
  node: process.version,
  postgres: pg.split(",")[0],
  setup: "Postgres 16 in Docker Desktop on the same machine (port 5433); default settings except max_connections=200",
  date: new Date().toISOString(),
};
const t = results.throughput as typeof throughput;
const md = `# Benchmarks

All numbers below were **measured** by \`npm run bench\` (scripts/bench.ts) on the machine described here.
They measure engine overhead: activities are no-ops. Your numbers will differ with hardware, Postgres
tuning and real activity latency. Re-run the script to regenerate this file.

## Machine

| | |
|---|---|
${Object.entries(specs)
  .map(([k, v]) => `| ${k} | ${v} |`)
  .join("\n")}

## Results

**Throughput** (3-activity workflow, ${RUNS} runs, worker processes with 8 slots each):

| worker processes | workflows/s | wall time |
|---|---|---|
${t.map((r) => `| ${r.workers} | ${r.workflowsPerSec} | ${r.seconds}s |`).join("\n")}

**Latency** (${(results.latency as { load: string }).load}): schedule-to-start p50 ${(results.latency as any).scheduleToStartMs.p50}ms, p99 ${(results.latency as any).scheduleToStartMs.p99}ms; end-to-end workflow p50 ${(results.latency as any).endToEndWorkflowMs.p50}ms, p99 ${(results.latency as any).endToEndWorkflowMs.p99}ms.

**Replay cost** (pure CPU, full replay from the first event):

| history events | ms per replay | µs per event |
|---|---|---|
${(results.replay as any[]).map((r) => `| ${r.events} | ${r.msPerReplay} | ${r.usPerEvent} |`).join("\n")}

**Crash recovery** (worker killed right after an activity's side effect; time until a second worker has recorded the result; reaper interval 1s):

| lease | mean | min | max |
|---|---|---|---|
${(results.crashRecovery as any[]).map((r) => `| ${r.leaseMs}ms | ${r.meanMs}ms | ${r.minMs}ms | ${r.maxMs}ms |`).join("\n")}

**verify orderWorkflow** (each crash point = fresh run, crash, lease expiry of 300ms, recovery, invariant check):

| parallel scenarios | crash points | total | per crash point | passed |
|---|---|---|---|---|
${(results.verify as any[]).map((r) => `| ${r.parallel} | ${r.crashPoints} | ${(r.totalMs / 1000).toFixed(1)}s | ${r.msPerPoint}ms | ${r.passed} |`).join("\n")}

## Notes

- Throughput varies from run to run on this laptop (roughly +-30%), because Postgres (inside the Docker VM),
  the worker processes and this benchmark driver all share the same 8 logical cores. The wall time also
  includes inserting the 300 runs, which happens while the workers are already draining the queue.
- An earlier version of the claim query took a per-tenant advisory lock on every claim. With every
  benchmark run in one tenant, that serialised all claims and measured 19 / 27 / 24 workflows/s for
  1 / 2 / 4 processes. Taking that lock only for tenants with an explicit limit produced the table above.
- Recovery time is roughly lease duration + up to one reaper interval: a crashed worker's task is
  invisible to other workers until its lease expires and the reaper (every 1s) frees it.

## Raw output

\`\`\`json
${JSON.stringify({ specs, ...results }, null, 2)}
\`\`\`
`;
writeFileSync("docs/benchmarks.md", md);
log("\nwrote docs/benchmarks.md");
await engine.close();
process.exit(0);
