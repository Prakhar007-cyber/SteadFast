/**
 * tools/verify.ts
 * `steadfast verify <workflow>`: exhaustive crash-point verification.
 *
 * 1. Baseline: run the workflow once with a hook that only RECORDS every crash point the worker
 *    passes (see core/crashPoints.ts). That gives the ordered list of commit points, e.g.
 *    #7 activity.afterExecute (chargeCard).
 * 2. For each point i: start a fresh run in its own tenant, run a worker whose hook throws
 *    SimulatedCrash at the i-th point (the worker dies there: no cleanup, lease kept), then start
 *    a second, healthy worker. It can only continue after the dead worker's lease expires and the
 *    reaper frees the task, which is the real recovery path.
 * 3. Check invariants on everything the run produced (root and child runs):
 *    same final status and output as the baseline; history seq is 1..n with no gaps or duplicates;
 *    no activity result, timer or child result recorded twice; each compensation completed at most
 *    once; no leftover tasks. Extra side-effect executions are reported (at-least-once), not failed.
 *
 * Scenarios are independent (separate tenants), so they run a few at a time in parallel.
 */
import { randomUUID } from "node:crypto";
import type { CrashHook, CrashPointInfo, CrashPointName } from "../core/crashPoints.ts";
import { SimulatedCrash } from "../core/errors.ts";
import type { HistoryEvent } from "../core/events.ts";
import type { ActivityFn, Registry } from "../core/types.ts";
import type { Pool } from "../db/pool.ts";
import { Engine } from "../engine/engine.ts";
import { loadHistory, type RunRow } from "../engine/eventStore.ts";

export interface VerifyOptions {
  pool: Pool;
  registry: Registry;
  workflowType: string;
  input?: unknown;
  /** Signals delivered right after start (they are buffered until the workflow waits for them). */
  signals?: Array<{ name: string; payload?: unknown }>;
  leaseMs?: number;
  timerScale?: number;
  runTimeoutMs?: number;
  parallel?: number;
  onProgress?: (done: number, total: number) => void;
}

export interface ScenarioResult {
  index: number;
  point: CrashPointName | "-";
  label: string;
  outcome: "recovered" | "not-reached" | "timeout";
  extraExecutions: number;
  recoveryMs: number | null;
  violations: string[];
  pass: boolean;
}

export interface VerifyReport {
  workflowType: string;
  baseline: { status: string; output: unknown; executions: number; crashPoints: CrashPointInfo[]; durationMs: number };
  scenarios: ScenarioResult[];
  passed: boolean;
  totalMs: number;
}

const sleep = (ms: number) => new Promise((r) => setTimeout(r, ms));

/** JSON with sorted keys, so {a,b} and {b,a} compare equal. */
function canonical(v: unknown): string {
  return JSON.stringify(v, (_k, val) =>
    val && typeof val === "object" && !Array.isArray(val)
      ? Object.fromEntries(Object.entries(val).sort(([a], [b]) => a.localeCompare(b)))
      : val,
  );
}

export async function verifyWorkflow(o: VerifyOptions): Promise<VerifyReport> {
  if (!o.registry.workflows[o.workflowType]) throw new Error(`unknown workflow type "${o.workflowType}"`);
  const t0 = Date.now();
  // Count real side-effect executions per root run (children share the root id prefix).
  const executions = new Map<string, number>();
  const activities: Record<string, ActivityFn> = {};
  for (const [name, fn] of Object.entries(o.registry.activities)) {
    activities[name] = (input, ctx) => {
      const root = ctx.runId.split(":")[0]!;
      executions.set(root, (executions.get(root) ?? 0) + 1);
      return fn(input, ctx);
    };
  }
  const leaseMs = o.leaseMs ?? 300;
  const engine = new Engine(
    o.pool,
    { workflows: o.registry.workflows, activities, leaseMs, pollMs: 10, timerScale: o.timerScale ?? 0.0001 },
    false,
  );
  const timeoutMs = o.runTimeoutMs ?? 30_000;

  /** Runs one scenario. crashAt = null means "no crash, just record the points". */
  async function scenario(crashAt: number | null) {
    const tenant = `verify-${randomUUID().slice(0, 8)}`;
    const hits: CrashPointInfo[] = [];
    let crashed: CrashPointInfo | null = null;
    const hook: CrashHook = (info) => {
      hits.push(info);
      if (crashAt !== null && hits.length === crashAt) {
        crashed = info;
        throw new SimulatedCrash(info.point);
      }
    };
    const started = Date.now();
    const { runId } = await engine.start(o.workflowType, o.input, { tenantId: tenant });
    for (const s of o.signals ?? []) await engine.signal(runId, s.name, s.payload);
    const w1 = engine.startWorker({
      tenantId: tenant,
      concurrency: 1,
      crashHook: hook,
      runScheduler: false,
      reaperIntervalMs: 50,
    });
    let run = (await engine.getRun(runId))!;
    while (run.status === "running" && !w1.dead && Date.now() - started < timeoutMs) {
      await sleep(10);
      run = (await engine.getRun(runId))!;
    }
    let recoveryMs: number | null = null;
    if (w1.dead) {
      const crashTime = Date.now();
      const w2 = engine.startWorker({ tenantId: tenant, concurrency: 1, runScheduler: false, reaperIntervalMs: 50 });
      run = await engine.waitForResult(runId, timeoutMs, 10).catch(async () => (await engine.getRun(runId))!);
      recoveryMs = Date.now() - crashTime;
      await w2.stop();
    }
    await w1.stop(0);
    return {
      tenant,
      runId,
      run,
      hits,
      crashed: crashed as CrashPointInfo | null,
      recoveryMs,
      durationMs: Date.now() - started,
    };
  }

  const base = await scenario(null);
  if (base.run.status === "running")
    throw new Error(`baseline run did not finish within ${timeoutMs}ms (does it wait for a signal? pass --signals)`);
  const baseOutput = base.run.status === "completed" ? base.run.result : base.run.error;
  const baseExec = executions.get(base.runId) ?? 0;
  const baseRuns = (await runsOf(o.pool, base.tenant)).length;

  const total = base.hits.length;
  const scenarios: ScenarioResult[] = new Array(total);
  let next = 1;
  let done = 0;
  const workerLoop = async () => {
    for (let i = next++; i <= total; i = next++) {
      const s = await scenario(i);
      const violations: string[] = [];
      if (s.run.status === "running") {
        violations.push(`run did not finish within ${timeoutMs}ms`);
      } else {
        violations.push(...(await checkInvariants(o.pool, s.tenant, baseRuns)));
        const output = s.run.status === "completed" ? s.run.result : s.run.error;
        if (s.run.status !== base.run.status)
          violations.push(`status ${s.run.status}, baseline was ${base.run.status}`);
        else if (canonical(output) !== canonical(baseOutput))
          violations.push("final output differs from crash-free output");
      }
      const learned = base.hits[i - 1]!;
      const at = s.crashed ?? learned;
      scenarios[i - 1] = {
        index: i,
        point: s.crashed ? at.point : "-",
        label: at.label ?? (at.runId === s.runId ? "workflow" : "child workflow"),
        outcome: s.run.status === "running" ? "timeout" : s.crashed ? "recovered" : "not-reached",
        extraExecutions: (executions.get(s.runId) ?? 0) - baseExec,
        recoveryMs: s.recoveryMs,
        violations,
        pass: violations.length === 0,
      };
      o.onProgress?.(++done, total);
    }
  };
  await Promise.all(Array.from({ length: Math.max(1, o.parallel ?? 4) }, workerLoop));

  return {
    workflowType: o.workflowType,
    baseline: {
      status: base.run.status,
      output: baseOutput,
      executions: baseExec,
      crashPoints: base.hits,
      durationMs: base.durationMs,
    },
    scenarios,
    passed: scenarios.every((s) => s.pass),
    totalMs: Date.now() - t0,
  };
}

async function runsOf(pool: Pool, tenant: string): Promise<RunRow[]> {
  return (await pool.query<RunRow>("SELECT * FROM workflow_runs WHERE tenant_id = $1", [tenant])).rows;
}

/** The safety invariants, checked on every run (root and children) of one scenario. */
export async function checkInvariants(pool: Pool, tenant: string, expectedRuns?: number): Promise<string[]> {
  const violations: string[] = [];
  const runs = await runsOf(pool, tenant);
  if (expectedRuns !== undefined && runs.length !== expectedRuns)
    violations.push(`${runs.length} runs created, baseline created ${expectedRuns}`);
  for (const run of runs) violations.push(...historyViolations(run.run_id, await loadHistory(pool, run.run_id)));
  const leftover = await pool.query<{ n: number }>("SELECT count(*)::int AS n FROM tasks WHERE tenant_id = $1", [
    tenant,
  ]);
  if (leftover.rows[0]!.n > 0 && runs.every((r) => r.status !== "running"))
    violations.push(`${leftover.rows[0]!.n} orphaned task(s) left in the queue`);
  return violations;
}

export function historyViolations(runId: string, history: HistoryEvent[]): string[] {
  const out: string[] = [];
  history.forEach((e, i) => {
    if (e.seq !== i + 1) out.push(`${runId}: history gap or duplicate at position ${i + 1} (seq ${e.seq})`);
  });
  const counts = new Map<string, number>();
  const bump = (key: string) => counts.set(key, (counts.get(key) ?? 0) + 1);
  for (const e of history) {
    const p = e.payload as { cmdId?: number; compensationOf?: number };
    if (e.type === "ActivityCompleted" || e.type === "ActivityFailed") bump(`activity result #${p.cmdId}`);
    if (e.type === "ActivityScheduled") bump(`activity scheduled #${p.cmdId}`);
    if (e.type === "TimerFired") bump(`timer fired #${p.cmdId}`);
    if (e.type === "ChildWorkflowCompleted" || e.type === "ChildWorkflowFailed") bump(`child result #${p.cmdId}`);
    if (e.type === "CompensationCompleted") bump(`compensation for #${p.compensationOf}`);
    if (e.type === "WorkflowCompleted" || e.type === "WorkflowFailed" || e.type === "WorkflowCancelled")
      bump("terminal event");
  }
  for (const [key, n] of counts) if (n > 1) out.push(`${runId}: ${key} recorded ${n} times`);
  return out;
}
