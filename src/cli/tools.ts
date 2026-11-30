/**
 * cli/tools.ts
 * Dispatches the four developer tools (verify, lint, check-compat, explain) and formats their
 * reports for the terminal. Every tool returns an exit code (0 = good), so all four can gate CI.
 */
import { loadConfig } from "../config.ts";
import { migrate } from "../db/migrate.ts";
import { createPool, type Pool } from "../db/pool.ts";
import { checkCompat, formatCompat } from "../tools/checkCompat.ts";
import { explainRun } from "../tools/explain.ts";
import { formatLint, lintPaths } from "../tools/lint.ts";
import { verifyWorkflow, type VerifyReport } from "../tools/verify.ts";
import { c, ms, table } from "./format.ts";
import type { CliOptions } from "./index.ts";
import { loadRegistry } from "./registry.ts";

const json = (s: string | undefined) => (s === undefined ? undefined : JSON.parse(s));

async function withPool<T>(size: number, fn: (pool: Pool) => Promise<T>): Promise<T> {
  const pool = createPool(loadConfig().DATABASE_URL, size);
  try {
    await migrate(pool);
    return await fn(pool);
  } finally {
    await pool.end();
  }
}

export async function runTool(name: string, args: string[], opts: CliOptions): Promise<number> {
  switch (name) {
    case "verify": {
      const workflowType = args[0];
      if (!workflowType)
        throw new Error("usage: steadfast verify <workflow> [--input JSON] [--signals JSON] [--parallel N]");
      const registry = await loadRegistry(opts.workflows);
      const report = await withPool(30, (pool) =>
        verifyWorkflow({
          pool,
          registry,
          workflowType,
          input: json(opts.input),
          signals: json(opts.signals),
          parallel: Number(opts.parallel ?? 4),
          onProgress: (d, t) => {
            if (process.stderr.isTTY) process.stderr.write(`\r  crash point ${d}/${t}...`);
          },
        }),
      );
      if (process.stderr.isTTY) process.stderr.write("\r" + " ".repeat(40) + "\r");
      console.log(opts.json ? JSON.stringify(report, null, 2) : formatVerify(report));
      return report.passed ? 0 : 1;
    }
    case "lint": {
      const result = lintPaths(args.length > 0 ? args : ["src/workflows"]);
      console.log(opts.json ? JSON.stringify(result, null, 2) : formatLint(result));
      return result.errors > 0 ? 1 : 0;
    }
    case "check-compat": {
      const registry = await loadRegistry(opts.workflows);
      const report = await withPool(4, (pool) =>
        checkCompat({
          db: pool,
          registry,
          workflowType: opts.type,
          tenantId: opts.tenant,
          limit: Number(opts.limit ?? 100),
        }),
      );
      console.log(opts.json ? JSON.stringify(report, null, 2) : formatCompat(report));
      return report.incompatible > 0 ? 1 : 0;
    }
    case "explain": {
      const runId = args[0];
      if (!runId) throw new Error("usage: steadfast explain <runId>");
      console.log(await withPool(2, (pool) => explainRun(pool, runId)));
      return 0;
    }
    default:
      console.error(`unknown tool "${name}"`);
      return 2;
  }
}

export function formatVerify(r: VerifyReport): string {
  const rows = r.scenarios.map((s) => ({
    "#": s.index,
    "crash point": s.point,
    step: s.label,
    outcome:
      s.outcome === "recovered" ? c.green(s.outcome) : s.outcome === "timeout" ? c.red(s.outcome) : c.yellow(s.outcome),
    "extra executions": s.extraExecutions > 0 ? c.yellow(`+${s.extraExecutions}`) : "0",
    "crash->done": s.recoveryMs === null ? "-" : ms(s.recoveryMs),
    result: s.pass ? c.green("PASS") : c.red(`FAIL: ${s.violations.join("; ")}`),
  }));
  const recovered = r.scenarios.filter((s) => s.outcome === "recovered").length;
  const reexec = r.scenarios.filter((s) => s.extraExecutions > 0).length;
  const failed = r.scenarios.filter((s) => !s.pass).length;
  const notReached = r.scenarios.filter((s) => s.outcome === "not-reached").length;
  return [
    c.bold(`steadfast verify ${r.workflowType}`),
    `Baseline: ${r.baseline.status} in ${ms(r.baseline.durationMs)}, ${r.baseline.executions} activity executions, ${r.scenarios.length} crash points found.`,
    "",
    table(rows),
    "",
    `${recovered}/${r.scenarios.length} crash points: worker killed there, a new worker recovered the run.` +
      (notReached ? ` ${notReached} not reached (execution order differed).` : ""),
    `Side effects re-executed after ${reexec} of them (at-least-once execution); every result was recorded exactly once.`,
    failed === 0
      ? c.green(`PASS: all invariants held at every crash point (${ms(r.totalMs)} total).`)
      : c.red(`FAIL: ${failed} crash point(s) violated an invariant.`),
  ].join("\n");
}
