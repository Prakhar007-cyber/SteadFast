// Feature A: `steadfast verify`. It must pass a crash-safe workflow AND catch an unsafe one.
import { afterAll, beforeAll, describe, expect, it } from "vitest";
import type { WorkflowContext } from "../../src/core/context.ts";
import type { HistoryEvent } from "../../src/core/events.ts";
import type { ActivityFn } from "../../src/core/types.ts";
import type { Pool } from "../../src/db/pool.ts";
import { historyViolations, verifyWorkflow } from "../../src/tools/verify.ts";
import { testPool } from "../helpers/db.ts";

let pool: Pool;
beforeAll(async () => {
  pool = await testPool();
});
afterAll(async () => {
  await pool.end();
});

const safe = async (ctx: WorkflowContext, n: number) => {
  const a = await ctx.activity<number>("double", n);
  await ctx.sleep(1000);
  return ctx.activity<number>("double", a);
};

// NOT crash-safe: the activity's result depends on how many times it ran for this run.
const perRun = new Map<string, number>();
const countExecutions: ActivityFn = async (_i, ctx) => {
  const n = (perRun.get(ctx.runId) ?? 0) + 1;
  perRun.set(ctx.runId, n);
  return n;
};
const unsafe = async (ctx: WorkflowContext) => ctx.activity<number>("countExecutions");

describe("verify", () => {
  it("passes a crash-safe workflow at every crash point and reports at-least-once re-executions", async () => {
    const report = await verifyWorkflow({
      pool,
      registry: { workflows: { safe }, activities: { double: async (n: number) => n * 2 } },
      workflowType: "safe",
      input: 5,
    });
    expect(report.baseline.output).toBe(20);
    expect(report.scenarios.length).toBe(report.baseline.crashPoints.length);
    expect(report.scenarios.length).toBeGreaterThanOrEqual(15);
    expect(report.passed).toBe(true);
    const afterExec = report.scenarios.filter((s) => s.point === "activity.afterExecute");
    expect(afterExec).toHaveLength(2);
    expect(afterExec.every((s) => s.extraExecutions === 1)).toBe(true);
    expect(
      report.scenarios.filter((s) => s.point === "activity.afterCommit").every((s) => s.extraExecutions === 0),
    ).toBe(true);
  });

  it("fails a workflow whose activity is not idempotent, at exactly the right points", async () => {
    const report = await verifyWorkflow({
      pool,
      registry: { workflows: { unsafe }, activities: { countExecutions } },
      workflowType: "unsafe",
    });
    expect(report.passed).toBe(false);
    const failing = report.scenarios.filter((s) => !s.pass).map((s) => s.point);
    expect(failing.sort()).toEqual(["activity.afterExecute", "activity.beforeCommit"]);
    expect(report.scenarios.find((s) => !s.pass)!.violations[0]).toMatch(/output differs/);
  });

  it("detects gaps and duplicate results in a history", () => {
    const ev = (seq: number, type: string, payload: object) =>
      ({ seq, type, payload, createdAt: new Date() }) as HistoryEvent;
    const bad = [
      ev(1, "WorkflowStarted", {}),
      ev(2, "ActivityCompleted", { cmdId: 1 }),
      ev(4, "ActivityCompleted", { cmdId: 1 }),
    ];
    expect(historyViolations("r", bad)).toEqual([
      "r: history gap or duplicate at position 3 (seq 4)",
      "r: activity result #1 recorded 2 times",
    ]);
  });
});
