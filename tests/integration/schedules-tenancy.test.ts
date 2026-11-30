// Phase 6 (integration): cron schedules without double fires, idempotent starts, per-tenant limits, fairness.
import { afterEach, describe, expect, it } from "vitest";
import { randomUUID } from "node:crypto";
import type { WorkflowContext } from "../../src/core/context.ts";
import type { ActivityFn } from "../../src/core/types.ts";
import { sleep, testEngine, type TestEngine } from "../helpers/engine.ts";

let te: TestEngine | undefined;
afterEach(async () => {
  await te?.close();
  te = undefined;
});

const hello = async (ctx: WorkflowContext, input: unknown) => ctx.activity("echo", input);
const echo: ActivityFn = async (x) => x;

describe("schedules, idempotency and tenancy", () => {
  it("returns the same run for a repeated Idempotency-Key, scoped per tenant", async () => {
    te = await testEngine({ hello }, { echo });
    const key = `order-${randomUUID()}`;
    const a = await te.engine.start("hello", 1, { tenantId: te.tenant, idempotencyKey: key });
    const b = await te.engine.start("hello", 2, { tenantId: te.tenant, idempotencyKey: key });
    const other = await te.engine.start("hello", 3, { tenantId: `${te.tenant}-other`, idempotencyKey: key });
    expect(a.created).toBe(true);
    expect(b).toEqual({ runId: a.runId, created: false });
    expect(other.runId).not.toBe(a.runId);
  });

  it("fires a due schedule exactly once even when many ticks race", async () => {
    te = await testEngine({ hello }, { echo });
    const s = await te.engine.schedules.create({
      tenantId: te.tenant,
      cron: "@every 1h",
      workflowType: "hello",
      input: "tick",
    });
    await te.engine.pool.query(
      "UPDATE schedules SET next_run_at = now() - interval '1 second' WHERE schedule_id = $1",
      [s.schedule_id],
    );
    // tick() serves every tenant, so its return value can include other tests' leftover schedules
    // that are due again; count this tenant's runs instead.
    await Promise.all(Array.from({ length: 8 }, () => te!.engine.schedules.tick()));
    const runs = await te.engine.list({ tenantId: te.tenant, workflowType: "hello" });
    expect(runs).toHaveLength(1);
    const [after] = (await te.engine.schedules.list(te.tenant)).filter((x) => x.schedule_id === s.schedule_id);
    expect(after!.last_run_id).toBe(runs[0]!.run_id);
    expect(after!.next_run_at.getTime()).toBeGreaterThan(Date.now());
    te.worker();
    expect((await te.engine.waitForResult(runs[0]!.run_id)).result).toBe("tick");
    await te.engine.schedules.remove(s.schedule_id); // leave nothing that becomes due later
  });

  it("a worker's periodic tick starts scheduled runs", async () => {
    te = await testEngine({ hello }, { echo });
    await te.engine.schedules.create({ tenantId: te.tenant, cron: "@every 1s", workflowType: "hello", input: "auto" });
    te.worker({ periodic: [() => te!.engine.schedules.tick()] });
    let runs: Awaited<ReturnType<typeof te.engine.list>> = [];
    for (let i = 0; i < 150 && runs.length === 0; i++) {
      await sleep(20);
      runs = await te.engine.list({ tenantId: te.tenant });
    }
    expect(runs.length).toBeGreaterThan(0);
    await te.engine.pool.query("UPDATE schedules SET enabled = false WHERE tenant_id = $1", [te.tenant]);
  });

  it("respects a per-tenant concurrency limit", async () => {
    let active = 0;
    let maxActive = 0;
    const slow: ActivityFn = async () => {
      maxActive = Math.max(maxActive, ++active);
      await sleep(80);
      active--;
      return null;
    };
    const wf = async (ctx: WorkflowContext) => ctx.activity("slow");
    te = await testEngine({ wf }, { slow });
    await te.engine.setTenantLimit(te.tenant, 1);
    const ids = await Promise.all([1, 2, 3, 4].map(() => te!.start("wf")));
    te.worker({ concurrency: 6 });
    await Promise.all(ids.map((id) => te!.engine.waitForResult(id)));
    expect(maxActive).toBe(1);
  });

  it("serves a quiet tenant ahead of a busy tenant's backlog (fairness)", async () => {
    const slow: ActivityFn = async () => {
      await sleep(60);
      return null;
    };
    const wf = async (ctx: WorkflowContext) => ctx.activity("slow");
    te = await testEngine({ wf }, { slow });
    const prefix = `fair-${randomUUID().slice(0, 6)}`;
    const busy: string[] = [];
    for (let i = 0; i < 8; i++) busy.push((await te.engine.start("wf", null, { tenantId: `${prefix}-busy` })).runId);
    const quiet = (await te.engine.start("wf", null, { tenantId: `${prefix}-quiet` })).runId;
    te.worker({ tenantId: `${prefix}-%`, concurrency: 2 });
    const quietRun = await te.engine.waitForResult(quiet);
    const busyRuns = await Promise.all(busy.map((id) => te!.engine.waitForResult(id)));
    const finishedBeforeQuiet = busyRuns.filter((r) => r.closed_at! < quietRun.closed_at!).length;
    expect(finishedBeforeQuiet).toBeLessThan(busy.length / 2);
  });
});
