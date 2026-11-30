// Phase 5 (integration): sagas, cancellation (cascading to children), versioning of in-flight runs.
import { afterEach, describe, expect, it } from "vitest";
import type { WorkflowContext } from "../../src/core/context.ts";
import { NonRetryableError } from "../../src/core/errors.ts";
import type { ActivityFn } from "../../src/core/types.ts";
import { eventTypes, sleep, testEngine, type TestEngine } from "../helpers/engine.ts";

let te: TestEngine | undefined;
afterEach(async () => {
  await te?.close();
  te = undefined;
});

async function waitForEvent(t: TestEngine, runId: string, type: string) {
  for (let i = 0; i < 200; i++) {
    if ((await eventTypes(t.engine, runId)).includes(type)) return;
    await sleep(20);
  }
  throw new Error(`${type} never appeared in ${runId}`);
}

describe("sagas, cancellation and versioning", () => {
  it("compensates completed steps as durable activities when a later step fails", async () => {
    const calls: string[] = [];
    const record =
      (name: string): ActivityFn =>
      async () => {
        calls.push(name);
        return name;
      };
    const order = async (ctx: WorkflowContext) => {
      await ctx.activity("reserveStock");
      ctx.onFailure(() => ctx.activity("releaseStock"));
      await ctx.activity("chargeCard");
      ctx.onFailure(() => ctx.activity("refundCard"));
      await ctx.activity("ship");
    };
    te = await testEngine(
      { order },
      {
        reserveStock: record("reserveStock"),
        releaseStock: record("releaseStock"),
        chargeCard: record("chargeCard"),
        refundCard: record("refundCard"),
        ship: async () => {
          throw new NonRetryableError("no courier");
        },
      },
    );
    const runId = await te.start("order");
    te.worker();
    const run = await te.engine.waitForResult(runId);
    expect(run.status).toBe("failed");
    expect(calls).toEqual(["reserveStock", "chargeCard", "refundCard", "releaseStock"]);
    const history = await te.engine.history(runId);
    expect(history.at(-1)).toMatchObject({ type: "WorkflowFailed", payload: { compensated: true } });
  });

  it("cancelling a parent cancels its running children and discards pending work", async () => {
    const child = async (ctx: WorkflowContext) => ctx.waitForSignal("never");
    const parent = async (ctx: WorkflowContext) => ctx.childWorkflow("child");
    te = await testEngine({ parent, child }, {});
    const runId = await te.start("parent");
    te.worker();
    const childId = `${runId}:child-1`;
    await waitForEvent(te, runId, "ChildWorkflowStarted");
    for (let i = 0; i < 100 && (await eventTypes(te.engine, childId)).length < 1; i++) await sleep(20);
    expect(await te.engine.cancel(runId, "user changed mind")).toBe(true);
    expect((await te.engine.getRun(runId))!.status).toBe("cancelled");
    expect((await te.engine.getRun(childId))!.status).toBe("cancelled");
    expect(await eventTypes(te.engine, childId)).toContain("WorkflowCancelled");
    const leftover = await te.engine.pool.query("SELECT count(*)::int AS n FROM tasks WHERE run_id = ANY($1)", [
      [runId, childId],
    ]);
    expect(leftover.rows[0].n).toBe(0);
    expect(await te.engine.cancel(runId)).toBe(false); // second cancel is a no-op
  });

  it("drops the result of an activity that finishes after its run was cancelled", async () => {
    let started = false;
    const slow: ActivityFn = async () => {
      started = true;
      await sleep(300);
      return "late";
    };
    const wf = async (ctx: WorkflowContext) => ctx.activity("slow");
    te = await testEngine({ wf }, { slow });
    const runId = await te.start("wf");
    te.worker();
    for (let i = 0; i < 200 && !started; i++) await sleep(10);
    await te.engine.cancel(runId);
    await sleep(500);
    const types = await eventTypes(te.engine, runId);
    expect(types).not.toContain("ActivityCompleted");
    expect(types.at(-1)).toBe("WorkflowCancelled");
  });

  it("lets an in-flight run keep the old path after a getVersion-guarded deploy", async () => {
    const v1 = async (ctx: WorkflowContext) => {
      await ctx.activity("A");
      await ctx.activity("C");
      await ctx.waitForSignal("continue");
      return "v1-path";
    };
    // v2 inserts step B between A and C, guarded by getVersion.
    const v2 = async (ctx: WorkflowContext) => {
      await ctx.activity("A");
      if (ctx.getVersion("add-B", 0, 1) === 1) {
        await ctx.activity("B");
        await ctx.activity("C");
        await ctx.waitForSignal("continue");
        return "v2-path";
      }
      await ctx.activity("C");
      await ctx.waitForSignal("continue");
      return "v1-path";
    };
    const noop: ActivityFn = async () => null;
    const completions = async (runId: string) =>
      (await eventTypes(te!.engine, runId)).filter((t) => t === "ActivityCompleted").length;
    te = await testEngine({ wf: v1 }, { A: noop, B: noop, C: noop });
    const oldRun = await te.start("wf");
    te.worker();
    for (let i = 0; i < 200 && (await completions(oldRun)) < 2; i++) await sleep(20); // old run is past A and C
    te.engine.registry.workflows.wf = v2; // "deploy" the new code while oldRun is mid-flight
    const newRun = await te.start("wf");
    for (let i = 0; i < 200 && (await completions(newRun)) < 3; i++) await sleep(20);
    await te.engine.signal(oldRun, "continue");
    await te.engine.signal(newRun, "continue");
    expect((await te.engine.waitForResult(newRun)).result).toBe("v2-path");
    const old = await te.engine.waitForResult(oldRun);
    expect(old.result).toBe("v1-path"); // replayed by v2 code, but kept the v1 path
    expect(await eventTypes(te.engine, oldRun)).not.toContain("VersionMarker");
    expect(await eventTypes(te.engine, newRun)).toContain("VersionMarker");
  });

  it("blocks (does not fail) a run whose code changed incompatibly, and reports why", async () => {
    const v1 = async (ctx: WorkflowContext) => {
      await ctx.activity("A");
      await ctx.waitForSignal("continue");
      await ctx.activity("C");
    };
    const broken = async (ctx: WorkflowContext) => {
      await ctx.activity("X"); // renamed the first step without getVersion
      await ctx.waitForSignal("continue");
    };
    te = await testEngine({ wf: v1 }, { A: async () => 1, C: async () => 1, X: async () => 1 });
    const runId = await te.start("wf");
    te.worker();
    await waitForEvent(te, runId, "ActivityCompleted");
    te.engine.registry.workflows.wf = broken;
    await te.engine.signal(runId, "continue");
    let run = await te.engine.getRun(runId);
    for (let i = 0; i < 100 && !run!.last_error; i++) {
      await sleep(20);
      run = await te.engine.getRun(runId);
    }
    expect(run!.status).toBe("running");
    expect(run!.last_error).toMatch(/Non-determinism.*ActivityScheduled #1 \(A\).*activity "X"/);
  });
});
