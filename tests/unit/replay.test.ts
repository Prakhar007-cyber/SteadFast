// Phase 2: deterministic replay against in-memory histories.
import { describe, expect, it } from "vitest";
import type { WorkflowContext } from "../../src/core/context.ts";
import { NonDeterminismError, WorkflowError } from "../../src/core/errors.ts";
import { completeActivity, run, scheduledActivity as scheduled, simulate, started } from "../helpers/history.ts";

async function twoSteps(ctx: WorkflowContext) {
  const a = await ctx.activity<number>("A");
  const b = await ctx.activity<number>("B", { a });
  return a + b;
}

describe("replay", () => {
  it("emits the first command and suspends on a fresh run", async () => {
    const r = await run(twoSteps, [started()]);
    expect(r.outcome).toBeNull();
    expect(r.newEvents).toEqual([scheduled(1, "A")]);
  });

  it("returns recorded results and continues to the next command", async () => {
    const r = await run(twoSteps, [started(), scheduled(1, "A"), completeActivity(1, 10)]);
    expect(r.newEvents).toEqual([scheduled(2, "B", { a: 10 })]);
  });

  it("completes when every result is in history", async () => {
    const r = await run(twoSteps, [
      started(),
      scheduled(1, "A"),
      completeActivity(1, 10),
      scheduled(2, "B", { a: 10 }),
      completeActivity(2, 5),
    ]);
    expect(r.outcome).toEqual({ status: "completed", result: 15 });
    expect(r.newEvents).toEqual([{ type: "WorkflowCompleted", payload: { result: 15 } }]);
  });

  it("raises NonDeterminismError when the code schedules a different activity", async () => {
    const changed = async (ctx: WorkflowContext) => ctx.activity("Z");
    const r = await run(changed, [started(), scheduled(1, "A")]);
    expect(r.nonDeterminism).toBeInstanceOf(NonDeterminismError);
    expect(r.nonDeterminism!.message).toMatch(/command #1: history has ActivityScheduled #1 \(A\).*activity "Z"/);
    expect(r.newEvents).toEqual([]);
  });

  it("raises NonDeterminismError when a recorded command was removed from the code", async () => {
    const shorter = async (ctx: WorkflowContext) => ctx.activity("A");
    const r = await run(shorter, [started(), scheduled(1, "A"), completeActivity(1, 1), scheduled(2, "B")]);
    expect(r.nonDeterminism?.details).toMatchObject({ cmdId: 2, newCommand: null });
  });

  it("replays Promise.all deterministically regardless of completion order", async () => {
    const parallel = async (ctx: WorkflowContext) =>
      Promise.all([ctx.activity("A"), ctx.activity("B"), ctx.activity("C")]);
    const first = await run(parallel, [started()]);
    expect(first.newEvents.map((e) => (e.payload as { name: string }).name)).toEqual(["A", "B", "C"]);
    const r = await run(parallel, [
      started(),
      scheduled(1, "A"),
      scheduled(2, "B"),
      scheduled(3, "C"),
      completeActivity(3, "c"),
      completeActivity(1, "a"),
      completeActivity(2, "b"),
    ]);
    expect(r.outcome).toEqual({ status: "completed", result: ["a", "b", "c"] });
  });

  it("handles durable sleep", async () => {
    const sleepy = async (ctx: WorkflowContext) => {
      await ctx.sleep(5000);
      return "woke";
    };
    const a = await run(sleepy, [started()]);
    expect(a.newEvents).toEqual([{ type: "TimerStarted", payload: { cmdId: 1, durationMs: 5000, purpose: "sleep" } }]);
    const b = await run(sleepy, [started(), ...a.newEvents, { type: "TimerFired", payload: { cmdId: 1 } }]);
    expect(b.outcome).toEqual({ status: "completed", result: "woke" });
  });

  it("gives deterministic now() and random() across replays", async () => {
    const values: number[][] = [];
    const wf = async (ctx: WorkflowContext) => {
      const before = [ctx.now(), ctx.random()];
      await ctx.activity("A");
      values.push([...before, ctx.now(), ctx.random()]);
      return null;
    };
    const history = [started(null, 99), scheduled(1, "A"), completeActivity(1, 1)];
    await run(wf, history);
    await run(wf, history);
    expect(values[0]).toEqual(values[1]);
    expect(values[0]![2]! - values[0]![0]!).toBe(2000); // now() moved to the completion event's time
  });

  it("fails the workflow when an activity fails permanently", async () => {
    const wf = async (ctx: WorkflowContext) => {
      await ctx.activity("A");
    };
    const r = await run(wf, [
      started(),
      scheduled(1, "A"),
      {
        type: "ActivityFailed",
        payload: { cmdId: 1, error: { name: "Error", message: "down" }, attempt: 3, startedAt: "" },
      },
    ]);
    expect(r.outcome).toMatchObject({ status: "failed", error: { name: "ActivityFailure" } });
    expect(r.newEvents[0]!.type).toBe("WorkflowFailed");
  });

  it("runs a workflow to completion with the in-memory driver", async () => {
    const wf = async (ctx: WorkflowContext, n: number) => {
      let total = 0;
      for (let i = 0; i < n; i++) total += await ctx.activity<number>("inc", i);
      if (total < 0) throw new WorkflowError("negative");
      return total;
    };
    const { last } = await simulate(
      wf,
      (e) => (e.type === "ActivityScheduled" ? completeActivity(e.payload.cmdId, e.payload.input) : null),
      4,
    );
    expect(last.outcome).toEqual({ status: "completed", result: 0 + 1 + 2 + 3 });
  });
});
