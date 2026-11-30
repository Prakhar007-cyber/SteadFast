// Phase 4 (integration): parallel activities, signals with timeout, child workflows on real Postgres.
import { afterEach, describe, expect, it } from "vitest";
import type { WorkflowContext } from "../../src/core/context.ts";
import { WorkflowError } from "../../src/core/errors.ts";
import type { ActivityFn } from "../../src/core/types.ts";
import { eventTypes, sleep, testEngine, type TestEngine } from "../helpers/engine.ts";

let te: TestEngine | undefined;
afterEach(async () => {
  await te?.close();
  te = undefined;
});

describe("parallelism, signals and children", () => {
  it("runs Promise.all activities concurrently", async () => {
    let active = 0;
    let maxActive = 0;
    const work: ActivityFn<string, string> = async (s) => {
      maxActive = Math.max(maxActive, ++active);
      await sleep(150);
      active--;
      return s.toUpperCase();
    };
    const fanOut = async (ctx: WorkflowContext) =>
      Promise.all(["a", "b", "c"].map((s) => ctx.activity<string>("work", s)));
    te = await testEngine({ fanOut }, { work });
    const runId = await te.start("fanOut");
    te.worker({ concurrency: 4 });
    expect((await te.engine.waitForResult(runId)).result).toEqual(["A", "B", "C"]);
    expect(maxActive).toBe(3);
  });

  it("receives a signal sent while the workflow waits", async () => {
    const onboarding = async (ctx: WorkflowContext) => {
      const v = await ctx.waitForSignal<{ approved: boolean }>("review", { timeoutMs: 30_000 });
      if (!v?.approved) throw new WorkflowError("rejected");
      return "welcome";
    };
    te = await testEngine({ onboarding }, {});
    const runId = await te.start("onboarding");
    te.worker();
    for (let i = 0; i < 100 && !(await eventTypes(te.engine, runId)).includes("TimerStarted"); i++) await sleep(20);
    await te.engine.signal(runId, "review", { approved: true });
    expect((await te.engine.waitForResult(runId)).result).toBe("welcome");
  });

  it("times out a signal wait", async () => {
    const wf = async (ctx: WorkflowContext) =>
      (await ctx.waitForSignal("never", { timeoutMs: 200 })) === null ? "timeout" : "got it";
    te = await testEngine({ wf }, {});
    const runId = await te.start("wf");
    te.worker();
    expect((await te.engine.waitForResult(runId)).result).toBe("timeout");
    expect(await eventTypes(te.engine, runId)).toContain("SignalWaitTimedOut");
  });

  it("runs a child workflow and returns its result to the parent", async () => {
    const child = async (ctx: WorkflowContext, n: number) => ctx.activity<number>("square", n);
    const parent = async (ctx: WorkflowContext) => {
      const [a, b] = await Promise.all([ctx.childWorkflow<number>("child", 3), ctx.childWorkflow<number>("child", 4)]);
      return a + b;
    };
    te = await testEngine({ parent, child }, { square: async (n: number) => n * n });
    const runId = await te.start("parent");
    te.worker();
    const run = await te.engine.waitForResult(runId);
    expect(run.result).toBe(25);
    const childRun = await te.engine.getRun(`${runId}:child-1`);
    expect(childRun).toMatchObject({ status: "completed", parent_run_id: runId, parent_cmd_id: 1 });
  });

  it("propagates a child failure to the parent as ChildWorkflowFailure", async () => {
    const child = async () => {
      throw new WorkflowError("child broke");
    };
    const parent = async (ctx: WorkflowContext) => {
      try {
        await ctx.childWorkflow("child");
        return "unexpected";
      } catch (err) {
        return `caught: ${(err as Error).name}`;
      }
    };
    te = await testEngine({ parent, child }, {});
    const runId = await te.start("parent");
    te.worker();
    expect((await te.engine.waitForResult(runId)).result).toBe("caught: ChildWorkflowFailure");
  });
});
