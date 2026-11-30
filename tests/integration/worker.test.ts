// Phase 3: workers, queue, leases, reaper, retries, timeouts, heartbeats, crash hook, shutdown.
import { afterEach, describe, expect, it } from "vitest";
import type { WorkflowContext } from "../../src/core/context.ts";
import { NonRetryableError, SimulatedCrash } from "../../src/core/errors.ts";
import type { ActivityFn } from "../../src/core/types.ts";
import { eventTypes, sleep, testEngine, type TestEngine } from "../helpers/engine.ts";

let te: TestEngine | undefined;
afterEach(async () => {
  await te?.close();
  te = undefined;
});

const twoSteps = async (ctx: WorkflowContext, n: number) => {
  const a = await ctx.activity<number>("double", n);
  const b = await ctx.activity<number>("double", a);
  return { a, b };
};
const double: ActivityFn<number, number> = async (n) => n * 2;
const fastRetry = { retry: { initialIntervalMs: 20, maxAttempts: 3 } };

describe("workers and queue", () => {
  it("runs a workflow to completion", async () => {
    te = await testEngine({ twoSteps }, { double });
    const runId = await te.start("twoSteps", 3);
    te.worker();
    const run = await te.engine.waitForResult(runId);
    expect(run.status).toBe("completed");
    expect(run.result).toEqual({ a: 6, b: 12 });
    expect(await eventTypes(te.engine, runId)).toEqual([
      "WorkflowStarted",
      "ActivityScheduled",
      "ActivityCompleted",
      "ActivityScheduled",
      "ActivityCompleted",
      "WorkflowCompleted",
    ]);
  });

  it("retries a flaky activity with backoff and a fresh idempotency key per attempt", async () => {
    const keys: string[] = [];
    const flaky: ActivityFn = async (_i, ctx) => {
      keys.push(ctx.idempotencyKey);
      if (ctx.attempt < 3) throw new Error(`flake ${ctx.attempt}`);
      return "ok";
    };
    const wf = async (ctx: WorkflowContext) => ctx.activity("flaky", null, fastRetry);
    te = await testEngine({ wf }, { flaky });
    const runId = await te.start("wf");
    te.worker();
    expect((await te.engine.waitForResult(runId)).result).toBe("ok");
    expect(keys).toEqual([`${runId}:1:1`, `${runId}:1:2`, `${runId}:1:3`]);
    const types = await eventTypes(te.engine, runId);
    expect(types.filter((t) => t === "ActivityRetryScheduled")).toHaveLength(2);
  });

  it("does not retry a NonRetryableError and fails the workflow", async () => {
    let calls = 0;
    const declined: ActivityFn = async () => {
      calls++;
      throw new NonRetryableError("card declined");
    };
    const wf = async (ctx: WorkflowContext) => ctx.activity("declined", null, fastRetry);
    te = await testEngine({ wf }, { declined });
    const runId = await te.start("wf");
    te.worker();
    const run = await te.engine.waitForResult(runId);
    expect(run.status).toBe("failed");
    expect(run.error).toMatchObject({ name: "ActivityFailure" });
    expect(calls).toBe(1);
  });

  it("enforces start-to-close timeout and retries", async () => {
    const slowOnce: ActivityFn = async (_i, ctx) => {
      if (ctx.attempt === 1) await sleep(400);
      return ctx.attempt;
    };
    const wf = async (ctx: WorkflowContext) =>
      ctx.activity("slowOnce", null, { startToCloseTimeoutMs: 100, retry: { initialIntervalMs: 10 } });
    te = await testEngine({ wf }, { slowOnce });
    const runId = await te.start("wf");
    te.worker();
    expect((await te.engine.waitForResult(runId)).result).toBe(2);
    const retry = (await te.engine.history(runId)).find((e) => e.type === "ActivityRetryScheduled");
    expect(retry?.payload).toMatchObject({ error: { name: "TimeoutError" } });
  });

  it("keeps a durable timer across a worker restart", async () => {
    const sleeper = async (ctx: WorkflowContext) => {
      await ctx.sleep(600);
      return "woke";
    };
    te = await testEngine({ sleeper }, {});
    const runId = await te.start("sleeper");
    const w1 = te.worker();
    for (let i = 0; i < 100 && !(await eventTypes(te.engine, runId)).includes("TimerStarted"); i++) await sleep(20);
    await w1.stop(); // no worker alive while the timer is pending
    await sleep(700);
    te.worker();
    const run = await te.engine.waitForResult(runId);
    expect(run.result).toBe("woke");
  });

  it("recovers from a crash after the side effect but before recording (at-least-once, recorded once)", async () => {
    let executions = 0;
    let crashed = false;
    const effect: ActivityFn = async () => ++executions;
    const wf = async (ctx: WorkflowContext) => ctx.activity("effect");
    te = await testEngine(
      { wf },
      { effect },
      {
        leaseMs: 300,
        crashHook: (info) => {
          if (info.point === "activity.afterExecute" && !crashed) {
            crashed = true;
            throw new SimulatedCrash(info.point);
          }
        },
      },
    );
    const runId = await te.start("wf");
    const w1 = te.worker();
    for (let i = 0; i < 200 && !w1.dead; i++) await sleep(10);
    expect(w1.dead).toBe(true);
    te.worker(); // a "restarted" worker; it can claim the task only after the dead worker's lease expires
    const run = await te.engine.waitForResult(runId);
    expect(run.status).toBe("completed");
    expect(executions).toBe(2); // the side effect really ran twice
    const types = await eventTypes(te.engine, runId);
    expect(types.filter((t) => t === "ActivityCompleted")).toHaveLength(1); // but was recorded once
    expect(run.result).toBe(2);
  });

  it("passes heartbeat details to the next attempt", async () => {
    const seen: unknown[] = [];
    const resumable: ActivityFn = async (_i, ctx) => {
      seen.push(ctx.lastHeartbeat);
      if (ctx.attempt === 1) {
        await ctx.heartbeat({ processed: 5 });
        throw new Error("interrupted");
      }
      return "done";
    };
    const wf = async (ctx: WorkflowContext) => ctx.activity("resumable", null, fastRetry);
    te = await testEngine({ wf }, { resumable });
    const runId = await te.start("wf");
    te.worker();
    await te.engine.waitForResult(runId);
    expect(seen).toEqual([null, { processed: 5 }]);
  });

  it("graceful shutdown lets the in-flight activity finish and record", async () => {
    let started = false;
    const slow: ActivityFn = async () => {
      started = true;
      await sleep(300);
      return "finished";
    };
    const wf = async (ctx: WorkflowContext) => ctx.activity("slow");
    te = await testEngine({ wf }, { slow });
    const runId = await te.start("wf");
    const w = te.worker();
    for (let i = 0; i < 200 && !started; i++) await sleep(10);
    await w.stop();
    expect(await eventTypes(te.engine, runId)).toContain("ActivityCompleted");
  });
});
