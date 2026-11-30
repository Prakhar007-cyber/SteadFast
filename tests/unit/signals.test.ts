// Phase 4 (unit): signal delivery, buffering, timeouts and child workflow commands in pure replay.
import { describe, expect, it } from "vitest";
import type { WorkflowContext } from "../../src/core/context.ts";
import type { NewEvent } from "../../src/core/events.ts";
import { run, started } from "../helpers/history.ts";

const signal = (name: string, payload: unknown): NewEvent => ({ type: "SignalReceived", payload: { name, payload } });
const timerFired = (cmdId: number): NewEvent => ({ type: "TimerFired", payload: { cmdId } });
const timeoutTimer = (cmdId: number, signalName: string, durationMs = 1000): NewEvent => ({
  type: "TimerStarted",
  payload: { cmdId, durationMs, purpose: "signalTimeout", signalName },
});

const approval = async (ctx: WorkflowContext) => {
  const v = await ctx.waitForSignal<{ ok: boolean }>("approve", { timeoutMs: 1000 });
  return v === null ? "timed out" : v.ok;
};

describe("signals", () => {
  it("records a timeout timer and suspends", async () => {
    const r = await run(approval, [started()]);
    expect(r.newEvents).toEqual([timeoutTimer(1, "approve")]);
  });

  it("resolves with the signal when it arrives before the timeout", async () => {
    const r = await run(approval, [
      started(),
      timeoutTimer(1, "approve"),
      signal("approve", { ok: true }),
      timerFired(1),
    ]);
    expect(r.outcome).toEqual({ status: "completed", result: true });
  });

  it("resolves null and records SignalWaitTimedOut when the timer wins", async () => {
    const r = await run(approval, [
      started(),
      timeoutTimer(1, "approve"),
      timerFired(1),
      signal("approve", { ok: true }),
    ]);
    expect(r.outcome).toEqual({ status: "completed", result: "timed out" });
    expect(r.newEvents.map((e) => e.type)).toEqual(["SignalWaitTimedOut", "WorkflowCompleted"]);
  });

  it("buffers a signal that arrives before the code waits for it", async () => {
    const wf = async (ctx: WorkflowContext) => {
      await ctx.sleep(10);
      return ctx.waitForSignal("go");
    };
    const r = await run(wf, [
      started(),
      { type: "TimerStarted", payload: { cmdId: 1, durationMs: 10, purpose: "sleep" } },
      signal("go", 42),
      timerFired(1),
    ]);
    expect(r.outcome).toEqual({ status: "completed", result: 42 });
  });

  it("delivers multiple signals of the same name in arrival order", async () => {
    const wf = async (ctx: WorkflowContext) => [await ctx.waitForSignal("n"), await ctx.waitForSignal("n")];
    const r = await run(wf, [started(), signal("n", 1), signal("n", 2)]);
    expect(r.outcome).toEqual({ status: "completed", result: [1, 2] });
  });

  it("emits a deterministic child run id", async () => {
    const parent = async (ctx: WorkflowContext) => ctx.childWorkflow("child", { x: 1 });
    const r = await run(parent, [started()]);
    expect(r.newEvents).toEqual([
      {
        type: "ChildWorkflowStarted",
        payload: { cmdId: 1, childRunId: "run-1:child-1", workflowType: "child", input: { x: 1 } },
      },
    ]);
  });
});
