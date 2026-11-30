// Feature D: `steadfast explain` model and rendering, on a hand-built history with known timings.
import { describe, expect, it } from "vitest";
import type { HistoryEvent } from "../../src/core/events.ts";
import { renderExplanation } from "../../src/tools/explain.ts";
import { buildModel } from "../../src/tools/explainModel.ts";

const T0 = Date.UTC(2026, 0, 1);
let seq = 0;
const at = (ms: number) => new Date(T0 + ms);
const iso = (ms: number) => at(ms).toISOString();
const ev = (ms: number, type: string, payload: object) =>
  ({ seq: ++seq, type, payload, createdAt: at(ms) }) as HistoryEvent;
const opts = {
  startToCloseTimeoutMs: 1000,
  retry: { maxAttempts: 3, initialIntervalMs: 100, backoffCoefficient: 2, maxIntervalMs: 1000, nonRetryableErrors: [] },
};
const timeout = { name: "UpstreamTimeout", message: "slow" };

function orderHistory(): HistoryEvent[] {
  seq = 0;
  return [
    ev(0, "WorkflowStarted", { workflowType: "orderWorkflow", input: {}, randomSeed: 1, parentRunId: null }),
    ev(10, "ActivityScheduled", { cmdId: 1, name: "reserveStock", input: {}, options: opts }),
    ev(100, "ActivityCompleted", { cmdId: 1, result: 1, attempt: 1, startedAt: iso(20) }),
    ev(110, "ActivityScheduled", { cmdId: 2, name: "chargeCard", input: {}, options: opts }),
    ev(110, "ActivityScheduled", { cmdId: 3, name: "fraudCheck", input: {}, options: opts }),
    ev(200, "ActivityCompleted", { cmdId: 3, result: { risky: false }, attempt: 1, startedAt: iso(120) }),
    ev(300, "ActivityRetryScheduled", { cmdId: 2, error: timeout, attempt: 1, delayMs: 2000, startedAt: iso(120) }),
    ev(2400, "ActivityRetryScheduled", { cmdId: 2, error: timeout, attempt: 2, delayMs: 2200, startedAt: iso(2300) }),
    ev(4800, "ActivityCompleted", { cmdId: 2, result: "ch", attempt: 3, startedAt: iso(4700) }),
    ev(4810, "TimerStarted", { cmdId: 4, durationMs: 5000, purpose: "sleep" }),
    ev(9810, "TimerFired", { cmdId: 4 }),
    ev(10000, "WorkflowCompleted", { result: "ok" }),
  ];
}

describe("explain", () => {
  it("builds steps with retries, backoff, parallel batches and the critical path", () => {
    const m = buildModel("run-1", orderHistory());
    expect(m.totalMs).toBe(10_000);
    expect(m.steps.map((s) => s.name)).toEqual(["reserveStock", "chargeCard", "fraudCheck", "sleep(5000ms)"]);
    const charge = m.steps.find((s) => s.name === "chargeCard")!;
    expect(charge.attempts).toHaveLength(3);
    expect(charge.backoffMs).toBe(4200);
    expect(charge.batch).toBe(m.steps.find((s) => s.name === "fraudCheck")!.batch); // scheduled together
    // fraudCheck finished first, so chargeCard (the slower parallel branch) is on the critical path.
    expect(m.criticalPath).toEqual([1, 2, 4]);
  });

  it("tells the story in plain English", () => {
    const text = renderExplanation(buildModel("run-1", orderHistory()));
    expect(text).toContain("chargeCard and fraudCheck ran in parallel.");
    expect(text).toContain(
      "chargeCard failed twice (UpstreamTimeout), succeeded on the third attempt after 4.2s of backoff (380ms working, 4.3s waiting); this step was on the critical path (47% of total time).",
    );
    expect(text).toMatch(/Critical path: reserveStock -> chargeCard -> sleep\(5000ms\) \(\d+% of total time/);
    expect(text).not.toMatch(/fraudCheck succeeded.*critical path/);
  });

  it("marks compensations and the failure", () => {
    seq = 0;
    const h = [
      ev(0, "WorkflowStarted", { workflowType: "trip", input: {}, randomSeed: 1, parentRunId: null }),
      ev(10, "ActivityScheduled", { cmdId: 1, name: "bookFlight", input: {}, options: opts }),
      ev(50, "ActivityCompleted", { cmdId: 1, result: 1, attempt: 1, startedAt: iso(20) }),
      ev(60, "CompensationRegistered", { cmdId: 2 }),
      ev(60, "ActivityScheduled", { cmdId: 3, name: "bookHotel", input: {}, options: opts }),
      ev(90, "ActivityFailed", {
        cmdId: 3,
        error: { name: "NonRetryableError", message: "sold out" },
        attempt: 1,
        startedAt: iso(70),
      }),
      ev(100, "ActivityScheduled", { cmdId: 4, name: "cancelFlight", input: {}, options: opts, compensationFor: 2 }),
      ev(150, "ActivityCompleted", { cmdId: 4, result: 1, attempt: 1, startedAt: iso(110) }),
      ev(160, "CompensationCompleted", { cmdId: 5, compensationOf: 2, ok: true }),
      ev(160, "WorkflowFailed", { error: { name: "ActivityFailure", message: "bookHotel failed" }, compensated: true }),
    ];
    const text = renderExplanation(buildModel("run-2", h));
    expect(text).toContain("bookHotel failed permanently after 1 attempt(s) (NonRetryableError: sold out)");
    expect(text).toContain("Compensation (undo for step #2): cancelFlight succeeded");
    expect(text).toContain("Compensation ran in reverse order: cancelFlight.");
    expect(text).toContain("Failure: ActivityFailure: bookHotel failed");
  });
});
