// Phase 5 (unit): saga compensations and ctx.getVersion in pure replay.
import { describe, expect, it } from "vitest";
import type { WorkflowContext } from "../../src/core/context.ts";
import { WorkflowError } from "../../src/core/errors.ts";
import type { NewEvent } from "../../src/core/events.ts";
import { completeActivity, run, scheduledActivity, simulate, started } from "../helpers/history.ts";

const okAll = (e: NewEvent): NewEvent | null =>
  e.type === "ActivityScheduled" ? completeActivity(e.payload.cmdId, `${e.payload.name}-done`) : null;

describe("sagas", () => {
  it("runs compensations in reverse order when the workflow fails", async () => {
    const trip = async (ctx: WorkflowContext) => {
      await ctx.activity("bookFlight");
      ctx.onFailure(() => ctx.activity("cancelFlight"));
      await ctx.activity("bookHotel");
      ctx.onFailure(() => ctx.activity("cancelHotel"));
      throw new WorkflowError("payment failed");
    };
    const { history, last } = await simulate(trip, okAll);
    const activities = history
      .filter((e) => e.type === "ActivityScheduled")
      .map((e) => (e.payload as { name: string }).name);
    expect(activities).toEqual(["bookFlight", "bookHotel", "cancelHotel", "cancelFlight"]);
    expect(history.filter((e) => e.type === "CompensationCompleted")).toHaveLength(2);
    expect(last.outcome).toMatchObject({ status: "failed", compensated: true, error: { message: "payment failed" } });
  });

  it("does not run compensations when the workflow succeeds", async () => {
    const wf = async (ctx: WorkflowContext) => {
      await ctx.activity("reserve");
      ctx.onFailure(() => ctx.activity("release"));
      return "ok";
    };
    const { history, last } = await simulate(wf, okAll);
    expect(history.some((e) => e.type === "ActivityScheduled" && e.payload.name === "release")).toBe(false);
    expect(last.outcome).toEqual({ status: "completed", result: "ok" });
  });
});

describe("getVersion", () => {
  const v2 = async (ctx: WorkflowContext) => {
    await ctx.activity("A");
    if (ctx.getVersion("add-B", 0, 1) === 1) await ctx.activity("B");
    await ctx.activity("C");
    return "done";
  };

  it("records a VersionMarker and takes the new path for new runs", async () => {
    const { history } = await simulate(v2, okAll);
    expect(history.some((e) => e.type === "VersionMarker")).toBe(true);
    const names = history
      .filter((e) => e.type === "ActivityScheduled")
      .map((e) => (e.payload as { name: string }).name);
    expect(names).toEqual(["A", "B", "C"]);
  });

  it("keeps old runs (history written by v1) on the old path", async () => {
    // History written by v1 = A then C. v2 must replay it without divergence.
    const old: NewEvent[] = [started(), scheduledActivity(1, "A"), completeActivity(1, 1), scheduledActivity(2, "C")];
    const r = await run(v2, old);
    expect(r.nonDeterminism).toBeNull();
    expect(r.newEvents).toEqual([]);
  });

  it("without getVersion the same change is non-deterministic", async () => {
    const unsafe = async (ctx: WorkflowContext) => {
      await ctx.activity("A");
      await ctx.activity("B");
      await ctx.activity("C");
    };
    const old: NewEvent[] = [started(), scheduledActivity(1, "A"), completeActivity(1, 1), scheduledActivity(2, "C")];
    const r = await run(unsafe, old);
    expect(r.nonDeterminism?.details).toMatchObject({
      cmdId: 2,
      historyEvent: "ActivityScheduled #2 (C)",
      newCommand: 'activity "B"',
    });
  });
});
