// The sample workflows end to end on real Postgres (timers scaled down 1000x).
import { afterEach, describe, expect, it, vi } from "vitest";
import { activities, workflows } from "../../src/workflows/index.ts";
import { eventTypes, sleep, testEngine, type TestEngine } from "../helpers/engine.ts";

let te: TestEngine | undefined;
afterEach(async () => {
  vi.restoreAllMocks();
  await te?.close();
  te = undefined;
});

const order = (extra: Record<string, unknown> = {}) => ({
  id: "o-1",
  sku: "sku-9",
  amount: 42,
  userId: "alice",
  ...extra,
});

describe("sample workflows", () => {
  it("orderWorkflow completes: parallel steps, durable sleep, child shipment with a flaky courier", async () => {
    te = await testEngine(workflows, activities, { timerScale: 0.001 });
    const runId = await te.start("orderWorkflow", order());
    te.worker();
    const run = await te.engine.waitForResult(runId);
    expect(run.result).toEqual({
      stock: { reservationId: "res-sku-9", sku: "sku-9" },
      payment: { chargeId: "ch-42", amount: 42 },
      child: { label: "LBL-o-1", pickup: "PICKUP-o-1" },
    });
    expect(await eventTypes(te.engine, `${runId}:child-7`)).toContain("ActivityRetryScheduled"); // flaky courier
  });

  it("orderWorkflow waits for manual approval when risky, and compensates when rejected", async () => {
    te = await testEngine(workflows, activities, { timerScale: 0.001 });
    const runId = await te.start("orderWorkflow", order({ userId: "risky-bob" }));
    te.worker();
    for (let i = 0; i < 200 && !(await eventTypes(te.engine, runId)).includes("TimerStarted"); i++) await sleep(20);
    await te.engine.signal(runId, "manualApproval", { approved: false });
    const run = await te.engine.waitForResult(runId);
    expect(run.status).toBe("failed");
    expect(run.error).toMatchObject({ message: "Not approved" });
    const names = (await te.engine.history(runId)).flatMap((e) =>
      e.type === "ActivityScheduled" ? [e.payload.name] : [],
    );
    expect(names.slice(-2)).toEqual(["refundCard", "releaseStock"]);
  });

  it("orderWorkflow retries an injected flaky charge and still succeeds", async () => {
    te = await testEngine(workflows, activities, { timerScale: 0.001 });
    const runId = await te.start("orderWorkflow", order({ inject: { chargeCard: { failAttempts: 2 } } }));
    te.worker();
    expect((await te.engine.waitForResult(runId)).status).toBe("completed");
    const retries = (await te.engine.history(runId)).filter((e) => e.type === "ActivityRetryScheduled");
    expect(retries).toHaveLength(2);
  });

  it("nondeterministicWorkflow is caught by replay and blocked, not corrupted", async () => {
    const values = [0.1, 0.9, 0.9, 0.9, 0.9, 0.9];
    vi.spyOn(Math, "random").mockImplementation(() => values.shift() ?? 0.9);
    te = await testEngine(workflows, activities, { timerScale: 0.001 });
    const runId = await te.start("nondeterministicWorkflow");
    te.worker();
    let run = await te.engine.getRun(runId);
    for (let i = 0; i < 200 && !run!.last_error; i++) {
      await sleep(20);
      run = await te.engine.getRun(runId);
    }
    expect(run!.status).toBe("running");
    expect(run!.last_error).toMatch(/NonDeterminism|Non-determinism/);
  });
});
