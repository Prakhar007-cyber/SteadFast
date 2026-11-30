// Phase 1: migrations, transactions and the append-only event store on real Postgres.
import { afterAll, beforeAll, describe, expect, it } from "vitest";
import { randomUUID } from "node:crypto";
import { createPool, withTx, type Pool } from "../../src/db/pool.ts";
import { migrate } from "../../src/db/migrate.ts";
import { appendEvents, loadHistory, lockRun } from "../../src/engine/eventStore.ts";
import { TEST_DATABASE_URL, testPool, uniqueTenant } from "../helpers/db.ts";

let pool: Pool;
beforeAll(async () => {
  pool = await testPool();
});
afterAll(async () => {
  await pool.end();
});

async function insertRun(runId: string) {
  await pool.query(
    "INSERT INTO workflow_runs (run_id, tenant_id, workflow_type, status) VALUES ($1, $2, 'x', 'running')",
    [runId, uniqueTenant()],
  );
}

describe("foundation", () => {
  it("runs migrations concurrently without conflict (advisory lock)", async () => {
    const pools = [createPool(TEST_DATABASE_URL, 2), createPool(TEST_DATABASE_URL, 2)];
    const results = await Promise.all(pools.map((p) => migrate(p)));
    expect(results.flat()).toEqual([]); // already applied by testPool()
    await Promise.all(pools.map((p) => p.end()));
  });

  it("appends events with contiguous seq and loads them in order", async () => {
    const runId = randomUUID();
    await insertRun(runId);
    await withTx(pool, async (tx) => {
      const run = (await lockRun(tx, runId))!;
      await appendEvents(tx, run, [
        { type: "WorkflowStarted", payload: { workflowType: "x", input: 1, randomSeed: 7, parentRunId: null } },
        { type: "TimerStarted", payload: { cmdId: 1, durationMs: 10, purpose: "sleep" } },
      ]);
      await appendEvents(tx, run, [{ type: "TimerFired", payload: { cmdId: 1 } }]);
    });
    const history = await loadHistory(pool, runId);
    expect(history.map((e) => [e.seq, e.type])).toEqual([
      [1, "WorkflowStarted"],
      [2, "TimerStarted"],
      [3, "TimerFired"],
    ]);
  });

  it("rolls back everything when the transaction throws", async () => {
    const runId = randomUUID();
    await insertRun(runId);
    await expect(
      withTx(pool, async (tx) => {
        const run = (await lockRun(tx, runId))!;
        await appendEvents(tx, run, [{ type: "TimerFired", payload: { cmdId: 1 } }]);
        throw new Error("boom");
      }),
    ).rejects.toThrow("boom");
    expect(await loadHistory(pool, runId)).toEqual([]);
  });

  it("refuses UPDATE and DELETE on workflow_events", async () => {
    const runId = randomUUID();
    await insertRun(runId);
    await withTx(pool, async (tx) => {
      const run = (await lockRun(tx, runId))!;
      await appendEvents(tx, run, [{ type: "TimerFired", payload: { cmdId: 1 } }]);
    });
    await expect(pool.query("DELETE FROM workflow_events WHERE run_id = $1", [runId])).rejects.toThrow(/append-only/);
    await expect(pool.query("UPDATE workflow_events SET type = 'x' WHERE run_id = $1", [runId])).rejects.toThrow(
      /append-only/,
    );
  });

  it("rejects a duplicate seq via the primary key", async () => {
    const runId = randomUUID();
    await insertRun(runId);
    await pool.query("INSERT INTO workflow_events (run_id, seq, type) VALUES ($1, 1, 'A')", [runId]);
    await expect(
      pool.query("INSERT INTO workflow_events (run_id, seq, type) VALUES ($1, 1, 'B')", [runId]),
    ).rejects.toThrow(/duplicate key/);
  });
});
