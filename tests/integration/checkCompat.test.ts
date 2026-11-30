// Feature C: `steadfast check-compat` replays real recorded histories against new code (dry run).
import { afterAll, beforeAll, describe, expect, it } from "vitest";
import * as v1 from "../../scripts/compat-demo/v1.ts";
import * as v2 from "../../scripts/compat-demo/v2-unsafe.ts";
import * as v3 from "../../scripts/compat-demo/v3-versioned.ts";
import { checkCompat, versionHint } from "../../src/tools/checkCompat.ts";
import { sleep, testEngine, type TestEngine } from "../helpers/engine.ts";

let te: TestEngine;
let inFlight: string;

beforeAll(async () => {
  te = await testEngine({ ...v1.workflows }, v1.activities);
  te.worker();
  const done = await Promise.all(["a", "b"].map((customer) => te.start("invoiceWorkflow", { customer })));
  inFlight = await te.start("invoiceWorkflow", { customer: "c", waitForApproval: true });
  await Promise.all(done.map((id) => te.engine.waitForResult(id)));
  while (!(await te.engine.history(inFlight)).some((e) => e.type === "ActivityCompleted")) await sleep(20);
});
afterAll(async () => {
  await te.close();
});

describe("check-compat", () => {
  it("flags runs whose history diverges from the new code, with the first diverging event", async () => {
    const before = await te.engine.pool.query("SELECT count(*)::int AS n FROM workflow_events");
    const report = await checkCompat({
      db: te.engine.pool,
      registry: { workflows: v2.workflows, activities: v2.activities },
      tenantId: te.tenant,
    });
    expect(report.checked).toBe(3);
    expect(report.incompatible).toBe(2);
    const broken = report.rows.find((r) => r.result === "incompatible")!;
    expect(broken.status).toBe("completed");
    expect(broken.divergence).toMatchObject({
      cmdId: 2,
      historyEvent: "ActivityScheduled #2 (emailInvoice)",
      newCommand: 'activity "chargeCard"',
    });
    expect(versionHint(broken.divergence!)).toContain('ctx.getVersion("activity-chargecard", 0, 1)');
    expect(report.rows.find((r) => r.runId === inFlight)!.result).toBe("compatible"); // has not reached the change yet
    const after = await te.engine.pool.query("SELECT count(*)::int AS n FROM workflow_events");
    expect(after.rows[0].n).toBe(before.rows[0].n); // dry run: nothing written
  });

  it("passes once the change is wrapped in getVersion", async () => {
    const report = await checkCompat({
      db: te.engine.pool,
      registry: { workflows: v3.workflows, activities: v3.activities },
      tenantId: te.tenant,
    });
    expect(report.incompatible).toBe(0);
  });

  it("reports in-flight runs whose workflow type was removed", async () => {
    const report = await checkCompat({
      db: te.engine.pool,
      registry: { workflows: {}, activities: {} },
      tenantId: te.tenant,
    });
    expect(report.rows.filter((r) => r.result === "type-removed").map((r) => r.runId)).toEqual([inFlight]);
  });
});
