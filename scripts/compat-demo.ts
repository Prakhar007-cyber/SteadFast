/**
 * scripts/compat-demo.ts  (npm run compat-demo)
 * Shows `check-compat` acting as a deploy gate:
 *   1. "production" runs invoiceWorkflow v1: two runs finish, one stays in flight (waiting for approval);
 *   2. check-compat against v2 (new step inserted naively)  -> FAIL, with the diverging event;
 *   3. check-compat against v3 (same change behind getVersion) -> PASS;
 *   4. v3 is actually deployed, the in-flight run is approved and finishes.
 * The same checks via the CLI:
 *   npx steadfast check-compat --type invoiceWorkflow --workflows scripts/compat-demo/v2-unsafe.ts
 */
import { randomUUID } from "node:crypto";
import { createEngine } from "../src/index.ts";
import { checkCompat, formatCompat } from "../src/tools/checkCompat.ts";
import * as v1 from "./compat-demo/v1.ts";
import * as v2 from "./compat-demo/v2-unsafe.ts";
import * as v3 from "./compat-demo/v3-versioned.ts";

const tenant = `compat-demo-${randomUUID().slice(0, 6)}`;
const engine = await createEngine({ workflows: { ...v1.workflows }, activities: v1.activities, pollMs: 10 });
engine.startWorker({ tenantId: tenant, runScheduler: false });

console.log("1) Production runs v1 of invoiceWorkflow...");
const done = await Promise.all(
  ["acme", "globex"].map((customer) => engine.start("invoiceWorkflow", { customer }, { tenantId: tenant })),
);
const inFlight = await engine.start(
  "invoiceWorkflow",
  { customer: "initech", waitForApproval: true },
  { tenantId: tenant },
);
await Promise.all(done.map((r) => engine.waitForResult(r.runId)));
while (!(await engine.history(inFlight.runId)).some((e) => e.type === "ActivityCompleted"))
  await new Promise((r) => setTimeout(r, 20));
console.log(`   2 runs completed, 1 in flight (${inFlight.runId}) waiting for approval.\n`);

console.log("2) Deploy gate for v2 (chargeCard inserted without getVersion):");
const bad = await checkCompat({
  db: engine.pool,
  registry: { workflows: v2.workflows, activities: v2.activities },
  tenantId: tenant,
});
console.log(formatCompat(bad), "\n");

console.log("3) Deploy gate for v3 (same change wrapped in ctx.getVersion):");
const good = await checkCompat({
  db: engine.pool,
  registry: { workflows: v3.workflows, activities: v3.activities },
  tenantId: tenant,
});
console.log(formatCompat(good), "\n");

console.log("4) Deploying v3 and approving the in-flight run...");
engine.registry.workflows.invoiceWorkflow = v3.invoiceWorkflow;
await engine.signal(inFlight.runId, "approve");
const finished = await engine.waitForResult(inFlight.runId);
console.log(
  `   in-flight run finished: ${finished.status}, result ${JSON.stringify(finished.result)}, last_error ${finished.last_error ?? "none"}`,
);

await engine.close();
process.exit(bad.incompatible > 0 && good.incompatible === 0 && finished.status === "completed" ? 0 : 1);
