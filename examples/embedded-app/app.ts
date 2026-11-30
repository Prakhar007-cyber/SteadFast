/**
 * examples/embedded-app/app.ts
 * A normal Express app that embeds Steadfast. There is no workflow server: the engine is a
 * library, the worker runs inside this process, and the only dependency is the Postgres the app
 * already has. Run it with:  npx tsx examples/embedded-app/app.ts
 * Then:  curl -X POST localhost:4000/signup -H "content-type: application/json" -d '{"email":"ana@example.com"}'
 */
import express from "express";
import { createEngine } from "../../src/index.ts";
import { activities, signupWorkflow } from "./workflows.ts";

const engine = await createEngine({
  connectionString: process.env.DATABASE_URL ?? "postgres://steadfast:steadfast@localhost:5433/steadfast",
  workflows: { signupWorkflow },
  activities,
  // migrations run automatically (advisory-locked, safe with many app instances)
});
engine.startWorker({ concurrency: 2 });

const app = express();
app.use(express.json());

app.post("/signup", async (req, res) => {
  // Idempotency-Key makes double-clicks and client retries start only one workflow.
  const { runId, created } = await engine.start(
    "signupWorkflow",
    { email: req.body.email },
    { idempotencyKey: req.header("idempotency-key") },
  );
  res.status(created ? 202 : 200).json({ runId, statusUrl: `/signup/${runId}` });
});

app.get("/signup/:runId", async (req, res) => {
  const run = await engine.getRun(req.params.runId);
  if (!run) return void res.status(404).json({ error: "not found" });
  res.json({ status: run.status, result: run.result });
});

const port = Number(process.env.PORT ?? 4000);
const server = app.listen(port, () => console.log(`embedded-app listening on http://localhost:${port}`));

for (const signal of ["SIGINT", "SIGTERM"] as const) {
  process.on(signal, async () => {
    server.close();
    await engine.close(); // finishes in-flight tasks, then closes the pool
    process.exit(0);
  });
}
