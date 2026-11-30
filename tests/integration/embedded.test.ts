// Feature E: embedded mode. Two app instances booting at once on a FRESH database must migrate
// exactly once (advisory lock), then work as one cluster sharing the queue.
import { afterAll, beforeAll, describe, expect, it } from "vitest";
import { randomUUID } from "node:crypto";
import pg from "pg";
import { createEngine, type Engine } from "../../src/index.ts";
import { activities, signupWorkflow } from "../../examples/embedded-app/workflows.ts";
import { TEST_DATABASE_URL } from "../helpers/db.ts";

const dbName = `steadfast_embed_${randomUUID().slice(0, 8)}`;
const adminUrl = TEST_DATABASE_URL;
const freshUrl = TEST_DATABASE_URL.replace(/\/[^/]+$/, `/${dbName}`);
let engines: Engine[] = [];

beforeAll(async () => {
  const admin = new pg.Client({ connectionString: adminUrl });
  await admin.connect();
  await admin.query(`CREATE DATABASE ${dbName}`);
  await admin.end();
});

afterAll(async () => {
  await Promise.all(engines.map((e) => e.close()));
  const admin = new pg.Client({ connectionString: adminUrl });
  await admin.connect();
  await admin.query(`DROP DATABASE IF EXISTS ${dbName} WITH (FORCE)`);
  await admin.end();
});

describe("embedded mode", () => {
  it("boots several instances concurrently on an empty database and runs workflows", async () => {
    const boot = () =>
      createEngine({
        connectionString: freshUrl,
        workflows: { signupWorkflow },
        activities,
        timerScale: 0.01,
        pollMs: 10,
      });
    engines = await Promise.all([boot(), boot(), boot()]);
    const applied = await engines[0]!.pool.query("SELECT count(*)::int AS n FROM schema_migrations");
    expect(applied.rows[0].n).toBe(1);

    engines.forEach((e) => e.startWorker({ concurrency: 2 }));
    const { runId } = await engines[1]!.start(
      "signupWorkflow",
      { email: "ana@example.com" },
      { idempotencyKey: "signup-ana" },
    );
    const run = await engines[2]!.waitForResult(runId);
    expect(run.result).toEqual({ userId: "user-ana" });
  });
});
