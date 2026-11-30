/**
 * tests/helpers/engine.ts
 * Creates an Engine on the test database whose workers only touch one fresh tenant, so each
 * test is isolated from every other test without truncating tables.
 */
import type { CrashHook } from "../../src/core/crashPoints.ts";
import type { ActivityFn, WorkflowFn } from "../../src/core/types.ts";
import { createEngine, type Engine } from "../../src/engine/engine.ts";
import type { Worker, WorkerOptions } from "../../src/engine/worker.ts";
import { TEST_DATABASE_URL, uniqueTenant } from "./db.ts";

export interface TestEngine {
  engine: Engine;
  tenant: string;
  start(type: string, input?: unknown, idempotencyKey?: string): Promise<string>;
  worker(o?: Partial<WorkerOptions>): Worker;
  close(): Promise<void>;
}

export async function testEngine(
  workflows: Record<string, WorkflowFn>,
  activities: Record<string, ActivityFn>,
  o: { crashHook?: CrashHook; leaseMs?: number; timerScale?: number } = {},
): Promise<TestEngine> {
  const engine = await createEngine({
    connectionString: TEST_DATABASE_URL,
    poolSize: 10,
    workflows,
    activities,
    leaseMs: o.leaseMs ?? 2_000,
    pollMs: 10,
    timerScale: o.timerScale ?? 1,
    crashHook: o.crashHook,
  });
  const tenant = uniqueTenant();
  return {
    engine,
    tenant,
    async start(type, input, idempotencyKey) {
      return (await engine.start(type, input, { tenantId: tenant, idempotencyKey })).runId;
    },
    worker: (wo = {}) => engine.startWorker({ tenantId: tenant, runScheduler: false, reaperIntervalMs: 100, ...wo }),
    close: () => engine.close(),
  };
}

export const sleep = (ms: number) => new Promise((r) => setTimeout(r, ms));

/** Event types of a run's history, in order. */
export async function eventTypes(engine: Engine, runId: string): Promise<string[]> {
  return (await engine.history(runId)).map((e) => e.type);
}
