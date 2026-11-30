// Phase 7: REST API (validation, error shape, idempotency header, signals, schedules, metrics).
import { afterAll, beforeAll, describe, expect, it } from "vitest";
import type { AddressInfo } from "node:net";
import type { Server } from "node:http";
import { createApp } from "../../src/api/routes.ts";
import { activities, workflows } from "../../src/workflows/index.ts";
import { testEngine, type TestEngine } from "../helpers/engine.ts";

let te: TestEngine;
let server: Server;
let base: string;

beforeAll(async () => {
  te = await testEngine(workflows, activities, { timerScale: 0.001 });
  te.worker();
  server = createApp(te.engine).listen(0);
  base = `http://127.0.0.1:${(server.address() as AddressInfo).port}`;
});
afterAll(async () => {
  server.close();
  await te.close();
});

async function api(method: string, path: string, body?: unknown, headers: Record<string, string> = {}) {
  const res = await fetch(base + path, {
    method,
    headers: { "content-type": "application/json", "x-tenant-id": te.tenant, ...headers },
    body: body === undefined ? undefined : JSON.stringify(body),
  });
  const text = await res.text();
  return { status: res.status, body: text ? JSON.parse(text) : null };
}

describe("REST API", () => {
  it("starts a run, honours Idempotency-Key, and serves status + history", async () => {
    const input = { email: "a@example.com", timeoutMs: 50 };
    const first = await api(
      "POST",
      "/workflows/onboardingWorkflow/runs",
      { input },
      { "idempotency-key": `k-${te.tenant}` },
    );
    expect(first.status).toBe(201);
    const again = await api(
      "POST",
      "/workflows/onboardingWorkflow/runs",
      { input },
      { "idempotency-key": `k-${te.tenant}` },
    );
    expect(again).toEqual({ status: 200, body: { runId: first.body.runId, created: false } });
    await te.engine.waitForResult(first.body.runId);
    const run = await api("GET", `/runs/${first.body.runId}`);
    expect(run.body).toMatchObject({ status: "completed", result: { verified: false } });
    const history = await api("GET", `/runs/${first.body.runId}/history`);
    expect(history.body.events.map((e: { type: string }) => e.type)).toContain("SignalWaitTimedOut");
    const list = await api("GET", "/runs?status=completed");
    expect(list.body.runs.some((r: { run_id: string }) => r.run_id === first.body.runId)).toBe(true);
  });

  it("serves the dashboard and the explain data it draws", async () => {
    const page = await fetch(base + "/");
    expect(page.status).toBe(200);
    expect(await page.text()).toContain("<title>Steadfast Dashboard</title>");
    for (const f of ["tokens.css", "style.css", "detail.css", "util.js", "detail.js", "app.js"])
      expect((await fetch(`${base}/${f}`)).status).toBe(200);

    const { body } = await api("POST", "/workflows/onboardingWorkflow/runs", {
      input: { email: "c@example.com", timeoutMs: 50 },
    });
    await te.engine.waitForResult(body.runId);
    const ex = await api("GET", `/runs/${body.runId}/explain`);
    expect(ex.status).toBe(200);
    expect(ex.body.model).toMatchObject({ runId: body.runId, status: "completed" });
    expect(ex.body.model.steps.length).toBeGreaterThan(0);
    expect(ex.body.story).toMatch(/^1\. /);
    expect(ex.body.story.includes("\u001b")).toBe(false); // no terminal colour codes
    expect(ex.body.events[0]).toMatchObject({ seq: 1, type: "WorkflowStarted" });
    expect((await api("GET", "/runs/nope/explain")).status).toBe(404);
  });

  it("delivers signals", async () => {
    const { body } = await api("POST", "/workflows/onboardingWorkflow/runs", {
      input: { email: "b@example.com", timeoutMs: 60_000_000 },
    });
    for (let i = 0; i < 100; i++) {
      const h = await api("GET", `/runs/${body.runId}/history`);
      if (h.body.events.some((e: { type: string }) => e.type === "TimerStarted")) break;
      await new Promise((r) => setTimeout(r, 20));
    }
    expect((await api("POST", `/runs/${body.runId}/signals/emailVerified`, { payload: { at: "now" } })).status).toBe(
      202,
    );
    expect((await te.engine.waitForResult(body.runId)).result).toMatchObject({ verified: true });
  });

  it("uses one consistent error shape", async () => {
    const unknown = await api("POST", "/workflows/nope/runs", {});
    expect(unknown).toEqual({
      status: 404,
      body: { error: { code: "NOT_FOUND", message: 'unknown workflow type "nope"' } },
    });
    const invalid = await api("POST", "/workflows/orderWorkflow/runs", { input: 1, extra: true });
    expect(invalid.status).toBe(400);
    expect(invalid.body.error.code).toBe("VALIDATION");
    expect((await api("GET", "/runs/does-not-exist")).body.error.code).toBe("NOT_FOUND");
    expect((await api("GET", "/runs", undefined, { "x-tenant-id": "bad tenant!" })).status).toBe(400);
    const badCron = await api("POST", "/schedules", { cron: "99 * * * *", workflowType: "orderWorkflow" });
    expect(badCron.body.error.code).toBe("VALIDATION");
  });

  it("supports cancel, retry-failed and conflicts", async () => {
    const order = { id: "o-fail", sku: "s", amount: 5, userId: "u", inject: { fraudCheck: { permanent: true } } };
    const failed = (await api("POST", "/workflows/orderWorkflow/runs", { input: order })).body.runId;
    expect((await te.engine.waitForResult(failed)).status).toBe("failed");
    expect((await api("POST", `/runs/${failed}/signals/x`, {})).status).toBe(409);
    const retry = await api("POST", `/runs/${failed}/retry`);
    expect(retry.status).toBe(201);
    expect((await te.engine.getRun(retry.body.runId))!.retry_of).toBe(failed);
    await te.engine.cancel(retry.body.runId);
    expect((await api("POST", `/runs/${retry.body.runId}/cancel`, {})).body).toEqual({ cancelled: false });
  });

  it("has schedule CRUD, health and metrics", async () => {
    const created = await api("POST", "/schedules", {
      cron: "0 3 * * *",
      workflowType: "onboardingWorkflow",
      input: { email: "x" },
    });
    expect(created.status).toBe(201);
    const id = created.body.schedule_id;
    expect((await api("PATCH", `/schedules/${id}`, { enabled: false })).body.enabled).toBe(false);
    expect(
      (await api("GET", "/schedules")).body.schedules.map((s: { schedule_id: string }) => s.schedule_id),
    ).toContain(id);
    expect((await api("DELETE", `/schedules/${id}`)).status).toBe(204);
    expect((await api("GET", "/health")).body).toEqual({ status: "ok" });
    const metrics = (await api("GET", "/metrics")).body;
    for (const k of ["queue_depth", "running", "failed", "retries", "replays", "scheduleToStartMs"])
      expect(metrics).toHaveProperty(k);
  });
});
