/**
 * api/routes.ts
 * The REST API as an Express app built around an Engine. It contains no engine logic: every
 * handler validates input with Zod, calls one Engine method and shapes the JSON. Kept separate
 * from server.ts so tests (and embedded apps) can mount it without starting a process.
 * Also serves the read-only dashboard (public/dashboard) at "/" and the explain model it draws.
 */
import express, { type NextFunction, type Request, type Response } from "express";
import { fileURLToPath } from "node:url";
import type { Engine } from "../engine/engine.ts";
import { InvalidCronError } from "../core/cron.ts";
import { describeEvent } from "../core/events.ts";
import { renderExplanation } from "../tools/explain.ts";
import { buildModel } from "../tools/explainModel.ts";
import { ConflictError, NotFoundError } from "../engine/runs.ts";
import {
  ApiError,
  CancelBody,
  ListQuery,
  parse,
  ScheduleBody,
  SchedulePatch,
  SignalBody,
  StartBody,
  TenantHeader,
} from "./schemas.ts";

const DASHBOARD_DIR = fileURLToPath(new URL("../../public/dashboard", import.meta.url));
// eslint-disable-next-line no-control-regex -- strips the colour codes renderExplanation adds on a TTY
const ANSI = /\u001b\[[0-9;]*m/g;

export function createApp(engine: Engine): express.Express {
  const app = express();
  app.use(express.json({ limit: "1mb" }));
  app.use(express.static(DASHBOARD_DIR)); // GET / -> dashboard (read-only, uses the JSON routes below)

  const tenantOf = (req: Request) => parse(TenantHeader, req.header("x-tenant-id") ?? undefined);
  const runOr404 = async (id: string) => {
    const run = await engine.getRun(id);
    if (!run) throw new ApiError(404, "NOT_FOUND", `run ${id} not found`);
    return run;
  };

  app.get("/health", async (_req, res) => {
    await engine.pool.query("SELECT 1");
    res.json({ status: "ok" });
  });

  app.get("/metrics", async (_req, res) => {
    res.json(await engine.metricsSnapshot());
  });

  app.post("/workflows/:type/runs", async (req, res) => {
    const body = parse(StartBody, req.body ?? {});
    const type = String(req.params.type);
    if (!engine.registry.workflows[type]) throw new ApiError(404, "NOT_FOUND", `unknown workflow type "${type}"`);
    const key = req.header("idempotency-key") ?? undefined;
    const result = await engine.start(type, body.input, { tenantId: tenantOf(req), idempotencyKey: key });
    res.status(result.created ? 201 : 200).json(result);
  });

  app.get("/runs", async (req, res) => {
    const q = parse(ListQuery, req.query);
    const runs = await engine.list({ tenantId: tenantOf(req), status: q.status, workflowType: q.type, limit: q.limit });
    res.json({ runs });
  });

  app.get("/runs/:id", async (req, res) => {
    res.json(await runOr404(String(req.params.id)));
  });

  app.get("/runs/:id/history", async (req, res) => {
    const id = String(req.params.id);
    await runOr404(id);
    res.json({ runId: id, events: await engine.history(id) });
  });

  // Everything the dashboard needs for one run: the explain model (steps, attempts, critical path),
  // the plain-English story without terminal colours, and the history with readable descriptions.
  app.get("/runs/:id/explain", async (req, res) => {
    const id = String(req.params.id);
    await runOr404(id);
    const events = await engine.history(id);
    const model = buildModel(id, events);
    const text = renderExplanation(model).replace(ANSI, "");
    res.json({
      model,
      story: text.slice(text.indexOf("What happened") + "What happened".length).trim(),
      events: events.map((e) => ({ seq: e.seq, type: e.type, at: e.createdAt, description: describeEvent(e) })),
    });
  });

  app.post("/runs/:id/signals/:name", async (req, res) => {
    const body = parse(SignalBody, req.body ?? {});
    await engine.signal(String(req.params.id), String(req.params.name), body.payload);
    res.status(202).json({ accepted: true });
  });

  app.post("/runs/:id/cancel", async (req, res) => {
    const body = parse(CancelBody, req.body ?? {});
    res.json({ cancelled: await engine.cancel(String(req.params.id), body.reason) });
  });

  app.post("/runs/:id/retry", async (req, res) => {
    res.status(201).json(await engine.retryFailed(String(req.params.id)));
  });

  app.get("/schedules", async (req, res) => {
    res.json({ schedules: await engine.schedules.list(tenantOf(req)) });
  });

  app.post("/schedules", async (req, res) => {
    const body = parse(ScheduleBody, req.body ?? {});
    if (!engine.registry.workflows[body.workflowType])
      throw new ApiError(404, "NOT_FOUND", `unknown workflow type "${body.workflowType}"`);
    res.status(201).json(await engine.schedules.create({ ...body, tenantId: tenantOf(req) }));
  });

  app.patch("/schedules/:id", async (req, res) => {
    res.json(await engine.schedules.update(String(req.params.id), parse(SchedulePatch, req.body ?? {})));
  });

  app.delete("/schedules/:id", async (req, res) => {
    const deleted = await engine.schedules.remove(String(req.params.id));
    if (!deleted) throw new ApiError(404, "NOT_FOUND", `schedule ${req.params.id} not found`);
    res.status(204).end();
  });

  app.use((_req, _res, next) => next(new ApiError(404, "NOT_FOUND", "route not found")));

  // Express 5 forwards rejected promises from async handlers here.
  app.use((err: unknown, _req: Request, res: Response, _next: NextFunction) => {
    const e = toApiError(err);
    if (e.status >= 500) console.error("[api]", err);
    res
      .status(e.status)
      .json({ error: { code: e.code, message: e.message, ...(e.details ? { details: e.details } : {}) } });
  });
  return app;
}

function toApiError(err: unknown): ApiError {
  if (err instanceof ApiError) return err;
  if (err instanceof NotFoundError) return new ApiError(404, "NOT_FOUND", err.message);
  if (err instanceof ConflictError) return new ApiError(409, "CONFLICT", err.message);
  if (err instanceof SyntaxError) return new ApiError(400, "VALIDATION", "malformed JSON body");
  if (err instanceof InvalidCronError) return new ApiError(400, "VALIDATION", err.message);
  return new ApiError(500, "INTERNAL", "internal error");
}
