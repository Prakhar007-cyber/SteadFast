#!/usr/bin/env node
/**
 * cli/index.ts
 * `steadfast <command>`: talks to Postgres directly through the library (no server needed).
 * Argument parsing uses node:util parseArgs; each command is a small function below.
 */
import { parseArgs } from "node:util";
import { loadConfig } from "../config.ts";
import { createEngine, type Engine } from "../engine/engine.ts";
import { c, table } from "./format.ts";
import { loadRegistry } from "./registry.ts";
import { runTool } from "./tools.ts";

const HELP = `steadfast - durable workflows on Postgres

Runs:       start <type> [--input JSON] [--tenant T] [--key K]
            status <runId> | history <runId> [--json] | list [--status S] [--type T] [--limit N]
            signal <runId> <name> [--payload JSON] | cancel <runId> [--reason R] | retry <runId>
Schedules:  schedules list | schedules add --cron "<expr>" --type <workflow> [--input JSON] [--id ID]
            schedules remove <id> | schedules enable <id> | schedules disable <id>
Worker:     worker [--concurrency N] [--tenant T] [--fake-log-db]
Tools:      verify <workflow> [--input JSON] [--signals JSON] [--parallel N] [--json]
            lint [paths...] [--json]
            check-compat [--type T] [--limit N] [--workflows module.ts]
            explain <runId>
Options:    --workflows <module.ts>  module exporting { workflows, activities } (default: built-in samples)`;

const { values: opts, positionals } = parseArgs({
  allowPositionals: true,
  options: {
    input: { type: "string" },
    payload: { type: "string" },
    tenant: { type: "string" },
    key: { type: "string" },
    reason: { type: "string" },
    status: { type: "string" },
    type: { type: "string" },
    limit: { type: "string" },
    cron: { type: "string" },
    id: { type: "string" },
    concurrency: { type: "string" },
    workflows: { type: "string" },
    json: { type: "boolean" },
    "fake-log-db": { type: "boolean" },
    signals: { type: "string" },
    parallel: { type: "string" },
    help: { type: "boolean", short: "h" },
  },
});

export type CliOptions = typeof opts;

const json = (s: string | undefined) => (s === undefined ? undefined : JSON.parse(s));
const print = (v: unknown) => console.log(typeof v === "string" ? v : JSON.stringify(v, null, 2));

async function withEngine<T>(fn: (e: Engine) => Promise<T>): Promise<T> {
  const config = loadConfig();
  const registry = await loadRegistry(opts.workflows);
  const engine = await createEngine({ connectionString: config.DATABASE_URL, poolSize: 4, ...registry });
  try {
    return await fn(engine);
  } finally {
    await engine.close();
  }
}

const need = (v: string | undefined, what: string): string => {
  if (!v) throw new Error(`missing ${what}. Run "steadfast --help".`);
  return v;
};

async function main(): Promise<number> {
  const [cmd, a1, a2] = positionals;
  if (!cmd || opts.help) return (print(HELP), 0);
  switch (cmd) {
    case "start":
      return withEngine(
        async (e) => (
          print(
            await e.start(need(a1, "<type>"), json(opts.input), { tenantId: opts.tenant, idempotencyKey: opts.key }),
          ),
          0
        ),
      );
    case "status":
      return withEngine(async (e) => {
        const run = await e.getRun(need(a1, "<runId>"));
        if (!run) throw new Error(`run ${a1} not found`);
        const { run_id, workflow_type, status, result, error, last_error, created_at, closed_at } = run;
        return (print({ run_id, workflow_type, status, result, error, last_error, created_at, closed_at }), 0);
      });
    case "history":
      return withEngine(async (e) => {
        const events = await e.history(need(a1, "<runId>"));
        if (opts.json) return (print(events), 0);
        const rows = events.map((ev) => ({
          seq: ev.seq,
          time: ev.createdAt.toISOString().slice(11, 23),
          type: ev.type,
          payload: JSON.stringify(ev.payload).slice(0, 90),
        }));
        return (print(table(rows)), 0);
      });
    case "list":
      return withEngine(async (e) => {
        const runs = await e.list({
          tenantId: opts.tenant,
          status: opts.status,
          workflowType: opts.type,
          limit: Number(opts.limit ?? 20),
        });
        const color = (s: string) =>
          s === "completed" ? c.green(s) : s === "failed" ? c.red(s) : s === "running" ? c.cyan(s) : c.yellow(s);
        return (
          print(
            table(
              runs.map((r) => ({
                run_id: r.run_id,
                type: r.workflow_type,
                status: color(r.status),
                tenant: r.tenant_id,
                created: r.created_at.toISOString(),
              })),
            ),
          ),
          0
        );
      });
    case "signal":
      return withEngine(
        async (e) => (
          await e.signal(need(a1, "<runId>"), need(a2, "<name>"), json(opts.payload)),
          print("signal delivered"),
          0
        ),
      );
    case "cancel":
      return withEngine(async (e) => (print({ cancelled: await e.cancel(need(a1, "<runId>"), opts.reason) }), 0));
    case "retry":
      return withEngine(async (e) => (print(await e.retryFailed(need(a1, "<runId>"))), 0));
    case "schedules":
      return withEngine((e) => schedules(e, a1 ?? "list", a2));
    case "worker":
      return (await import("./worker.ts")).runWorkerProcess(opts);
    case "verify":
    case "lint":
    case "check-compat":
    case "explain":
      return runTool(cmd, positionals.slice(1), opts);
    default:
      console.error(`unknown command "${cmd}"\n\n${HELP}`);
      return 2;
  }
}

async function schedules(e: Engine, sub: string, id?: string): Promise<number> {
  if (sub === "list") {
    const rows = await e.schedules.list(opts.tenant);
    print(
      table(
        rows.map((s) => ({
          id: s.schedule_id,
          cron: s.cron,
          type: s.workflow_type,
          enabled: s.enabled,
          next: s.next_run_at.toISOString(),
          last_run: s.last_run_id ?? "",
        })),
      ),
    );
  } else if (sub === "add") {
    print(
      await e.schedules.create({
        scheduleId: opts.id,
        cron: need(opts.cron, "--cron"),
        workflowType: need(opts.type, "--type"),
        input: json(opts.input),
        tenantId: opts.tenant,
      }),
    );
  } else if (sub === "remove") {
    print({ removed: await e.schedules.remove(need(id, "<id>")) });
  } else if (sub === "enable" || sub === "disable") {
    print(await e.schedules.update(need(id, "<id>"), { enabled: sub === "enable" }));
  } else {
    throw new Error(`unknown schedules subcommand "${sub}"`);
  }
  return 0;
}

main().then(
  (code) => {
    if (opts.help || positionals[0] !== "worker") process.exit(code);
  },
  (err) => {
    console.error(c.red(`error: ${(err as Error).message}`));
    process.exit(1);
  },
);
