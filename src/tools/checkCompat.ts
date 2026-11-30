/**
 * tools/checkCompat.ts
 * `steadfast check-compat`: a deploy gate that uses REAL production histories.
 *
 * Before deploying new workflow code, load the N most recent runs (in-flight and finished) from
 * Postgres and replay each one against the NEW code. Replay is a pure function (core/replayer.ts):
 * no activity runs, nothing is written, so this is a safe dry run against the live database.
 * Every run that would hit a NonDeterminismError after the deploy is reported with the first
 * event where history and code diverge, the command the new code issues instead, and a
 * getVersion() hint. Exit code 1 if any run would break, so it can block a CI/CD pipeline.
 *
 * Which runs matter: an in-flight run WILL be replayed by the new code, so a divergence there is
 * a real outage. A finished run is only replayed by tools (or a reset), so its divergence is
 * reported as a warning-level "finished" row, but still fails the gate by default, because the
 * same code path is likely to be hit by runs that are in flight right now.
 */
import { replay } from "../core/replayer.ts";
import type { DivergenceDetails } from "../core/errors.ts";
import type { HistoryEvent } from "../core/events.ts";
import type { Registry } from "../core/types.ts";
import type { Queryable } from "../db/pool.ts";
import { loadHistory } from "../engine/eventStore.ts";
import { c, table } from "../cli/format.ts";

export interface CompatOptions {
  db: Queryable;
  /** The NEW code to check. */
  registry: Registry;
  workflowType?: string;
  limit?: number;
  tenantId?: string;
}

export interface CompatRow {
  runId: string;
  workflowType: string;
  status: string;
  events: number;
  result: "compatible" | "incompatible" | "type-removed";
  divergence?: DivergenceDetails & { message: string; historyPayload: unknown };
}

export interface CompatReport {
  checked: number;
  incompatible: number;
  rows: CompatRow[];
}

export async function checkCompat(o: CompatOptions): Promise<CompatReport> {
  const runs = await o.db.query<{ run_id: string; workflow_type: string; status: string }>(
    `SELECT run_id, workflow_type, status FROM workflow_runs
     WHERE ($1::text IS NULL OR workflow_type = $1) AND ($2::text IS NULL OR tenant_id = $2) AND status <> 'cancelled'
     ORDER BY (status = 'running') DESC, created_at DESC LIMIT $3`,
    [o.workflowType ?? null, o.tenantId ?? null, o.limit ?? 100],
  );
  const rows: CompatRow[] = [];
  for (const run of runs.rows) {
    const history = await loadHistory(o.db, run.run_id);
    const base = { runId: run.run_id, workflowType: run.workflow_type, status: run.status, events: history.length };
    const fn = o.registry.workflows[run.workflow_type];
    if (!fn) {
      // Removing a type is only a problem for runs that still need to execute.
      rows.push({ ...base, result: run.status === "running" ? "type-removed" : "compatible" });
      continue;
    }
    const r = await replay(fn, history, { runId: run.run_id, workflowType: run.workflow_type });
    if (!r.nonDeterminism) {
      rows.push({ ...base, result: "compatible" });
      continue;
    }
    const d = r.nonDeterminism.details;
    rows.push({
      ...base,
      result: "incompatible",
      divergence: { ...d, message: r.nonDeterminism.message, historyPayload: payloadAt(history, d.historySeq) },
    });
  }
  return { checked: rows.length, incompatible: rows.filter((r) => r.result !== "compatible").length, rows };
}

function payloadAt(history: HistoryEvent[], seq: number | null): unknown {
  return seq === null ? null : (history.find((e) => e.seq === seq)?.payload ?? null);
}

/** A ready-to-paste suggestion for the most common fix. */
export function versionHint(d: DivergenceDetails): string {
  const changeId = (d.newCommand ?? d.historyEvent ?? "change")
    .replace(/[^A-Za-z0-9]+/g, "-")
    .replace(/^-|-$/g, "")
    .toLowerCase();
  return [
    `Guard the change so runs started before the deploy keep the old path:`,
    `  if (ctx.getVersion("${changeId}", 0, 1) === 1) {`,
    `    // new code: ${d.newCommand ?? "(removed step)"}`,
    `  } else {`,
    `    // old code: ${d.historyEvent ?? "(nothing was recorded here)"}`,
    `  }`,
  ].join("\n");
}

export function formatCompat(r: CompatReport): string {
  const lines = [
    table(
      r.rows.map((row) => ({
        run: row.runId.slice(0, 36),
        type: row.workflowType,
        status: row.status,
        events: row.events,
        "new code":
          row.result === "compatible"
            ? c.green("OK")
            : c.red(row.result === "type-removed" ? "TYPE REMOVED" : "WOULD BREAK"),
      })),
    ),
  ];
  for (const row of r.rows.filter((x) => x.divergence)) {
    const d = row.divergence!;
    lines.push(
      "",
      c.red(`x ${row.runId} (${row.status})`),
      `  first diverging point: command #${d.cmdId}`,
      `  history (event seq ${d.historySeq ?? "-"}): ${d.historyEvent ?? "nothing recorded"}${d.historyPayload ? ` ${JSON.stringify(d.historyPayload).slice(0, 100)}` : ""}`,
      `  new code issues:        ${d.newCommand ?? "nothing"}`,
      versionHint(d).replace(/^/gm, "  "),
    );
  }
  lines.push(
    "",
    r.incompatible === 0
      ? c.green(`PASS: all ${r.checked} recorded run(s) replay cleanly against the new code.`)
      : c.red(`FAIL: ${r.incompatible} of ${r.checked} run(s) would hit a NonDeterminismError after this deploy.`),
  );
  return lines.join("\n");
}
