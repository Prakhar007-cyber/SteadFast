/**
 * tools/explain.ts
 * `steadfast explain <runId>`: renders the model from explainModel.ts as
 *   1. a terminal waterfall (work vs waiting per step, critical steps marked), and
 *   2. a plain-English story: what ran, what ran in parallel, retries and why, compensations,
 *      and each critical step's share of the total time.
 */
import { c, ms } from "../cli/format.ts";
import type { Queryable } from "../db/pool.ts";
import { getRun, loadHistory } from "../engine/eventStore.ts";
import { buildModel, workAndWait, type RunModel, type Step } from "./explainModel.ts";

const WIDTH = 48;
const times = (n: number) => (n === 1 ? "once" : n === 2 ? "twice" : `${n} times`);
const ordinal = (n: number) => (n === 1 ? "first" : n === 2 ? "second" : n === 3 ? "third" : `${n}th`);

export async function explainRun(db: Queryable, runId: string): Promise<string> {
  const run = await getRun(db, runId);
  if (!run) throw new Error(`run ${runId} not found`);
  return renderExplanation(buildModel(runId, await loadHistory(db, runId)));
}

export function renderExplanation(m: RunModel): string {
  const total = Math.max(1, m.totalMs);
  const critical = new Set(m.criticalPath);
  const statusText =
    m.status === "completed" ? c.green("completed") : m.status === "failed" ? c.red("failed") : c.yellow(m.status);
  const out = [c.bold(`Run ${m.runId} (${m.workflowType}) ${statusText} in ${ms(m.totalMs)}`), ""];

  // ---- waterfall
  out.push(
    c.dim(
      `Timeline (1 char = ${ms(total / WIDTH)})   █ working  ░ queued/backoff  · timer/signal  ▓ child   * critical path`,
    ),
  );
  const label = (s: Step) =>
    `${critical.has(s.cmdId) ? "*" : " "}#${s.cmdId} ${s.compensationFor !== undefined ? "undo:" : ""}${s.name}`;
  const labelWidth = Math.min(32, Math.max(...m.steps.map((s) => label(s).length), 10));
  for (const s of m.steps) {
    // Each character covers a time slice [t0, t1]; it is drawn if the step overlaps that slice,
    // so even a 5ms attempt shows up as one █ instead of disappearing between samples.
    const slice = total / WIDTH;
    const bar = Array.from({ length: WIDTH }, (_, i) => {
      const t0 = m.startAt + i * slice;
      const t1 = t0 + slice;
      const end = s.endAt ?? m.endAt;
      if (t1 < s.scheduledAt || t0 > end) return " ";
      if (s.kind === "child") return "▓";
      if (s.kind !== "activity") return "·";
      return s.attempts.some((a) => a.start <= t1 && a.end >= t0) ? "█" : "░";
    }).join("");
    const text = label(s).slice(0, labelWidth).padEnd(labelWidth);
    out.push(
      `${critical.has(s.cmdId) ? c.yellow(text) : text} |${bar}| ${s.durationMs === null ? "pending" : ms(s.durationMs)}`,
    );
  }

  // ---- story
  out.push("", c.bold("What happened"));
  let n = 1;
  const seenBatches = new Set<number>();
  for (const s of m.steps) {
    const sameBatch = m.steps.filter((x) => x.batch === s.batch && x.compensationFor === undefined);
    if (sameBatch.length > 1 && !seenBatches.has(s.batch) && s.compensationFor === undefined) {
      seenBatches.add(s.batch);
      out.push(`${n++}. ${sameBatch.map((x) => x.name).join(" and ")} ran in parallel.`);
    }
    out.push(`${n++}. ${describeStep(s, m, critical.has(s.cmdId), total)}`);
  }
  for (const sig of m.signals) out.push(c.dim(`   (signal "${sig.name}" arrived at +${ms(sig.at - m.startAt)})`));

  // ---- summary
  const pathSteps = m.criticalPath.map((id) => m.steps.find((s) => s.cmdId === id)!).filter(Boolean);
  const covered = pathSteps.reduce((sum, s) => sum + (s.durationMs ?? 0), 0);
  out.push("");
  if (pathSteps.length > 0) {
    out.push(
      `Critical path: ${pathSteps.map((s) => s.name).join(" -> ")} (${pct(covered, total)} of total time; the remaining ${pct(total - covered, total)} is engine overhead between steps: replay, queueing, commits).`,
    );
  }
  if (m.failure) out.push(c.red(`Failure: ${m.failure.name}: ${m.failure.message}`));
  const undo = m.steps.filter((s) => s.compensationFor !== undefined);
  if (undo.length > 0) out.push(`Compensation ran in reverse order: ${undo.map((s) => s.name).join(", ")}.`);
  return out.join("\n");
}

function pct(part: number, total: number): string {
  return `${Math.round((100 * part) / total)}%`;
}

function describeStep(s: Step, m: RunModel, isCritical: boolean, total: number): string {
  const { workMs, waitMs } = workAndWait(s, m.endAt);
  const tail =
    isCritical && s.durationMs !== null
      ? `; this step was on the critical path (${pct(s.durationMs, total)} of total time)`
      : "";
  if (s.kind === "timer")
    return `Durable ${s.name} ${s.status === "pending" ? "is still waiting" : `fired after ${ms(s.durationMs!)}`}${tail}.`;
  if (s.kind === "signal") {
    if (s.status === "pending") return `Waiting for signal "${s.name}" since +${ms(s.scheduledAt - m.startAt)}.`;
    return `Waited ${ms(s.durationMs!)} for signal "${s.name}": ${s.status === "received" ? "received" : "timed out, continued without it"}${tail}.`;
  }
  if (s.kind === "child") {
    return `Child workflow ${s.name} (${s.childRunId}) ${s.status === "pending" ? "is still running" : `${s.status} in ${ms(s.durationMs!)}`}${tail}. Run "steadfast explain ${s.childRunId}" for its steps.`;
  }
  const undo = s.compensationFor !== undefined ? `Compensation (undo for step #${s.compensationFor}): ` : "";
  const failures = s.attempts.filter((a) => a.error);
  const reasons = [...new Set(failures.map((a) => a.error!.name))].join(", ");
  const timing = `${ms(workMs)} working, ${ms(waitMs)} waiting`;
  if (s.status === "pending")
    return `${undo}${s.name} is still in progress (${failures.length} failed attempt(s) so far).`;
  if (s.status === "failed") {
    const last = failures[failures.length - 1]?.error;
    return `${undo}${s.name} failed permanently after ${s.attempts.length} attempt(s) (${last?.name}: ${last?.message})${tail}.`;
  }
  if (failures.length === 0) return `${undo}${s.name} succeeded on the first attempt (${timing})${tail}.`;
  return `${undo}${s.name} failed ${times(failures.length)} (${reasons}), succeeded on the ${ordinal(s.attempts.length)} attempt after ${ms(s.backoffMs)} of backoff (${timing})${tail}.`;
}
