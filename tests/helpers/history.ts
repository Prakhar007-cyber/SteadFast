/**
 * tests/helpers/history.ts
 * Builds fake histories in memory for replay unit tests (no database needed), plus a tiny
 * in-memory "engine" loop that keeps replaying and answering commands until the workflow ends.
 */
import type { HistoryEvent, NewEvent } from "../../src/core/events.ts";
import { replay, type ReplayResult } from "../../src/core/replayer.ts";
import type { WorkflowFn } from "../../src/core/types.ts";

const T0 = Date.UTC(2026, 0, 1);

export function started(input: unknown = null, randomSeed = 42): NewEvent {
  return { type: "WorkflowStarted", payload: { workflowType: "wf", input, randomSeed, parentRunId: null } };
}

export function toHistory(events: NewEvent[]): HistoryEvent[] {
  return events.map((e, i) => ({ ...e, seq: i + 1, createdAt: new Date(T0 + i * 1000) }) as HistoryEvent);
}

export function run(fn: WorkflowFn, events: NewEvent[]): Promise<ReplayResult> {
  return replay(fn, toHistory(events), { runId: "run-1", workflowType: "wf" });
}

/**
 * Drives a workflow to the end in memory. `answer` decides each command's completion event
 * (or null to leave it pending). Returns the final history.
 */
export async function simulate(
  fn: WorkflowFn,
  answer: (e: NewEvent) => NewEvent | null,
  input: unknown = null,
  maxTasks = 50,
): Promise<{ history: NewEvent[]; last: ReplayResult }> {
  const history: NewEvent[] = [started(input)];
  for (let i = 0; i < maxTasks; i++) {
    const last = await run(fn, history);
    if (last.nonDeterminism) throw last.nonDeterminism;
    history.push(...last.newEvents);
    if (last.outcome) return { history, last };
    const replies = last.newEvents.map(answer).filter((e): e is NewEvent => e !== null);
    if (replies.length === 0) return { history, last };
    history.push(...replies);
  }
  throw new Error("workflow did not finish");
}

export function completeActivity(cmdId: number, result: unknown): NewEvent {
  return { type: "ActivityCompleted", payload: { cmdId, result, attempt: 1, startedAt: new Date(T0).toISOString() } };
}

export function scheduledActivity(cmdId: number, name: string, input: unknown = null): NewEvent {
  return {
    type: "ActivityScheduled",
    payload: {
      cmdId,
      name,
      input,
      options: {
        startToCloseTimeoutMs: 10_000,
        retry: {
          maxAttempts: 3,
          initialIntervalMs: 200,
          backoffCoefficient: 2,
          maxIntervalMs: 10_000,
          nonRetryableErrors: [],
        },
      },
    },
  };
}
