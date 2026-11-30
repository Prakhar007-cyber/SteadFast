/**
 * tools/explainModel.ts
 * Turns a raw history into a model of "steps" (activities, timers, signal waits, child workflows)
 * with timing, retries, causality and the critical path. Pure function of the history, so it is
 * unit-testable without a database; explain.ts renders it.
 *
 * Causality: a workflow only issues new commands when something happens (start, an activity
 * completes, a timer fires, a signal arrives). So the step that caused step S is the latest such
 * "progress" event recorded before S was scheduled. Following that link backwards from the end of
 * the run gives the critical path: the chain of steps that determined the total duration.
 */
import type { ErrorInfo, HistoryEvent } from "../core/events.ts";

export interface Attempt {
  n: number;
  start: number;
  end: number;
  error?: ErrorInfo;
}

export interface Step {
  cmdId: number;
  kind: "activity" | "timer" | "signal" | "child";
  name: string;
  scheduledSeq: number;
  scheduledAt: number;
  endAt: number | null;
  status: "completed" | "failed" | "fired" | "received" | "timed out" | "pending";
  attempts: Attempt[];
  backoffMs: number;
  durationMs: number | null;
  compensationFor?: number;
  childRunId?: string;
  /** Step whose completion led to this step being scheduled (null = workflow start). */
  causedBy: number | null;
  /** Steps scheduled by the same workflow task (true parallelism). */
  batch: number;
}

export interface RunModel {
  runId: string;
  workflowType: string;
  status: "completed" | "failed" | "cancelled" | "running";
  startAt: number;
  endAt: number;
  totalMs: number;
  steps: Step[];
  criticalPath: number[];
  failure: ErrorInfo | null;
  signals: Array<{ name: string; at: number }>;
}

const PROGRESS = new Set([
  "WorkflowStarted",
  "ActivityCompleted",
  "ActivityFailed",
  "TimerFired",
  "SignalReceived",
  "ChildWorkflowCompleted",
  "ChildWorkflowFailed",
]);

export function buildModel(runId: string, history: HistoryEvent[]): RunModel {
  const started = history[0];
  if (!started || started.type !== "WorkflowStarted") throw new Error("history must begin with WorkflowStarted");
  const steps = new Map<number, Step>();
  const signals: RunModel["signals"] = [];
  let lastProgress: HistoryEvent = started;
  /** event seq -> cmdId of the step that event completed */
  const progressStep = new Map<number, number | null>([[started.seq, null]]);
  let status: RunModel["status"] = "running";
  let failure: ErrorInfo | null = null;

  const add = (e: HistoryEvent, cmdId: number, s: Partial<Step> & Pick<Step, "kind" | "name">) =>
    steps.set(cmdId, {
      cmdId,
      scheduledSeq: e.seq,
      scheduledAt: e.createdAt.getTime(),
      endAt: null,
      status: "pending",
      attempts: [],
      backoffMs: 0,
      durationMs: null,
      causedBy: progressStep.get(lastProgress.seq) ?? null,
      batch: lastProgress.seq,
      ...s,
    });
  const finish = (cmdId: number, at: Date, status: Step["status"]) => {
    const s = steps.get(cmdId);
    if (!s) return;
    s.endAt = at.getTime();
    s.status = status;
    s.durationMs = s.endAt - s.scheduledAt;
  };

  for (const e of history) {
    const at = e.createdAt.getTime();
    switch (e.type) {
      case "ActivityScheduled":
        add(e, e.payload.cmdId, { kind: "activity", name: e.payload.name, compensationFor: e.payload.compensationFor });
        break;
      case "TimerStarted":
        add(
          e,
          e.payload.cmdId,
          e.payload.purpose === "sleep"
            ? { kind: "timer", name: `sleep(${e.payload.durationMs}ms)` }
            : { kind: "signal", name: e.payload.signalName ?? "signal" },
        );
        break;
      case "ChildWorkflowStarted":
        add(e, e.payload.cmdId, { kind: "child", name: e.payload.workflowType, childRunId: e.payload.childRunId });
        break;
      case "ActivityRetryScheduled":
      case "ActivityCompleted":
      case "ActivityFailed": {
        const s = steps.get(e.payload.cmdId);
        s?.attempts.push({
          n: e.payload.attempt,
          start: Date.parse(e.payload.startedAt),
          end: at,
          ...(e.type !== "ActivityCompleted" ? { error: e.payload.error } : {}),
        });
        if (e.type === "ActivityRetryScheduled" && s) s.backoffMs += e.payload.delayMs;
        if (e.type !== "ActivityRetryScheduled")
          finish(e.payload.cmdId, e.createdAt, e.type === "ActivityCompleted" ? "completed" : "failed");
        break;
      }
      case "TimerFired": {
        const s = steps.get(e.payload.cmdId);
        if (s?.kind === "timer") finish(e.payload.cmdId, e.createdAt, "fired");
        else if (s?.status === "pending") finish(e.payload.cmdId, e.createdAt, "timed out");
        break;
      }
      case "SignalReceived": {
        signals.push({ name: e.payload.name, at });
        const waiting = [...steps.values()].find(
          (s) => s.kind === "signal" && s.name === e.payload.name && s.status === "pending",
        );
        if (waiting) finish(waiting.cmdId, e.createdAt, "received");
        break;
      }
      case "ChildWorkflowCompleted":
      case "ChildWorkflowFailed":
        finish(e.payload.cmdId, e.createdAt, e.type === "ChildWorkflowCompleted" ? "completed" : "failed");
        break;
      case "WorkflowCompleted":
        status = "completed";
        break;
      case "WorkflowFailed":
        status = "failed";
        failure = e.payload.error;
        break;
      case "WorkflowCancelled":
        status = "cancelled";
        break;
      default:
        break;
    }
    if (PROGRESS.has(e.type)) {
      const cmdId = (e.payload as { cmdId?: number }).cmdId;
      const signalStep =
        e.type === "SignalReceived"
          ? [...steps.values()].find((s) => s.kind === "signal" && s.endAt === at)
          : undefined;
      progressStep.set(e.seq, cmdId ?? signalStep?.cmdId ?? null);
      lastProgress = e;
    }
  }

  const last = history[history.length - 1]!;
  const endAt = last.createdAt.getTime();
  // Walk causes backwards from whatever made the workflow finish (or its latest progress).
  const criticalPath: number[] = [];
  for (
    let cur = progressStep.get(lastProgress.seq) ?? null;
    cur !== null && !criticalPath.includes(cur);
    cur = steps.get(cur)?.causedBy ?? null
  ) {
    criticalPath.unshift(cur);
  }
  return {
    runId,
    workflowType: started.payload.workflowType,
    status,
    startAt: started.createdAt.getTime(),
    endAt,
    totalMs: endAt - started.createdAt.getTime(),
    steps: [...steps.values()].sort((a, b) => a.scheduledSeq - b.scheduledSeq || a.cmdId - b.cmdId),
    criticalPath,
    failure,
    signals,
  };
}

/** Time spent actually executing (sum of attempt durations) versus waiting. */
export function workAndWait(s: Step, now: number): { workMs: number; waitMs: number } {
  const workMs = s.attempts.reduce((sum, a) => sum + Math.max(0, a.end - a.start), 0);
  const total = (s.endAt ?? now) - s.scheduledAt;
  return { workMs, waitMs: Math.max(0, total - workMs) };
}
