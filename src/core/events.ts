/**
 * core/events.ts
 * The vocabulary of a workflow history. Every fact about a run is one of these events,
 * appended to workflow_events with an increasing `seq`. Nothing is ever updated in place.
 *
 * Two numbering schemes, kept deliberately separate:
 *  - `seq`   : position of an event in the history (1, 2, 3, ...). Assigned by the event store.
 *  - `cmdId` : the deterministic id of a *command* the workflow code issued (1st ctx call = 1,
 *              2nd = 2, ...). Replay matches code to history by cmdId, never by seq.
 */

export interface ErrorInfo {
  name: string;
  message: string;
  nonRetryable?: boolean;
}

export interface RetryPolicy {
  maxAttempts: number;
  initialIntervalMs: number;
  backoffCoefficient: number;
  maxIntervalMs: number;
  /** Error `name`s that should fail immediately without retrying. */
  nonRetryableErrors: string[];
}

export interface ActivityOptions {
  startToCloseTimeoutMs: number;
  retry: RetryPolicy;
}

export interface EventPayloads {
  WorkflowStarted: { workflowType: string; input: unknown; randomSeed: number; parentRunId: string | null };
  ActivityScheduled: {
    cmdId: number;
    name: string;
    input: unknown;
    options: ActivityOptions;
    compensationFor?: number;
  };
  ActivityCompleted: { cmdId: number; result: unknown; attempt: number; startedAt: string };
  ActivityFailed: { cmdId: number; error: ErrorInfo; attempt: number; startedAt: string };
  ActivityRetryScheduled: { cmdId: number; error: ErrorInfo; attempt: number; delayMs: number; startedAt: string };
  TimerStarted: { cmdId: number; durationMs: number; purpose: "sleep" | "signalTimeout"; signalName?: string };
  TimerFired: { cmdId: number };
  SignalReceived: { name: string; payload: unknown };
  SignalWaitTimedOut: { cmdId: number; signalName: string };
  ChildWorkflowStarted: { cmdId: number; childRunId: string; workflowType: string; input: unknown };
  ChildWorkflowCompleted: { cmdId: number; childRunId: string; result: unknown };
  ChildWorkflowFailed: { cmdId: number; childRunId: string; error: ErrorInfo };
  CompensationRegistered: { cmdId: number };
  CompensationCompleted: { cmdId: number; compensationOf: number; ok: boolean; error?: ErrorInfo };
  WorkflowCompleted: { result: unknown };
  WorkflowFailed: { error: ErrorInfo; compensated: boolean };
  WorkflowCancelled: { reason: string };
  VersionMarker: { changeId: string; version: number };
}

export type EventType = keyof EventPayloads;

/** An event as stored (has seq + timestamp). A discriminated union, so `switch (e.type)` narrows payload. */
export type HistoryEvent = {
  [K in EventType]: { seq: number; type: K; payload: EventPayloads[K]; createdAt: Date };
}[EventType];

/** An event about to be appended (seq and time are assigned by the store). */
export type NewEvent = { [K in EventType]: { type: K; payload: EventPayloads[K] } }[EventType];

/**
 * Events that *are* a command: they occupy a cmdId and replay must find the same kind of
 * command at the same cmdId. Completion events (ActivityCompleted, TimerFired, ...) only
 * *refer* to a cmdId.
 */
export const COMMAND_EVENT_TYPES = new Set<EventType>([
  "ActivityScheduled",
  "TimerStarted",
  "ChildWorkflowStarted",
  "CompensationRegistered",
  "CompensationCompleted",
]);

export const TERMINAL_EVENT_TYPES = new Set<EventType>(["WorkflowCompleted", "WorkflowFailed", "WorkflowCancelled"]);

/** Short human description of an event, used in error messages and the explain tool. */
export function describeEvent(e: HistoryEvent | NewEvent): string {
  const p = e.payload as Record<string, unknown>;
  const detail = p.name ?? p.workflowType ?? p.signalName ?? p.changeId ?? p.purpose ?? "";
  const cmd = typeof p.cmdId === "number" ? `#${p.cmdId}` : "";
  return `${e.type}${cmd ? ` ${cmd}` : ""}${detail ? ` (${String(detail)})` : ""}`;
}
