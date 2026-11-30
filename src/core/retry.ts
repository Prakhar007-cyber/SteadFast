/**
 * core/retry.ts
 * Activity retry policy: defaults, exponential backoff with jitter, and the retry decision.
 * Pure functions, so they are trivial to unit test.
 */
import type { ActivityOptions, ErrorInfo, RetryPolicy } from "./events.ts";

export const DEFAULT_RETRY: RetryPolicy = {
  maxAttempts: 3,
  initialIntervalMs: 200,
  backoffCoefficient: 2,
  maxIntervalMs: 10_000,
  nonRetryableErrors: [],
};
export const DEFAULT_START_TO_CLOSE_MS = 10_000;

/** What a workflow may pass to ctx.activity(); every field is optional. */
export interface ActivityCallOptions {
  startToCloseTimeoutMs?: number;
  retry?: Partial<RetryPolicy>;
}

export function resolveActivityOptions(opts: ActivityCallOptions = {}): ActivityOptions {
  return {
    startToCloseTimeoutMs: opts.startToCloseTimeoutMs ?? DEFAULT_START_TO_CLOSE_MS,
    retry: { ...DEFAULT_RETRY, ...opts.retry },
  };
}

/**
 * Delay before the attempt after `failedAttempt` (1-based):
 * initial * coefficient^(failedAttempt-1), capped at maxInterval, then +-20% jitter so that
 * many activities failing together do not all retry in the same millisecond.
 */
export function backoffDelayMs(policy: RetryPolicy, failedAttempt: number, random: () => number = Math.random): number {
  const base = Math.min(
    policy.maxIntervalMs,
    policy.initialIntervalMs * Math.pow(policy.backoffCoefficient, failedAttempt - 1),
  );
  const jitter = 1 + (random() * 0.4 - 0.2);
  return Math.max(0, Math.round(base * jitter));
}

export function shouldRetry(policy: RetryPolicy, error: ErrorInfo, failedAttempt: number): boolean {
  if (error.nonRetryable) return false;
  if (policy.nonRetryableErrors.includes(error.name)) return false;
  return failedAttempt < policy.maxAttempts;
}
