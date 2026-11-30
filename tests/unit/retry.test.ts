// Retry policy maths.
import { describe, expect, it } from "vitest";
import { backoffDelayMs, DEFAULT_RETRY, shouldRetry } from "../../src/core/retry.ts";

describe("retry policy", () => {
  it("grows exponentially and caps at maxInterval", () => {
    const noJitter = () => 0.5; // jitter factor exactly 1
    expect([1, 2, 3].map((a) => backoffDelayMs(DEFAULT_RETRY, a, noJitter))).toEqual([200, 400, 800]);
    expect(backoffDelayMs({ ...DEFAULT_RETRY, maxIntervalMs: 500 }, 10, noJitter)).toBe(500);
  });

  it("keeps jitter within +-20%", () => {
    expect(backoffDelayMs(DEFAULT_RETRY, 1, () => 0)).toBe(160);
    expect(backoffDelayMs(DEFAULT_RETRY, 1, () => 0.999999)).toBe(240);
  });

  it("stops at maxAttempts and for non-retryable errors", () => {
    const err = { name: "Error", message: "x" };
    expect(shouldRetry(DEFAULT_RETRY, err, 2)).toBe(true);
    expect(shouldRetry(DEFAULT_RETRY, err, 3)).toBe(false);
    expect(shouldRetry(DEFAULT_RETRY, { ...err, nonRetryable: true }, 1)).toBe(false);
    const policy = { ...DEFAULT_RETRY, nonRetryableErrors: ["CardDeclined"] };
    expect(shouldRetry(policy, { name: "CardDeclined", message: "" }, 1)).toBe(false);
  });
});
