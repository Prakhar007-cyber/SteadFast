// Phase 6 (unit): the cron parser.
import { describe, expect, it } from "vitest";
import { nextFireTime, parseCron } from "../../src/core/cron.ts";

const at = (iso: string) => new Date(iso);

describe("cron", () => {
  it("finds the next minute for * * * * *", () => {
    expect(nextFireTime("* * * * *", at("2026-03-01T10:15:30Z")).toISOString()).toBe("2026-03-01T10:16:00.000Z");
  });

  it("handles steps, ranges and lists", () => {
    expect(nextFireTime("*/15 * * * *", at("2026-03-01T10:16:00Z")).toISOString()).toBe("2026-03-01T10:30:00.000Z");
    expect(nextFireTime("0 9-17 * * *", at("2026-03-01T17:30:00Z")).toISOString()).toBe("2026-03-02T09:00:00.000Z");
    expect(nextFireTime("0 0 1,15 * *", at("2026-03-02T00:00:00Z")).toISOString()).toBe("2026-03-15T00:00:00.000Z");
  });

  it("handles day-of-week (Sunday as 0 or 7)", () => {
    // 2026-03-01 is a Sunday
    expect(nextFireTime("30 8 * * 1", at("2026-03-01T00:00:00Z")).toISOString()).toBe("2026-03-02T08:30:00.000Z");
    expect(nextFireTime("0 12 * * 7", at("2026-03-02T00:00:00Z")).toISOString()).toBe("2026-03-08T12:00:00.000Z");
  });

  it("supports @every intervals", () => {
    expect(nextFireTime("@every 30s", at("2026-03-01T00:00:00Z")).toISOString()).toBe("2026-03-01T00:00:30.000Z");
    expect(parseCron("@every 2h")).toEqual({ kind: "every", ms: 7_200_000 });
  });

  it("rejects invalid expressions", () => {
    expect(() => parseCron("61 * * * *")).toThrow(/invalid cron field/);
    expect(() => parseCron("* * *")).toThrow(/5 fields/);
    expect(() => parseCron("@every 0s")).toThrow();
  });
});
