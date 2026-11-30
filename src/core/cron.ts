/**
 * core/cron.ts
 * A small cron parser, so the project needs no cron library. Supports standard 5-field cron
 * (minute hour day-of-month month day-of-week) with `*`, `*\/n`, `a-b`, `a-b/n` and lists, all in UTC,
 * plus `@every 30s|5m|2h` for short intervals (handy in demos and tests).
 */

type Fields = {
  minute: Set<number>;
  hour: Set<number>;
  dom: Set<number>;
  month: Set<number>;
  dow: Set<number>;
  domStar: boolean;
  dowStar: boolean;
};
export type CronSpec = { kind: "every"; ms: number } | ({ kind: "cron" } & Fields);

const RANGES: Array<[number, number]> = [
  [0, 59],
  [0, 23],
  [1, 31],
  [1, 12],
  [0, 7],
];

function parseField(text: string, [min, max]: [number, number]): Set<number> {
  const out = new Set<number>();
  for (const part of text.split(",")) {
    const [rangeText, stepText] = part.split("/");
    const step = stepText === undefined ? 1 : Number(stepText);
    let lo = min;
    let hi = max;
    if (rangeText !== "*") {
      const [a, b] = rangeText!.split("-");
      lo = Number(a);
      hi = b === undefined ? (stepText === undefined ? lo : max) : Number(b);
    }
    if (![lo, hi, step].every(Number.isInteger) || lo < min || hi > max || lo > hi || step < 1) {
      throw new InvalidCronError(`invalid cron field "${text}" (allowed ${min}-${max})`);
    }
    for (let v = lo; v <= hi; v += step) out.add(v);
  }
  return out;
}

export function parseCron(expr: string): CronSpec {
  const every = /^@every\s+(\d+)(s|m|h)$/.exec(expr.trim());
  if (every) {
    const unit = { s: 1_000, m: 60_000, h: 3_600_000 }[every[2] as "s" | "m" | "h"];
    const ms = Number(every[1]) * unit;
    if (ms <= 0) throw new InvalidCronError("@every interval must be positive");
    return { kind: "every", ms };
  }
  const parts = expr.trim().split(/\s+/);
  if (parts.length !== 5) throw new InvalidCronError(`cron "${expr}" must have 5 fields or be "@every <n>s|m|h"`);
  const [minute, hour, dom, month, dow] = parts.map((p, i) => parseField(p, RANGES[i]!));
  if (dow!.has(7)) dow!.add(0); // 7 and 0 both mean Sunday
  return {
    kind: "cron",
    minute: minute!,
    hour: hour!,
    dom: dom!,
    month: month!,
    dow: dow!,
    domStar: parts[2] === "*",
    dowStar: parts[4] === "*",
  };
}

/** First fire time strictly after `after`. */
export function nextFireTime(expr: string, after: Date): Date {
  const spec = parseCron(expr);
  if (spec.kind === "every") return new Date(after.getTime() + spec.ms);
  const t = new Date(after.getTime());
  t.setUTCSeconds(0, 0);
  t.setUTCMinutes(t.getUTCMinutes() + 1);
  for (let i = 0; i < 366 * 24 * 60; i++) {
    const domOk = spec.dom.has(t.getUTCDate());
    const dowOk = spec.dow.has(t.getUTCDay());
    // Classic cron rule: if both day fields are restricted, either one matching is enough.
    const dayOk = spec.domStar || spec.dowStar ? domOk && dowOk : domOk || dowOk;
    if (
      dayOk &&
      spec.month.has(t.getUTCMonth() + 1) &&
      spec.hour.has(t.getUTCHours()) &&
      spec.minute.has(t.getUTCMinutes())
    )
      return t;
    t.setUTCMinutes(t.getUTCMinutes() + 1);
  }
  throw new InvalidCronError(`cron "${expr}" never fires within a year`);
}

export class InvalidCronError extends Error {
  override name = "InvalidCronError";
}
