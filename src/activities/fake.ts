/**
 * activities/fake.ts
 * Fake activities for the sample workflows. They do no real I/O but behave like real ones:
 * they can be slow, fail N times, or fail permanently, controlled by an `inject` field in their
 * input. Every real execution is reported to `onExecute`, which is how `verify` and the chaos
 * script count side effects (and so measure at-least-once re-executions).
 *
 * Results are deterministic functions of the input, so a crash-free run and a crashed-and-
 * recovered run must produce identical output, which is exactly what `verify` checks.
 */
import { NonRetryableError } from "../core/errors.ts";
import type { ActivityContext, ActivityFn } from "../core/types.ts";

/** Per-call failure injection. */
export interface Inject {
  /** Fail this many attempts (with a timeout-like error) before succeeding. */
  failAttempts?: number;
  /** Fail with a NonRetryableError on every attempt. */
  permanent?: boolean;
  /** Pretend the call takes this long. */
  delayMs?: number;
}

export type ExecuteListener = (activity: string, ctx: ActivityContext) => void | Promise<void>;

const sleep = (ms: number) => new Promise((r) => setTimeout(r, ms));

async function simulate(name: string, inject: Inject | undefined, ctx: ActivityContext, onExecute?: ExecuteListener) {
  await onExecute?.(name, ctx); // the side effect "happens" here
  if (inject?.delayMs) await sleep(inject.delayMs);
  if (inject?.permanent) throw new NonRetryableError(`${name}: permanent failure (injected)`);
  if (inject?.failAttempts && ctx.attempt <= inject.failAttempts) {
    const err = new Error(`${name}: upstream timeout (injected, attempt ${ctx.attempt})`);
    err.name = "UpstreamTimeout";
    throw err;
  }
}

type In = { inject?: Inject } & Record<string, any>;

export function createFakeActivities(onExecute?: ExecuteListener): Record<string, ActivityFn> {
  const fake =
    <T>(name: string, result: (input: In) => T): ActivityFn<In, T> =>
    async (input, ctx) => {
      await simulate(name, input?.inject, ctx, onExecute);
      return result(input ?? {});
    };
  return {
    reserveStock: fake("reserveStock", (i) => ({ reservationId: `res-${i.sku}`, sku: i.sku })),
    releaseStock: fake("releaseStock", (i) => ({ released: i.sku })),
    chargeCard: fake("chargeCard", (i) => ({ chargeId: `ch-${i.amount}`, amount: i.amount })),
    refundCard: fake("refundCard", (i) => ({ refunded: i.amount })),
    fraudCheck: fake("fraudCheck", (i) => ({ risky: String(i.user).startsWith("risky") })),
    createLabel: fake("createLabel", (i) => ({ label: `LBL-${i.orderId}` })),
    bookCourier: fake("bookCourier", (i) => ({ pickup: `PICKUP-${i.orderId}` })),
    createAccount: fake("createAccount", (i) => ({ accountId: `acct-${i.email}` })),
    sendEmail: fake("sendEmail", (i) => ({ sent: i.template, to: i.to })),
    activateAccount: fake("activateAccount", (i) => ({ active: i.accountId })),
    pickNumber: fake("pickNumber", (i) => i.n),
  };
}

/** Default instance; executions are counted in memory. */
export const executions: Array<{ activity: string; idempotencyKey: string }> = [];
export const fakeActivities = createFakeActivities((activity, ctx) => {
  executions.push({ activity, idempotencyKey: ctx.idempotencyKey });
});
