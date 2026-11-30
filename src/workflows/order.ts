/**
 * workflows/order.ts
 * The flagship sample: reserve stock, charge the card and run a fraud check in parallel, wait
 * for manual approval if risky, sleep, then ship via a child workflow. Every step registers its
 * undo action (saga), so a failure anywhere refunds and releases in reverse order.
 * `inject` lets tests and `verify` make any activity slow, flaky or permanently failing.
 */
import type { WorkflowContext } from "../core/context.ts";
import { WorkflowError } from "../core/errors.ts";
import type { Inject } from "../activities/fake.ts";

export interface Order {
  id: string;
  sku: string;
  amount: number;
  userId: string;
  /** Failure injection per activity name, e.g. { chargeCard: { failAttempts: 2 } }. */
  inject?: Record<string, Inject>;
}

export async function orderWorkflow(ctx: WorkflowContext, input: Order) {
  const inj = (name: string) => input.inject?.[name];
  const fast = { retry: { initialIntervalMs: 100 } };

  const stock = await ctx.activity("reserveStock", { sku: input.sku, inject: inj("reserveStock") }, fast);
  ctx.onFailure(() => ctx.activity("releaseStock", { sku: input.sku, inject: inj("releaseStock") }, fast));

  const [payment, fraud] = await Promise.all([
    ctx.activity("chargeCard", { amount: input.amount, inject: inj("chargeCard") }, fast),
    ctx.activity<{ risky: boolean }>("fraudCheck", { user: input.userId, inject: inj("fraudCheck") }, fast),
  ]);
  ctx.onFailure(() => ctx.activity("refundCard", { amount: input.amount, inject: inj("refundCard") }, fast));

  if (fraud.risky) {
    const approval = await ctx.waitForSignal<{ approved: boolean }>("manualApproval", { timeoutMs: 60_000 });
    if (!approval?.approved) throw new WorkflowError("Not approved");
  }

  await ctx.sleep(10_000); // durable timer: e.g. a cooling-off period before shipping
  const child = await ctx.childWorkflow("shipmentWorkflow", { orderId: input.id, inject: input.inject });
  return { stock, payment, child };
}
