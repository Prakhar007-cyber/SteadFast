/**
 * workflows/shipment.ts
 * Child workflow started by orderWorkflow: create a label, wait (durable timer), then book a
 * courier. bookCourier is flaky by default (its first attempt fails) to exercise retries.
 */
import type { WorkflowContext } from "../core/context.ts";
import type { Inject } from "../activities/fake.ts";

export async function shipmentWorkflow(
  ctx: WorkflowContext,
  input: { orderId: string; inject?: Record<string, Inject> },
) {
  const label = await ctx.activity("createLabel", { orderId: input.orderId, inject: input.inject?.createLabel });
  await ctx.sleep(5_000); // e.g. wait for the warehouse cut-off
  const courier = await ctx.activity(
    "bookCourier",
    { orderId: input.orderId, inject: input.inject?.bookCourier ?? { failAttempts: 1 } },
    { retry: { maxAttempts: 5, initialIntervalMs: 100 } },
  );
  return { ...label, ...courier };
}
