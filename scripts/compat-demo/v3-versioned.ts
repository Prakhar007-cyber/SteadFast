/**
 * scripts/compat-demo/v3-versioned.ts
 * Version 2 done right: the new step is guarded by ctx.getVersion, so runs recorded by v1 keep
 * the v1 path and only new runs charge the card. check-compat must pass.
 */
import type { WorkflowContext } from "../../src/index.ts";
export { activities } from "./v1.ts";

export async function invoiceWorkflow(ctx: WorkflowContext, input: { customer: string; waitForApproval?: boolean }) {
  const invoice = await ctx.activity<{ number: string }>("createInvoice", input);
  if (ctx.getVersion("charge-before-email", 0, 1) === 1) {
    await ctx.activity("chargeCard", { customer: input.customer });
  }
  if (input.waitForApproval) await ctx.waitForSignal("approve");
  await ctx.activity("emailInvoice", { to: input.customer, number: invoice.number });
  return invoice;
}

export const workflows = { invoiceWorkflow };
