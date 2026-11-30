/**
 * scripts/compat-demo/v2-unsafe.ts
 * Version 2, written the naive way: a new chargeCard step inserted before the email.
 * Runs that already passed this point were recorded with emailInvoice at command #2,
 * so replaying them with this code diverges. check-compat must catch it.
 */
import type { WorkflowContext } from "../../src/index.ts";
export { activities } from "./v1.ts";

export async function invoiceWorkflow(ctx: WorkflowContext, input: { customer: string; waitForApproval?: boolean }) {
  const invoice = await ctx.activity<{ number: string }>("createInvoice", input);
  await ctx.activity("chargeCard", { customer: input.customer }); // NEW
  if (input.waitForApproval) await ctx.waitForSignal("approve");
  await ctx.activity("emailInvoice", { to: input.customer, number: invoice.number });
  return invoice;
}

export const workflows = { invoiceWorkflow };
