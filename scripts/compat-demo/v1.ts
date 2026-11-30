/**
 * scripts/compat-demo/v1.ts
 * Version 1 of an invoice workflow (what is "in production" in the demo).
 */
import type { ActivityFn, WorkflowContext } from "../../src/index.ts";

export async function invoiceWorkflow(ctx: WorkflowContext, input: { customer: string; waitForApproval?: boolean }) {
  const invoice = await ctx.activity<{ number: string }>("createInvoice", input);
  if (input.waitForApproval) await ctx.waitForSignal("approve");
  await ctx.activity("emailInvoice", { to: input.customer, number: invoice.number });
  return invoice;
}

export const workflows = { invoiceWorkflow };
export const activities: Record<string, ActivityFn> = {
  createInvoice: async (i: { customer: string }) => ({ number: `INV-${i.customer}` }),
  emailInvoice: async () => ({ sent: true }),
  chargeCard: async () => ({ charged: true }),
};
