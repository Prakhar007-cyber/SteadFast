/**
 * workflows/onboarding.ts
 * Signal-with-timeout sample: create an account, email a verification link, then wait up to a
 * day for an "emailVerified" signal. Verified -> activate; timed out -> send a reminder and stop.
 */
import type { WorkflowContext } from "../core/context.ts";

const ONE_DAY_MS = 24 * 60 * 60 * 1000;

export async function onboardingWorkflow(ctx: WorkflowContext, input: { email: string; timeoutMs?: number }) {
  const { accountId } = await ctx.activity<{ accountId: string }>("createAccount", { email: input.email });
  await ctx.activity("sendEmail", { to: input.email, template: "verify-email" });

  const verified = await ctx.waitForSignal<{ at: string }>("emailVerified", {
    timeoutMs: input.timeoutMs ?? ONE_DAY_MS,
  });
  if (!verified) {
    await ctx.activity("sendEmail", { to: input.email, template: "reminder" });
    return { accountId, verified: false };
  }
  await ctx.activity("activateAccount", { accountId });
  return { accountId, verified: true };
}
