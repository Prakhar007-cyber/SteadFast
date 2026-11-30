/**
 * examples/embedded-app/workflows.ts
 * The host app's own workflow and activities. A signup flow: create the user, send a welcome
 * email, wait 2 seconds (durable), send a tips email. If the app restarts mid-way, the flow
 * resumes where it stopped and nobody gets the welcome email twice from a replay.
 */
import type { ActivityFn, WorkflowContext } from "../../src/index.ts";

export async function signupWorkflow(ctx: WorkflowContext, input: { email: string }) {
  const user = await ctx.activity<{ id: string }>("createUser", input);
  await ctx.activity("sendEmail", { to: input.email, template: "welcome" });
  await ctx.sleep(2_000);
  await ctx.activity("sendEmail", { to: input.email, template: "tips" });
  return { userId: user.id };
}

export const activities: Record<string, ActivityFn> = {
  createUser: async (input: { email: string }) => ({ id: `user-${input.email.split("@")[0]}` }),
  sendEmail: async (input: { to: string; template: string }, ctx) => {
    // A real app would call its email provider here, passing ctx.idempotencyKey.
    console.log(`[email] ${input.template} -> ${input.to} (key ${ctx.idempotencyKey})`);
    return { sent: true };
  },
};
