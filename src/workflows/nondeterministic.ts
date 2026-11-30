// steadfast-lint-ignore-file: deliberately non-deterministic, used to prove replay detects it.
/**
 * workflows/nondeterministic.ts
 * A deliberately BROKEN workflow used by tests. It decides which activity to call with
 * Math.random(), so a replay can take a different branch than the original execution and the
 * engine must stop it with a NonDeterminismError. `steadfast lint` would reject this file; the
 * ignore comment on line 1 exists only so the sample can live next to the real workflows.
 */
import type { WorkflowContext } from "../core/context.ts";

export async function nondeterministicWorkflow(ctx: WorkflowContext) {
  // BAD: Math.random() picks a different branch on replay. Use ctx.random() instead.
  if (Math.random() < 0.5) {
    await ctx.activity("pickNumber", { n: 1 });
  } else {
    await ctx.sleep(10);
  }
  await ctx.sleep(10);
  return "done";
}
