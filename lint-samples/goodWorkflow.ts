/**
 * lint-samples/goodWorkflow.ts
 * A deterministic workflow: `steadfast lint` must report nothing here.
 */
import type { WorkflowContext } from "../src/core/context.ts";

export const helper = (n: number) => n * 2;

export async function goodWorkflow(ctx: WorkflowContext, input: { ids: string[] }) {
  const startedAt = new Date(ctx.now());
  const jitter = Math.floor(ctx.random() * 1000);
  const unique = new Set(input.ids); // deterministic: built from workflow input
  const results: unknown[] = [];
  for (const id of unique) results.push(await ctx.activity("load", { id }));
  await ctx.sleep(1000 + jitter);
  const response = await ctx.activity("callApi", { url: "https://example.com" }); // I/O happens in an activity
  return { startedAt: startedAt.toISOString(), results, response, doubled: helper(results.length) };
}
