/**
 * scripts/bench/workflows.ts
 * Workloads for the benchmark: a 3-step workflow (throughput/latency) and an N-step chain
 * (replay cost vs history length). Activities do no work, so the numbers measure the engine.
 */
import type { ActivityFn, WorkflowContext } from "../../src/index.ts";

export async function benchWorkflow(ctx: WorkflowContext, input: { n: number }) {
  const a = await ctx.activity<number>("noop", input.n);
  const b = await ctx.activity<number>("noop", a + 1);
  return ctx.activity<number>("noop", b + 1);
}

export async function chainWorkflow(ctx: WorkflowContext, input: { steps: number }) {
  let total = 0;
  for (let i = 0; i < input.steps; i++) total += await ctx.activity<number>("noop", i);
  return total;
}

export const workflows = { benchWorkflow, chainWorkflow };
export const activities: Record<string, ActivityFn> = { noop: async (x: number) => x };
