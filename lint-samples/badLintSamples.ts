/**
 * lint-samples/badLintSamples.ts
 * Used ONLY by tests/unit/lint.test.ts. Each line with an arrow marker comment names the rule
 * `steadfast lint` must report there. Not compiled or run (excluded from tsconfig).
 */
import fs from "node:fs"; // <- no-io-import
import axios from "axios"; // <- import-not-allowed
import { randomUUID } from "crypto"; // <- no-io-import
import { z } from "zod"; // allowed
import { helper } from "./goodWorkflow"; // relative imports are allowed
import type { WorkflowContext } from "../src/core/context.ts";

export async function badWorkflow(ctx: WorkflowContext, input: { userId: string }) {
  const startedAt = Date.now(); // <- no-date-now
  const today = new Date(); // <- no-new-date
  const fine = new Date(ctx.now()); // ok: deterministic
  const coin = Math.random(); // <- no-math-random
  const id = randomUUID(); // <- no-random-id
  const token = crypto.randomUUID(); // <- no-random-id
  const region = process.env.REGION; // <- no-process-env
  setTimeout(() => undefined, 1000); // <- no-timers
  const res = await fetch("https://example.com"); // <- no-network
  const file = fs.readFileSync("/etc/hosts"); // (covered by the fs import above)
  const seen = new Set([Math.random(), 2]); // <- no-math-random
  for (const v of seen) console.log(v); // <- no-nondeterministic-iteration
  const keys = new Map(Object.entries(process.env)); // <- no-process-env
  keys.forEach((v) => console.log(v)); // <- no-nondeterministic-iteration
  // steadfast-lint-ignore-next-line
  const suppressed = Math.random();
  const ok = new Set([input.userId]);
  for (const v of ok) console.log(v); // ok: deterministic source
  await ctx.activity("x", { startedAt, today, fine, coin, id, token, region, res, file, z, helper, axios, suppressed });
}
