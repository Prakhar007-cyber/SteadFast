/**
 * config.ts
 * Reads engine settings from environment variables and validates them with Zod, so a typo
 * (LEASE_MS=abc) fails loudly at startup instead of causing strange behaviour later.
 * Library users (embedded mode) can skip env entirely and pass options to createEngine().
 */
import { z } from "zod";

const ConfigSchema = z.object({
  DATABASE_URL: z.string().min(1).default("postgres://steadfast:steadfast@localhost:5433/steadfast"),
  PORT: z.coerce.number().int().positive().default(3000),
  /** How long a claimed task stays owned without a renewal. A dead worker's tasks come back after this. */
  LEASE_MS: z.coerce.number().int().min(200).default(30_000),
  POLL_MS: z.coerce.number().int().min(5).default(100),
  WORKER_CONCURRENCY: z.coerce.number().int().min(1).max(64).default(4),
  DEFAULT_TENANT_CONCURRENCY: z.coerce.number().int().min(1).default(100),
  /** Multiplies durable timer durations. 1 in production; tests and verify use tiny values. */
  TIMER_SCALE: z.coerce.number().positive().default(1),
  RUN_WORKER: z
    .enum(["true", "false"])
    .default("true")
    .transform((v) => v === "true"),
});

export type Config = z.infer<typeof ConfigSchema>;

export function loadConfig(env: NodeJS.ProcessEnv = process.env): Config {
  const parsed = ConfigSchema.safeParse(env);
  if (!parsed.success) {
    const problems = parsed.error.issues.map((i) => `${i.path.join(".")}: ${i.message}`).join("; ");
    throw new Error(`Invalid configuration: ${problems}`);
  }
  return parsed.data;
}
