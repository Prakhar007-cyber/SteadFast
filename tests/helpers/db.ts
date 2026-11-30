/**
 * tests/helpers/db.ts
 * Shared test setup: a pool on the steadfast_test database (migrated once) and a helper that
 * gives each test its own tenant id, so tests never see each other's runs or tasks.
 */
import { randomUUID } from "node:crypto";
import { createPool, type Pool } from "../../src/db/pool.ts";
import { migrate } from "../../src/db/migrate.ts";

export const TEST_DATABASE_URL =
  process.env.TEST_DATABASE_URL ?? "postgres://steadfast:steadfast@localhost:5433/steadfast_test";

export async function testPool(): Promise<Pool> {
  const pool = createPool(TEST_DATABASE_URL, 20);
  await migrate(pool);
  return pool;
}

export function uniqueTenant(prefix = "t"): string {
  return `${prefix}-${randomUUID().slice(0, 8)}`;
}
