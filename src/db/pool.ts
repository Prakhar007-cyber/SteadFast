/**
 * db/pool.ts
 * Thin helpers around `pg`: create a pool, and run a function inside a transaction.
 * Every state change in Steadfast goes through withTx so that "write events + finish task +
 * enqueue follow-up tasks" either all happen or none happen.
 */
import pg from "pg";

export type Pool = pg.Pool;
export type Tx = pg.PoolClient;
/** Anything we can run a query on: the pool (autocommit) or a transaction client. */
export type Queryable = Pick<pg.Pool, "query">;

export function createPool(connectionString: string, max = 10): Pool {
  const pool = new pg.Pool({ connectionString, max });
  // An idle client losing its connection must not crash the process.
  pool.on("error", (err) => console.error("[steadfast] idle pg client error:", err.message));
  return pool;
}

/**
 * Runs `fn` in BEGIN ... COMMIT. Any throw (including a simulated crash) rolls back,
 * which is exactly what a real crash would do: uncommitted work disappears.
 */
export async function withTx<T>(pool: Pool, fn: (tx: Tx) => Promise<T>): Promise<T> {
  const client = await pool.connect();
  try {
    await client.query("BEGIN");
    const result = await fn(client);
    await client.query("COMMIT");
    return result;
  } catch (err) {
    await client.query("ROLLBACK").catch(() => undefined);
    throw err;
  } finally {
    client.release();
  }
}
