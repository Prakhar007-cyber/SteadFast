/**
 * engine/worker.ts
 * A worker claims tasks from Postgres and runs them. One Worker object runs `concurrency` slot
 * loops (claim -> run -> repeat) plus a maintenance loop that:
 *   - renews the leases of tasks it is holding (proof of life),
 *   - runs the reaper, which frees tasks whose owner stopped renewing (a crashed worker),
 *   - runs extra periodic jobs such as the cron scheduler.
 *
 * Crash simulation: if a CrashHook throws SimulatedCrash, the worker "dies" on the spot. It stops
 * every loop and deliberately does NOT release its leases or run cleanup, exactly like a process
 * killed with SIGKILL. Recovery then has to come from lease expiry + another worker.
 *
 * Graceful shutdown: stop() stops claiming new work and waits for in-flight tasks to finish.
 */
import { randomUUID } from "node:crypto";
import { LeaseLostError, SimulatedCrash } from "../core/errors.ts";
import { noCrashes, type CrashHook } from "../core/crashPoints.ts";
import type { Registry } from "../core/types.ts";
import type { Pool } from "../db/pool.ts";
import { runActivityTask } from "./activityTask.ts";
import { Metrics } from "./metrics.ts";
import {
  ALL_TASK_KINDS,
  claimTask,
  reapExpiredLeases,
  releaseTask,
  renewLeases,
  type TaskKind,
  type TaskRow,
} from "./queue.ts";
import { runTimerTask } from "./timerTask.ts";
import { runWorkflowTask } from "./workflowTask.ts";

/** Everything a task handler needs. Built once per worker. */
export interface TaskDeps {
  pool: Pool;
  registry: Registry;
  workerId: string;
  leaseMs: number;
  timerScale: number;
  crash: CrashHook;
  metrics: Metrics;
  log?: (msg: string) => void;
}

export interface WorkerOptions {
  pool: Pool;
  registry: Registry;
  workerId?: string;
  concurrency?: number;
  leaseMs?: number;
  pollMs?: number;
  /** Only claim tasks of this tenant: an exact id, or a LIKE pattern such as "acme-%" (null = all). */
  tenantId?: string | null;
  kinds?: TaskKind[];
  timerScale?: number;
  defaultTenantLimit?: number;
  crashHook?: CrashHook;
  metrics?: Metrics;
  reaperIntervalMs?: number;
  /** Extra periodic jobs (e.g. the cron scheduler), run from the maintenance loop. */
  periodic?: Array<() => Promise<unknown>>;
  log?: (msg: string) => void;
}

const sleep = (ms: number) => new Promise((r) => setTimeout(r, ms));

export class Worker {
  readonly id: string;
  /** True after a simulated crash. A dead worker never does anything again. */
  dead = false;
  private running = false;
  private readonly inFlight = new Map<string, TaskRow>();
  private loops: Promise<void>[] = [];
  private maintenanceTimer: NodeJS.Timeout | undefined;
  private lastReap = 0;
  private maintaining = false;
  private readonly deps: TaskDeps;
  private readonly o: Required<Omit<WorkerOptions, "workerId" | "log" | "metrics" | "crashHook">>;

  constructor(opts: WorkerOptions) {
    this.id = opts.workerId ?? `worker-${randomUUID().slice(0, 8)}`;
    this.o = {
      pool: opts.pool,
      registry: opts.registry,
      concurrency: opts.concurrency ?? 4,
      leaseMs: opts.leaseMs ?? 30_000,
      pollMs: opts.pollMs ?? 100,
      tenantId: opts.tenantId ?? null,
      kinds: opts.kinds ?? ALL_TASK_KINDS,
      timerScale: opts.timerScale ?? 1,
      defaultTenantLimit: opts.defaultTenantLimit ?? 100,
      reaperIntervalMs: opts.reaperIntervalMs ?? 1_000,
      periodic: opts.periodic ?? [],
    };
    const userHook = opts.crashHook ?? noCrashes;
    this.deps = {
      pool: opts.pool,
      registry: opts.registry,
      workerId: this.id,
      leaseMs: this.o.leaseMs,
      timerScale: this.o.timerScale,
      metrics: opts.metrics ?? new Metrics(),
      log: opts.log,
      // Once dead, every later crash point throws too, so no other slot can make progress.
      crash: (info) => {
        if (this.dead) throw new SimulatedCrash("worker already crashed");
        userHook(info);
      },
    };
  }

  get metrics(): Metrics {
    return this.deps.metrics;
  }

  start(): this {
    if (this.running || this.dead) return this;
    this.running = true;
    for (let i = 0; i < this.o.concurrency; i++) this.loops.push(this.slotLoop());
    const every = Math.max(100, Math.min(this.o.leaseMs / 3, this.o.reaperIntervalMs));
    this.maintenanceTimer = setInterval(() => void this.maintain(), every);
    return this;
  }

  /** Graceful shutdown: no new claims; wait (up to timeoutMs) for in-flight tasks to finish. */
  async stop(timeoutMs = 10_000): Promise<void> {
    this.running = false;
    await Promise.race([Promise.all(this.loops), sleep(timeoutMs)]);
    clearInterval(this.maintenanceTimer);
  }

  private async slotLoop(): Promise<void> {
    while (this.running) {
      let task: TaskRow | null;
      try {
        task = await claimTask(this.o.pool, {
          workerId: this.id,
          leaseMs: this.o.leaseMs,
          kinds: this.o.kinds,
          tenantId: this.o.tenantId,
          defaultTenantLimit: this.o.defaultTenantLimit,
        });
      } catch (err) {
        if (!this.running) break;
        this.deps.log?.(`claim failed: ${(err as Error).message}`);
        await sleep(this.o.pollMs * 5);
        continue;
      }
      if (!task) {
        await sleep(this.o.pollMs);
        continue;
      }
      this.deps.metrics.recordScheduleToStart(task.schedule_to_start_ms);
      this.inFlight.set(task.task_id, task);
      try {
        await this.dispatch(task);
      } catch (err) {
        if (err instanceof SimulatedCrash) {
          this.die();
          return;
        }
        if (!(err instanceof LeaseLostError))
          this.deps.log?.(`task ${task.task_id} (${task.kind}) error: ${(err as Error).stack}`);
        await releaseTask(this.o.pool, task, this.id, 1_000).catch(() => undefined);
      } finally {
        if (!this.dead) this.inFlight.delete(task.task_id);
      }
    }
  }

  private dispatch(task: TaskRow): Promise<void> {
    switch (task.kind) {
      case "workflow_task":
        return runWorkflowTask(this.deps, task);
      case "activity_task":
        return runActivityTask(this.deps, task);
      case "timer":
        return runTimerTask(this.deps, task);
    }
  }

  /** Simulated SIGKILL: stop everything, keep leases (they will expire), skip cleanup. */
  private die(): void {
    if (this.dead) return;
    this.dead = true;
    this.running = false;
    clearInterval(this.maintenanceTimer);
    this.deps.metrics.workerCrashes++;
    this.deps.log?.(`worker ${this.id} crashed (simulated)`);
  }

  private async maintain(): Promise<void> {
    if (this.dead || this.maintaining) return;
    this.maintaining = true;
    try {
      await renewLeases(this.o.pool, this.id, [...this.inFlight.keys()], this.o.leaseMs);
      if (Date.now() - this.lastReap >= this.o.reaperIntervalMs) {
        this.lastReap = Date.now();
        const reaped = await reapExpiredLeases(this.o.pool);
        if (reaped > 0) this.deps.log?.(`reaper freed ${reaped} expired lease(s)`);
      }
      if (this.running) for (const job of this.o.periodic) await job();
    } catch (err) {
      if (this.running) this.deps.log?.(`maintenance error: ${(err as Error).message}`);
    } finally {
      this.maintaining = false;
    }
  }
}
