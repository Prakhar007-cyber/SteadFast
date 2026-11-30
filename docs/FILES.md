# Every file, in plain English

Read in this order if you are new: `core/events.ts` -> `core/replayState.ts` + `core/context.ts` ->
`core/replayer.ts` -> `engine/queue.ts` -> `engine/workflowTask.ts` -> `engine/activityTask.ts` -> `tools/verify.ts`.

Arrows show who calls whom. "Pure" means no database and no clock: given the same input, same output.

## Database and configuration

| File | What it does | Key functions | Connections |
|---|---|---|---|
| `migrations/001_init.sql` | The whole schema: `tenants`, `workflow_runs` (status projection), `workflow_events` (append-only history, PK `(run_id, seq)`, trigger forbids UPDATE/DELETE), `tasks` (queue + leases; unique indexes allow one workflow task per run and one task per command), `schedules`, `fake_activity_log` (demo only). | n/a | applied by `db/migrate.ts` |
| `src/config.ts` | Reads env vars, validates with Zod, fails loudly on typos. | `loadConfig()` | used by server, CLI, scripts |
| `src/db/pool.ts` | Creates the `pg` pool and runs functions in a transaction (rollback on any throw, including simulated crashes). | `createPool()`, `withTx()` | used by everything that writes |
| `src/db/migrate.ts` | Applies `migrations/*.sql` once each, under a Postgres advisory lock so several app instances can start at the same time. | `migrate()` | `engine.ts` calls it at startup |

## Core (pure logic, no database)

| File | What it does | Key functions | Connections |
|---|---|---|---|
| `src/core/events.ts` | The 18 event types and their payloads, as a TypeScript discriminated union. Explains `seq` (position in history) vs `cmdId` (command id from code order). | `COMMAND_EVENT_TYPES`, `describeEvent()` | imported everywhere |
| `src/core/errors.ts` | Errors with meaning: `WorkflowError`, `NonRetryableError`, `ActivityFailure`, `ChildWorkflowFailure`, `NonDeterminismError` (with a readable "history says X, code does Y" message), `SimulatedCrash`, `LeaseLostError`. | `toErrorInfo()` | replay, tasks, tools |
| `src/core/types.ts` | Public types: `WorkflowFn`, `ActivityFn`, `ActivityContext` (idempotency key, heartbeat, abort signal), `Registry`. | n/a | users' code |
| `src/core/retry.ts` | Activity options defaults, exponential backoff with +-20% jitter, retry decision. Pure. | `resolveActivityOptions()`, `backoffDelayMs()`, `shouldRetry()` | `context.ts`, `activityTask.ts` |
| `src/core/replayState.ts` | The bookkeeping half of `ctx`: hands out command ids, matches them against recorded commands (or queues new ones), settles promises when results are applied, buffers signals, raises `NonDeterminismError`. | `issue()`, `apply()`, `promiseFor()`, `checkAllRecordedCommandsReissued()` | base class of `WorkflowContext` |
| `src/core/context.ts` | `WorkflowContext`, the `ctx` your workflow uses: `activity`, `sleep`, `waitForSignal`, `childWorkflow`, `onFailure` (saga), `now`, `random`, `getVersion`, `log`; runs compensations in reverse. | `runCompensations()`, `getVersion()` | created by `replayer.ts` |
| `src/core/replayer.ts` | Runs a workflow function against a history: start the code, then apply each event in order and let microtasks drain, until history is exhausted. Returns new events, the outcome, or a divergence. Pure, so workers, `check-compat` and tests share it. | `replay()` | `workflowTask.ts`, `checkCompat.ts`, tests, bench |
| `src/core/crashPoints.ts` | Names the 9 places where a crash matters (transaction boundaries, side-effect-before-record) and the `CrashHook` type. No-op in production. | `CRASH_POINTS`, `noCrashes` | called by the 3 task handlers; used by `verify` |
| `src/core/cron.ts` | Minimal 5-field cron parser (UTC) plus `@every 30s`. | `parseCron()`, `nextFireTime()` | `scheduler.ts` |

## Engine (Postgres-backed)

| File | What it does | Key functions | Connections |
|---|---|---|---|
| `src/engine/eventStore.ts` | Loads histories, locks a run row (`FOR UPDATE`), appends events with `seq = last_seq + 1` under that lock. Documents the parent-before-child lock order that prevents deadlocks. | `loadHistory()`, `lockRun()`, `appendEvents()` | all writers |
| `src/engine/queue.ts` | The task queue: insert (duplicates ignored), claim with `SKIP LOCKED` + lease (exact per-tenant limit via advisory lock when configured; least-busy tenant first), complete only if the lease is still ours, release, reschedule for retry, renew leases, heartbeat, reap expired leases. | `claimTask()`, `completeTask()`, `reapExpiredLeases()` | `worker.ts`, task handlers |
| `src/engine/runs.ts` | Run lifecycle: create (with idempotency key), close (notify parent, cancel children), cancel (cascading), signal, retry-failed, list. | `startWorkflow()`, `closeRun()`, `cancelRun()`, `signalRun()` | `engine.ts`, `workflowTask.ts` |
| `src/engine/workflowTask.ts` | One workflow task: load history, replay, then in one transaction re-check history did not grow, append new events, create activity/timer tasks and child runs, close the run if finished, delete the task. Blocks (not fails) runs with non-determinism. | `runWorkflowTask()` | dispatched by `worker.ts` |
| `src/engine/activityTask.ts` | One activity attempt: run handler with timeout and `AbortSignal`, then in one transaction record completed / retry-scheduled / failed and wake the workflow. Explains at-least-once execution vs exactly-once recording. | `runActivityTask()` | dispatched by `worker.ts` |
| `src/engine/timerTask.ts` | A due timer: append `TimerFired`, wake the workflow, delete the task, one transaction. | `runTimerTask()` | dispatched by `worker.ts` |
| `src/engine/worker.ts` | Slot loops (claim, run, repeat), maintenance loop (lease renewal, reaper, cron tick), simulated death on `SimulatedCrash` (keeps leases, no cleanup), graceful `stop()`. | `Worker.start()`, `Worker.stop()` | created by `engine.ts` |
| `src/engine/scheduler.ts` | Cron schedules CRUD and `tickSchedules()`: due rows claimed with `SKIP LOCKED`, run started with idempotency key `schedule:<id>:<time>`, `next_run_at` advanced in the same transaction. | `tickSchedules()` | worker maintenance loop |
| `src/engine/metrics.ts` | In-process counters and latency samples (p50/p99), plus global counts from SQL. | `Metrics`, `dbMetrics()` | `/metrics` |
| `src/engine/engine.ts` | `createEngine()`: the library entry point (embedded mode). Migrates, then exposes start/signal/cancel/history/list/schedules/startWorker/close. | `createEngine()`, `Engine` | API, CLI, scripts, your app |
| `src/index.ts` | Public exports for library users. | n/a | `examples/embedded-app` |

## API and CLI

| File | What it does | Connections |
|---|---|---|
| `src/api/schemas.ts` | Zod schemas for bodies, queries and the tenant header; `ApiError` and the single error shape. | `routes.ts` |
| `src/api/routes.ts` | Express app around an `Engine`: runs, history, explain, signals, cancel, retry, schedules, health, metrics; serves the dashboard at `/`; maps errors to 400/404/409/500. | `server.ts`, tests |
| `src/api/server.ts` | `npm run dev`: API plus in-process worker, graceful shutdown on SIGINT/SIGTERM. | uses sample workflows |
| `src/cli/index.ts` | `steadfast` command parsing (`node:util` `parseArgs`) and the run/schedule commands. | `tools.ts`, `worker.ts` |
| `src/cli/tools.ts` | Dispatches `verify`, `lint`, `check-compat`, `explain` and formats the verify table. Exit codes gate CI. | `src/tools/*` |
| `src/cli/worker.ts` | `steadfast worker`: a standalone worker process (what chaos kills); `--fake-log-db` logs executions to Postgres. | `engine.ts` |
| `src/cli/registry.ts` | Loads built-in samples or any `--workflows module.ts`. | CLI, tools |
| `src/cli/format.ts` | Aligned tables, ANSI colours (off when not a TTY), duration formatting. | CLI, tools |
| `bin/steadfast.mjs` | `npx steadfast` entry: registers `tsx`, runs the CLI. | |

## Dashboard (read-only web page, served at `/`)

| File | What it does |
|---|---|
| `public/dashboard/index.html` | Page skeleton: metric tiles, filters, run list, detail panel. Loads the files below in order. |
| `public/dashboard/tokens.css` | Colour tokens, light and dark (follows the OS). |
| `public/dashboard/style.css` | Layout: header, tiles, filters, run list, badges. |
| `public/dashboard/detail.css` | Run detail: timeline bars, story, input/output, history table, narrow-screen layout. |
| `public/dashboard/util.js` | Shared state, `h()` element builder (text only, never `innerHTML`), fetch with tenant header, formatting. |
| `public/dashboard/detail.js` | Draws one run from `GET /runs/:id` and `GET /runs/:id/explain`: timeline, critical path, story, history. |
| `public/dashboard/app.js` | Metrics, run list and filters, `#/runs/<id>` selection, 2-second polling. |

## Original tools

| File | What it does | Key functions |
|---|---|---|
| `src/tools/verify.ts` | Feature A. Baseline run records crash points; one fresh run per point with a worker killed there and a healthy worker recovering; checks output equality, gap-free histories, no duplicate results, compensations at most once, no orphaned tasks; counts extra executions. | `verifyWorkflow()`, `checkInvariants()`, `historyViolations()` |
| `src/tools/lintRules.ts` | Feature B rules on the TypeScript AST: 10 rule ids, each with a message and a fix; suppression comments. | `checkSourceFile()`, `isWorkflowFile()` |
| `src/tools/lint.ts` | Feature B runner: collects files, applies allowlist config, formats `file:line:col` output. | `lintPaths()`, `formatLint()` |
| `src/tools/checkCompat.ts` | Feature C: replays recent real histories against new code (dry run), reports first divergence and a `getVersion` snippet. | `checkCompat()`, `versionHint()`, `formatCompat()` |
| `src/tools/explainModel.ts` | Feature D model: steps, attempts, backoff, work vs wait, parallel batches, causality, critical path. Pure. | `buildModel()`, `workAndWait()` |
| `src/tools/explain.ts` | Feature D rendering: waterfall + plain-English story + critical path summary. | `explainRun()`, `renderExplanation()` |

## Samples, examples, scripts

| File | What it does |
|---|---|
| `src/activities/fake.ts` | Fake activities with failure injection (`failAttempts`, `permanent`, `delayMs`) and an execution listener for counting side effects. Deterministic results. |
| `src/workflows/order.ts` | The flagship sample: saga, parallel steps, signal with timeout, durable sleep, child workflow. |
| `src/workflows/shipment.ts` | Child workflow: label, timer, flaky courier booking with retries. |
| `src/workflows/onboarding.ts` | Signal with timeout: verify email within a day or send a reminder. |
| `src/workflows/nondeterministic.ts` | Deliberately broken (uses `Math.random()` to branch) to prove replay detects it. Lint-ignored by comment. |
| `src/workflows/index.ts` | Default registry used by server, CLI and scripts. |
| `lint-samples/*.ts` | Lint test fixtures: one file full of marked violations, one clean workflow. Not compiled. |
| `examples/embedded-app/*` | Express app embedding the engine (feature E) with its own signup workflow. |
| `scripts/chaos.ts` | Spawns worker processes, SIGKILLs them at random under load, then checks invariants and counts re-executions. |
| `scripts/bench.ts` + `scripts/bench/workflows.ts` | Measures throughput, latency, replay cost, crash recovery and verify runtime; writes `docs/benchmarks.md`. |
| `scripts/compat-demo.ts` + `scripts/compat-demo/*` | Feature C demo: v1 in production, v2 fails the gate, v3 (with `getVersion`) passes. |

## Tests

`tests/unit/*`: replay, retry, signals, sagas/versioning, cron, lint, explain (no database).
`tests/integration/*`: foundation (event store), workers (retries, timeouts, crash, heartbeat, shutdown),
parallel/signals/children, saga/cancel/version, schedules/tenancy, API, samples, verify, check-compat,
embedded. Helpers in `tests/helpers` give each test its own tenant, so tests never interfere.
