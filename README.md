# Steadfast

A durable workflow engine for TypeScript that runs on nothing but PostgreSQL, plus five developer tools
that check whether your workflows are actually crash-safe.

You write a workflow as an ordinary `async` function. Steadfast records every step in an append-only
history. If a worker dies at any point, another worker **replays the function against that history** and
continues where it stopped, without redoing finished work.

```ts
export async function orderWorkflow(ctx: WorkflowContext, input: Order) {
  const stock = await ctx.activity("reserveStock", { sku: input.sku });
  ctx.onFailure(() => ctx.activity("releaseStock", { sku: input.sku })); // saga
  const [payment, fraud] = await Promise.all([
    ctx.activity("chargeCard", { amount: input.amount }),
    ctx.activity("fraudCheck", { user: input.userId }),
  ]);
  if (fraud.risky) {
    const approval = await ctx.waitForSignal("manualApproval", { timeoutMs: 60_000 });
    if (!approval) throw new WorkflowError("Not approved");
  }
  await ctx.sleep(10_000); // durable timer
  const child = await ctx.childWorkflow("shipmentWorkflow", { orderId: input.id });
  return { stock, payment, child };
}
```

**Where the idea comes from.** Deterministic replay of workflow code against an event history is the
model popularised by Temporal (and before it, Azure Durable Functions and Cadence). The core engine
here is my own implementation of that known idea, built to understand it. What I designed myself are the
five tools in [Original features](#original-features); [docs/ORIGINALITY.md](docs/ORIGINALITY.md)
compares each one honestly with what existing systems already offer.

## Contents

- [Quickstart](#quickstart) · [Architecture](#architecture) · [Original features](#original-features)
- [API](#rest-api) · [CLI](#cli) · [Embedded mode](#embedded-mode-and-operational-footprint)
- [Guarantees](#guarantees-stated-honestly) · [Measured numbers](#measured-numbers) · [Trade-offs and limitations](#trade-offs-and-limitations) · [Decisions](#decisions-made-for-ambiguous-requirements)
- Deeper docs: [REPLAY_EXPLAINED](docs/REPLAY_EXPLAINED.md) · [FILES](docs/FILES.md) · [ORIGINALITY](docs/ORIGINALITY.md) · [INTERVIEW](docs/INTERVIEW.md) · [benchmarks](docs/benchmarks.md)

## Quickstart

Requirements: Node.js 20+, Docker.

```bash
docker compose up -d        # Postgres 16 on localhost:5433 (5433 so it never clashes with a local 5432)
npm install
npm test                    # 83 tests: unit + integration against real Postgres
npm run dev                 # REST API on :3000 with an in-process worker
```

Then open **http://localhost:3000** for the read-only dashboard (see [Dashboard](#dashboard)).

```bash
# start an order, watch it, explain it
curl -s -X POST localhost:3000/workflows/orderWorkflow/runs \
  -H "content-type: application/json" -H "Idempotency-Key: order-1" \
  -d '{"input":{"id":"o-1","sku":"lamp","amount":42,"userId":"alice","inject":{"chargeCard":{"failAttempts":2}}}}'
npx steadfast status <runId>
npx steadfast explain <runId>

# the four tools
npx steadfast verify orderWorkflow --input '{"id":"o-1","sku":"lamp","amount":42,"userId":"alice"}'
npx steadfast lint                      # lints src/workflows (exit 1 on errors)
npm run compat-demo                     # check-compat failing, then passing with getVersion
npm run chaos                           # SIGKILL real worker processes under load, then check invariants
npm run bench                           # regenerates docs/benchmarks.md
```

The sample workflows sleep for real durations (10s, 5s). Set `TIMER_SCALE=0.001` to make timers 1000x
faster in local experiments.

## Architecture

```mermaid
flowchart LR
  subgraph App["Your process (API server, CLI, or your own app via createEngine)"]
    API["REST API / CLI / library calls"]
    W1["Worker slots<br/>claim -> run -> record"]
  end
  subgraph PG["PostgreSQL (the only infrastructure)"]
    R[(workflow_runs<br/>status projection)]
    E[(workflow_events<br/>append-only history)]
    T[(tasks<br/>queue + leases)]
    S[(schedules)]
  end
  API -- "start / signal / cancel<br/>(one transaction each)" --> E
  API --> T
  W1 -- "FOR UPDATE SKIP LOCKED + lease" --> T
  W1 -- "workflow task: load history, replay code" --> E
  W1 -- "commit: new events + follow-up tasks + ack, in ONE transaction" --> E
  W1 -- "cron tick (SKIP LOCKED)" --> S
```

**One workflow task**, step by step:

1. A worker claims a `workflow_task` row (`SELECT ... FOR UPDATE SKIP LOCKED`) and gets a lease.
2. It loads the run's history and **replays** the workflow function from the start (`core/replayer.ts`).
   Every `ctx` call gets a command id (1, 2, 3, ...). Commands already in history return their recorded
   result; the first command that is not in history becomes a *new event*, and the function suspends there.
3. In one transaction, it locks the run row, checks the history did not grow meanwhile (otherwise it
   simply re-runs), appends the new events, inserts follow-up tasks (activity, timer, child run), and
   deletes its own task, but only if it still owns the lease.

**Activity tasks** run the side effect outside any transaction, then record `ActivityCompleted` /
`ActivityRetryScheduled` / `ActivityFailed` and wake the workflow in one transaction. **Timers** are just
task rows with a future `run_at`. A **reaper** on every worker frees tasks whose lease expired (dead
worker). Details: [docs/REPLAY_EXPLAINED.md](docs/REPLAY_EXPLAINED.md).

**Features of the core engine:** activities with retry policy (exponential backoff with jitter,
non-retryable errors), start-to-close timeouts, heartbeats (progress visible to the next attempt),
idempotency keys; `Promise.all` parallelism; durable timers; signals with timeout; child workflows
(cancelling a parent cancels children); sagas (compensations run in reverse as durable activities);
versioning with `ctx.getVersion`; cron schedules with no double fire; multi-tenancy with per-tenant
concurrency limits and least-busy-tenant-first fairness; idempotent starts; graceful shutdown;
`ctx.now()` / `ctx.random()` that are deterministic on replay.

## Original features

These five are what I designed and built beyond the core engine. Each is tested
(`tests/integration/verify.test.ts`, `tests/unit/lint.test.ts`, `tests/integration/checkCompat.test.ts`,
`tests/unit/explain.test.ts`, `tests/integration/embedded.test.ts`).

### A. `steadfast verify <workflow>`: exhaustive crash-point verification

The engine calls a `CrashHook` at every transaction boundary: before and after each commit, and between
running an activity and recording its result (`core/crashPoints.ts`, a no-op in production). `verify`
runs the workflow once to learn its sequence of crash points, then for **each** point starts a fresh run,
kills the worker exactly there (no cleanup, lease kept, like SIGKILL), starts a new worker, and checks:

- final status and output equal the crash-free run;
- every history (root and child) is seq 1..n with no gaps or duplicates;
- no activity result, timer or child result was recorded twice; each compensation completed at most once;
- no orphaned tasks remain.

It reports extra side-effect executions per point, which shows at-least-once behaviour. Exit code 1 on any
violation. Example output (orderWorkflow, abridged; full table has 55 rows):

```
#   crash point                step          outcome    extra executions  crash->done  result
4   activity.beforeExecute     reserveStock  recovered  0                 1.1s         PASS
5   activity.afterExecute      reserveStock  recovered  +1                997ms        PASS
6   activity.beforeCommit      reserveStock  recovered  +1                1.1s         PASS
7   activity.afterCommit       reserveStock  recovered  0                 672ms        PASS
...
55/55 crash points: worker killed there, a new worker recovered the run.
Side effects re-executed after 12 of them (at-least-once execution); every result was recorded exactly once.
PASS: all invariants held at every crash point (14.5s total).
```

It also catches real bugs: a workflow whose activity is not idempotent (its result depends on how many
times it ran) fails at exactly `activity.afterExecute` and `activity.beforeCommit` (covered by a test).

### B. `steadfast lint`: compile-time determinism checker

Uses the TypeScript compiler API to scan files that contain a workflow (a function with a
`WorkflowContext` parameter). Ten rules: `Date.now`/`performance.now`, `new Date()`, `Math.random`,
`randomUUID`/`crypto.*` randomness, `setTimeout`/`setInterval`/`setImmediate`, `fetch`/`XMLHttpRequest`/
`WebSocket`, `process.env`, I/O Node built-ins (`fs`, `http`, `child_process`, ...), imports not on an
allowlist (`steadfast.lint.json`), and iteration over a `Set`/`Map` built from a non-deterministic source.
Each finding has `file:line:col` and a fix (`ctx.now()`, `ctx.random()`, `ctx.sleep()`, or "move it into
an activity"). Exits 1 on errors, so it can gate CI.

```
lint-samples\badLintSamples.ts:17:16  error    no-math-random  Math.random() returns different values on replay
    fix: use ctx.random()
```

### C. `steadfast check-compat`: deploy gate using real histories

Loads up to N recent runs (in-flight first) from Postgres and replays each against the **new** code. Replay
is a pure function, so this is a dry run with no side effects and no writes. Every run that would throw
`NonDeterminismError` is reported with the first diverging event, what the new code does instead, and a
ready-to-paste `ctx.getVersion` snippet. `npm run compat-demo` shows the whole loop: a naive change fails
the gate for the 2 runs whose history passed the change point (the in-flight run that has not reached it
is correctly judged safe), the `getVersion` version passes, and the in-flight run then finishes on new code.

### D. `steadfast explain <runId>`: human-readable run explainer

Builds a step model from the raw history (activities, timers, signal waits, children, compensations), works
out causality (which completion caused each step to be scheduled), and from that the critical path. Prints a
waterfall (work vs waiting per step) and a plain-English story:

```
*#3 chargeCard       |    ░█░░░░░░░█░░░░░░░░░██                       | 502ms
3. chargeCard failed twice (UpstreamTimeout), succeeded on the third attempt after 260ms of backoff
   (22ms working, 480ms waiting); this step was on the critical path (41% of total time).
Critical path: reserveStock -> chargeCard -> sleep(10000ms) -> shipmentWorkflow (81% of total time; ...)
```

### E. Embedded zero-infrastructure mode

```ts
import { createEngine } from "steadfast";
const engine = await createEngine({ connectionString, workflows, activities }); // migrates (advisory-locked)
engine.startWorker();
const { runId } = await engine.start("signupWorkflow", { email }, { idempotencyKey });
```

See [examples/embedded-app](examples/embedded-app) (an Express app) and the footprint comparison below.
A test boots three engines at the same time on an **empty** database: migrations run exactly once and all
three share the work.

## REST API

All bodies are validated with Zod. Every error has one shape:
`{"error": {"code": "VALIDATION|NOT_FOUND|CONFLICT|INTERNAL", "message": "...", "details"?: [...]}}`.
Tenant comes from `X-Tenant-Id` (default `default`).

| Method & path | Purpose |
|---|---|
| `POST /workflows/:type/runs` | start; body `{input}`; honours `Idempotency-Key` (201 new, 200 existing) |
| `GET /runs?status=&type=&limit=` | list runs of the tenant |
| `GET /runs/:id` · `GET /runs/:id/history` | status/result · full event history |
| `GET /runs/:id/explain` | explain model (steps, attempts, critical path), plain-English story, described events (used by the dashboard) |
| `GET /` | the read-only dashboard |
| `POST /runs/:id/signals/:name` | deliver a signal; body `{payload}` |
| `POST /runs/:id/cancel` | cancel (cascades to children) |
| `POST /runs/:id/retry` | start a new run with the same input, linked by `retry_of` |
| `GET/POST /schedules`, `PATCH/DELETE /schedules/:id` | cron schedules CRUD |
| `GET /health` · `GET /metrics` | DB ping · queue depth, leased, running, completed, failed, retries, replays, p50/p99 schedule-to-start and workflow latency |

```bash
curl -s -X POST localhost:3000/runs/<runId>/signals/manualApproval -H "content-type: application/json" -d '{"payload":{"approved":true}}'
curl -s localhost:3000/metrics
```

## Dashboard

`npm run dev` also serves a small read-only dashboard at **http://localhost:3000** (`public/dashboard`:
plain HTML, CSS and JS, no framework, no build step). It refreshes every 2 seconds and shows:

- metric tiles from `/metrics` (running, completed, failed, queue depth, leased tasks, schedule-to-start, retries);
- the run list, filterable by status, workflow type and tenant;
- for a selected run: a timeline drawn from the `explain` model (attempts, failed attempts, queue and
  backoff time, timers and signal waits, child runs as links, critical path highlighted), the same
  plain-English story as `steadfast explain`, input / result / error, a "blocked" banner when a run hits a
  `NonDeterminismError`, and the full event history.

It only reads, using the routes above plus `GET /runs/:id/explain`. Starting, signalling and cancelling
stay in the API and CLI. The original brief said "no web UI"; this page was added afterwards on request and
is deliberately thin. It has no authentication, like the API.

## CLI

`npx steadfast <command>` (talks to Postgres directly, no server needed):
`start`, `status`, `history`, `list`, `signal`, `cancel`, `retry`, `schedules list|add|remove|enable|disable`,
`worker`, `verify`, `lint`, `check-compat`, `explain`. `--workflows <module.ts>` points any command at
another module exporting `{ workflows, activities }`, which is how `check-compat` checks code that is
not deployed yet. `npx steadfast --help` lists all options.

## Embedded mode and operational footprint

| | Steadfast (embedded) | A server-based engine (for example a Temporal deployment) |
|---|---|---|
| Processes you run | your app (each instance is also a worker) | your app + workers + the engine's server services (Temporal: frontend, history, matching, internal worker), unless you use a managed cloud offering |
| Storage | the Postgres you already have (4 tables + 1 demo table) | a database for the engine (Cassandra, MySQL or Postgres for Temporal), optionally Elasticsearch for visibility |
| Upgrades | `npm update` + automatic migrations | upgrade the cluster as its own service |
| What you give up | scale, multi-language SDKs, a web UI, mature tooling, years of production hardening | (that is what the extra operations buy) |

This is not a claim that Steadfast replaces a server-based engine. It shows the operational cost of the
simplest durable-execution setup for a small Node app. Library-style durable execution on Postgres
also exists elsewhere (DBOS Transact is a good example); see docs/ORIGINALITY.md.

## Guarantees, stated honestly

- **Activities execute at least once.** A worker that dies after the side effect but before committing
  (`activity.afterExecute`) means the activity runs again. Handlers receive
  `idempotencyKey = runId:cmdId:attempt` (stable across crash re-runs) to dedupe downstream.
- **Results are recorded exactly once.** The result append and the task delete are one transaction, and
  the delete only matches if the worker still owns the lease. `verify` and the chaos test check this.
- **Workflow code must be deterministic.** `steadfast lint` catches common mistakes at build time; replay
  detects the rest at runtime with a `NonDeterminismError`. That error **blocks** the run (retried every
  10s, reason in `last_error`) instead of failing it, so a fixed deploy can resume it.
- Exact per-tenant limits only for tenants with an explicit limit (`setTenantLimit`). The default limit is
  a soft guard (see trade-offs).

## Measured numbers

All measured on a 12th Gen Intel i3-1215U laptop (8 logical cores, 16 GB, Windows 11) with Postgres 16 in
Docker Desktop on the same machine. Full raw output and method: [docs/benchmarks.md](docs/benchmarks.md).

| What | Result |
|---|---|
| Throughput, 3-activity workflow, 1 / 2 / 4 worker processes | 28 / 42 / 52 workflows/s (varies about +-30% between runs on this laptop) |
| Schedule-to-start latency at 20 workflows/s | p50 9.8 ms, p99 39.8 ms |
| Replay cost, 10 / 100 / 1000-event history | 0.10 / 0.86 / 6.3 ms per full replay |
| Crash recovery (lease 1s / 3s) | mean 1.39 s / 3.07 s (lease expiry + reaper interval) |
| `verify orderWorkflow` (55 crash points) | 9.2 s with 4 parallel scenarios (167 ms/point), 38.1 s sequential |
| Chaos: 3 worker processes, 40 order workflows, 38 SIGKILLs | 40/40 completed with the expected output, 0 invariant violations, 5 side effects re-executed |
| Tests | 82 (unit + integration on real Postgres) |

## Trade-offs and limitations

- **Throughput is modest.** Every task costs a claim transaction plus a result transaction, and every
  workflow task replays the history from the start (no sticky cache). Fine for business workflows, not
  for millions of tasks per second.
- **Full replay on every workflow task.** Cost grows linearly with history length (6 µs/event measured).
  No history caching and no "continue-as-new" for very long-running workflows.
- **Polling, not push.** Idle workers poll every `POLL_MS` (100 ms default). `LISTEN/NOTIFY` would cut
  latency; I kept it simple.
- **Default tenant limit is soft.** Explicit limits are exact (advisory lock + recount); the default limit
  can be exceeded by at most the number of workers claiming at the same instant. Doing the exact check for
  everyone serialised all claims of a busy tenant (measured: 19 vs 28 workflows/s with one process).
- **Activity timeouts cannot kill JavaScript.** On timeout the attempt is recorded as failed and the
  `AbortSignal` fires; a handler that ignores the signal keeps running in the background.
- **Cancellation is hard cancel.** Compensations do not run on cancel; running activities finish but their
  results are discarded.
- **The linter is syntactic** (no type checker): aliasing such as `const r = Math.random; r()` is not caught,
  and only files containing a workflow function are scanned (helpers imported from other files are not).
- **`verify` simulates crashes in-process**, one crash per run, at the engine's own crash points. It does not
  test torn writes, network partitions, clock skew, or two crashes in one run. The chaos script covers real
  process kills, but randomly rather than exhaustively.
- **`explain`'s causality is inferred** from event order ("the latest completion before this step was
  scheduled"). It is right for sequential and `Promise.all` code; for code that reacts to several things
  at once it can attribute a step to the wrong cause.
- Only a thin read-only dashboard (no actions from the UI), no multi-language SDKs, no authentication on the REST API or dashboard, no history archival.

## Decisions made for ambiguous requirements

| Topic | Decision |
|---|---|
| Postgres port | 5433, because this machine already runs a Postgres on 5432 |
| TypeScript version | pinned to 5.9: TypeScript 7 is the native compiler and does not ship the JS compiler API the linter uses |
| Build step | none; sources run with `tsx` (`bin/steadfast.mjs` registers it) |
| `ctx.now()` / `ctx.random()` | `now()` = timestamp of the history event being replayed; `random()` = PRNG seeded from a value recorded in `WorkflowStarted`. No extra events needed |
| `getVersion` | does not consume a command id (adding it never shifts later ids); returns 0 for code paths recorded before the change |
| Signal wait without timeout | writes no event; with a timeout it records a `TimerStarted` (purpose `signalTimeout`) |
| Crash re-runs | keep the same attempt number, so the idempotency key is stable across crashes |
| Non-determinism | blocks the run with backoff instead of failing it |
| Parent closes while children run | children are cancelled (terminate policy) |
| `retry-failed` | starts a new run with the same input (`retry_of` link) rather than rewinding history |
| Missed cron fires after downtime | fire once on recovery, then jump to the next future time; cron in UTC; `@every 30s` also supported |
| Metrics format | JSON (no Prometheus dependency) |
| Concurrent appends | optimistic: a workflow task whose history grew while it replayed discards its decision and re-runs |
| Web UI | the brief said none; a read-only dashboard was added later on request, served by the same Express app, with no framework or build step |
| Demo-only table | `fake_activity_log` (in the migration) lets the chaos test count executions across processes |

## Project layout

`src/core` (pure: events, replay, retry, cron, crash points) · `src/engine` (Postgres: event store, queue,
workers, runs, scheduler, metrics, `createEngine`) · `src/api` · `src/cli` · `src/tools` (verify, lint,
check-compat, explain) · `src/workflows` + `src/activities` (samples) · `examples/embedded-app` ·
`scripts` (chaos, bench, compat demo) · `public/dashboard` (read-only web page) · `tests` · `lint-samples`. Every file is explained in
[docs/FILES.md](docs/FILES.md).
