# Deterministic replay, explained from zero

This walks through one small workflow, event by event, including two crashes. If you understand this
page you understand the engine.

## The workflow

```ts
async function welcome(ctx: WorkflowContext, name: string) {
  const user = await ctx.activity("loadUser", name); // command #1
  await ctx.sleep(60_000);                            // command #2
  await ctx.activity("sendEmail", user.email);        // command #3
  return "sent";
}
```

Two ideas carry everything:

1. **Workflow code never does side effects itself.** It asks `ctx` to do them. `ctx` gives each request a
   *command id* in call order: the first `ctx` call is #1, the second #2, and so on.
2. **The history is the truth.** Every fact is an event appended to `workflow_events`, numbered by `seq`.
   Nothing is ever updated or deleted (a database trigger enforces this).

## Step by step

### 1. Start

`POST /workflows/welcome/runs` inserts the run, event `seq 1`, and one `workflow_task`, in one transaction:

| seq | event | payload |
|---|---|---|
| 1 | WorkflowStarted | input "ana", randomSeed 1234567 |

### 2. First workflow task

A worker claims the task and **runs the function from the top** against the history.

- `ctx.activity("loadUser")` gets command id **#1**. History has no command #1, so this is new ground:
  `ctx` adds `ActivityScheduled #1` to its list of new events and returns a promise that **never resolves
  during this task**. The function is now stuck at its first `await`: it has *suspended*.
- The replayer sees there are no more history events to feed in, so it stops and hands back the new events.

One transaction then writes:

| seq | event | payload |
|---|---|---|
| 2 | ActivityScheduled | cmdId 1, name loadUser |

plus an `activity_task` row for command #1, and deletes the workflow task.

### 3. The activity runs

A worker claims the activity task, calls `loadUser("ana", ctx)` (the real side effect, maybe an HTTP call),
then in one transaction appends the result, deletes the activity task and enqueues a new workflow task:

| seq | event | payload |
|---|---|---|
| 3 | ActivityCompleted | cmdId 1, result {email: "ana@x.com"}, attempt 1 |

### 4. Second workflow task: the first real replay

The function runs **from the top again**. This is the part that surprises people.

- `ctx.activity("loadUser")` gets command id #1 again (same code, same order). History *does* have command
  #1, and it is an `ActivityScheduled` named `loadUser`, so it matches. `ctx` returns a pending promise.
- The replayer now feeds history events in order. `seq 3` is the result of #1, so that promise resolves with
  `{email: "ana@x.com"}`. `loadUser` is **not** called again. Its result comes from history.
- The code continues: `ctx.sleep(60_000)` gets #2. Not in history, so it is new: `TimerStarted #2`.
  The function suspends again.

| seq | event | payload |
|---|---|---|
| 4 | TimerStarted | cmdId 2, durationMs 60000 |

The timer is a row in `tasks` with `run_at = now + 60s`. Nothing is kept in memory, so a timer survives
any number of restarts.

### 5. The timer fires

60 seconds later a worker claims the timer row and appends:

| seq | event | payload |
|---|---|---|
| 5 | TimerFired | cmdId 2 |

### 6. Crash number one: during a workflow task

Worker A claims the next workflow task, replays (#1 from history, #2 resolves from `seq 5`), reaches
`sendEmail` (#3, new), writes `ActivityScheduled #3` **inside its transaction**, and then the machine
loses power before `COMMIT`.

What survives? Nothing from worker A. Postgres rolls back uncommitted transactions, so the history is still
exactly seq 1-5. The task row is still there, but leased to dead worker A.

Worker A stops renewing its lease. After the lease expires (30 s by default), the **reaper** on any live
worker clears it. Worker B claims the task, replays the **same history** with the **same code**, reaches the
**same decision**, and commits:

| seq | event | payload |
|---|---|---|
| 6 | ActivityScheduled | cmdId 3, name sendEmail |

This is why determinism matters: worker B's decision must equal worker A's, because worker A's decision may
or may not have been recorded. Replay guarantees that only if the code makes the same choices given the same
history. Hence `ctx.now()` instead of `Date.now()` and `ctx.random()` instead of `Math.random()`.

### 7. Crash number two: after a side effect

Worker C runs `sendEmail`. The email **is sent**. Then worker C dies before recording the result.

The history has no `ActivityCompleted #3`, and the activity task is still leased to C. After lease expiry,
worker D runs `sendEmail` **again**. This is the honest limit of any system like this: **activities run at
least once**. To make the second send harmless, the handler receives
`ctx.idempotencyKey = "<runId>:3:1"`. It is the same key both times (a crash re-run keeps the attempt
number), so the email provider can drop the duplicate.

Recording, on the other hand, happens **exactly once**: D appends the result and deletes the task in one
transaction, and the delete only succeeds if D still owns the lease. If a slow, not-actually-dead C woke up
and tried to record too, its delete would match no row (`LeaseLostError`) and its transaction would roll back.

| seq | event | payload |
|---|---|---|
| 7 | ActivityCompleted | cmdId 3, attempt 1 |
| 8 | WorkflowCompleted | result "sent" |

`steadfast verify welcome` does exactly these experiments automatically, for every crash point in the
workflow, and checks the results.

## What "non-deterministic" looks like

Suppose someone changes the code while this run is waiting on its timer:

```ts
const user = await ctx.activity("loadUser", name);
await ctx.activity("checkConsent", user.id);   // NEW, now command #2
await ctx.sleep(60_000);                        // now command #3
```

On the next replay, command #2 is `activity "checkConsent"`, but history says command #2 is
`TimerStarted`. The engine refuses to guess and raises:

```
Non-determinism in run ... at command #2: history has TimerStarted #2 (sleep) (event seq 4),
but the code now issues activity "checkConsent". If this change is intentional, wrap it in
ctx.getVersion("<change-id>", 0, 1) so old runs keep the old path.
```

The run is not failed. It stays `running` with the message in `last_error`, retrying every 10 s, so a fixed
deploy picks it up. The fix:

```ts
const user = await ctx.activity("loadUser", name);
if (ctx.getVersion("consent-check", 0, 1) === 1) {
  await ctx.activity("checkConsent", user.id);  // only runs that reach here after the deploy
}
await ctx.sleep(60_000);
```

`getVersion` returns 0 while replaying history written before the change, and records a `VersionMarker`
with 1 for new executions. It deliberately does **not** take a command id, so adding it never shifts the ids
of the commands after it. `steadfast check-compat` replays real recorded runs against your new code
**before** you deploy, so you find this out in CI rather than in production.

## Why "drain microtasks" works

The replayer feeds one history event, then waits for one `setImmediate` before feeding the next. Workflow
code may only `await` promises created by `ctx` (the linter enforces this), and those are resolved
synchronously by the replayer. Promise callbacks run as microtasks, and Node runs every queued microtask
before any `setImmediate` callback. So one `setImmediate` is enough for the code to run as far as it can
with the information it has, in exactly the order the events really happened.
