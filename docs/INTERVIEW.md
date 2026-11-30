# 25 likely interview questions, with honest short answers

**1. What is Steadfast, in one sentence?**
A durable workflow engine: you write a workflow as an async TypeScript function, and if the worker
running it crashes, another worker replays the function against its recorded history and continues
without redoing finished steps. It runs on nothing but PostgreSQL.

**2. Isn't this just a Temporal clone?**
The core is, on purpose: event sourcing plus deterministic replay is Temporal's model, and I say so in
the README. I rebuilt it to understand it. It is much smaller (one Postgres, about 40 files, one language)
and much less capable. What I designed myself are the five tools around it.

**3. What did you build that wasn't in the system you took the idea from?**
`verify` (kills the worker at every commit point of a specific workflow and checks invariants), a
determinism linter on the TypeScript compiler API, `check-compat` (replays real stored histories against
new code before deploy), `explain` (narrative plus critical path from a history) and an embedded library
mode. Similar ideas exist for several of them. Temporal recommends replay testing, and DBOS is a Postgres
library. `docs/ORIGINALITY.md` says exactly how mine differ and where they are weaker.

**4. Explain deterministic replay.**
Every `ctx` call gets a command id from call order. On each workflow task the function runs from the top:
commands already in history return their recorded results, and the first new one is recorded and the
function suspends. Because the code is deterministic, re-running it with the same history reproduces the
same decisions, so any worker can pick up where another died.

**5. Why must workflow code be deterministic, and how do you enforce it?**
A crashed worker's decision may or may not have been committed, and the next worker must make the same one.
Enforcement in two layers: `steadfast lint` statically flags `Date.now`, `Math.random`, timers, I/O and so on,
and at runtime the replayer compares every command with history and raises `NonDeterminismError` on mismatch.

**6. What happens on a NonDeterminismError?**
The run is not failed, because the history is fine and the code is wrong. The task is retried every 10 s with
the reason in `last_error`, so deploying a fix (usually adding `ctx.getVersion`) resumes it.

**7. How does `getVersion` work?**
If the run already recorded a marker for that change id, return it. If replay is still inside history written
before the change existed, return 0 (old path). Otherwise record a `VersionMarker` with the new version.
It does not consume a command id, so inserting it never shifts later ids.

**8. Exactly-once or at-least-once?**
Activities execute at least once: a crash after the side effect but before the commit re-runs it. Results are
recorded exactly once: the append and the task delete share one transaction, and the delete only matches if
the worker still owns the lease. Handlers get an idempotency key, stable across crash re-runs, to make the
re-run harmless downstream.

**9. How does the queue work without Redis?**
A `tasks` table. Workers claim with `SELECT ... FOR UPDATE SKIP LOCKED`, so concurrent workers skip rows others
are claiming instead of blocking, then set a lease. A live worker renews leases; a reaper frees expired ones.

**10. What exactly is in "one transaction"?**
For a workflow task: lock run row, check history did not grow, append new events, insert follow-up tasks or
child runs, close the run if finished, delete the task (only if we own the lease). For an activity: lock run,
append the result, delete or reschedule the task, enqueue a workflow task.

**11. How do you prevent two workers from appending the same seq?**
Every writer locks the run row (`SELECT ... FOR UPDATE`) and uses `last_seq + 1`. The `(run_id, seq)` primary
key is a second safety net. A partial unique index allows only one pending workflow task per run.

**12. What if an activity completes while a workflow task is replaying the same run?**
Optimistic concurrency: at commit, the workflow task checks `last_seq` still equals what it loaded. If not, it
discards its decision and re-queues itself to replay with the newer history.

**13. How long does crash recovery take?**
About the lease duration plus up to one reaper interval. Measured: 1.39 s mean with a 1 s lease and 3.07 s
with a 3 s lease. The default lease is 30 s, a trade-off between fast recovery and false takeovers of slow workers.

**14. How did you test crash safety?**
Three layers. `verify` exhaustively kills the worker at each of the 55 crash points of the order workflow and
checks invariants. A chaos script SIGKILLs real worker processes at random: 38 kills across 40 workflows gave
0 violations, with 5 side effects re-executed. Integration tests cover the individual mechanisms.

**15. How do you know `verify` isn't just always green?**
There is a test with a deliberately non-idempotent activity (it returns how many times it ran). `verify`
fails it at exactly the two points where the side effect happened but was not recorded, and passes everywhere else.

**16. How do durable timers work?**
`ctx.sleep` records `TimerStarted` and inserts a task row with `run_at` in the future. Nothing is in memory.
When due, a worker appends `TimerFired` and wakes the workflow. A test stops all workers while a timer is
pending and starts a new one later.

**17. How do sagas work?**
`ctx.onFailure(fn)` registers an undo step (recorded as a command). If the workflow throws, the registered
functions run in reverse order. They call activities, so compensations are durable and replayable too.
`verify` checks each compensation completes at most once.

**18. How do signals with timeouts stay deterministic?**
A wait with a timeout records a timer. The replayer applies events in history order, so whichever of
`SignalReceived` or `TimerFired` came first in history wins, on every replay. Signals that arrive before the
code waits are buffered.

**19. How is multi-tenancy handled?**
Each task carries a tenant id. A claim only takes a task if its tenant is under its limit, and tenants with
fewer tasks in flight go first (fairness). Explicit limits are exact via a per-tenant advisory lock and a
recount. The default limit is a soft guard, because exact checking for everyone serialised claims and
measurably hurt throughput.

**20. What did the benchmarks show, and what limits throughput?**
28 / 42 / 52 workflows/s with 1 / 2 / 4 worker processes on an 8-core laptop that also hosts Postgres in Docker,
schedule-to-start p99 about 40 ms at 20 workflows/s, replay at about 6 to 10 µs per event. Limits: two
transactions per task, full replay on every workflow task, polling, and the laptop sharing its CPUs.

**21. Tell me about a bug you found through measurement.**
My first exact tenant limit took an advisory lock on every claim. With all benchmark runs in one tenant, that
serialised every claim and 4 workers were no faster than 1 (19 / 27 / 24 workflows/s). I kept the exact path only
for tenants with an explicit limit and documented the soft default. Single-process throughput went to 28
in the same benchmark.

**22. How would you scale it further?**
Cache workflow state between tasks on the same worker (sticky execution) to avoid full replay, `LISTEN/NOTIFY`
instead of polling, batch claims, partition tasks by tenant or shard, and archive finished histories. Past
that point, a purpose-built engine is the honest answer.

**23. What are the biggest limitations?**
Throughput and history size (full replay); the linter is syntactic; `verify` simulates one in-process crash
per run; `explain` infers causality; the dashboard is read-only and thin, there is no auth, and a single language.

**24. Why Postgres and raw SQL rather than an ORM?**
The correctness argument lives in the SQL: `SKIP LOCKED`, row locks, conditional deletes, advisory locks and
unique indexes. Raw SQL keeps every one of those visible and explainable. Postgres alone also makes embedded
mode possible.

**25. What would you do differently?**
Design the history format with versioned payload schemas from day one, add sticky caching early, and make
signal waits without a timeout record an event, so `check-compat` and `explain` can see them.
