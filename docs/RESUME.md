# Resume bullets

Every number below is measured (see `docs/benchmarks.md`, `npm test` and `npm run chaos`). Re-measure on
your own machine before quoting them, and keep the hardware context if you are asked.

- Built **Steadfast**, a durable workflow engine in TypeScript on PostgreSQL only (event sourcing plus
  deterministic replay, `SKIP LOCKED` task queue with leases, retries, durable timers, signals, child
  workflows, sagas, versioning, cron, multi-tenancy); a chaos test that SIGKILLed worker processes 38 times
  across 40 workflows finished with **0 invariant violations**, and the project has 83 automated tests.
- Designed **`steadfast verify`**, which kills the worker at every transaction boundary of a workflow (55
  crash points for the sample order flow, checked in 9.2 s) and checks output equality and that no result
  is recorded twice; it **caught a non-idempotent activity** that a crash-free run cannot reveal.
- Built developer tooling on the TypeScript compiler API and stored histories: a determinism linter (10 rules,
  CI exit codes), a deploy gate that replays real production histories against new code, and a run explainer
  with critical-path analysis; profiled the queue and removed a lock bottleneck, taking single-process
  throughput from 19 to 28 workflows/s (52 with 4 processes on a laptop).
