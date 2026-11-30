# Benchmarks

All numbers below were **measured** by `npm run bench` (scripts/bench.ts) on the machine described here.
They measure engine overhead: activities are no-ops. Your numbers will differ with hardware, Postgres
tuning and real activity latency. Re-run the script to regenerate this file.

## Machine

| | |
|---|---|
| cpu | 12th Gen Intel(R) Core(TM) i3-1215U |
| logicalCores | 8 |
| memoryGB | 16 |
| os | Windows_NT 10.0.22631 (win32 x64) |
| node | v24.12.0 |
| postgres | PostgreSQL 16.16 on x86_64-pc-linux-musl |
| setup | Postgres 16 in Docker Desktop on the same machine (port 5433); default settings except max_connections=200 |
| date | 2026-11-30T14:32:32.070Z |

## Results

**Throughput** (3-activity workflow, 300 runs, worker processes with 8 slots each):

| worker processes | workflows/s | wall time |
|---|---|---|
| 1 | 28 | 10.67s |
| 2 | 42 | 7.15s |
| 4 | 52 | 5.77s |

**Latency** (20 workflows/s for 10s, 2 in-process workers x 4 slots): schedule-to-start p50 9.84ms, p99 39.82ms; end-to-end workflow p50 111ms, p99 378ms.

**Replay cost** (pure CPU, full replay from the first event):

| history events | ms per replay | µs per event |
|---|---|---|
| 10 | 0.104 | 10 |
| 100 | 0.859 | 9 |
| 1000 | 6.299 | 6 |

**Crash recovery** (worker killed right after an activity's side effect; time until a second worker has recorded the result; reaper interval 1s):

| lease | mean | min | max |
|---|---|---|---|
| 1000ms | 1390ms | 1375ms | 1401ms |
| 3000ms | 3065ms | 3053ms | 3094ms |

**verify orderWorkflow** (each crash point = fresh run, crash, lease expiry of 300ms, recovery, invariant check):

| parallel scenarios | crash points | total | per crash point | passed |
|---|---|---|---|---|
| 1 | 55 | 38.1s | 693ms | true |
| 4 | 55 | 9.2s | 167ms | true |

## Notes

- Throughput varies from run to run on this laptop (roughly +-30%), because Postgres (inside the Docker VM),
  the worker processes and this benchmark driver all share the same 8 logical cores. The wall time also
  includes inserting the 300 runs, which happens while the workers are already draining the queue.
- An earlier version of the claim query took a per-tenant advisory lock on every claim. With every
  benchmark run in one tenant, that serialised all claims and measured 19 / 27 / 24 workflows/s for
  1 / 2 / 4 processes. Taking that lock only for tenants with an explicit limit produced the table above.
- Recovery time is roughly lease duration + up to one reaper interval: a crashed worker's task is
  invisible to other workers until its lease expires and the reaper (every 1s) frees it.

## Raw output

```json
{
  "specs": {
    "cpu": "12th Gen Intel(R) Core(TM) i3-1215U",
    "logicalCores": 8,
    "memoryGB": 16,
    "os": "Windows_NT 10.0.22631 (win32 x64)",
    "node": "v24.12.0",
    "postgres": "PostgreSQL 16.16 on x86_64-pc-linux-musl",
    "setup": "Postgres 16 in Docker Desktop on the same machine (port 5433); default settings except max_connections=200",
    "date": "2026-11-30T14:32:32.070Z"
  },
  "throughput": [
    {
      "workers": 1,
      "runs": 300,
      "seconds": 10.67,
      "workflowsPerSec": 28
    },
    {
      "workers": 2,
      "runs": 300,
      "seconds": 7.15,
      "workflowsPerSec": 42
    },
    {
      "workers": 4,
      "runs": 300,
      "seconds": 5.77,
      "workflowsPerSec": 52
    }
  ],
  "latency": {
    "load": "20 workflows/s for 10s, 2 in-process workers x 4 slots",
    "scheduleToStartMs": {
      "p50": 9.84,
      "p99": 39.82
    },
    "endToEndWorkflowMs": {
      "p50": 111,
      "p99": 378
    }
  },
  "replay": [
    {
      "events": 10,
      "iterations": 500,
      "msPerReplay": 0.104,
      "usPerEvent": 10
    },
    {
      "events": 100,
      "iterations": 100,
      "msPerReplay": 0.859,
      "usPerEvent": 9
    },
    {
      "events": 1000,
      "iterations": 20,
      "msPerReplay": 6.299,
      "usPerEvent": 6
    }
  ],
  "crashRecovery": [
    {
      "leaseMs": 1000,
      "trials": 5,
      "meanMs": 1390,
      "minMs": 1375,
      "maxMs": 1401
    },
    {
      "leaseMs": 3000,
      "trials": 5,
      "meanMs": 3065,
      "minMs": 3053,
      "maxMs": 3094
    }
  ],
  "verify": [
    {
      "parallel": 1,
      "crashPoints": 55,
      "totalMs": 38106,
      "msPerPoint": 693,
      "passed": true
    },
    {
      "parallel": 4,
      "crashPoints": 55,
      "totalMs": 9171,
      "msPerPoint": 167,
      "passed": true
    }
  ]
}
```
