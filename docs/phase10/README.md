# Phase 10 proof: chaos and benchmarks

**Gate (stopping point 2):** 100,000 workflows under chaos with 0 lost runs and 0 duplicate side effects, results published.

**Result: passed.** 100,000 runs, 520,000 tasks, 17 minutes of faults: every run ended as it should, every payment step moved money exactly once, every failed order was refunded. Report: [chaos-100k.json](chaos-100k.json); the same run without faults: [baseline-100k.json](baseline-100k.json).

Recorded on 2026-12-20 on an Apple M4 (10 cores, 24 GB), Postgres 17 in Docker Desktop (default settings, `synchronous_commit=on`), two `chronos-server` processes and 20 worker processes on the same machine. The machine was busy with other apps throughout (load average 18 to 26), so absolute throughput varies by about 30% from run to run; the invariants don't.

## What the chaos run does

`go run ./cmd/chaos` (with `DATABASE_URL` set) builds `chronos-server`, starts two of them, 20 worker processes (8 tasks at a time each, 10 per server), a fake payment provider and Toxiproxy, then starts the runs and breaks things on a schedule until every run has ended. Then it runs [chaos/invariants.sql](../../chaos/invariants.sql) and fails unless every check is 0.

Three workflow shapes, mixed 40/40/20; each handler works for 5 to 50 ms:

| Shape | Steps | What it tests |
| --- | --- | --- |
| refund | validate → hold (1 s timer) → payout → notify | durable timers; a payment |
| order saga | reserve (undone by release) → charge (undone by refund) → book → notify; 5% of orders find no seats and fail | compensation after a payment; 2,000 orders must end FAILED with their charge refunded |
| fanout | split → 10 parts → join | parallel steps, joins |

The fake payment provider is the [examples/payment](../../examples/payment) ledger: charges and refunds keyed by idempotency key (`execution:step`). 2% of successful calls answer 502 after recording the charge (a lost acknowledgement), so the worker retries a call that already moved money. After the run the ledger is copied into a `chaos_charge` table, so the money checks are plain SQL.

Faults, each on its own timer (times are randomised within the range):

| Fault | How | How often |
| --- | --- | --- |
| Worker crash | SIGKILL a worker, restart it 2 s later | every 5 to 15 s |
| Zombie worker | SIGSTOP a worker for 40 s (past its 30 s lease), then SIGCONT: its late reports must be refused | every 60 s |
| Server crash | SIGKILL a server, restart it at once | every 2 min |
| Bad network | 30 s of 200 ms (±50) latency and 1% connection resets between workers and servers | every 90 s |
| Partition | cut one server off from its workers for 45 s | every 5 min |

Workers reach their server through Toxiproxy, run inside the `cmd/chaos` process. The database is not failed here; a live database failover is phase 11's gate.

## Results

| | Chaos | No faults |
| --- | --- | --- |
| Runs | 98,000 completed, 2,000 failed (the no-seats orders) | same |
| Tasks | 520,000 in 17 min | 520,000 in 10.4 min |
| Throughput | 509 tasks/s average, 743 best 30 s | 834 tasks/s average, 1,056 best 30 s |
| Faults | 103 worker kills, 17 zombie pauses, 8 server kills, 9 bad-network episodes, 3 partitions | none |
| Leases that expired; tasks delivered again | 719; 718 | 0; 0 |
| Late reports from zombies, refused | 81 | 0 |
| Payment calls repeated with the same key, absorbed | 1,661 (1,623 lost acknowledgements injected) | 1,685 (1,735 injected) |
| Server kill: first task completed by its workers after the kill, p95 | 0.6 s (8 kills) | — |
| Timer lateness (fired vs due), p50 / p99 / max | 0.28 s / 2.45 s / 3.6 s | 0.34 s / 0.84 s / 1.8 s |

| Invariant (must be 0) | Chaos | No faults |
| --- | --- | --- |
| Runs not ended | 0 | 0 |
| Runs that should have completed but didn't | 0 | 0 |
| Steps of completed runs without exactly one successful attempt | 0 | 0 |
| Gaps in a run's history | 0 | 0 |
| Timers fired twice | 0 | 0 |
| Runs that ended differently from their design | 0 | 0 |
| Payment steps without exactly one charge (completed) or with any (not completed) | 0 | 0 |
| Failed orders whose charge wasn't refunded | 0 | 0 |
| Completed orders whose charge was refunded | 0 | 0 |

```mermaid
xychart-beta
  title "Tasks completed per second, 30 s buckets (top: no faults; bottom: chaos)"
  x-axis "minute" [0.5, 1, 1.5, 2, 2.5, 3, 3.5, 4, 4.5, 5, 5.5, 6, 6.5, 7, 7.5, 8, 8.5, 9, 9.5, 10, 10.5, 11, 11.5, 12, 12.5, 13, 13.5, 14, 14.5, 15, 15.5, 16, 16.5, 17]
  y-axis "tasks/s" 0 --> 1100
  line [558, 601, 783, 810, 780, 808, 814, 798, 799, 818, 787, 798, 788, 807, 788, 945, 945, 950, 1036, 1056, 864]
  line [563, 553, 341, 524, 533, 505, 265, 538, 522, 532, 344, 573, 516, 548, 345, 550, 534, 521, 337, 566, 523, 547, 354, 666, 605, 649, 355, 687, 661, 652, 353, 743, 681, 149]
```

The dips every two minutes in the chaos line are server kills: half the workers lose their server, their in-flight tasks wait out the 30 s lease, and the other half carries on. Throughput rises after minute 11 because all runs have started and the servers stop spending time on starts.

[grafana.jpg](grafana.jpg) is the dashboard at the end of a shorter chaos run (10,000 runs, faults 4× as often; it passed the same checks). The claim-latency SLO is red (9.66% claimed within 1 s) because the harness starts runs faster than they can be processed, so most tasks wait in the backlog; the p95 and p99 claim waits sit at 30 s, the lease time, because tasks held by killed or paused workers wait out their lease. 0.34% of attempts lost their lease, inside the 1% SLO, and the failed executions are the orders built to fail.

## Throughput, latency and the breaking point

Dispatch latency (ready → claimed) with `loadgen -rate`, on a fresh database, 20 workers × 4:

| Load | p50 | p95 | p99 | PRD target |
| --- | --- | --- | --- | --- |
| 300 tasks/s | 0.6 ms | 0.8 ms | 1.3 ms | |
| 500 tasks/s (two runs) | 0.7 to 0.8 ms | 2.2 to 2.3 ms | 4.0 to 9.5 ms | p95 < 50 ms |

The same command against a database that already held 18,000 runs from the sweep, while the machine's load average was 21, gave p95 75 ms at 300 tasks/s and 253 ms at 430 tasks/s. Latency here depends more on what else the machine is doing than on Chronos.

The chaos report's "queue wait" (p50 98 s) is not dispatch latency: the harness starts all 100,000 runs in 11 minutes, faster than they can be processed, so it measures time behind the backlog.

Breaking point, `loadgen -sweep` (3,000 workflows per step, 4 tasks per worker, one server, fresh database):

| Workers | Slots | Tasks/s | Postgres CPU | Sessions waiting on locks / active |
| ---: | ---: | ---: | ---: | ---: |
| 5 | 20 | 638 | 400% | 1.1 / 9.6 |
| 10 | 40 | 598 | 427% | 1.6 / 15.4 |
| 20 | 80 | 814 | 409% | 1.6 / 14.7 |
| 40 | 160 | 862 | 425% | 1.7 / 16.2 |
| 80 | 320 | 836 | 404% | 1.4 / 14.3 |
| 160 | 640 | 831 | 416% | 1.5 / 15.5 |

Throughput levels off at about 850 tasks/s from 20 workers up, with Postgres at about 4 of Docker's 10 CPUs and the lock waits flat, so more workers only queue. The server's CPU profile at 40 workers ([cpu-40workers.pb.gz](cpu-40workers.pb.gz), `go tool pprof -top`) is 0.68 of a core, 65% of it in syscalls and network polling: the server mostly waits on Postgres round trips. The next gains are fewer round trips per completion (about 8 today) and a Postgres with more CPU, not a faster server. (Done since: 2 round trips and about 2,100 tasks/s, see [benchmarks.md](../benchmarks.md).)

## Bugs the chaos run found

Each fix has a test that fails without it.

1. **Timers fell minutes behind under load.** Each server fired due timers one at a time, at most 100 per half-second tick, and both servers walked the same list. While the workers kept Postgres busy, timers fired at about 20 per second and a refund's 1 s wait took up to 8 minutes; the last 4 minutes of every run were the timer loop catching up at ~190 tasks/s. Each tick now drains every due timer, 8 at a time per server, each server in its own order. Timer lateness went from minutes to p99 2.45 s, and throughput from 393 to 509 tasks/s under chaos and from 429 to 834 without faults. Tests: `TestFireTimersDrainsABacklog` ([phase5_test.go](../../internal/engine/phase5_test.go)); the existing two-server fire-once test still passes.
2. **The Go SDK opened a new connection for every call.** It closed response bodies without reading them, so Go's HTTP client couldn't reuse the connection. A busy worker ran the Mac out of ephemeral ports ("can't assign requested address") and leases expired with no faults injected. Test: `TestCallsReuseTheConnection` ([chronos_test.go](../../sdk/go/chronos/chronos_test.go)).
3. **Claiming got slower as the queue grew.** The claim used `queue = ANY($2)`, which Postgres can't serve from the index in priority order, so each claim read and sorted the whole backlog: 4.4 ms with 2,800 ready tasks. A worker on one queue (the usual case) now uses `queue = $2[1]` and reads one row. Test: `TestOneQueueClaimReadsOneRowNotTheBacklog` ([claim_plan_test.go](../../internal/engine/claim_plan_test.go)) checks the query plan. A first fix with per-queue scans was rejected: an existing test caught it stranding a task until the next recheck.
4. **No index on a run's tasks or pending timers.** Cancelling or compensating a run scanned all 495,000 task rows (30 to 106 ms) while holding that run's lock. Migration [00007](../../db/migrations/00007_execution_indexes.sql) adds both indexes, built `CONCURRENTLY`.
5. **The connection pool was too small.** pgx's default (max(4, CPUs): 10 here) capped a server at about 600 tasks/s, because a transition holds its connection across several round trips. `chronos-server` now defaults to 32 connections; `pool_max_conns` in `DATABASE_URL` still overrides it. Measured: pool 10 gave 481 and 641 tasks/s, pool 40 gave 898 and 1,071.
6. **A server that couldn't bind its port hung instead of exiting.** The deferred pool close waited for the engine's loops, which were still running. It now stops them first. Test: `TestRunExitsWhenItsPortIsTaken` ([main_test.go](../../cmd/chronos-server/main_test.go)).

Found along the way, not in Chronos:

- Toxiproxy in Docker Desktop added a host → VM → host hop that refused connections and cost 40% of throughput with no faults injected, so it runs inside `cmd/chaos` instead.
- One invariant query was quadratic (a correlated subquery per payment step over the whole ledger: over 6 minutes at 100,000 runs); it is a join now and takes 3 s.
- `TestSagaNeverDoubleChargesUnderDuplicateDelivery` failed about 1 run in 100 when random worker deaths happened to produce no duplicate delivery; it now always kills one delivery that must be retried.

## Known limits

- Two servers still list the same due timers; the shuffle makes them collide less, and the re-check under the run's lock keeps every timer to one firing. Splitting the work properly would need `SKIP LOCKED` inside the firing transaction.
- A worker polling several queues, or with provider limits, still reads its queues' whole backlog per claim (`shortcut:` comment in [dispatcher.go](../../internal/engine/dispatcher.go)).
- Throughput still drops a little as tables grow on the same database (see [benchmarks.md](../benchmarks.md)).
- The nightly CI job ([nightly-chaos.yml](../../.github/workflows/nightly-chaos.yml): 2,000 runs, faults 4× as often) is far smaller than this run.

## Rerun it

```bash
docker compose -f deploy/docker-compose.yml up -d postgres
DATABASE_URL='postgres://chronos:chronos@localhost:5432/chronos?sslmode=disable' go run ./cmd/chaos -workflows 100000 -timeout 60m -report chaos.json
DATABASE_URL='postgres://chronos:chronos@localhost:5432/chronos?sslmode=disable' go run ./cmd/chaos -workflows 100000 -faults=false -timeout 60m -report baseline.json
```

A quick version: `-workflows 2000 -fault-interval 0.25` (every fault kind in about 4 minutes). Breaking point and profiles, with a server started with `PPROF_ADDR=127.0.0.1:6060`: `go run ./cmd/loadgen -sweep 5,10,20,40,80,160 -pprof http://localhost:6060`.
