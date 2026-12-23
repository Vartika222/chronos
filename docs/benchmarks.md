# Benchmarks

Measured 2026-11-29 on an Apple M4 (24 GB), Postgres 17 in Docker Desktop (10 CPUs, 8 GB VM), one `chronos-server` with `pool_max_conns=40`, 20 in-process SDK workers × 4 concurrent tasks, no-op handlers, 5-step workflow with a parallel branch. Durability settings are Postgres defaults (`synchronous_commit=on`).

Reproduce:

```bash
export DATABASE_URL='postgres://chronos:chronos@localhost:5432/chronos?sslmode=disable&pool_max_conns=40'
go run ./cmd/chronos-server &
go run ./cmd/loadgen -workers 20 -workflows 2000            # throughput: preload a backlog, time the drain
go run ./cmd/loadgen -workers 20 -workflows 1000 -rate 100  # latency at 500 tasks/s
```

## Results

| Measure | Result | PRD target |
| --- | --- | --- |
| Task throughput (backlog drain, 3 runs) | 1,019 / 928 / 860 tasks/s | 1,000 tasks/s |
| Workflow start throughput | 1,650–1,850 starts/s | 200 starts/s |
| Dispatch latency at 500 tasks/s (ready → claimed) | p50 2.5 ms, p95 14 ms, p99 22 ms | p95 < 50 ms |
| Dispatch latency at 720 tasks/s (near saturation) | p50 30 ms, p95 70 ms, p99 93 ms | — |

## How it got there

Each change below was measured with the same commands. Earlier rows mixed starts and task processing in one window, which is why the load generator now has separate throughput and latency modes.

| Change | Tasks/s | Starts/s | Latency p95 @ 500/s |
| --- | --- | --- | --- |
| First version | 430 | 170 | — |
| Claim + attempt + payload in one statement; worker registry write throttled | 579 | 148 | — |
| `NOTIFY` moved out of state transactions, coalesced ([ADR 0003](adr/0003-notify-outside-transactions.md)) | 846 | 1,856 | 57 ms |
| Wake one poller per ready task, per queue (no thundering herd) | 826 | 1,618 | 16 ms |
| Completion and scheduling writes sent as one `pgx.Batch` | 860–1,019 | 1,650–1,850 | 14 ms |

## Fewer round trips and commits (2026-12-23)

Same laptop, a separate Postgres 17 container with default settings, 20 workers × 4, 3,000 workflows a round, fresh database for each version. The machine's load average was 5 to 20, so read these as about 3×, not to the last digit.

| Version | Tasks/s, by round | Starts/s |
| --- | --- | --- |
| Before | 366 / 699 / 767 / 681 | 350–932 |
| One round trip for a transition's lock, one for its writes and commit | 1,504 / 1,473 / 1,396 / 1,381 | 2,141–2,970 |
| Pollers of a queue share one claim | 2,060 / 2,117 / 2,132 | 2,276–2,918 |

What `pg_stat_statements` and `pg_stat_activity` showed at each step:

- **Waiting for the run's lock was the largest cost** (2.6 ms per task). A completion took 8 round trips and held the run's row locked for most of them, so a run's parallel steps queued behind each other. It takes 2 now ([txn.go](../internal/engine/txn.go)). A run's events also share one update of its row, where each had its own.
- **Then commits.** Sessions mostly waited on the write-ahead log, with two commits per task. Pollers that arrive while a claim is under way now share the next one: 45,000 tasks took 1,504 claims. An idle server still claims at once.

### With 150,000 old runs, and archiving

Measured later that day in macOS Low Power Mode with other apps busy, so compare rows only within a table.

| 2,500 workflows a round, 150,000 ended runs in the tables | Tasks/s | Write-ahead log per task |
| --- | --- | --- |
| Before | 781 / 770 | 5,968 bytes |
| After, archiving off | 1,384 / 1,905 | 3,877 bytes |

Old runs did not slow either version much at this size: the round trips were the cost, not the rows.

Archiving ([ADR 0009](adr/0009-archive-ended-runs-by-moving-them.md)) isn't free. Rounds of 3,000 workflows alternated on one database, archiving off or 2 s after a run ends:

| Pair | Off | On |
| --- | --- | --- |
| 1 | 1,149 | 616 |
| 2 | 1,025 | 972 |
| 3 | 844 | 630 |

The machine slowed down throughout, archiving off included, so the size of the difference is rough; every pair has the same sign.

Dispatch latency at 500 tasks/s, versions alternated (the first pair ran while the machine was busier):

| Pair | Before: p50 / p95 / p99 | After: p50 / p95 / p99 |
| --- | --- | --- |
| 1 | 11.2 / 118.9 / 329.1 ms | 1.7 / 21.4 / 66.6 ms |
| 2 | 2.8 / 11.4 / 25.6 ms | 0.7 / 2.6 / 6.9 ms |

Correctness after the rewrite: a chaos run of 12,000 runs (62,400 tasks) with 152 worker kills, 25 worker pauses, 12 server kills, 7 bad-network episodes and 3 partitions ended with every invariant at 0. Archiving was off, because the invariants read the busy tables; `TestArchivedRunsReadTheSame` covers it instead.

Not measured yet: tables larger than memory, where archiving should pay for itself.

## Open findings from phase 3, and what phase 10 found

Phase 10 ([docs/phase10](phase10/README.md)) profiled these and fixed what it could:

- Throughput fell from run to run as tables grew (1,019 → 928 → 860). Two causes were fixed: a one-queue claim read and sorted the whole backlog (`queue = ANY` can't use the index order), and the statements that find an execution's tasks and timers had no index (migration 00007). The decline is smaller but still there (842 → 747 → 693 on a fresh database); faster autovacuum on `task` didn't help. Still open.
- A bigger connection pool made latency worse here, before the herd fix. With the herd fixed, pgx's default pool (10 connections) became the cap: transitions hold a connection across round trips. `chronos-server` now defaults to 32 (`pool_max_conns` in `DATABASE_URL` overrides it).
- Completion took about 8 round trips (2 since 2026-12-23, above). Profiles show the server mostly waiting on them (about 0.7 of a core at peak); Postgres CPU is the limit.
- Re-measured after these fixes, on a fresh database: dispatch latency at 500 tasks/s p50 0.7 ms, p95 2.2 ms, p99 4 to 9.5 ms; throughput levels off at about 850 tasks/s from 20 workers up (`loadgen -sweep`).
