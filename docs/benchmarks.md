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

## Open findings (for phase 10)

- Throughput fell from run to run on the same database (1,019 → 928 → 860) as tables grew. Likely dead tuples on `task`/`step_execution` and autovacuum; profile before tuning.
- A bigger connection pool made latency worse (pool 80: p95 120 ms vs pool 20: 56 ms, before the herd fix), so the limit was contention, not connections.
- Completion still takes about 8 round trips (lock execution, lock task, batch, read step states, batch, commit). Fewer would need locking execution and task in one statement without breaking the lock order.
