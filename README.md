# Chronos

A small durable-execution engine on one Postgres database. Define a workflow as a DAG of steps; workers on any machine run the steps; servers and workers can die at any time and the workflow still finishes.

## Status

Following [the 12-phase build plan](docs/build-plan.md); the full design is in [docs/design.md](docs/design.md).

| Phase | State | Proof you can rerun |
| --- | --- | --- |
| 1 Foundations | Done, CI awaiting first run | CI on every push: lint, `go test -race` with Testcontainers, chaos script ([ci.yml](.github/workflows/ci.yml)); ADRs in [docs/adr](docs/adr) |
| 2 Core state machine | Done | DAG validation; gapless history; property tests over random DAGs and random worker behaviour ([property_test.go](internal/engine/property_test.go)) |
| 3 Distributed dispatch | Done | `SKIP LOCKED` claims, per-queue long-poll wake-ups, priorities, Go SDK; ~1,000 tasks/s and p95 14 ms measured ([benchmarks](docs/benchmarks.md)) |
| 4 Leases and fencing | Done | [chaos/kill_worker.sh](chaos/kill_worker.sh): SIGKILL a worker mid-run across two servers, invariants checked in SQL |
| 5 Retries, timers, signals | Partly | Backoff with jitter and retryable vs permanent errors are done; timers, signals, deadlines, `Clock` are next |
| 6–12 | Not started | |

## Run it

```bash
docker compose -f deploy/docker-compose.yml up -d
export DATABASE_URL=postgres://chronos:chronos@localhost:5432/chronos?sslmode=disable
ADDR=:8080 go run ./cmd/chronos-server          # run 2+ on different ports if you like
go run ./examples/order -worker w1              # start a few workers in separate terminals
go run ./examples/order -start 20               # start 20 executions; kill -9 a worker and watch them finish
curl localhost:8080/v1/executions/<id>/history
```

Optional `CHRONOS_API_KEY` makes every `/v1` call require `Authorization: Bearer <key>`.

## Test

With Docker running, tests start their own Postgres 17 (Testcontainers) and give each test a fresh database:

```bash
go test -race ./...
```

To reuse a running Postgres instead (faster), point at a role that can create databases:

```bash
CHRONOS_TEST_DATABASE_URL='postgres://chronos:chronos@localhost:5432/chronos?sslmode=disable' go test -race ./...
```

Crash proof and benchmarks:

```bash
DATABASE_URL='postgres://chronos:chronos@localhost:5432/chronos?sslmode=disable' chaos/kill_worker.sh
```
```bash
go run ./cmd/loadgen -workflows 2000    # see docs/benchmarks.md
```

## Layout

| Path | What |
| --- | --- |
| `cmd/chronos-server` | One binary: API, coordinator, dispatcher, sweeper |
| `cmd/loadgen` | Throughput and latency benchmark |
| `internal/engine` | `transition.go` (the one way to change an execution: lock, change, advance, commit, wake), `coordinator.go` (start, complete, fail, cancel, DAG advance), `dispatcher.go` (claim, long-poll, heartbeat), `sweeper.go`, `wake.go` (poller wake-ups) |
| `chaos` | Kill-a-worker script and SQL invariant checker |
| `internal/api` | REST handlers |
| `spec` | Workflow definition types, validation, backoff |
| `db/migrations` | goose SQL migrations, applied on startup under an advisory lock |
| `sdk/go/chronos` | Go client and worker SDK |
| `examples/order` | 5-step order workflow with a parallel branch |
| `docs` | Design doc, build plan, ADRs, benchmarks |

## Guarantees

At-least-once execution of each step. A worker that dies is detected within one lease (30 s) and its step reruns elsewhere. Side effects stay single because every attempt carries `idempotency_key = executionId:stepId`, identical across retries; pass it to the external service. A slow worker whose lease was reclaimed has a stale fencing token, so its late result is rejected (HTTP 409).
