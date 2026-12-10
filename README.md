# Chronos

A small durable-execution engine on one Postgres database. Define a workflow as a DAG of steps; workers on any machine run the steps; servers and workers can die at any time and the workflow still finishes.

## Status

Following [the 12-phase build plan](docs/build-plan.md); the full design is in [docs/design.md](docs/design.md).

| Phase | State | Proof you can rerun |
| --- | --- | --- |
| 1 Foundations | Done | CI on every push: lint, `go test -race` with Testcontainers, chaos script ([ci.yml](.github/workflows/ci.yml)); ADRs in [docs/adr](docs/adr) |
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

## UI

`chronos-server` serves a web console at [localhost:8080/ui/](http://localhost:8080/ui/) (`/` redirects there). It is embedded with `go:embed`, so build it before building the server:

```bash
npm --prefix ui ci && npm --prefix ui run build
go run ./cmd/chronos-server
```

- **Overview:** a headline led by the last day's failures, and the history tape deck, which replays any recent execution's history and worker claims frame by frame (play, step, scrub). On a running execution it records live. The deck is a solid 3D object with its controls on the face. Scrolling pins it, carries it to the centre for a beat and then to the left, with the passages on the right, and scrubs the tape while four short passages explain how Chronos records (still, stacked text on narrow screens or with reduced motion). Below it: what is running now, the latest failures, live workers, and counts per status for the last 24 hours and all time.
- **Executions:** newest first, filter by status and workflow, refreshed every 2 s.
- **Execution detail:** the workflow DAG with each step's live status, a replay of its history on the tape deck, an attempt timeline (every attempt of every step: worker, start, end, result, error, retries and `LEASE_EXPIRED` included), the raw history events, input and output, and a two-step Cancel.
- **Workers:** id, queues, last heartbeat; "Silent" after 60 s without a poll or heartbeat.

If the server has `CHRONOS_API_KEY`, the console asks for it on the first 401 and keeps it in the browser's `localStorage`.

For UI work, run the server on :8080 and the Vite dev server, which proxies `/v1` to it:

```bash
npm --prefix ui run dev     # http://localhost:5173/ui/
npm --prefix ui test        # Vitest component tests
```

The console reads `GET /v1/executions?status=&workflow=&limit=`, `GET /v1/executions/counts?since=` and `GET /v1/executions/{id}/attempts` in addition to the SDK's endpoints. Its look follows [ui/DESIGN.md](ui/DESIGN.md).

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
| `ui` | Web console (React, TanStack Query, React Flow), embedded into `chronos-server` |
| `examples/order` | 5-step order workflow with a parallel branch |
| `docs` | Design doc, build plan, ADRs, benchmarks |

## Guarantees

At-least-once execution of each step. A worker that dies is detected within one lease (30 s) and its step reruns elsewhere. Side effects stay single because every attempt carries `idempotency_key = executionId:stepId`, identical across retries; pass it to the external service. A slow worker whose lease was reclaimed has a stale fencing token, so its late result is rejected (HTTP 409).
