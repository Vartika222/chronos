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
| 5 Retries, timers, signals | Done | A 24 h timer on a test clock survives a restart and fires once with two servers racing ([phase5_test.go](internal/engine/phase5_test.go)); signals (buffered, deduplicated), workflow deadlines and step timeouts (`TIMED_OUT`); [ADR 0004](docs/adr/0004-clock.md) |
| 6 Side-effect safety | Done | 40 orders against the [demo payment service](examples/payment) while workers die mid-charge, report twice and report late: every completed order is charged once, every failed one is refunded or voided ([saga_test.go](internal/engine/saga_test.go)); Saga compensation ([ADR 0005](docs/adr/0005-saga-compensates-started-steps.md)); API `Idempotency-Key`; runs keep the workflow version they started on |
| 7–12 | Not started (web UI started early, on its own branch) | |

## Run it

```bash
docker compose -f deploy/docker-compose.yml up -d
export DATABASE_URL=postgres://chronos:chronos@localhost:5432/chronos?sslmode=disable
ADDR=:8080 go run ./cmd/chronos-server          # run 2+ on different ports if you like
go run ./examples/order -worker w1              # start a few workers in separate terminals
go run ./examples/order -start 20               # start 20 executions; kill -9 a worker and watch them finish
curl localhost:8080/v1/executions/<id>/history
curl -X POST localhost:8080/v1/executions/<id>/signals -H 'Idempotency-Key: hook-1' \
  -d '{"name":"approved","payload":{"by":"ana"}}'   # completes a signal-wait step named "approved"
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
| `examples/payment` | Demo payment provider: charges and refunds keyed by idempotency key |
| `docs` | Design doc, build plan, ADRs, benchmarks |

## Step types

| Type | Spec | What it does |
| --- | --- | --- |
| `activity` (default) | `queue`, optional `timeout_ms`, `retry`, `priority`, `compensate` | Run by a worker. `timeout_ms` caps one attempt (heartbeats don't extend it); a timed-out attempt is retried like a lost one. `compensate` names the handler that undoes it (see Sagas) |
| `timer` | `duration_ms` | Waits durably: a row in Postgres, fired by any server, exactly once |
| `signal-wait` | `signal` | Waits for `POST /v1/executions/{id}/signals` with that name; the payload becomes the step's output. Signals that arrive early are buffered |

Starting with `"timeout_ms"` in the body sets a workflow deadline: past it the execution ends as `TIMED_OUT` and its outstanding work is revoked.

## Sagas

If a workflow fails or times out, every step with a `compensate` handler that started is undone, newest first, before the execution ends: status `COMPENSATING`, then `FAILED` or `TIMED_OUT`. "Started" includes a step whose worker died before reporting, because its side effect may have happened. A compensation task carries `compensates` (the step) and that step's `idempotency_key`, is retried like its step, and if it gives up the rest still run and the execution ends `COMPENSATION_FAILED`. Cancel does not compensate. Handlers must cope with the original never having happened, or still being in flight: see the demo payment service's voided keys.

## Guarantees

At-least-once execution of each step. A worker that dies is detected within one lease (30 s) and its step reruns elsewhere. Side effects stay single because every attempt carries `idempotency_key = executionId:stepId`, identical across retries; pass it to the external service. A slow worker whose lease was reclaimed has a stale fencing token, so its late result is rejected (HTTP 409). Timers and deadlines fire within about 0.5 s of their due time and exactly once, however many servers run: each firing re-checks the timer under the execution lock.
