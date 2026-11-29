# Chronos

A small durable-execution engine on one Postgres database. Define a workflow as a DAG of steps; workers on any machine run the steps; servers and workers can die at any time and the workflow still finishes.

## Status: phase 1 (core engine)

Working and tested against real Postgres:

- Workflow definitions as JSON or Go structs (`spec`), immutable versions, DAG validation (cycles, missing deps)
- Executions: start (with `Idempotency-Key`), status, history, cancel
- Dispatch with `FOR UPDATE SKIP LOCKED`, HTTP long-poll woken by `LISTEN/NOTIFY`
- 30 s leases, heartbeats, a lease sweeper, fencing tokens that reject zombie workers
- Retries with exponential backoff and jitter, non-retryable errors, failure after max attempts
- Every transition commits with its history event in one transaction; gapless `seq` per execution
- Go worker SDK (`sdk/go/chronos`): long-poll loop, heartbeats, stable idempotency key per step

Not built yet: timers, signals, `choice` steps, Saga compensation, retry-from-failed, metrics/tracing, UI, chaos harness, Kubernetes.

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

Tests need a Postgres role that can create databases (each test gets its own):

```bash
CHRONOS_TEST_DATABASE_URL=postgres://chronos:chronos@localhost:5432/chronos?sslmode=disable go test -race ./...
```

## Layout

| Path | What |
| --- | --- |
| `cmd/chronos-server` | One binary: API, coordinator, dispatcher, sweeper |
| `internal/engine` | `coordinator.go` (transitions, DAG advance), `dispatcher.go` (claim, long-poll, heartbeat), `sweeper.go` |
| `internal/api` | REST handlers |
| `spec` | Workflow definition types, validation, backoff |
| `db/migrations` | goose SQL migrations, applied on startup under an advisory lock |
| `sdk/go/chronos` | Go client and worker SDK |
| `examples/order` | 5-step order workflow with a parallel branch |
| `docs/adr` | Design decisions |

## Guarantees

At-least-once execution of each step. A worker that dies is detected within one lease (30 s) and its step reruns elsewhere. Side effects stay single because every attempt carries `idempotency_key = executionId:stepId`, identical across retries; pass it to the external service. A slow worker whose lease was reclaimed has a stale fencing token, so its late result is rejected (HTTP 409).
