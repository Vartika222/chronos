# Chronos

A small durable-execution engine on one Postgres database. Define a workflow as a DAG of steps; workers on any machine run the steps; servers and workers can die at any time and the workflow still finishes.

**[Try the demo](https://vartika222.github.io/chronos/demo/)** (kill a worker mid-order and watch another finish it, approve a refund, start a schedule) · [Docs](https://vartika222.github.io/chronos/) · [Download](https://github.com/Vartika222/chronos/releases/latest)

[![The Chronos console: failures in the last day, and a tape deck replaying a run](docs/console.jpg)](https://vartika222.github.io/chronos/demo/)

The demo has no server behind it: your run is simulated in the browser by the engine's rules, next to recorded real runs.

## Results

Measured on one laptop (Apple M4, Postgres 17 in Docker Desktop) unless a row says otherwise; details in [docs/phase10](docs/phase10/README.md) and [benchmarks](docs/benchmarks.md):

| Measure | Result |
| --- | --- |
| 100,000 runs under chaos (103 worker kills, 17 zombie pauses, 8 server kills, 9 bad-network episodes, 3 partitions) | 0 lost, 0 duplicate side effects, all invariants hold |
| Throughput, same 100,000 runs | 834 tasks/s without faults, 509 under chaos |
| Dispatch latency at 500 tasks/s | p50 0.7 ms, p95 2.2 ms |
| Work resumes after a server is killed | p95 0.6 s |
| Work stops when the Postgres primary is killed (kind, 3 instances) | 22 s, 0 lost, 0 duplicate side effects |
| Peak throughput, after a later rewrite cut database round trips (not under chaos) | ~2,100 tasks/s, up from ~700 |
| Two laptops, one losing Wi-Fi mid-run ([30,000 runs](docs/machines.md)) | 863 tasks/s, 0 lost, 0 duplicate side effects |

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
| 7 AI agent workloads | Done | [chaos/kill_agent.sh](chaos/kill_agent.sh): SIGKILL a research agent's worker mid-run; runs resume from their saved LLM calls, no finished call is paid twice, 429s retry after `Retry-After`, and every call's tokens and cost are recorded ([example](examples/agent), [test](examples/agent/main_test.go), [ADR 0006](docs/adr/0006-agent-runs-save-calls-inside-one-step.md)); per-provider concurrency limits; large outputs stored by reference; approvals that expire |
| 8 Python SDK and MCP server | Done | An MCP client starts a workflow, sees it waiting for a human, approves it and watches it complete ([test](cmd/chronos-mcp/main_test.go)); [mcp_demo.py](examples/pyagent/mcp_demo.py) does the same through the real `chronos-mcp` binary over stdio against a [Pydantic AI agent](examples/pyagent) whose model calls are saved in Chronos; [Python SDK](sdk/python) with tests against a real server |
| 9 Observability and UI | Done | An operator finds a failed step, its error and its LLM cost from the console, then retries the run ([operator.test.tsx](ui/src/operator.test.tsx), [screenshots](docs/phase9)); one trace span per attempt and per saved LLM call, with the execution id as the trace id ([observe_test.go](internal/engine/observe_test.go)); Prometheus metrics, a provisioned Grafana dashboard with two SLOs, Jaeger |
| 10 Chaos and benchmarks | Done | 100,000 runs (520,000 tasks) while workers and servers are killed, workers paused past their lease, and the network slowed, reset and cut: 0 lost runs, 0 duplicate charges, every failed order refunded ([results](docs/phase10/README.md), `go run ./cmd/chaos`); breaking point and profiles (`loadgen -sweep`); six bugs found and fixed, each with a test; nightly chaos job in CI |
| 11 Kubernetes and security | Local part done; cloud part not started | On a 3-node kind cluster: a 50,000-run surge scales workers 1 → 20 → 1 under process kills and network faults, and the Postgres primary is killed twice mid-run, with every invariant at 0 ([results](docs/phase11/README.md), `deploy/kind/run.sh`); [Helm chart](deploy/helm/chronos); tenant API keys, isolation and quotas ([ADR 0007](docs/adr/0007-tenants-are-namespaces.md)). Still to do: GKE, Cloud SQL, Terraform, deploy workflow |
| 12 Ship | v0.1.1 published | Downloads for Mac, Linux and Windows ([.goreleaser.yaml](.goreleaser.yaml)) and a signed server image with an SBOM ([release.yml](.github/workflows/release.yml)) on a version tag; a site with the docs and a console demo with recorded runs and one you can start and break in the browser ([pages.yml](.github/workflows/pages.yml)); a chaos run across several laptops ([docs/machines.md](docs/machines.md)). Still to do: blog post, video |

## Run it

With only Docker, from a clone:

```bash
docker compose up --build
```

That starts Postgres, a server, two workers and 20 orders. Open [localhost:8080/ui/](http://localhost:8080/ui/), then break it:

```bash
docker compose kill worker-1
```

Its unfinished steps move to the other worker within 30 seconds. `docker compose down -v` removes everything.

To work on Chronos itself, run the server and workers with Go:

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

**Tenants.** Each tenant gets its own API key and sees only its own workflows, runs, queues and workers ([ADR 0007](docs/adr/0007-tenants-are-namespaces.md)):

```bash
export DATABASE_URL=...
go run ./cmd/chronos-server key create acme        # prints the key once, with an id to revoke it by
go run ./cmd/chronos-server quota acme 1000        # at most 1,000 open runs; more get 429
go run ./cmd/chronos-server key revoke <key id>
```

**Old runs.** An hour after a run ends, its steps, attempts and history move into one archive row, which keeps the busy tables small. It costs some throughput while it runs. The API and console show it as before. `CHRONOS_ARCHIVE_AFTER=24h` changes the wait, `0` turns it off ([ADR 0009](docs/adr/0009-archive-ended-runs-by-moving-them.md)). Archived runs are kept forever unless you set `CHRONOS_DELETE_AFTER=720h`: each is then deleted for good that long after it was archived, with its saved calls, large outputs and idempotency keys, and drops out of the all-time counts.

`GET /healthz` says the process is alive; `GET /readyz` says it can reach Postgres.

## UI

`chronos-server` serves a web console at [localhost:8080/ui/](http://localhost:8080/ui/) (`/` redirects there). It is embedded with `go:embed`, so build it before building the server:

```bash
npm --prefix ui ci && npm --prefix ui run build
go run ./cmd/chronos-server
```

- **Overview:** a headline led by the last day's failures, and the history tape deck, which replays any recent execution's history and worker claims frame by frame (play, step, scrub). On a running execution it records live. The deck is a solid 3D object with its controls on the face. Scrolling pins it, carries it to the centre for a beat and then to the left, with the passages on the right, and scrubs the tape while four short passages explain how Chronos records (still, stacked text on narrow screens or with reduced motion). Below it: what is running now, the latest failures, live workers, and counts per status for the last 24 hours and all time.
- **Executions:** newest first, filter by status and workflow, 100 to a page, refreshed every 2 s. Each row also shows what the run's LLM calls cost, and marks runs that are retries.
- **Execution detail:** the workflow DAG with each step's live status, a replay of its history on the tape deck, an attempt timeline (every attempt of every step: worker, start, end, result, error, retries and `LEASE_EXPIRED` included), LLM cost per step and model, the raw history events, input and output, a two-step Cancel, and Retry for a run that ended without completing.
- **Schedules:** each schedule's cron, next run and last run.
- **Workers:** id, queues, last heartbeat; "Silent" after 60 s without a poll or heartbeat.

If the server has `CHRONOS_API_KEY`, the console asks for it on the first 401 and keeps it in the browser's `localStorage`.

For UI work, run the server on :8080 and the Vite dev server, which proxies `/v1` to it:

```bash
npm --prefix ui run dev     # http://localhost:5173/ui/
npm --prefix ui test        # Vitest component tests
```

The console reads `GET /v1/executions?status=&workflow=&limit=&before=`, `GET /v1/executions/counts?since=` and `GET /v1/executions/{id}/attempts` in addition to the SDK's endpoints, and sends `POST /v1/executions/{id}/retry`. Its look follows [ui/DESIGN.md](ui/DESIGN.md).

**Retry** starts a new run of the same workflow version with the same input and timeout; the new run's `retry_of` names the old one, and the old one's `retried_by` names the new one. A run is retried at most once: retrying it again returns the same new run. Running and completed runs answer 409. Signals are not carried over, so a retried run waits for its own approvals.

## Observability

```bash
docker compose -f deploy/docker-compose.yml --profile observability up -d   # Prometheus :9090, Grafana :3000, Jaeger :16686
OTEL_EXPORTER_OTLP_ENDPOINT=http://localhost:4318 go run ./cmd/chronos-server
go run ./examples/agent -fake-llm :18282 -fake-stale   # a fake LLM whose rechecks fail: runs that spend, then fail
go run ./examples/agent -worker w1 -llm http://localhost:18282
go run ./examples/agent -start 3 -approve
```

- **Metrics** at `GET /metrics` (no API key, like `/healthz`): `chronos_executions_started_total{workflow}`, `chronos_executions_finished_total{workflow,status}`, `chronos_attempts_total{result}`, `chronos_task_claim_wait_seconds` (ready to claimed), `chronos_queue_ready_tasks{queue}` (read from Postgres on scrape, so every server agrees), `chronos_llm_tokens_total{model,kind}` and `chronos_llm_cost_usd_total{model}`. Counters are per server; sum them across servers.
- **SLOs** ([slo.rules.yml](deploy/prometheus/slo.rules.yml)): 99% of tasks are claimed within 1 s of becoming claimable, and fewer than 1% of attempts lose their lease. Both are recording rules with alerts, and the top row of the [Grafana dashboard](deploy/grafana/dashboards/chronos.json).
- **Traces** (only when `OTEL_EXPORTER_OTLP_ENDPOINT` is set): one span per attempt, from claim to its end, with the worker, step and result; a child span per LLM call the attempt saved, with `gen_ai.request.model` and token counts; and the HTTP requests. **The trace id is the execution id** without dashes, so paste one into Jaeger to see the whole run. Workers pass the model in `Usage.model` (Go and Python SDKs).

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
```bash
DATABASE_URL='postgres://chronos:chronos@localhost:5432/chronos?sslmode=disable' go run ./cmd/chaos -workflows 100000   # see docs/phase10
```

Across several laptops, or with containers standing in for them ([docs/machines.md](docs/machines.md)):

```bash
SIM=2 chaos/machines.sh
```

## Layout

| Path | What |
| --- | --- |
| `cmd/chronos-server` | One binary: API, coordinator, dispatcher, sweeper |
| `cmd/loadgen` | Throughput and latency benchmark; `-sweep` finds the breaking point |
| `cmd/chaos` | The phase 10 chaos run: two servers, worker processes, embedded Toxiproxy, a fake payment provider, faults on a schedule, then the invariants |
| `internal/engine` | `txn.go` (a transition's statements, sent together), `archive.go` (moves ended runs out of the busy tables), `transition.go` (the one way to change an execution: lock, change, advance, commit, wake), `idempotency.go` (requests done once per key), `coordinator.go` (start, complete, fail, cancel, retry, DAG advance), `dispatcher.go` (claim, long-poll, heartbeat), `sweeper.go`, `wake.go` (poller wake-ups), `observe.go` (metrics and trace spans) |
| `chaos` | Kill-a-worker and kill-an-agent scripts, and the SQL invariant checker every chaos run ends with |
| `internal/api` | REST handlers |
| `spec` | Workflow definition types, validation, backoff |
| `db/migrations` | goose SQL migrations, applied on startup under an advisory lock |
| `sdk/go/chronos` | Go client and worker SDK |
| `sdk/python` | Python client and worker SDK |
| `sdk/protocol` | The Worker protocol as scenarios: every worker SDK must pass them |
| `cmd/chronos-mcp` | MCP server: start, inspect and signal executions from Claude Desktop or any MCP client |
| `examples/pyagent` | Pydantic AI research agent as a workflow, plus the stdio MCP demo |
| `ui` | Web console (React, TanStack Query, React Flow), embedded into `chronos-server` |
| `examples/order` | 5-step order workflow with a parallel branch |
| `examples/payment` | Demo payment provider: charges and refunds keyed by idempotency key |
| `compose.yml` | The Docker-only quickstart above |
| `deploy` | Docker Compose for development: Postgres, plus Prometheus, Grafana and Jaeger under the `observability` profile; `helm/chronos`, the Helm chart; `kind`, the local cluster and its experiments |
| `docs` | Design doc, build plan, ADRs, benchmarks |

## Step types

| Type | Spec | What it does |
| --- | --- | --- |
| `activity` (default) | `queue`, optional `timeout_ms`, `retry`, `priority`, `compensate`, `provider` | Run by a worker. `timeout_ms` caps one attempt (heartbeats don't extend it); a timed-out attempt is retried like a lost one. `compensate` names the handler that undoes it (see Sagas). `provider` names the external service it calls, for per-provider limits (see Agent workloads) |
| `timer` | `duration_ms` | Waits durably: a row in Postgres, fired by any server, exactly once |
| `signal-wait` | `signal`, optional `timeout_ms` | Waits for `POST /v1/executions/{id}/signals` with that name; the payload becomes the step's output. Signals that arrive early are buffered. With `timeout_ms`, an approval that doesn't arrive in time fails the step, and the execution compensates |

Starting with `"timeout_ms"` in the body sets a workflow deadline: past it the execution ends as `TIMED_OUT` and its outstanding work is revoked.

## Conditions

Any step can have a `when`. If it doesn't hold, the step is `SKIPPED`:

```json
{"id": "approve", "type": "signal-wait", "signal": "ok", "depends_on": ["price"],
 "when": {"step": "price", "path": "order.total", "op": ">", "value": 100}}
```

`step` is one of the step's dependencies, whose output is looked at; leave it out to look at the run's input. `op` is `==` (the default), `!=`, `<`, `<=`, `>` or `>=`. For an else, give another step the opposite condition.

A step runs if at least one of its dependencies ran and its own `when` holds. So a whole branch is skipped with its first step, and a step that depends on both branches runs after whichever was taken ([ADR 0010](docs/adr/0010-conditions-on-steps.md)).

## Schedules

```bash
curl -X PUT localhost:8080/v1/schedules/nightly \
  -d '{"workflow": "order", "cron": "0 2 * * *", "input": {"order": 1}}'
```

This starts a run of the workflow's latest version every day at 02:00 UTC. For another zone, write `CRON_TZ=Asia/Kolkata 0 2 * * *`. `@hourly`, `@daily` and `@weekly` work too, and `timeout_ms` gives each run a deadline. `GET /v1/schedules` lists them, `DELETE /v1/schedules/nightly` stops one, and the SDKs have `PutSchedule` / `put_schedule`.

Each time starts one run, however many servers are up. If none was up, the schedule runs once when one is back, not once per time missed. A run starts even if the one before is still going ([ADR 0011](docs/adr/0011-schedules-are-idempotent-starts.md)).

Before using either feature, upgrade every server: an older one ignores conditions and schedules.

## Sagas

If a workflow fails or times out, every step with a `compensate` handler that started is undone, newest first, before the execution ends: status `COMPENSATING`, then `FAILED` or `TIMED_OUT`. "Started" includes a step whose worker died before reporting, because its side effect may have happened. A compensation task carries `compensates` (the step) and that step's `idempotency_key`, is retried like its step, and if it gives up the rest still run and the execution ends `COMPENSATION_FAILED`. Cancel does not compensate. Handlers must cope with the original never having happened, or still being in flight: see the demo payment service's voided keys.

## Agent workloads

An LLM agent runs as one activity step that wraps each paid call in `chronos.Remember`:

```go
note, err := chronos.Remember(ctx, task, fmt.Sprintf("llm-%d", i), func(ctx context.Context) (string, chronos.Usage, error) {
    return llm.Complete(ctx, prompt) // text plus its tokens and cost
})
```

The result is saved with the server before the handler moves on. If the worker dies, the retried step gets its saved calls back and pays only for the one it was cut off in (ADR 0006). The execution's `usage` adds up every saved call's tokens and cost, including those of the attempt that died. Also:

- **Rate limits:** return `chronos.RetryAfter(err, d)` on a 429 and the step is retried after `d` instead of its backoff.
- **Per-provider limits:** `CHRONOS_PROVIDER_LIMITS=anthropic=4` on every server caps how many tasks of steps with that `provider` are leased at once in each namespace, across all workers.
- **Large outputs:** an output over 64 KiB is stored once and passed to later steps as `{"$blob": id}`; `task.Result` and `client.Resolve` fetch it.

[examples/agent](examples/agent) is a research agent on Claude Opus 5.5 (or a fake LLM for tests): research, an approval that expires after 24 h, a re-check of the findings, then publish.

## Python SDK and MCP server

[`sdk/python`](sdk/python) is the Python client and worker SDK (standard library only, Python 3.10+). It works like the Go SDK, with `task.remember(key, call)` for saved calls:

```python
from chronos import Client, Worker, Usage

c = Client("http://localhost:8080")
Worker(c, "w1", ["py"], {"greet": lambda t: {"hi": t.input["name"]}}).run()
```

[examples/pyagent](examples/pyagent) is the research agent again, built with Pydantic AI. `ChronosModel` wraps the agent's model and saves each request through `remember`, so a retried step replays the requests it already paid for:

```bash
cd examples/pyagent
uv run agent.py register && uv run agent.py worker --fake    # without --fake: Claude Opus 5.5
```

`cmd/chronos-mcp` is an MCP server over stdio with four tools: `start_workflow`, `get_execution` (status, steps, LLM cost), `get_history` and `send_signal` (how a human approves a step). To use it from Claude Desktop, build it and add it to `claude_desktop_config.json`:

```bash
go build -o ~/bin/chronos-mcp ./cmd/chronos-mcp
```
```json
{"mcpServers": {"chronos": {"command": "/Users/you/bin/chronos-mcp",
  "env": {"CHRONOS_URL": "http://localhost:8080", "CHRONOS_API_KEY": ""}}}}
```

Then ask Claude to "start a py-research run on Postgres as a job queue", "what is it waiting for?" and "approve it".

## Guarantees

At-least-once execution of each step. A worker that dies is detected within one lease (30 s) and its step reruns elsewhere. Side effects stay single because every attempt carries `idempotency_key = executionId:stepId`, identical across retries; pass it to the external service. A slow worker whose lease was reclaimed has a stale fencing token, so its late result is rejected (HTTP 409). Timers and deadlines fire exactly once, however many servers run (each firing re-checks the timer under the execution lock), within about 0.5 s of their due time when idle and p99 2.5 s late during the 100,000-run chaos test.

## License

[MIT](LICENSE)
