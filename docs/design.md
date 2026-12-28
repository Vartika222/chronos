# Chronos — PRD, Design Plan, System Design & Tech Stack

Nov 29, 2026 · @powerpuff girls

## Overview

Chronos is a small durable-execution engine: you define a multi-step workflow once, and it runs to completion exactly as defined even when workers and the coordinator crash mid-run. It is a deliberately smaller, readable cousin of Temporal, Netflix Conductor and AWS Step Functions.

**Engineering thesis:** can a workflow engine built on one Postgres database guarantee durable progress and safe recovery when coordinators and workers fail, and how far does it scale before Postgres becomes the bottleneck?

**The headline result to aim for:** "100,000 workflows, workers and the coordinator killed at random every few seconds, 0 lost workflows, 0 duplicate side effects, recovery under 30 s, measured at N tasks/sec on one Postgres."

**Where it fits:** IncidentPilot, Threadline and Signal Desk show AI and data work. Chronos adds the missing piece: distributed coordination under failure. Later, Signal Desk's Phase 5 backtests can run as Chronos workflows, so the engine has a real user.

## PRD

### Problem

Long-running business processes (refunds, onboarding, payments, AI agent runs) are chains of steps that can take hours or days. Plain job queues lose track of progress when a process crashes. They can also run a step twice, or forget a 24-hour wait. Teams end up hand-writing state tables, retry loops and cron jobs, and getting them subtly wrong.

### Users

| User | What they need from Chronos |
| --- | --- |
| Backend developer | Define a workflow in Go (or JSON), start it, and trust it to finish |
| Platform / on-call engineer | See what is stuck, why, and retry or cancel it |
| You, in an interview | A demo where machines die and nothing is lost |

### Goals (MVP)

1. Run workflows defined as a DAG of steps across many workers.
2. Persist every state change, so a crash loses no acknowledged progress.
3. Recover abandoned work automatically through leases.
4. Retry failed steps per policy, without duplicating protected side effects.
5. Support durable timers and external signals ("wait 24 h for approval").
6. Run compensation (Saga) when a workflow fails part-way.
7. Show every execution's history in a UI.

### Non-goals

- Exactly-once execution of arbitrary external side effects. Chronos gives at-least-once execution plus idempotency keys, and says so.
- Multi-region, multi-language SDKs, BPMN, a visual drag-and-drop builder.
- Full multi-tenancy. One `namespace` column is enough to show the idea.
- Deterministic code replay like Temporal. That is a stretch goal.

### Functional requirements

| Area | Requirement |
| --- | --- |
| Definitions | Register a workflow as JSON or via the Go SDK; versions are immutable; DAG validated on register (no cycles, no missing deps) |
| Steps | Types: `activity`, `timer`, `signal-wait`; branches as conditions on steps ([ADR 0010](adr/0010-conditions-on-steps.md)); per-step timeout and retry policy |
| Execution | Start, cancel, query status; input/output passed between steps by reference |
| Workers | Register with capabilities (task queues); long-poll for tasks; heartbeat while running |
| Leases | Each claimed task has a lease (default 30 s); expired leases are reclaimed and retried |
| Retries | Exponential backoff with jitter; retryable vs non-retryable errors; dead-letter after max attempts |
| Idempotency | Every attempt carries a stable key (`execution:step:logical-attempt`) workers pass to external calls |
| Timers | Persistent; fire within 1 s of due time after normal operation; survive restarts |
| Signals | `POST /signals` delivers external events (approval, webhook) to a waiting workflow |
| Compensation | Each step may declare an undo handler; on failure or timeout, every step that started is compensated, newest first ([ADR 0005](adr/0005-saga-compensates-started-steps.md)) |
| Observability | Event history per execution; metrics (queue depth, lease expiries, latency); traces |
| API safety | Mutating endpoints accept an `Idempotency-Key` header |

### Non-functional targets (to verify by load test)

| Metric | Target |
| --- | --- |
| Task dispatch throughput | 1,000 tasks/s on one Postgres (local M4) |
| Workflow start throughput | 200 starts/s |
| Dispatch latency p95 (task ready → claimed) | under 50 ms |
| API p95 latency | under 100 ms |
| Worker failure detection | under 30 s (one lease period) |
| Coordinator recovery | under 10 s after restart |
| Durability | 0 acknowledged transitions lost; 0 duplicate protected side effects |

### Acceptance criteria

- [ ] A 5-step workflow with one parallel branch runs end to end across 3+ workers
- [ ] Killing a worker mid-step: the task is reclaimed and finishes elsewhere
- [ ] Killing the coordinator: all executions resume after restart
- [ ] A step failing twice then succeeding follows its backoff policy
- [ ] A duplicated delivery does not double-charge the fake payment service
- [ ] A 24-hour timer (compressed via test clock) survives a restart and fires once
- [ ] A failed booking step triggers refund + release compensation
- [ ] The UI shows the full timeline of any execution, including retries and which worker ran each attempt
- [ ] The chaos run (100,000 workflows) passes the invariant checker

## Design plan

Build it in six two-week phases: correctness on one machine first, then distribution, then proof. Each phase ends with a gate you can demo. Weeks are relative; start once Signal Desk reaches its Phase 2 stopping point.

&#91;embedded content: 12-week build plan · 6 phases, 2 stopping points\]

The two highlighted gates are stopping points: after week 6 Chronos is a working MVP you can show, and after week 10 it has its headline chaos result. Kubernetes and the write-up come last because they add little until the engine is proven.

**Rules for the whole build**

- Write a failing test before each mechanism (lease expiry, fencing, timer firing), against real Postgres via Testcontainers.
- Record each major decision as a short ADR in `docs/` (why Postgres as the queue, why at-least-once). These become interview answers.
- Run a 5-minute mini chaos test in CI from week 4 onward, so regressions show up early.

## System design

Everything that must not be lost lives in Postgres, and every state change commits in one transaction together with its history event. Servers are stateless and can be killed at any time. Workers are untrusted and can vanish at any time. Correctness comes from three mechanisms: transactional state transitions, leases with fencing tokens, and idempotency keys on side effects.

### Architecture

&#91;embedded content: Chronos architecture · one server type, one database\]

Workers pull work; the server never pushes. Killing any box except Postgres loses nothing, because every decision is committed there first.

### Components

One deployable `chronos-server` holds all of these as modules. Run two or more instances; they coordinate only through Postgres.

| Module | Responsibility |
| --- | --- |
| API | REST for definitions, executions, signals, queries; auth via API key; `Idempotency-Key` handling |
| Registry | Validates and stores immutable workflow versions (DAG check, step schema) |
| Coordinator | Decides what happens next when a step completes, fails or a signal/timer arrives; writes the transition + event in one transaction; makes the next steps `READY` |
| Dispatcher | Serves worker long-polls by claiming `READY` tasks with `FOR UPDATE SKIP LOCKED` and granting a lease |
| Lease sweeper | Every few seconds, finds expired leases, bumps the fencing token and returns the task to `READY` (or fails it after max attempts) |
| Timer service | Claims due timers with `SKIP LOCKED` and hands them to the coordinator; also fires retry backoffs and step timeouts |
| Query / history | Reads executions and event history for the UI |

Any server instance can run any module. Sweeper and timer work is shared safely because every claim uses row locks, so no leader election is needed.

### Data model (Postgres)

| Table | Key columns | Notes |
| --- | --- | --- |
| `workflow_definition` | `name`, `version`, `spec jsonb`, `created_at` | PK (`name`, `version`); immutable |
| `workflow_execution` | `id`, `namespace`, `def_name`, `def_version`, `status`, `input jsonb`, `output jsonb`, `version int`, `deadline_at` | `version` = optimistic lock for transitions |
| `step_execution` | `id`, `execution_id`, `step_id`, `status`, `attempt`, `next_attempt_at`, `output jsonb` | unique (`execution_id`, `step_id`) |
| `task` | `id`, `step_execution_id`, `queue`, `status`, `priority`, `available_at`, `lease_owner`, `lease_expires_at`, `fencing_token bigint` | partial index on (`queue`, `priority`, `available_at`) where `status = 'READY'` |
| `attempt` | `id`, `task_id`, `attempt_no`, `worker_id`, `started_at`, `ended_at`, `result`, `error` | unique (`task_id`, `attempt_no`) |
| `timer` | `id`, `execution_id`, `kind`, `fire_at`, `status` | index on `fire_at` where `status = 'PENDING'` |
| `signal` | `id`, `execution_id`, `name`, `payload jsonb`, `consumed` | buffered until a step waits for it |
| `history_event` | `execution_id`, `seq`, `type`, `data jsonb`, `at` | PK (`execution_id`, `seq`); append-only, no gaps |
| `worker` | `id`, `queues text[]`, `last_heartbeat`, `status` | for the UI and health |
| `idempotency_record` | `key`, `request_hash`, `response jsonb` | for the server's own mutating APIs |

### Core mechanisms

**1. Claiming a task (dispatch).** A worker long-polls `POST /v1/tasks/poll` for its queues. The dispatcher runs:

```sql
UPDATE task SET status = 'LEASED',
       lease_owner = :worker, lease_expires_at = now() + interval '30 seconds',
       fencing_token = fencing_token + 1
WHERE id = (
  SELECT id FROM task
  WHERE status = 'READY' AND queue = ANY(:queues) AND available_at <= now()
  ORDER BY priority DESC, available_at
  FOR UPDATE SKIP LOCKED LIMIT 1)
RETURNING id, fencing_token, payload;
```

`SKIP LOCKED` lets many dispatchers claim different tasks concurrently without blocking or double-claiming. With nothing ready, the request waits (up to 30 s) on a Postgres `LISTEN/NOTIFY` wake-up instead of hammering the database.

**2. Leases and fencing.** The worker heartbeats every 10 s to extend the lease. If it dies, the sweeper sees `lease_expires_at < now()`, increments `fencing_token` and sets the task back to `READY` (with backoff). If the old worker was only slow and later reports completion, its token no longer matches and the server rejects the result. This is how a "zombie" worker is kept from overwriting newer work.

**3. Atomic transitions.** Completing a step is one transaction: verify the fencing token; mark the attempt and step done; append a `history_event` with the next `seq`; let the coordinator evaluate the DAG; insert `task` rows for newly ready steps (or a `timer`, or complete the workflow). Either all of it commits or none of it does. Concurrent updates to the same execution are serialised with `SELECT … FOR UPDATE` on the execution row.

**4. Idempotency.** Delivery is at-least-once: a worker can finish a payment, then crash before reporting it. Every attempt receives a stable key `executionId:stepId` (the same across retries of that step). Workers pass it to external services (as Stripe's `Idempotency-Key`, or a unique constraint in your own DB). The demo payment service enforces it, so a retry returns the original result instead of charging twice.

**5. Durable timers.** "Wait 24 h", retry backoff and step timeouts are all rows in `timer` (or `available_at` on a task). Nothing is held in memory, so a restart loses nothing. Timer workers claim due rows with `SKIP LOCKED`; the coordinator handles the firing in a transaction, so a timer fires once. Use a `Clock` interface so tests can jump time.

**6. Signals.** `POST /executions/{id}/signals` stores the signal and, in the same transaction, wakes any step waiting for that name. A signal that arrives before the wait is buffered.

**7. Compensation (Saga).** A step may declare `compensate: <handler>`. When a workflow fails or times out, the coordinator schedules the compensations of every step that started (completed or not: at-least-once means an unreported step may have had its effect), newest first, one at a time, as ordinary tasks with their step's retries and idempotency key ([ADR 0005](adr/0005-saga-compensates-started-steps.md)).

**8. Execution lifecycle.** An execution's status changes only in `internal/engine/lifecycle.go`, and each change writes the status once together with its `WORKFLOW_<status>` event. A database CHECK constraint (migration 00004) holds the column to these values:

| From | To | When |
|---|---|---|
| RUNNING | COMPLETED | every step completed |
| RUNNING | CANCELLED | cancelled (never compensates) |
| RUNNING | FAILED / TIMED_OUT | a step gave up / the deadline passed, with no started step to undo |
| RUNNING | COMPENSATING | the same, with a started step to undo; `end_status` holds FAILED or TIMED_OUT |
| COMPENSATING | `end_status` | no compensation left; `end_status` is COMPENSATION_FAILED if one gave up |

While an execution is COMPENSATING, only its compensation tasks may change it: cancel and signals get 409.

**9. Agent workloads.** An agent loop is one activity step whose worker saves each LLM call's result and usage under a per-step key (`step_memo`); a retry receives them at claim and replays them, so a crash costs at most the call in flight ([ADR 0006](adr/0006-agent-runs-save-calls-inside-one-step.md)). A worker's `retry_after_ms` (a provider's 429) replaces the backoff for one retry. Steps may name a `provider`; with `CHRONOS_PROVIDER_LIMITS`, a claim skips tasks whose provider is at its limit and re-counts under a per-provider advisory lock, so concurrent claims on any server cannot overshoot. Outputs over 64 KiB are stored in `blob` and referenced as `{"$blob": id}`, keeping claims small (only `blob.go` touches that table, so S3 can replace it). A signal-wait step with `timeout_ms` gets a `SIGNAL_TIMEOUT` timer; a delivered signal cancels it, and firing fails the step and the execution.

### Failure model

| Failure | What Chronos does | Guarantee |
| --- | --- | --- |
| Worker crashes mid-task | Lease expires within 30 s; sweeper re-queues; another worker retries | Step completes; side effects protected by idempotency key |
| Worker finishes but its report is lost | Lease expires, step retried, external service dedupes by key | No duplicate charge |
| Slow "zombie" worker reports late | Fencing token mismatch → result rejected | No stale overwrite |
| Server instance killed | Other instance keeps serving; in-flight HTTP requests fail and workers retry; uncommitted transactions roll back | No acknowledged transition lost |
| All servers down | Workers back off and retry; state is in Postgres | Resumes on restart |
| Postgres down | System unavailable (single point of failure, documented) | No corruption; Cloud SQL HA / RDS Multi-AZ on Kubernetes, failover tested |
| Network partition worker ↔ server | Treated as a worker crash once the lease expires | As above |
| Duplicate API start request | `Idempotency-Key` returns the original execution | One execution |

### API

| Method | Endpoint | Purpose |
| --- | --- | --- |
| POST | `/v1/workflows` | Register a workflow version |
| GET | `/v1/workflows/{name}/versions/{v}` | Fetch a definition |
| POST | `/v1/workflows/{name}/executions` | Start an execution (idempotent) |
| GET | `/v1/executions/{id}` | Status, step states, output |
| GET | `/v1/executions/{id}/history` | Ordered event history |
| POST | `/v1/executions/{id}/signals` | Deliver an external signal |
| POST | `/v1/executions/{id}/cancel` | Cancel (stops without compensating; ADR 0005) |
| POST | `/v1/executions/{id}/retry` | Retry a failed execution from the failed step |
| POST | `/v1/tasks/poll` | Worker long-poll; returns a task + lease + fencing token |
| POST | `/v1/tasks/{id}/heartbeat` | Extend lease (rejected if token is stale) |
| POST | `/v1/tasks/{id}/complete` | Report success or failure with token (`retry_after_ms` on a 429) |
| POST | `/v1/tasks/{id}/memo` | Save a call's result and usage for the step (ADR 0006) |
| GET | `/v1/blobs/{id}` | A large step output stored by reference |
| GET | `/v1/workers` | Registered workers and health |

`chronos-mcp` exposes start, get execution, get history and send signal as MCP tools over stdio, calling this API; it needs no database access and passes `CHRONOS_API_KEY` through.

### Scaling path (only when measured)

1. Tune first: batch claims (`LIMIT 10`), connection pooling (pgxpool), partial indexes, `history_event` partitioned by month.
2. Shard by `execution_id` hash across several Postgres databases, with one dispatcher pool per shard.
3. Only then move dispatch to Kafka/SQS, with Postgres remaining the source of truth via a transactional outbox.

### Kubernetes deployment (weeks 11–12)

The engine is built and proven on Docker Compose; Kubernetes is the final phase, where the lease design meets real pod lifecycles. Develop it locally on `kind` or `k3d`, then deploy the same Helm chart to GKE Autopilot (EKS works too).

| Piece | Kubernetes object / tool | What it shows |
| --- | --- | --- |
| Server | `Deployment` (2+ replicas) + `Service` + `PodDisruptionBudget` (minAvailable 1) | Rolling deploys never take every coordinator down |
| Workers | `Deployment` per task queue | Workers are disposable; any pod can die |
| Autoscaling | KEDA `ScaledObject` with the PostgreSQL scaler on `SELECT count(*) FROM task WHERE status = 'READY'` | Workers scale from 1 to N on backlog, back down when idle |
| Health | `readinessProbe` (DB reachable) and `livenessProbe` on the server | Traffic only reaches healthy instances |
| Graceful shutdown | Worker handles SIGTERM: stop polling, finish current task or let its lease lapse, exit within `terminationGracePeriodSeconds` | Scale-down and deploys lose no work |
| Config + secrets | `ConfigMap`; DB credentials via Secret Manager / External Secrets | No secrets in the image or repo |
| Database | Cloud SQL Postgres with HA (or RDS Multi-AZ) via Terraform | Managed failover; Chronos must survive it |
| Chaos | Chaos Mesh `PodChaos` (kill), `NetworkChaos` (partition, latency) as YAML | Chaos defined as code, repeatable in CI |
| Observability | Prometheus Operator `ServiceMonitor`, Grafana, OpenTelemetry Collector | Same dashboards as local |

**Two extra experiments only Kubernetes enables:**

1. **Backlog surge:** dump 50,000 workflows at once, and chart KEDA scaling workers up, queue depth draining, then workers scaling down. Verify zero lost or duplicated tasks during scale-down.
2. **Database failover:** trigger a Cloud SQL failover mid-run. Measure how long Chronos is unavailable and confirm every invariant still holds afterwards.

Keep cloud costs low: a short-lived GKE Autopilot cluster plus a small Cloud SQL instance, created with Terraform for each test session and destroyed afterwards.

## Tech stack

One language, one database, no broker in the MVP: Go + Postgres, with Postgres doing double duty as the task queue. Go fits this kind of software: Temporal, Kubernetes and etcd are written in it, goroutines make thousands of long-polls and timers cheap, and one small static binary restarts fast under chaos. Every extra component is a correctness question you would have to answer in an interview, so add each only when a measurement says you need it.

| Layer | Choice | Why |
| --- | --- | --- |
| Language | Go (latest stable) | Goroutines + `context` for cheap concurrency and clean cancellation; the language of infra tooling |
| HTTP | `net/http` + `chi` router | Standard library first; `chi` only adds routing and middleware |
| Database + queue | PostgreSQL 17+ | One transactional source of truth; `FOR UPDATE SKIP LOCKED` gives a safe concurrent queue |
| DB access | `pgx` v5 + `pgxpool` + `sqlc` | Hand-written SQL so locking and transactions stay visible; `sqlc` generates type-safe Go from it |
| Migrations | `goose` | Versioned SQL migrations, run on startup or in CI |
| Logging | `log/slog` (structured JSON) | Standard library; execution and task ids on every line |
| Worker protocol | HTTP long-poll (JSON) | Simple to debug with curl; any language can be a worker; gRPC is an optional later swap |
| SDK | Go library (`sdk/go`); Python SDK as a stretch goal | Worker loop, heartbeats, idempotency key helper; a Python SDK proves it is language-agnostic |
| Frontend | React + TypeScript + Vite, TanStack Query, React Flow (read-only graph) | Execution list, timeline, DAG view with live step states |
| Metrics | `prometheus/client_golang` → Prometheus → Grafana | Queue depth, lease expiries, dispatch latency, retries |
| Tracing | OpenTelemetry Go SDK → Jaeger | One trace per workflow, one span per attempt |
| Testing | `go test -race`, `testcontainers-go` (real Postgres), `rapid` property tests | Test against real locking behaviour; the race detector catches concurrency bugs early |
| Load + chaos | Go load generator (`cmd/loadgen`), Toxiproxy, `docker kill` script | Kill and partition processes on a schedule |
| CI | GitHub Actions + `golangci-lint` | Build, lint, tests, a nightly short chaos run |
| Local runtime | Docker Compose on the M4 (weeks 1–10); kind or k3d cluster (weeks 11–12) | Whole system in one command |
| Cloud (final phase) | Kubernetes: Helm chart on GKE Autopilot (or EKS), Cloud SQL / RDS Postgres with HA, KEDA, Chaos Mesh, Terraform | Autoscaling on queue depth, graceful shutdown, chaos as code, a real database failover |

**Added later, only if measured:** Redis (if polling load on Postgres hurts), Kafka/SQS (if dispatch outgrows Postgres), partitioned history tables (if history dominates writes).

### Local footprint on the M4 (24 GB)

| Container | Count | Approx. RAM |
| --- | --- | --- |
| Postgres | 1 | 1–2 GB |
| Chronos server (Go) | 2 (to test failover) | 50–150 MB each |
| Workers (Go) | 10–50 | 20–50 MB each |
| Prometheus + Grafana + Jaeger | 3 | \~1.5 GB |
| Toxiproxy + fake payment service | 2 | \~0.1 GB |

Total is roughly 4–6 GB, far less than the JVM version would need, so you can run 50 workers locally. Run the 100,000-workflow test on the M4. A local kind cluster adds about 2–3 GB, still well within 24 GB; then repeat a smaller run on GKE for the cloud numbers.

### Repository layout

```
chronos/
  cmd/
    chronos-server/   # main: API, coordinator, dispatcher, sweeper, timers
    loadgen/          # load generator for benchmarks and chaos
  internal/
    api/              # HTTP handlers, idempotency middleware
    coordinator/      # DAG evaluation, state transitions
    dispatcher/       # SKIP LOCKED claims, long-poll, LISTEN/NOTIFY
    sweeper/          # lease expiry, fencing
    timers/           # durable timers, backoff, timeouts
    store/            # sqlc-generated queries + transactions
  db/
    migrations/       # goose SQL files
    queries/          # SQL that sqlc compiles
  sdk/
    go/               # Go worker SDK
    python/           # stretch goal
  ui/                 # React app
  examples/           # refund, order saga, agent workflow
  chaos/              # kill scripts, Toxiproxy config, invariant checker SQL
  deploy/             # docker-compose, helm chart, keda + chaos-mesh manifests, terraform
  docs/               # design doc, ADRs, benchmark results
```

## Chaos experiment and interview pitch

The chaos run is the project's proof: it either passes the invariant checker or it doesn't.

### Setup

1. Start 100,000 workflows of three shapes: the refund flow, the order saga (with \~5% injected booking failures) and a fan-out of 10 parallel steps.
2. Every 5–15 s, `docker kill` a random worker. Every 2 minutes, kill one server instance. Use Toxiproxy to add 200 ms latency and drop 1% of worker connections.
3. The fake payment service records every charge with its idempotency key and fails 2% of calls after committing (the "lost acknowledgement" case).
4. Run until every workflow is terminal or 30 minutes pass. In weeks 11–12, repeat it on Kubernetes as Chaos Mesh experiments while KEDA scales workers up and down.

### Invariants checked afterwards (in SQL)

- Every workflow is `COMPLETED`, `FAILED` or `CANCELLED`. None stuck.
- Every completed workflow has exactly one successful attempt per step.
- The payment service has exactly one charge per (workflow, payment step). Every failed saga has exactly one matching refund.
- Event sequence numbers per execution have no gaps.
- No timer fired twice.

### Report

| Measure | Report |
| --- | --- |
| Throughput | Tasks/s, with and without chaos |
| Dispatch latency | p50 / p95 / p99 |
| Lease expiries | Count, and how many led to duplicate deliveries |
| Duplicate deliveries absorbed by idempotency | Count |
| Recovery time after server kill | p95 |
| Where it breaks | The worker count or task rate at which Postgres CPU or lock waits saturate |

Publish the numbers, graphs and the failure model in the README, including any bugs the chaos run found. Those bugs make the best interview stories.

### Interview pitch

> Chronos is a durable workflow engine I built on Postgres. Workers claim tasks with `SKIP LOCKED` and hold 30-second leases. Every state change commits in the same transaction as its event, and side effects are protected by idempotency keys and fencing tokens. To prove it, I ran 100,000 workflows while killing workers and the coordinator every few seconds. Nothing was lost, nothing was charged twice, and the engine recovered in under N seconds at M tasks per second. The chaos run found \[your bug\], which I fixed by \[your fix\].

Expect follow-ups on: why at-least-once rather than exactly-once, what happens during a network partition, why Postgres rather than Kafka, and where it stops scaling.
