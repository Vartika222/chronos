# Glossary

Domain terms used in code, docs and reviews. Add a term when a module is named after it.

**Transition**: the only way to change an execution's state. One transaction that locks (execution row, then task row), checks the fencing token when a worker's lease is involved, rejects the change if the execution is no longer RUNNING, applies the change, advances the DAG, commits, and only then wakes idle pollers for newly ready tasks. Lives in `internal/engine/transition.go`; start, complete, fail, sweep, cancel, timer firing and signals are all transitions.

**Execution lifecycle**: an execution's statuses (`RUNNING`, `COMPENSATING`, `COMPLETED`, `FAILED`, `TIMED_OUT`, `CANCELLED`, `COMPENSATION_FAILED`) and every move between them. It is the only code that changes an execution's status, and each move writes the status once along with its `WORKFLOW_<status>` event. A Transition asks it whether a change is allowed (`mayChange`) and calls it to `end`, `complete`, or finish compensating an execution. Lives in `internal/engine/lifecycle.go`.

**Step lifecycle**: a step's statuses (`PENDING`, `SCHEDULED`, `WAITING`, `COMPLETED`, `SKIPPED`, `FAILED`, `CANCELLED`), its task's (`READY`, `LEASED`, `DONE`, `CANCELLED`), and every move between them made inside a Transition: create, schedule, wait, complete, requeue, give up, cancel. It is the only code that writes those rows there, and each move writes its status along with its history event. Every move out of `LEASED` bumps the task's fencing token, and every newly ready task is counted for the post-commit wake-up. Its functions only queue SQL onto the caller's batch. The claim and heartbeat (dispatcher.go) are outside it. Lives in `internal/engine/steps.go`.

**Idempotent request**: a Transition a client may safely repeat under an idempotency key: starting a run (by a client, or by a Schedule, keyed by its due time), sending a signal, or a Run retry (keyed by its run). It happens at most once per key: the record of its answer commits with the change, and a repeat gets that answer, even one that raced the first. The same key with a different request is refused. A worker's report isn't one; its fencing token does that job. Lives in `internal/engine/idempotency.go`.

**Timer**: a durable wait, stored as a row in `timer`. A timer step's wait has kind `STEP`, and a workflow deadline has kind `DEADLINE`. Any server fires a due timer in a Transition that re-checks it under the execution lock, so it fires once.

**Signal**: an external event delivered to an execution by name (`POST /v1/executions/{id}/signals`). It is buffered until a `signal-wait` step with that name is waiting, then completes that step with the signal's payload as its output.

**Deadline**: a workflow-level timeout set at start. When it passes, the execution ends as `TIMED_OUT`. A step's `timeout_ms` is different: it caps one attempt, and the attempt is retried.

**Clock**: where "now" comes from: Postgres `now()` in production, or a fake clock in tests (ADR 0004).

**Compensation**: the undo of a step (a refund for a charge), named by the step's `compensate` field. When an execution fails or times out it becomes `COMPENSATING` and runs the compensation of every step that started, newest first, as ordinary tasks; then it ends `FAILED`/`TIMED_OUT`, or `COMPENSATION_FAILED` if one gave up (ADR 0005). Lives in `internal/engine/compensation.go`.

**Saved call**: the result of one expensive call (an LLM request) that a step's worker saved under a key, with what it cost (`POST /v1/tasks/{id}/memo`, `chronos.Remember`). A retry of the step gets its saved calls back and replays them instead of paying again (ADR 0006). Stored in `step_memo`; lives in `internal/engine/memo.go`.

**Usage**: what a saved call cost: input and output tokens and dollars, and the model it used. An execution's usage is the sum over its saved calls; its cost view splits that by step and model.

**Run retry**: a new execution of a run that ended without completing, with the same workflow version, input and timeout (`POST /v1/executions/{id}/retry`). `retry_of` links the new run to the old one. A run is retried at most once. Not to be confused with a step's retries, which are attempts within one run.

**Execution trace**: the OpenTelemetry trace of one run: a span per attempt and a child span per saved call. Its trace id is the execution id. Lives in `internal/engine/observe.go`, with the metrics.

**Provider**: the external service an activity step calls (`provider` field, e.g. `anthropic`). `CHRONOS_PROVIDER_LIMITS` caps how many of a provider's tasks are leased at once in each namespace, across all workers and servers.

**Blob**: a step output over 64 KiB, stored once and referenced as `{"$blob": id}` so claims stay small. Lives in `internal/engine/blob.go`.

**Retention**: deleting an archived run for good, `CHRONOS_DELETE_AFTER` after it was archived (off by default). Lives in `internal/engine/retention.go`.

**Condition**: a step's `when`: a comparison of one value of the run (its input, or a dependency's output) with a constant. A step whose condition is false, or whose dependencies were all skipped, is `SKIPPED` (ADR 0010). Lives in `internal/engine/conditions.go`.

**Settled**: said of a step that is `COMPLETED` or `SKIPPED`, so its dependents can be decided.

**Schedule**: a workflow started at the times a cron expression names. Not to be confused with *scheduling a step*, which queues its task. Each due time is an Idempotent request, so it starts one run (ADR 0011). Lives in `internal/engine/schedules.go`.

**Chaos run**: the phase 10 experiment (`cmd/chaos`): many runs of three workflow shapes while workers and servers are killed, workers are paused past their lease, and the network between workers and servers is slowed, reset and cut. It passes only if every invariant holds afterwards.

**Invariant checker**: `chaos/invariants.sql`, run after every chaos run: no run stuck, one successful attempt per step of a completed run, one charge per payment step, a refund for every failed order's charge, no history gaps, no timer fired twice.

**Zombie**: a worker that lost its lease (paused, partitioned, slow) but doesn't know yet. Its late reports carry an old fencing token and are refused, counted in `chronos_stale_reports_total`.

**Tenant**: a namespace with API keys and, optionally, a quota. Its definitions, runs, tasks, blobs and workers are invisible to other tenants. The operator's key, and Go code that names no tenant, act in the namespace `default`; only the engine's sweeper and timers reach every tenant (ADR 0007). Lives in `internal/engine/tenant.go`.

**Quota**: the most runs a tenant may have open (`RUNNING` or `COMPENSATING`) at once. A start over it is refused with 429.

**Worker protocol**: how a worker and the server deal with one task: poll, heartbeat until the report is delivered, report a result or a failure, retry a report the server couldn't take, drain on shutdown. A report with an `error` field, even an empty one, is a failure; an output that can't be sent fails the step for good. The Go and Python SDKs implement it, and both must pass `sdk/protocol/scenarios.json`.

**Drain**: what a worker does on SIGTERM: stop polling, finish the tasks in flight (up to `Worker.Drain`, or `drain` in Python, 20 seconds by default), report them, exit.

**Failover**: the Postgres primary dies and a standby takes over. Chronos answers errors meanwhile (`/readyz` is 503) and continues with everything it had confirmed (ADR 0008).
