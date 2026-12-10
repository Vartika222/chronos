# Glossary

Domain terms used in code, docs and reviews. Add a term when a module is named after it.

**Transition**: the only way to change an execution's state. One transaction that locks (execution row, then task row), checks the fencing token when a worker's lease is involved, rejects the change if the execution is no longer RUNNING, applies the change, advances the DAG, commits, and only then wakes idle pollers for newly ready tasks. Lives in `internal/engine/transition.go`; start, complete, fail, sweep, cancel, timer firing and signals are all transitions.

**Execution lifecycle**: an execution's statuses (`RUNNING`, `COMPENSATING`, `COMPLETED`, `FAILED`, `TIMED_OUT`, `CANCELLED`, `COMPENSATION_FAILED`) and every move between them. It is the only code that changes an execution's status, and each move writes the status once along with its `WORKFLOW_<status>` event. A Transition asks it whether a change is allowed (`mayChange`) and calls it to `end`, `complete`, or finish compensating an execution. Lives in `internal/engine/lifecycle.go`.

**Timer**: a durable wait, stored as a row in `timer`. A timer step's wait has kind `STEP`, and a workflow deadline has kind `DEADLINE`. Any server fires a due timer in a Transition that re-checks it under the execution lock, so it fires once.

**Signal**: an external event delivered to an execution by name (`POST /v1/executions/{id}/signals`). It is buffered until a `signal-wait` step with that name is waiting, then completes that step with the signal's payload as its output.

**Deadline**: a workflow-level timeout set at start. When it passes, the execution ends as `TIMED_OUT`. A step's `timeout_ms` is different: it caps one attempt, and the attempt is retried.

**Clock**: where "now" comes from: Postgres `now()` in production, or a fake clock in tests (ADR 0004).

**Compensation**: the undo of a step (a refund for a charge), named by the step's `compensate` field. When an execution fails or times out it becomes `COMPENSATING` and runs the compensation of every step that started, newest first, as ordinary tasks; then it ends `FAILED`/`TIMED_OUT`, or `COMPENSATION_FAILED` if one gave up (ADR 0005). Lives in `internal/engine/compensation.go`.
