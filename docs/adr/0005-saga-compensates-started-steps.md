# ADR 0005: Sagas undo every step that started, not only the ones that completed

**Status:** accepted · 2026-12-06

## Context

Phase 6 adds Saga compensation: a step may name a `compensate` handler (refund for charge) that runs if the workflow fails or times out. The classic rule is to compensate only completed steps. But Chronos is at-least-once: a worker can charge the card and then die, or lose its lease, before reporting. The step is not COMPLETED, yet the money moved. If the workflow then fails, the classic rule never refunds it. The phase 6 chaos test hits this case in nearly every run.

## Decision

- Compensate every step with a handler that was claimed at least once (`task.attempts > 0`), whatever its status, including the step whose failure ended the workflow. A step that was scheduled but never claimed had no effect and is skipped.
- Run compensations one at a time, newest task first. Task ids grow in scheduling order, and a step is scheduled only after its dependencies complete, so this is a reverse topological order.
- A compensation is an ordinary task (step id `<step>:compensate`) with its step's queue, timeout and retry policy, and the idempotency key of the step it undoes.
- Compensation runs for FAILED and TIMED_OUT. Cancel stops without undoing anything.
- If a compensation gives up, the remaining ones still run, and the execution ends as COMPENSATION_FAILED for a human to resolve.

## Consequences

- Compensation handlers must be safe when the original never happened, and must stop an original that is still in flight from landing afterwards. The demo payment service does this: a refund of a key with no charge marks it voided, and a later charge on that key is refused.
- While compensating, the execution's status is COMPENSATING. Only its compensation tasks may change it; cancel and signals get 409.
- Mutation-checked: restricting compensation to completed steps, or dropping the void marker, makes [saga_test.go](../../internal/engine/saga_test.go) fail.
