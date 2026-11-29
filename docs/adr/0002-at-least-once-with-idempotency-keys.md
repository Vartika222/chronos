# ADR 0002: At-least-once execution plus idempotency keys, not exactly-once

**Status:** accepted · 2026-11-29

## Context

A worker can perform a side effect (charge a card) and crash before reporting it. No engine can tell "crashed before the charge" from "crashed after the charge" without the external system's help, so exactly-once execution of arbitrary side effects is impossible.

## Decision

- Each step runs at least once. Lost workers are detected by lease expiry and the step is retried.
- Each attempt carries `idempotency_key = executionId:stepId`, the same on every retry of that step. Workers pass it to external services (e.g. Stripe's `Idempotency-Key`, or a unique constraint), which dedupe.
- Each claim increments a fencing token. Heartbeats and results must present the current token, so a slow "zombie" worker cannot overwrite a newer attempt.

## Consequences

- Effects are exactly-once only where the downstream service honours the key; Chronos says so plainly.
- A lease expiry counts as a failed attempt toward `max_attempts`.
- Handlers must be safe to rerun.
