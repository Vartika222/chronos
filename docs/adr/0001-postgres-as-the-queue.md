# ADR 0001: Postgres is both the source of truth and the task queue

**Status:** accepted · 2026-11-29

## Context

Chronos must never lose an acknowledged state transition. A separate broker (Kafka, SQS, Redis) would put task state in a second system, so every transition would need a dual write or an outbox, and every failure between the two writes is a correctness question.

## Decision

Tasks are rows in Postgres. Workers claim them with `UPDATE … WHERE id = (SELECT … FOR UPDATE SKIP LOCKED LIMIT 1)`, which lets many dispatchers claim different rows concurrently without blocking or double-claiming. Completing a step, appending its history event and inserting the next tasks happen in one transaction. Idle long-polls wait on `LISTEN/NOTIFY` instead of polling the table.

## Consequences

- One system to reason about: a transition is either fully committed or not at all.
- Postgres is a single point of failure (mitigated with managed HA later) and a throughput ceiling. The chaos/load phase measures where that ceiling is; the scaling path is batch claims, then sharding by execution id, then a broker fed by a transactional outbox.
- Lock order is fixed (execution row, then task row) to avoid deadlocks; the claim touches only the task row.
