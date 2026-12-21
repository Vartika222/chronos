# ADR 0008: Production Postgres replicates synchronously

**Status:** accepted · 2026-12-21

## Context

Chronos tells a worker "completed" once Postgres commits. With asynchronous replication, the default in CloudNativePG, a commit can be lost when the primary dies before a standby has it. The new primary would then run a finished step again, and could forget runs whose start was already confirmed.

## Decision

- Every commit waits until at least one of two standbys has it (`synchronous: {method: any, number: 1, dataDurability: required}`).
- With no standby left, writes wait instead of continuing unprotected.
- On Google Cloud the same role is played by Cloud SQL HA, which writes synchronously to a disk in a second zone.

## Consequences

- Each transaction costs one more network round trip.
- Losing both standbys stops Chronos until one returns. That is the safe direction for a workflow engine: late work is recoverable, forgotten work isn't.
- An error during a failover doesn't say whether the commit happened. That is already handled: starts carry idempotency keys, and a repeated completion is refused by its fencing token.
