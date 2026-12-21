# ADR 0007: A tenant is a namespace; queues are kept apart by name

**Status:** accepted · 2026-12-21

## Context

Phase 11 requires per-tenant API keys and quotas. One server and one database serve every tenant, and the claim query is the hottest path in the system (phase 10), so isolation must not slow it down.

## Decision

- A tenant is a namespace with API keys. The key decides the namespace of every `/v1` request; a client never names one. `CHRONOS_API_KEY` stays the operator's key, in the namespace `default`, so existing setups behave as before.
- Definitions, runs and workers carry a `namespace` column. The lock that starts every change to a run checks it, and so does every read. Another tenant's run or task answers 404, as if it didn't exist.
- Queues are kept apart by name: tenant `acme`'s queue `orders` is stored as `acme/orders`. Names can't contain `/`, so the claim query, its index and the wake-ups needed no change.
- A key is 130 random bits and is stored as a SHA-256 hash. It is shown once, when created. Keys and quotas are managed with `chronos-server key` and `chronos-server quota` from the operator's shell; there is no admin API to protect.
- A quota limits a tenant's open runs. Starts by a tenant with a quota lock its `tenant` row, so racing starts can't pass the limit. Tenants without one take no lock. Over the limit is `429` with `Retry-After`.

## Consequences

- A revoked key works for up to 30 seconds on servers that used it recently (the key cache).
- Starts of a tenant with a quota run one at a time. shortcut: fine up to a few hundred starts a second; keep a counter per tenant if one needs more.
- `/metrics` covers all tenants and names their queues, so it must stay on a private network, as before.
- Tenants share workers' database capacity: a quota caps how many runs are open, not how fast they run.
- A call that names no namespace acts in `default`, not in all of them: a mistake then hides data instead of exposing it. Only the engine's own sweeper and timers reach every tenant, through a context that code outside the package can't make.
- Every new `/v1` route must be added to `TestTenantsCannotReachEachOther`, and every new `Engine` method to `TestEveryMethodKeepsToItsTenant`. Both fail if one is missing.
