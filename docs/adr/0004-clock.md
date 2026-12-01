# ADR 0004: Postgres is the clock; tests override it through a parameter

**Status:** accepted · 2026-11-30

## Context

Phase 5 needs a `Clock` so a test can prove that a 24-hour timer survives a restart and fires once, without waiting 24 hours. But almost every time in Chronos is computed inside SQL: lease expiry, backoff, the sweeper's comparison, and now timers and deadlines. A Go clock cannot move Postgres `now()`. Passing Go's `time.Now()` into every query instead would let servers with skewed clocks disagree about whether a lease has expired.

## Decision

- Every statement that reads or writes a time takes a `now` parameter and uses `coalesce($n::timestamptz, now())`.
- `Engine.Clock` is nil in production, so the parameter is NULL and Postgres's `now()` stays the one clock every server shares.
- Tests set `Engine.Clock` to a fake and jump it forward. "Restart" is a second `Engine` on the same database with the same clock.
- A Transition reads the clock once and carries it as `x.now`, so one transition happens at one time.

## Consequences

- The 24 h proof runs in about 2 s ([phase5_test.go](../../internal/engine/phase5_test.go)), and timeout, deadline and backoff tests assert exact times instead of ranges.
- Production behaviour is unchanged: `coalesce(NULL, now())` is `now()`.
- Go-side intervals (Poll's recheck, the sweep and timer tickers) still run on real time. With a fake clock, tests call `FireTimersOnce` and `SweepOnce` directly.
- New time-related SQL must follow the pattern. A bare `now()` silently ignores the test clock.
