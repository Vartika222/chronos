# ADR 0011: A scheduled run is an idempotent start

**Status:** accepted · 2026-12-28

## Context

Every server may see the same schedule come due, and a server can die between starting its run and noting that it did. The usual answers are a leader that alone runs schedules, or a lock held across both writes.

## Decision

- A schedule is one row with its next due time. Every server looks for due rows every half second.
- The start uses the idempotency key `chronos:schedule:<namespace>/<name>:<due time>`, so all servers and all retries get the same run. Then the row moves on to the next time, only if it still holds the time just started.
- After downtime a schedule runs once and goes on from now.
- Putting a schedule again with the same cron keeps its place, so an application can put its schedules at every startup.

## Consequences

- No leader election, no lock, and no new way to start a run: quotas, metrics and history work as for any other.
- Missed times are merged into one late run. A job that must run for every period has to work out the period itself.
- Overlap is allowed. A run doesn't wait for the previous one.
- A tenant at its quota gets its run late, when a slot is free.
- Daylight saving: a time that doesn't exist on the day the clocks change isn't run that day. Schedules in UTC don't have the problem.
