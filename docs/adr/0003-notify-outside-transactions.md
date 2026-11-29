# ADR 0003: Send NOTIFY after commit, coalesced, as a hint only

**Status:** accepted · 2026-11-29

## Context

Idle workers long-poll and are woken by Postgres `LISTEN/NOTIFY`. The first version called `pg_notify` inside every transaction that scheduled a task (every start and almost every completion). The benchmark stalled near 600 commits/s however many workers or connections were added; starts ran at only ~150/s.

Postgres serialises the commits of transactions that issued `NOTIFY` behind one global lock, held through the WAL flush. So every notifying commit waited for the previous one's fsync, which capped the whole engine at about one commit per fsync.

## Decision

- State transactions never call `NOTIFY`.
- After a commit makes tasks ready, the server wakes exactly that many of its own idle pollers per queue, in memory.
- A background notifier sends one `NOTIFY` at a time to tell the other servers, carrying the ready counts per queue; kicks that arrive while one is pending merge into it. Servers ignore their own notifications.
- Wake-ups are hints, not state. Every poller also re-checks the table every `PollRecheck` (1 s), so a lost notification costs latency, never correctness.

## Consequences

- Starts went from ~150/s to ~1,800/s and task throughput from ~580/s to ~850/s on the same hardware (see [benchmarks](../benchmarks.md)).
- Waking one poller per ready task, instead of every poller, cut p95 dispatch latency at 500 tasks/s from 57 ms to 16 ms.
- A server that crashes between commit and notify leaves other servers' pollers to find the task on their next re-check, within 1 s.
