# ADR 0009: Ended runs are archived by moving them, not by partitioning

**Status:** accepted · 2026-12-23

## Context

A five-step run leaves about 28 rows in the tables that every claim and report works on. Nothing removed them, so those tables and their indexes grew with every run ever made. With 150,000 old runs (749 MB) that did not slow claims or reports measurably; what it threatens is disk space, vacuum time, and indexes that no longer fit in memory.

## Decision

- An hour after a run ends (`CHRONOS_ARCHIVE_AFTER`, `0` = never), one transaction moves its steps, attempts, history and signals into one `run_archive` row and deletes the originals, with its tasks and timers. The run's own row, saved calls and blobs stay.
- `GET` on a run, its history and its attempts looks in the busy tables first and then in the archive, so readers see no difference. A run moves in one commit, so that order can't miss it.
- Run ids are version 7 UUIDs. They start with the time, so new rows go to the end of each index instead of to random pages all over it.

**Why not partitions?** Dropping a partition is cheaper than deleting rows, but a partition holds a period, and a run can outlive any period (an approval that waits for weeks). Partitioning would also put the partition key in every primary and foreign key.

## Consequences

- **Archiving costs throughput while it runs**: about a quarter in three on/off pairs with runs archived 2 s after they ended (benchmarks.md). The hour's wait moves that work out of a short burst's way, but a server that is busy all day pays it all day.
- It moved about 1,000 runs a second, faster than one Postgres here can complete them. 150,500 runs take 301 MB in the archive. Space freed in the busy tables is reused, not returned to the disk.
- SQL written against `step_execution`, `task`, `attempt` or `history_event` sees only recent runs. `cmd/chaos` turns archiving off for this reason.
- What an archived task and timer row held beyond the history (queue, priority, exact due time) is gone.
- A server from before this version shows an archived run without steps. During a rolling upgrade, set `CHRONOS_ARCHIVE_AFTER=0` until every server is new.
- `workflow_execution`, `run_archive` and `idempotency_record` still grow, unless `CHRONOS_DELETE_AFTER` is set (since v1.0): it deletes a run and everything about it that long after it was archived.
- An id tells when its run was created. Ids made in the same minute start alike, so the console shows the last 8 characters.
