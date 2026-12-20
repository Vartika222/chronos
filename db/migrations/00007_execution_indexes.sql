-- +goose NO TRANSACTION
-- Phase 10: indexes for the statements that find an execution's tasks and pending timers (cancelSteps,
-- nextCompensation, end). Without them each was a sequential scan of the whole table, run while
-- holding the execution's lock: 30-100 ms at 500,000 tasks, and growing with every run kept.
-- CONCURRENTLY, so a live database keeps taking writes while they build.

-- +goose Up
CREATE INDEX CONCURRENTLY IF NOT EXISTS task_execution_id_idx ON task (execution_id);
CREATE INDEX CONCURRENTLY IF NOT EXISTS timer_pending_execution_idx ON timer (execution_id) WHERE status = 'PENDING';

-- +goose Down
DROP INDEX CONCURRENTLY IF EXISTS timer_pending_execution_idx;
DROP INDEX CONCURRENTLY IF EXISTS task_execution_id_idx;
