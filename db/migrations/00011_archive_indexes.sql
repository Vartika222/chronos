-- +goose NO TRANSACTION
-- An interrupted build leaves an invalid index behind; each is dropped first, so a rerun builds a working one.

-- +goose Up
-- finds runs to archive. On created_at, which never changes: an index on updated_at would make every event's
-- update of the run write to all its indexes.
DROP INDEX CONCURRENTLY IF EXISTS workflow_execution_archivable_idx;
CREATE INDEX CONCURRENTLY workflow_execution_archivable_idx ON workflow_execution (created_at)
    WHERE NOT archived AND status IN ('COMPLETED', 'FAILED', 'TIMED_OUT', 'CANCELLED', 'COMPENSATION_FAILED');
-- Deleting a run's rows looks these up, for the rows themselves and for the foreign keys to step_execution.
DROP INDEX CONCURRENTLY IF EXISTS timer_execution_idx;
CREATE INDEX CONCURRENTLY timer_execution_idx ON timer (execution_id);
DROP INDEX CONCURRENTLY IF EXISTS timer_step_idx;
CREATE INDEX CONCURRENTLY timer_step_idx ON timer (step_execution_id) WHERE step_execution_id IS NOT NULL;
DROP INDEX CONCURRENTLY IF EXISTS signal_execution_idx;
CREATE INDEX CONCURRENTLY signal_execution_idx ON signal (execution_id);
DROP INDEX CONCURRENTLY IF EXISTS signal_consumed_by_idx;
CREATE INDEX CONCURRENTLY signal_consumed_by_idx ON signal (consumed_by) WHERE consumed_by IS NOT NULL;
DROP INDEX CONCURRENTLY IF EXISTS timer_pending_execution_idx; -- timer_execution_idx covers it

-- +goose Down
CREATE INDEX CONCURRENTLY IF NOT EXISTS timer_pending_execution_idx ON timer (execution_id) WHERE status = 'PENDING';
DROP INDEX CONCURRENTLY IF EXISTS signal_consumed_by_idx;
DROP INDEX CONCURRENTLY IF EXISTS signal_execution_idx;
DROP INDEX CONCURRENTLY IF EXISTS timer_step_idx;
DROP INDEX CONCURRENTLY IF EXISTS timer_execution_idx;
DROP INDEX CONCURRENTLY IF EXISTS workflow_execution_archivable_idx;
