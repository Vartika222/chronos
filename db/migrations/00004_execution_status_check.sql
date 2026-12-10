-- +goose Up
-- The Execution lifecycle's statuses (internal/engine/lifecycle.go). 00001's comment predates
-- timers and sagas; this is the full set:
--   RUNNING, COMPENSATING (undoing started steps), COMPLETED, FAILED, TIMED_OUT, CANCELLED,
--   COMPENSATION_FAILED (a compensation gave up).
-- end_status, set only while COMPENSATING, is the status the execution ends with afterwards.
ALTER TABLE workflow_execution
    ADD CONSTRAINT workflow_execution_status_check CHECK (status IN
        ('RUNNING', 'COMPENSATING', 'COMPLETED', 'FAILED', 'TIMED_OUT', 'CANCELLED', 'COMPENSATION_FAILED')),
    ADD CONSTRAINT workflow_execution_end_status_check CHECK (end_status IN
        ('FAILED', 'TIMED_OUT', 'COMPENSATION_FAILED'));

-- +goose Down
ALTER TABLE workflow_execution
    DROP CONSTRAINT workflow_execution_status_check,
    DROP CONSTRAINT workflow_execution_end_status_check;
