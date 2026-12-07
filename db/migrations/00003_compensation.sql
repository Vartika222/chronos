-- +goose Up
-- Saga compensation. While a failed or timed-out execution runs its compensations its status is
-- COMPENSATING, and end_status holds the status it ends with afterwards (FAILED, TIMED_OUT, or
-- COMPENSATION_FAILED once a compensation gives up). Compensations are ordinary step_execution and
-- task rows whose step_id is the compensated step's id + ':compensate'.
ALTER TABLE workflow_execution ADD COLUMN end_status text;

-- +goose Down
ALTER TABLE workflow_execution DROP COLUMN end_status;
