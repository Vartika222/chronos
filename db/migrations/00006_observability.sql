-- +goose Up
-- Phase 9: observability and UI.

-- A retry is a new execution of the same workflow version and input; retry_of names the run it retries.
-- A run is retried at most once (the retry's idempotency key is derived from the run's id).
ALTER TABLE workflow_execution ADD COLUMN retry_of uuid REFERENCES workflow_execution (id);
CREATE INDEX workflow_execution_retry_of_idx ON workflow_execution (retry_of) WHERE retry_of IS NOT NULL;

-- The model a saved call used (e.g. "claude-sonnet-5-5"), for the cost view and LLM trace spans.
ALTER TABLE step_memo ADD COLUMN model text NOT NULL DEFAULT '';

-- +goose Down
ALTER TABLE step_memo DROP COLUMN model;
DROP INDEX workflow_execution_retry_of_idx;
ALTER TABLE workflow_execution DROP COLUMN retry_of;
