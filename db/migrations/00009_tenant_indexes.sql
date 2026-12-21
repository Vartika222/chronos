-- +goose NO TRANSACTION
-- +goose Up
ALTER TABLE workflow_execution VALIDATE CONSTRAINT workflow_execution_definition_fkey;
-- counts a tenant's open runs on every start, for its quota
-- An interrupted build leaves an invalid index behind; drop it, so a rerun builds a working one.
DROP INDEX CONCURRENTLY IF EXISTS workflow_execution_open_idx;
CREATE INDEX CONCURRENTLY workflow_execution_open_idx ON workflow_execution (namespace) WHERE status IN ('RUNNING', 'COMPENSATING');

-- +goose Down
DROP INDEX CONCURRENTLY IF EXISTS workflow_execution_open_idx;
