-- +goose NO TRANSACTION
-- An interrupted build leaves an invalid index behind; each is dropped first, so a rerun builds a working one.

-- +goose Up
-- one page of a tenant's runs, newest first, without reading every run it ever made (ListExecutions)
DROP INDEX CONCURRENTLY IF EXISTS workflow_execution_page_idx;
CREATE INDEX CONCURRENTLY workflow_execution_page_idx ON workflow_execution (namespace, created_at DESC, id DESC);
-- finds archived runs to delete, and what belongs to them (engine/retention.go)
DROP INDEX CONCURRENTLY IF EXISTS run_archive_archived_at_idx;
CREATE INDEX CONCURRENTLY run_archive_archived_at_idx ON run_archive (archived_at);
DROP INDEX CONCURRENTLY IF EXISTS blob_execution_idx;
CREATE INDEX CONCURRENTLY blob_execution_idx ON blob (execution_id);
DROP INDEX CONCURRENTLY IF EXISTS idempotency_record_run_idx;
CREATE INDEX CONCURRENTLY idempotency_record_run_idx ON idempotency_record ((response->>'id'));

-- +goose Down
DROP INDEX CONCURRENTLY IF EXISTS idempotency_record_run_idx;
DROP INDEX CONCURRENTLY IF EXISTS blob_execution_idx;
DROP INDEX CONCURRENTLY IF EXISTS run_archive_archived_at_idx;
DROP INDEX CONCURRENTLY IF EXISTS workflow_execution_page_idx;
