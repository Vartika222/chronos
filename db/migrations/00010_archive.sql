-- +goose Up
-- An ended run's steps, tasks, attempts, history, timers and signals move here as one row, so the tables that
-- every claim and report works on hold only recent runs (internal/engine/archive.go). The run itself stays
-- in workflow_execution, with its blobs and saved calls. steps, attempts and history are in the API's own shape.
CREATE TABLE run_archive (
    execution_id uuid        PRIMARY KEY REFERENCES workflow_execution (id),
    steps        jsonb       NOT NULL,
    attempts     jsonb       NOT NULL,
    history      jsonb       NOT NULL,
    signals      jsonb       NOT NULL, -- not in the API: kept because one that no step took is recorded nowhere else
    archived_at  timestamptz NOT NULL
);
ALTER TABLE workflow_execution ADD COLUMN archived boolean NOT NULL DEFAULT false;

-- +goose Down
-- +goose StatementBegin
DO $$ BEGIN
    IF EXISTS (SELECT 1 FROM run_archive) THEN
        RAISE EXCEPTION 'archived runs exist: rolling back would lose their steps and history';
    END IF;
END $$;
-- +goose StatementEnd
ALTER TABLE workflow_execution DROP COLUMN archived;
DROP TABLE run_archive;
