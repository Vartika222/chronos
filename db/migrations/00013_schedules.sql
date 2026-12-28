-- +goose Up
-- A workflow started on a cron expression (internal/engine/schedules.go). One row per schedule, not per run.
CREATE TABLE schedule (
    namespace   text        NOT NULL,
    name        text        NOT NULL,
    workflow    text        NOT NULL, -- its latest version runs
    cron        text        NOT NULL,
    input       jsonb,
    timeout_ms  bigint      NOT NULL DEFAULT 0,
    next_at     timestamptz NOT NULL,
    last_run_id text        NOT NULL DEFAULT '', -- not a foreign key: old runs may be deleted
    PRIMARY KEY (namespace, name)
);
CREATE INDEX schedule_due_idx ON schedule (next_at);

-- +goose Down
DROP TABLE schedule;
