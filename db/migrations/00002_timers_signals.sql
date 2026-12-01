-- +goose Up
-- Durable timers: a timer step's wait (kind STEP) and a workflow's deadline (kind DEADLINE).
-- Rows, not memory, so a restart loses nothing; firing happens in a Transition, so a timer fires once.
CREATE TABLE timer (
    id                bigserial   PRIMARY KEY,
    execution_id      uuid        NOT NULL REFERENCES workflow_execution (id),
    step_execution_id bigint      REFERENCES step_execution (id), -- NULL for DEADLINE
    kind              text        NOT NULL, -- STEP | DEADLINE
    fire_at           timestamptz NOT NULL,
    status            text        NOT NULL DEFAULT 'PENDING' -- PENDING | FIRED | CANCELLED
);
CREATE INDEX timer_due_idx ON timer (fire_at) WHERE status = 'PENDING';

-- External signals. Buffered (consumed_by NULL) until a signal-wait step with the same name takes one.
CREATE TABLE signal (
    id           bigserial   PRIMARY KEY,
    execution_id uuid        NOT NULL REFERENCES workflow_execution (id),
    name         text        NOT NULL,
    payload      jsonb,
    consumed_by  bigint      REFERENCES step_execution (id),
    created_at   timestamptz NOT NULL
);
CREATE INDEX signal_buffered_idx ON signal (execution_id, name, id) WHERE consumed_by IS NULL;

-- Step timeouts: a cap on one attempt's duration that heartbeats do not extend.
ALTER TABLE task ADD COLUMN timeout_ms bigint NOT NULL DEFAULT 0;
ALTER TABLE task ADD COLUMN attempt_deadline timestamptz;
CREATE INDEX task_attempt_deadline_idx ON task (attempt_deadline) WHERE status = 'LEASED';

-- +goose Down
DROP INDEX task_attempt_deadline_idx;
ALTER TABLE task DROP COLUMN attempt_deadline, DROP COLUMN timeout_ms;
DROP TABLE signal, timer;
