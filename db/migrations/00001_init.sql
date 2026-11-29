-- +goose Up
CREATE TABLE workflow_definition (
    name       text        NOT NULL,
    version    int         NOT NULL,
    spec       jsonb       NOT NULL,
    created_at timestamptz NOT NULL DEFAULT now(),
    PRIMARY KEY (name, version)
);

CREATE TABLE workflow_execution (
    id          uuid        PRIMARY KEY DEFAULT gen_random_uuid(),
    namespace   text        NOT NULL DEFAULT 'default',
    def_name    text        NOT NULL,
    def_version int         NOT NULL,
    status      text        NOT NULL, -- RUNNING | COMPLETED | FAILED | CANCELLED
    input       jsonb,
    output      jsonb,
    error       text,
    version     int         NOT NULL DEFAULT 0,
    deadline_at timestamptz,
    created_at  timestamptz NOT NULL DEFAULT now(),
    updated_at  timestamptz NOT NULL DEFAULT now(),
    FOREIGN KEY (def_name, def_version) REFERENCES workflow_definition (name, version)
);
CREATE INDEX workflow_execution_status_idx ON workflow_execution (status, created_at);

CREATE TABLE step_execution (
    id           bigserial PRIMARY KEY,
    execution_id uuid      NOT NULL REFERENCES workflow_execution (id),
    step_id      text      NOT NULL,
    status       text      NOT NULL, -- PENDING | SCHEDULED | COMPLETED | FAILED | CANCELLED
    attempt      int       NOT NULL DEFAULT 0,
    output       jsonb,
    error        text,
    UNIQUE (execution_id, step_id)
);

CREATE TABLE task (
    id                bigserial   PRIMARY KEY,
    step_execution_id bigint      NOT NULL UNIQUE REFERENCES step_execution (id),
    execution_id      uuid        NOT NULL REFERENCES workflow_execution (id),
    queue             text        NOT NULL,
    status            text        NOT NULL, -- READY | LEASED | DONE | CANCELLED
    priority          int         NOT NULL DEFAULT 0,
    available_at      timestamptz NOT NULL DEFAULT now(),
    lease_owner       text,
    lease_expires_at  timestamptz,
    fencing_token     bigint      NOT NULL DEFAULT 0,
    attempts          int         NOT NULL DEFAULT 0
);
CREATE INDEX task_ready_idx ON task (queue, priority DESC, available_at) WHERE status = 'READY';
CREATE INDEX task_leased_idx ON task (lease_expires_at) WHERE status = 'LEASED';

CREATE TABLE attempt (
    id         bigserial   PRIMARY KEY,
    task_id    bigint      NOT NULL REFERENCES task (id),
    attempt_no int         NOT NULL,
    worker_id  text        NOT NULL,
    fencing_token bigint   NOT NULL,
    started_at timestamptz NOT NULL DEFAULT now(),
    ended_at   timestamptz,
    result     text, -- COMPLETED | FAILED | LEASE_EXPIRED
    error      text,
    UNIQUE (task_id, attempt_no)
);

CREATE TABLE history_event (
    execution_id uuid        NOT NULL REFERENCES workflow_execution (id),
    seq          int         NOT NULL,
    type         text        NOT NULL,
    data         jsonb,
    at           timestamptz NOT NULL DEFAULT now(),
    PRIMARY KEY (execution_id, seq)
);

CREATE TABLE worker (
    id             text        PRIMARY KEY,
    queues         text[]      NOT NULL,
    last_heartbeat timestamptz NOT NULL DEFAULT now(),
    status         text        NOT NULL DEFAULT 'ACTIVE'
);

CREATE TABLE idempotency_record (
    key          text        PRIMARY KEY,
    request_hash text        NOT NULL,
    response     jsonb       NOT NULL,
    created_at   timestamptz NOT NULL DEFAULT now()
);

-- Timers, signals and compensation arrive in later migrations.

-- +goose Down
DROP TABLE idempotency_record, worker, history_event, attempt, task, step_execution, workflow_execution, workflow_definition;
