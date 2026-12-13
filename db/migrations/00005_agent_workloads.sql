-- +goose Up
-- Phase 7: AI agent workloads.

-- The provider an activity calls (e.g. "anthropic"), copied from its step, so claims can cap how
-- many of one provider's tasks are leased at once across every worker and server.
ALTER TABLE task ADD COLUMN provider text;
CREATE INDEX task_leased_provider_idx ON task (provider) WHERE status = 'LEASED' AND provider IS NOT NULL;

-- Saved calls: a step's worker saves each expensive call's result (an LLM response) under a key, so
-- a retry of the step replays it instead of paying again. The first save of a key wins. Usage is the
-- call's token count and cost, which the execution's totals add up.
CREATE TABLE step_memo (
    execution_id  uuid        NOT NULL REFERENCES workflow_execution (id),
    step_id       text        NOT NULL, -- a compensation saves under its own '<step>:compensate' id
    key           text        NOT NULL,
    value         jsonb       NOT NULL,
    attempt       int         NOT NULL, -- the attempt that saved it
    input_tokens  bigint      NOT NULL DEFAULT 0,
    output_tokens bigint      NOT NULL DEFAULT 0,
    cost_usd      numeric     NOT NULL DEFAULT 0,
    created_at    timestamptz NOT NULL,
    PRIMARY KEY (execution_id, step_id, key)
);

-- Large step outputs, stored once and referenced from step_execution.output as {"$blob": "<id>"}, so
-- claims, which carry every completed output, stay small. Only blob.go reads or writes this table.
CREATE TABLE blob (
    id           uuid        PRIMARY KEY DEFAULT gen_random_uuid(),
    execution_id uuid        NOT NULL REFERENCES workflow_execution (id),
    data         jsonb       NOT NULL,
    created_at   timestamptz NOT NULL
);

-- timer.kind gains SIGNAL_TIMEOUT: a signal-wait step's expiry (STEP | DEADLINE | SIGNAL_TIMEOUT).

-- +goose Down
DROP TABLE blob, step_memo;
DROP INDEX task_leased_provider_idx;
ALTER TABLE task DROP COLUMN provider;
