-- +goose Up
-- A tenant is a namespace with API keys. Its workflow definitions, runs and queues are its own.
CREATE TABLE tenant (
    namespace     text        PRIMARY KEY,
    max_open_runs int         CHECK (max_open_runs > 0), -- NULL = no quota
    created_at    timestamptz NOT NULL DEFAULT now()
);

CREATE TABLE api_key (
    id         text        PRIMARY KEY, -- shown to operators, to revoke by
    hash       bytea       NOT NULL UNIQUE, -- SHA-256 of the key; the key itself is never stored
    namespace  text        NOT NULL REFERENCES tenant (namespace),
    created_at timestamptz NOT NULL DEFAULT now(),
    revoked_at timestamptz
);

ALTER TABLE worker ADD COLUMN namespace text NOT NULL DEFAULT 'default';
ALTER TABLE workflow_definition ADD COLUMN namespace text NOT NULL DEFAULT 'default';
ALTER TABLE workflow_execution DROP CONSTRAINT workflow_execution_def_name_def_version_fkey;
ALTER TABLE workflow_definition DROP CONSTRAINT workflow_definition_pkey, ADD PRIMARY KEY (namespace, name, version);
-- NOT VALID: checking existing runs would hold the lock for a full scan; 00009 does it without blocking writes.
ALTER TABLE workflow_execution ADD CONSTRAINT workflow_execution_definition_fkey
    FOREIGN KEY (namespace, def_name, def_version) REFERENCES workflow_definition (namespace, name, version) NOT VALID;

-- Stored names with a "/" now start with their namespace (engine.scoped), so a repeated start still finds its run.
UPDATE idempotency_record SET key = 'default/' || key WHERE key LIKE '%/%' AND key NOT LIKE 'signal:%';

-- +goose Down
-- The old schema has no tenants: their runs would become everyone's, and shared workflow names would clash.
-- +goose StatementBegin
DO $$ BEGIN
    IF EXISTS (SELECT 1 FROM workflow_definition WHERE namespace <> 'default') THEN
        RAISE EXCEPTION 'tenants still have workflows: export and delete their runs and definitions before rolling back';
    END IF;
END $$;
-- +goose StatementEnd
UPDATE idempotency_record SET key = substr(key, 9) WHERE key LIKE 'default/%';
ALTER TABLE workflow_execution DROP CONSTRAINT workflow_execution_definition_fkey;
ALTER TABLE workflow_definition DROP CONSTRAINT workflow_definition_pkey, ADD PRIMARY KEY (name, version);
ALTER TABLE workflow_execution ADD CONSTRAINT workflow_execution_def_name_def_version_fkey
    FOREIGN KEY (def_name, def_version) REFERENCES workflow_definition (name, version);
ALTER TABLE workflow_definition DROP COLUMN namespace;
ALTER TABLE worker DROP COLUMN namespace;
DROP TABLE api_key, tenant;
