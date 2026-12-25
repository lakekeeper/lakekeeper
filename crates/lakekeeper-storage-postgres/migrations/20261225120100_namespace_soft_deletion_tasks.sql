-- Namespace soft deletion tasks: allow tasks for a namespace deletion batch.

-- The checks and partial index below reference the old entity_type values, so they are
-- dropped before the enum swap and recreated with the same predicates afterwards.

ALTER TABLE task
    DROP CONSTRAINT IF EXISTS task_warehouse_id_check,
    DROP CONSTRAINT IF EXISTS task_entity_check;
ALTER TABLE task_log
    DROP CONSTRAINT IF EXISTS task_log_warehouse_id_check,
    DROP CONSTRAINT IF EXISTS task_log_entity_check;

DROP INDEX IF EXISTS task_warehouse_entity_id_queue_idx;

ALTER TYPE entity_type RENAME TO entity_type_old;
CREATE TYPE entity_type AS ENUM (
    'table', 'view', 'project', 'warehouse',
    'namespace', 'role', 'user', 'server', 'generic-table',
    'namespace-deletion-batch'
);

ALTER TABLE task
    ALTER COLUMN entity_type TYPE entity_type USING entity_type::text::entity_type;
ALTER TABLE task_log
    ALTER COLUMN entity_type TYPE entity_type USING entity_type::text::entity_type;
DROP TYPE entity_type_old;

CREATE INDEX task_warehouse_entity_id_queue_idx
    ON task (warehouse_id, entity_id, queue_name)
    WHERE entity_type IN ('table', 'view', 'generic-table');

-- The entity checks keep the NOT VALID state from 20261015120000; they still apply to new rows.
ALTER TABLE task
    ADD CONSTRAINT task_warehouse_id_check CHECK (
        (entity_type = 'project' AND warehouse_id IS NULL)
        OR (entity_type IN ('warehouse', 'table', 'view', 'generic-table',
                            'namespace-deletion-batch')
            AND warehouse_id IS NOT NULL)
    ),
    ADD CONSTRAINT task_entity_check CHECK (
        (entity_type IN ('project', 'warehouse')
            AND entity_name IS NULL)
        OR (entity_type IN ('table', 'view', 'generic-table')
            AND entity_id IS NOT NULL AND entity_name IS NOT NULL)
        OR (entity_type = 'namespace-deletion-batch'
            AND entity_id IS NOT NULL AND entity_name IS NULL)
    ) NOT VALID;

ALTER TABLE task_log
    ADD CONSTRAINT task_log_warehouse_id_check CHECK (
        (entity_type = 'project' AND warehouse_id IS NULL)
        OR (entity_type IN ('warehouse', 'table', 'view', 'generic-table',
                            'namespace-deletion-batch')
            AND warehouse_id IS NOT NULL)
    ),
    ADD CONSTRAINT task_log_entity_check CHECK (
        (entity_type IN ('project', 'warehouse')
            AND entity_name IS NULL)
        OR (entity_type IN ('table', 'view', 'generic-table')
            AND entity_id IS NOT NULL AND entity_name IS NOT NULL)
        OR (entity_type = 'namespace-deletion-batch'
            AND entity_id IS NOT NULL AND entity_name IS NULL)
    ) NOT VALID;
