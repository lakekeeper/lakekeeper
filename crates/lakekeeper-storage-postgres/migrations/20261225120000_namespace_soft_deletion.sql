-- Namespace soft deletion: a deletion batch owns expiration, purge and task state
-- for the namespaces and active tabulars removed by one drop.

CREATE TABLE namespace_deletion_batch (
    batch_id          uuid PRIMARY KEY DEFAULT uuid_generate_v1mc(),
    warehouse_id      uuid NOT NULL REFERENCES warehouse(warehouse_id),
    root_namespace_id uuid NOT NULL,
    root_parent_namespace_id uuid,
    deleted_at        timestamptz NOT NULL,
    expires_at        timestamptz NOT NULL,
    purge             boolean NOT NULL,
    state             text NOT NULL DEFAULT 'pending'
                      CHECK (state IN ('pending', 'expiring')),
    task_id           uuid,
    CHECK (expires_at >= deleted_at)
);
CREATE INDEX namespace_deletion_batch_due_idx
    ON namespace_deletion_batch (warehouse_id, state, expires_at);
CREATE UNIQUE INDEX namespace_deletion_batch_root_uq
    ON namespace_deletion_batch (warehouse_id, root_namespace_id);
-- root_parent_namespace_id is captured from the live parent at drop and has no FK:
-- the parent may be hard-deleted before this batch.

ALTER TABLE namespace
    ADD COLUMN deleted_at timestamptz,
    ADD COLUMN deletion_batch_id uuid
        REFERENCES namespace_deletion_batch(batch_id),
    ADD CONSTRAINT namespace_deleted_state_ck
        CHECK ((deleted_at IS NULL) = (deletion_batch_id IS NULL));

ALTER TABLE namespace DROP CONSTRAINT unique_namespace_per_warehouse;
CREATE UNIQUE INDEX namespace_live_name_uq
    ON namespace (warehouse_id, namespace_name) WHERE deleted_at IS NULL;
CREATE INDEX namespace_deleted_name_idx
    ON namespace (warehouse_id, deleted_at, namespace_id) WHERE deleted_at IS NOT NULL;
CREATE INDEX namespace_deletion_batch_idx
    ON namespace (deletion_batch_id) WHERE deletion_batch_id IS NOT NULL;

ALTER TABLE tabular
    ADD COLUMN deletion_batch_id uuid
        REFERENCES namespace_deletion_batch(batch_id),
    ADD CONSTRAINT tabular_batch_is_deleted_ck
        CHECK (deletion_batch_id IS NULL OR deleted_at IS NOT NULL);
CREATE INDEX tabular_deletion_batch_idx
    ON tabular (deletion_batch_id) WHERE deletion_batch_id IS NOT NULL;

DROP TRIGGER IF EXISTS set_updated_at_and_increment_version ON namespace;

CREATE TRIGGER set_updated_at_and_increment_version
BEFORE UPDATE ON namespace
FOR EACH ROW
WHEN (
       OLD.namespace_name        IS DISTINCT FROM NEW.namespace_name
    OR OLD.namespace_properties  IS DISTINCT FROM NEW.namespace_properties
    OR OLD.protected             IS DISTINCT FROM NEW.protected
    OR OLD.warehouse_id          IS DISTINCT FROM NEW.warehouse_id
    OR OLD.deleted_at            IS DISTINCT FROM NEW.deleted_at
    OR OLD.deletion_batch_id     IS DISTINCT FROM NEW.deletion_batch_id
)
EXECUTE FUNCTION set_updated_at_and_increment_version();

DROP VIEW IF EXISTS active_tables;
DROP VIEW IF EXISTS active_views;
DROP VIEW IF EXISTS active_tabulars;

CREATE VIEW active_tabulars AS
SELECT t.tabular_id,
       t.namespace_id,
       t.name,
       t.typ,
       t.metadata_location,
       t.fs_protocol,
       t.fs_location,
       t.warehouse_id,
       t.tabular_namespace_name AS namespace_name
  FROM tabular t
  JOIN warehouse w
    ON t.warehouse_id = w.warehouse_id
   AND w.status = 'active'::warehouse_status
  JOIN namespace n
    ON n.namespace_id = t.namespace_id
   AND n.warehouse_id = t.warehouse_id
 WHERE t.deleted_at IS NULL
   AND n.deleted_at IS NULL;

CREATE VIEW active_tables AS
SELECT tabular_id AS table_id,
       namespace_id,
       warehouse_id,
       name,
       metadata_location,
       fs_protocol,
       fs_location
  FROM active_tabulars t
 WHERE typ = 'table'::tabular_type;

CREATE VIEW active_views AS
SELECT tabular_id AS view_id,
       namespace_id,
       warehouse_id,
       name,
       metadata_location,
       fs_protocol,
       fs_location
  FROM active_tabulars t
 WHERE typ = 'view'::tabular_type;
