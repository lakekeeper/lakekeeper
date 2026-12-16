-- Dropping a namespace clears it as the default namespace of view versions, and Postgres checks
-- `view_version_default_namespace_id_fkey` once per deleted namespace. Both find the view versions
-- through this index.
CREATE INDEX IF NOT EXISTS view_version_default_namespace_id_idx ON view_version (default_namespace_id);
