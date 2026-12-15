CREATE TABLE scim_user (
    id UUID PRIMARY KEY,
    user_id TEXT NOT NULL UNIQUE REFERENCES users (id) ON DELETE CASCADE,
    user_name TEXT NOT NULL,
    user_name_key TEXT GENERATED ALWAYS AS (lower(user_name)) STORED,
    external_id TEXT UNIQUE,
    CONSTRAINT scim_user_user_name_key UNIQUE (user_name_key),
    display_name TEXT NOT NULL,
    given_name TEXT,
    family_name TEXT,
    email TEXT,
    active BOOLEAN NOT NULL DEFAULT true,
    created_at TIMESTAMPTZ NOT NULL DEFAULT now(),
    updated_at TIMESTAMPTZ NOT NULL DEFAULT now()
);

CREATE TABLE scim_group (
    id UUID PRIMARY KEY,
    project_id TEXT NOT NULL,
    provider_id TEXT NOT NULL,
    source_id TEXT NOT NULL,
    external_id TEXT UNIQUE,
    display_name TEXT NOT NULL,
    created_at TIMESTAMPTZ NOT NULL DEFAULT now(),
    updated_at TIMESTAMPTZ NOT NULL DEFAULT now(),
    CONSTRAINT scim_group_ident_unique UNIQUE (project_id, provider_id, source_id),
    CONSTRAINT scim_group_project_fkey FOREIGN KEY (project_id) REFERENCES project (project_id) ON DELETE CASCADE
);

CREATE INDEX scim_group_project_provider_idx ON scim_group (project_id, provider_id);

-- Authorizer cleanup that must run after a committed SCIM deactivation/delete.
-- The row is written in the same transaction as the catalog change and removed
-- only after `Authorizer::delete_user` succeeds. It intentionally has no foreign
-- key: the SCIM mapping and catalog user may be gone by the time a retry runs.
CREATE SEQUENCE scim_user_cleanup_generation_seq AS BIGINT;

CREATE TABLE scim_user_cleanup (
    user_id TEXT PRIMARY KEY,
    scim_id UUID NOT NULL,
    generation BIGINT NOT NULL DEFAULT nextval('scim_user_cleanup_generation_seq'),
    created_at TIMESTAMPTZ NOT NULL DEFAULT now(),
    updated_at TIMESTAMPTZ NOT NULL DEFAULT now()
);

CREATE INDEX scim_user_cleanup_scim_id_idx ON scim_user_cleanup (scim_id);
