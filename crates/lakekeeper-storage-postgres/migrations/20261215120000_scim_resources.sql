CREATE TABLE scim_user (
    id UUID PRIMARY KEY,
    user_id TEXT NOT NULL UNIQUE REFERENCES users (id) ON DELETE CASCADE,
    user_name TEXT NOT NULL UNIQUE,
    external_id TEXT UNIQUE,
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

CREATE INDEX scim_user_user_name_idx ON scim_user (user_name);
CREATE INDEX scim_user_external_id_idx ON scim_user (external_id);
CREATE INDEX scim_group_project_provider_idx ON scim_group (project_id, provider_id);
