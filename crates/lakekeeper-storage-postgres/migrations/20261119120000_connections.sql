-- Connections: a project's links to external databases. Every table of this feature starts with `connection`.

CREATE TABLE connection (
    connection_id uuid PRIMARY KEY DEFAULT uuid_generate_v1mc(),
    project_id    text NOT NULL,
    name          text COLLATE case_insensitive NOT NULL,
    -- The connection type, such as `postgres`, with its endpoint and settings, typed in Rust like a warehouse's storage profile.
    profile       jsonb NOT NULL,
    -- Login for the database, in the secret store.
    secret_id     uuid NOT NULL,
    -- Raised by every change to the connection and by every sync that stores changes. A sync stores nothing if the version changed after the sync began.
    version       bigint NOT NULL DEFAULT 0,
    created_at    timestamptz NOT NULL DEFAULT now(),
    updated_at    timestamptz,
    CONSTRAINT connection_project_id_fkey FOREIGN KEY (project_id) REFERENCES project (project_id),
    CONSTRAINT connection_name_unique UNIQUE (project_id, name)
);

SELECT trigger_updated_at_and_version_if_distinct('connection');

-- ---- Objects that discovery found, the same for every relational engine ----
-- What only one engine has, such as Postgres oids, is in that engine's tables under the same id.

CREATE TABLE connection_database_schema (
    database_schema_id uuid PRIMARY KEY,
    connection_id      uuid NOT NULL REFERENCES connection ON DELETE CASCADE,
    -- Byte-exact: `Orders` and `orders` are two objects.
    name               text COLLATE "C" NOT NULL,
    comment            text,
    -- Set while the schema is missing from the database. The first sync after it has been missing for the profile's `missing-object-grace-seconds` deletes the row.
    missing_since      timestamptz,
    CONSTRAINT connection_database_schema_name_unique UNIQUE (connection_id, name)
);

CREATE TABLE connection_relation (
    relation_id        uuid PRIMARY KEY,
    database_schema_id uuid NOT NULL REFERENCES connection_database_schema ON DELETE CASCADE,
    name               text COLLATE "C" NOT NULL,
    comment            text,
    missing_since      timestamptz,
    CONSTRAINT connection_relation_name_unique UNIQUE (database_schema_id, name)
);

CREATE TABLE connection_column (
    column_id   uuid PRIMARY KEY,
    relation_id uuid NOT NULL REFERENCES connection_relation ON DELETE CASCADE,
    name        text COLLATE "C" NOT NULL,
    -- As the database writes it.
    data_type   text NOT NULL,
    nullable    boolean NOT NULL,
    comment     text,
    CONSTRAINT connection_column_name_unique UNIQUE (relation_id, name)
);

-- ---- Postgres ----

-- The database that a new login must reach, as Postgres identifies it: the one the login reached at creation or at the last change of the endpoint to another database, or that the last sync read. A sync compares it and its WAL with its own read to decide whether it may follow oids to find renames.
CREATE TABLE connection_postgres_database (
    connection_id               uuid PRIMARY KEY REFERENCES connection ON DELETE CASCADE,
    system_identifier           bigint NOT NULL,
    database_oid                oid NOT NULL,
    -- WAL position in bytes and WAL timeline from the latest sync that gave them since this identity was stored. Both are null if no such sync gave them.
    wal_position                bigint,
    wal_timeline                bigint,
    -- True from a change of the endpoint to another database until the next sync, which matches objects by name only: the stored oids may belong to another database.
    objects_from_other_database boolean NOT NULL
);

CREATE TABLE connection_postgres_schema (
    database_schema_id uuid PRIMARY KEY REFERENCES connection_database_schema ON DELETE CASCADE,
    oid                oid NOT NULL
);

CREATE TYPE connection_postgres_relation_kind AS ENUM
    ('table', 'partitioned-table', 'view', 'materialized-view', 'foreign-table');

CREATE TABLE connection_postgres_relation (
    relation_id uuid PRIMARY KEY REFERENCES connection_relation ON DELETE CASCADE,
    oid         oid NOT NULL,
    kind        connection_postgres_relation_kind NOT NULL
);

CREATE TABLE connection_postgres_column (
    column_id uuid PRIMARY KEY REFERENCES connection_column ON DELETE CASCADE,
    -- Also the column order.
    attnum    smallint NOT NULL
);
