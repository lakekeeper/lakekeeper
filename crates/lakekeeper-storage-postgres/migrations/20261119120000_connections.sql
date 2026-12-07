-- Connections: a project's links to external databases. Every table of this feature starts with `connection`.

CREATE TABLE connection (
    connection_id uuid PRIMARY KEY DEFAULT uuid_generate_v1mc(),
    project_id    text NOT NULL,
    name          text COLLATE case_insensitive NOT NULL,
    -- The engine and its settings, typed in Rust like a warehouse's storage profile.
    profile       jsonb NOT NULL,
    -- Login for the database, in the secret store.
    secret_id     uuid,
    CONSTRAINT connection_project_id_fkey FOREIGN KEY (project_id) REFERENCES project (project_id),
    CONSTRAINT connection_name_unique UNIQUE (project_id, name)
);

-- ---- Objects that discovery found, the same for every relational engine ----
-- What only one engine has, such as Postgres oids, is in that engine's tables under the same id.

CREATE TABLE connection_database_schema (
    database_schema_id uuid PRIMARY KEY,
    connection_id      uuid NOT NULL REFERENCES connection ON DELETE CASCADE,
    -- Byte-exact: `Orders` and `orders` are two objects.
    name               text COLLATE "C" NOT NULL,
    comment            text,
    -- Set while the schema is missing from the database; the row is deleted once the connection's grace period has passed.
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

-- The database that discovery read last, as Postgres identifies it. Oids are followed to find renames only while it stays the same database and its WAL did not go back.
CREATE TABLE connection_postgres_database (
    connection_id     uuid PRIMARY KEY REFERENCES connection ON DELETE CASCADE,
    system_identifier bigint NOT NULL,
    database_oid      oid NOT NULL,
    -- WAL position in bytes at the last read that gave one; null if the database never gave it.
    wal_position      bigint,
    -- Only one connection on the server may read a database.
    CONSTRAINT connection_postgres_database_identity_unique UNIQUE (system_identifier, database_oid)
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
