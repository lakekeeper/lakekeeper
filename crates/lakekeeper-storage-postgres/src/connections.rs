//! Storage of connections and of the objects discovery found in them (tables `connection*`).

use chrono::{DateTime, Utc};
use lakekeeper::{
    ProjectId, SecretId,
    service::{
        CatalogBackendError, ConnectionColumnId, ConnectionDatabaseSchemaId, ConnectionId,
        ConnectionRelationId, ProjectIdNotFoundError, connections,
    },
};
use lakekeeper_connections_postgres::Wal;
use sqlx::{postgres::types::Oid, types::Json};
use uuid::Uuid;

use crate::dbutils::DBErrorHandler;

struct ConnectionRow {
    connection_id: Uuid,
    project_id: String,
    name: String,
    profile: Json<connections::ConnectionProfile>,
    secret_id: Uuid,
    version: i64,
    created_at: DateTime<Utc>,
    updated_at: Option<DateTime<Utc>>,
}

impl From<ConnectionRow> for connections::Connection {
    fn from(row: ConnectionRow) -> Self {
        connections::Connection {
            connection_id: ConnectionId::new(row.connection_id),
            project_id: ProjectId::from_db_unchecked(row.project_id),
            name: row.name,
            profile: row.profile.0,
            secret_id: SecretId::from(row.secret_id),
            version: row.version,
            created_at: row.created_at,
            updated_at: row.updated_at,
        }
    }
}

pub(crate) async fn create_connection(
    request: connections::CreateConnectionRequest,
    transaction: &mut sqlx::Transaction<'_, sqlx::Postgres>,
) -> Result<connections::Connection, connections::CreateConnectionError> {
    let connections::CreateConnectionRequest {
        project_id,
        name,
        profile,
        secret_id,
        database,
    } = request;
    let connection = sqlx::query_as!(
        ConnectionRow,
        r#"
        INSERT INTO connection (project_id, name, profile, secret_id)
        VALUES ($1, $2, $3, $4)
        RETURNING connection_id, project_id, name,
            profile AS "profile: Json<connections::ConnectionProfile>", secret_id, version,
            created_at, updated_at
        "#,
        &project_id,
        &name,
        Json(profile) as _,
        secret_id.into_uuid(),
    )
    .fetch_one(&mut **transaction)
    .await
    .map(connections::Connection::from)
    .map_err(
        |e| match e.as_database_error().and_then(|d| d.constraint()) {
            Some("connection_name_unique") => connections::CreateConnectionError::from(
                connections::ConnectionAlreadyExists::new(name),
            ),
            Some("connection_project_id_fkey") => ProjectIdNotFoundError::new(project_id).into(),
            _ => e.into_catalog_backend_error().into(),
        },
    )?;
    let database = StoredPostgresDatabase {
        database: connections::PostgresDatabase {
            identity: database,
            wal: None,
        },
        objects_from_other_database: false,
    };
    upsert_postgres_database(connection.connection_id, &database, transaction).await?;
    Ok(connection)
}

pub(crate) async fn get_connection<'e, 'c: 'e, E: sqlx::Executor<'c, Database = sqlx::Postgres>>(
    connection_id: ConnectionId,
    executor: E,
) -> Result<Option<connections::Connection>, CatalogBackendError> {
    let row = sqlx::query_as!(
        ConnectionRow,
        r#"
        SELECT connection_id, project_id, name,
            profile AS "profile: Json<connections::ConnectionProfile>", secret_id, version,
            created_at, updated_at
        FROM connection
        WHERE connection_id = $1
        "#,
        *connection_id
    )
    .fetch_optional(executor)
    .await
    .map_err(DBErrorHandler::into_catalog_backend_error)?;
    Ok(row.map(connections::Connection::from))
}

/// A row of `connection_postgres_database`. Every connection has one from its creation on. It is
/// written only in the transaction that creates the connection or under the connection's lock from
/// [`lock_connection`], so a reader that holds the lock sees it match the connection.
struct StoredPostgresDatabase {
    database: connections::PostgresDatabase,
    objects_from_other_database: bool,
}

async fn get_postgres_database(
    connection_id: ConnectionId,
    transaction: &mut sqlx::Transaction<'_, sqlx::Postgres>,
) -> Result<StoredPostgresDatabase, CatalogBackendError> {
    let row = sqlx::query!(
        r#"
        SELECT system_identifier, database_oid, wal_position, wal_timeline,
            objects_from_other_database
        FROM connection_postgres_database
        WHERE connection_id = $1
        "#,
        *connection_id
    )
    .fetch_one(&mut **transaction)
    .await
    .map_err(DBErrorHandler::into_catalog_backend_error)?;
    Ok(StoredPostgresDatabase {
        database: connections::PostgresDatabase {
            identity: connections::PostgresDatabaseIdentity {
                system_identifier: row.system_identifier,
                database_oid: row.database_oid.0,
            },
            wal: row
                .wal_position
                .zip(row.wal_timeline)
                .map(|(position, timeline)| Wal { position, timeline }),
        },
        objects_from_other_database: row.objects_from_other_database,
    })
}

async fn upsert_postgres_database(
    connection_id: ConnectionId,
    stored: &StoredPostgresDatabase,
    transaction: &mut sqlx::Transaction<'_, sqlx::Postgres>,
) -> Result<(), CatalogBackendError> {
    let StoredPostgresDatabase {
        database,
        objects_from_other_database,
    } = stored;
    sqlx::query!(
        r#"
        INSERT INTO connection_postgres_database (connection_id, system_identifier, database_oid,
            wal_position, wal_timeline, objects_from_other_database)
        VALUES ($1, $2, $3, $4, $5, $6)
        ON CONFLICT (connection_id) DO UPDATE SET
            system_identifier = EXCLUDED.system_identifier,
            database_oid = EXCLUDED.database_oid,
            wal_position = EXCLUDED.wal_position,
            wal_timeline = EXCLUDED.wal_timeline,
            objects_from_other_database = EXCLUDED.objects_from_other_database
        "#,
        *connection_id,
        database.identity.system_identifier,
        Oid(database.identity.database_oid) as _,
        database.wal.map(|wal| wal.position),
        database.wal.map(|wal| wal.timeline),
        *objects_from_other_database,
    )
    .execute(&mut **transaction)
    .await
    .map_err(DBErrorHandler::into_catalog_backend_error)?;
    Ok(())
}

/// Reads the connection and locks its row. Other syncs of the connection, and changes to it, wait
/// here until this transaction ends. Inserts of rows that reference the connection do not wait.
async fn lock_connection(
    connection_id: ConnectionId,
    transaction: &mut sqlx::Transaction<'_, sqlx::Postgres>,
) -> Result<Option<connections::Connection>, CatalogBackendError> {
    let row = sqlx::query_as!(
        ConnectionRow,
        r#"
        SELECT connection_id, project_id, name,
            profile AS "profile: Json<connections::ConnectionProfile>", secret_id, version,
            created_at, updated_at
        FROM connection
        WHERE connection_id = $1
        FOR NO KEY UPDATE
        "#,
        *connection_id
    )
    .fetch_optional(&mut **transaction)
    .await
    .map_err(DBErrorHandler::into_catalog_backend_error)?;
    Ok(row.map(connections::Connection::from))
}

pub(crate) async fn list_connections<
    'e,
    'c: 'e,
    E: sqlx::Executor<'c, Database = sqlx::Postgres>,
>(
    project_id: &ProjectId,
    executor: E,
) -> Result<Vec<connections::Connection>, CatalogBackendError> {
    let rows = sqlx::query_as!(
        ConnectionRow,
        r#"
        SELECT connection_id, project_id, name,
            profile AS "profile: Json<connections::ConnectionProfile>", secret_id, version,
            created_at, updated_at
        FROM connection
        WHERE project_id = $1
        ORDER BY name
        "#,
        project_id
    )
    .fetch_all(executor)
    .await
    .map_err(DBErrorHandler::into_catalog_backend_error)?;
    Ok(rows
        .into_iter()
        .map(connections::Connection::from)
        .collect())
}

/// Applies `update` to the connection as it is stored, under the connection's lock.
pub(crate) async fn update_connection(
    connection_id: ConnectionId,
    update: connections::ConnectionUpdate,
    transaction: &mut sqlx::Transaction<'_, sqlx::Postgres>,
) -> Result<connections::UpdatedConnection, connections::UpdateConnectionError> {
    let current = lock_connection(connection_id, transaction)
        .await?
        .ok_or_else(|| connections::ConnectionIdNotFound::new(connection_id))?;
    let stored = get_postgres_database(connection_id, transaction).await?;
    let write = update.apply(&current, &stored.database.identity)?;

    let updated = sqlx::query_as!(
        ConnectionRow,
        r#"
        UPDATE connection
        SET name = $2, profile = COALESCE($3, profile), secret_id = $4
        WHERE connection_id = $1
        RETURNING connection_id, project_id, name,
            profile AS "profile: Json<connections::ConnectionProfile>", secret_id, version,
            created_at, updated_at
        "#,
        *connection_id,
        &write.name,
        write.profile.as_ref().map(Json) as _,
        write.secret_id.into_uuid(),
    )
    .fetch_one(&mut **transaction)
    .await
    .map_err(
        |e| match e.as_database_error().and_then(|d| d.constraint()) {
            Some("connection_name_unique") => connections::UpdateConnectionError::from(
                connections::ConnectionAlreadyExists::new(write.name.clone()),
            ),
            _ => e.into_catalog_backend_error().into(),
        },
    )?;
    if let Some(identity) = write.new_database {
        let database = StoredPostgresDatabase {
            database: connections::PostgresDatabase {
                identity,
                wal: None,
            },
            objects_from_other_database: true,
        };
        upsert_postgres_database(connection_id, &database, transaction).await?;
    }
    Ok(connections::UpdatedConnection {
        connection: updated.into(),
        previous_secret_id: write.previous_secret_id,
    })
}

pub(crate) async fn load_postgres_objects(
    connection_id: ConnectionId,
    transaction: &mut sqlx::Transaction<'_, sqlx::Postgres>,
) -> Result<
    (connections::Connection, connections::PostgresObjects),
    connections::StorePostgresDiscoveryError,
> {
    let connection = lock_connection(connection_id, transaction)
        .await?
        .ok_or_else(|| connections::ConnectionIdNotFound::new(connection_id))?;

    let stored = get_postgres_database(connection_id, transaction).await?;
    let database = (!stored.objects_from_other_database).then_some(stored.database);

    let schemas = sqlx::query!(
        r#"
        SELECT s.database_schema_id, s.name, p.oid, s.comment, s.missing_since
        FROM connection_database_schema s
        JOIN connection_postgres_schema p ON p.database_schema_id = s.database_schema_id
        WHERE s.connection_id = $1
        "#,
        *connection_id
    )
    .fetch_all(&mut **transaction)
    .await
    .map_err(DBErrorHandler::into_catalog_backend_error)?
    .into_iter()
    .map(|r| connections::PostgresSchema {
        database_schema_id: ConnectionDatabaseSchemaId::new(r.database_schema_id),
        name: r.name,
        oid: r.oid.0,
        comment: r.comment,
        missing_since: r.missing_since,
    })
    .collect();

    let relations = sqlx::query!(
        r#"
        SELECT r.relation_id, r.database_schema_id, r.name, p.oid,
            p.kind AS "kind: connections::PostgresRelationKind", r.comment, r.missing_since
        FROM connection_relation r
        JOIN connection_postgres_relation p ON p.relation_id = r.relation_id
        JOIN connection_database_schema s ON s.database_schema_id = r.database_schema_id
        WHERE s.connection_id = $1
        "#,
        *connection_id
    )
    .fetch_all(&mut **transaction)
    .await
    .map_err(DBErrorHandler::into_catalog_backend_error)?
    .into_iter()
    .map(|r| connections::PostgresRelation {
        relation_id: ConnectionRelationId::new(r.relation_id),
        database_schema_id: ConnectionDatabaseSchemaId::new(r.database_schema_id),
        name: r.name,
        oid: r.oid.0,
        kind: r.kind,
        comment: r.comment,
        missing_since: r.missing_since,
    })
    .collect();

    let columns = sqlx::query!(
        r#"
        SELECT c.column_id, c.relation_id, c.name, p.attnum, c.data_type, c.nullable, c.comment
        FROM connection_column c
        JOIN connection_postgres_column p ON p.column_id = c.column_id
        JOIN connection_relation r ON r.relation_id = c.relation_id
        JOIN connection_database_schema s ON s.database_schema_id = r.database_schema_id
        WHERE s.connection_id = $1
        "#,
        *connection_id
    )
    .fetch_all(&mut **transaction)
    .await
    .map_err(DBErrorHandler::into_catalog_backend_error)?
    .into_iter()
    .map(|r| connections::PostgresColumn {
        column_id: ConnectionColumnId::new(r.column_id),
        relation_id: ConnectionRelationId::new(r.relation_id),
        name: r.name,
        attnum: r.attnum,
        data_type: r.data_type,
        nullable: r.nullable,
        comment: r.comment,
    })
    .collect();

    Ok((
        connection,
        connections::PostgresObjects {
            database,
            schemas,
            relations,
            columns,
        },
    ))
}

/// Deletes objects first, then writes parents before children, and each row of
/// `connection_database_schema`, `connection_relation` or `connection_column` before its row in the
/// matching `connection_postgres_*` table. Names never collide, because a row only takes a name
/// that no other remaining row holds. Deleting a row deletes its Postgres row through the foreign
/// key. Last, it raises the connection's version.
pub(crate) async fn apply_postgres_discovery(
    connection_id: ConnectionId,
    changes: &connections::PostgresDiscoveryChanges,
    transaction: &mut sqlx::Transaction<'_, sqlx::Postgres>,
) -> Result<(), connections::StorePostgresDiscoveryError> {
    if let Some(database) = changes.upsert_database {
        let database = StoredPostgresDatabase {
            database,
            objects_from_other_database: false,
        };
        upsert_postgres_database(connection_id, &database, transaction).await?;
    }

    sqlx::query!(
        "DELETE FROM connection_column WHERE column_id = ANY($1)",
        &changes
            .delete_columns
            .iter()
            .map(|id| **id)
            .collect::<Vec<_>>()
    )
    .execute(&mut **transaction)
    .await
    .map_err(DBErrorHandler::into_catalog_backend_error)?;
    sqlx::query!(
        "DELETE FROM connection_relation WHERE relation_id = ANY($1)",
        &changes
            .delete_relations
            .iter()
            .map(|id| **id)
            .collect::<Vec<_>>()
    )
    .execute(&mut **transaction)
    .await
    .map_err(DBErrorHandler::into_catalog_backend_error)?;
    sqlx::query!(
        "DELETE FROM connection_database_schema WHERE database_schema_id = ANY($1)",
        &changes
            .delete_schemas
            .iter()
            .map(|id| **id)
            .collect::<Vec<_>>()
    )
    .execute(&mut **transaction)
    .await
    .map_err(DBErrorHandler::into_catalog_backend_error)?;

    let schemas = &changes.upsert_schemas;
    let schema_ids: Vec<Uuid> = schemas.iter().map(|s| *s.database_schema_id).collect();
    sqlx::query!(
        r#"
        INSERT INTO connection_database_schema
            (database_schema_id, connection_id, name, comment, missing_since)
        SELECT t.database_schema_id, $1, t.name, t.comment, t.missing_since
        FROM UNNEST($2::uuid[], $3::text[], $4::text[], $5::timestamptz[])
            AS t(database_schema_id, name, comment, missing_since)
        ON CONFLICT (database_schema_id) DO UPDATE SET
            name = EXCLUDED.name, comment = EXCLUDED.comment,
            missing_since = EXCLUDED.missing_since
        "#,
        *connection_id,
        &schema_ids,
        &schemas.iter().map(|s| s.name.clone()).collect::<Vec<_>>(),
        &schemas
            .iter()
            .map(|s| s.comment.clone())
            .collect::<Vec<_>>() as &[Option<String>],
        &schemas.iter().map(|s| s.missing_since).collect::<Vec<_>>()
            as &[Option<chrono::DateTime<chrono::Utc>>],
    )
    .execute(&mut **transaction)
    .await
    .map_err(DBErrorHandler::into_catalog_backend_error)?;
    sqlx::query!(
        r#"
        INSERT INTO connection_postgres_schema (database_schema_id, oid)
        SELECT * FROM UNNEST($1::uuid[], $2::oid[])
        ON CONFLICT (database_schema_id) DO UPDATE SET oid = EXCLUDED.oid
        "#,
        &schema_ids,
        &schemas.iter().map(|s| Oid(s.oid)).collect::<Vec<_>>() as &[Oid],
    )
    .execute(&mut **transaction)
    .await
    .map_err(DBErrorHandler::into_catalog_backend_error)?;

    let relations = &changes.upsert_relations;
    let relation_ids: Vec<Uuid> = relations.iter().map(|r| *r.relation_id).collect();
    sqlx::query!(
        r#"
        INSERT INTO connection_relation
            (relation_id, database_schema_id, name, comment, missing_since)
        SELECT * FROM UNNEST($1::uuid[], $2::uuid[], $3::text[], $4::text[], $5::timestamptz[])
        ON CONFLICT (relation_id) DO UPDATE SET
            database_schema_id = EXCLUDED.database_schema_id, name = EXCLUDED.name,
            comment = EXCLUDED.comment, missing_since = EXCLUDED.missing_since
        "#,
        &relation_ids,
        &relations
            .iter()
            .map(|r| *r.database_schema_id)
            .collect::<Vec<_>>(),
        &relations.iter().map(|r| r.name.clone()).collect::<Vec<_>>(),
        &relations
            .iter()
            .map(|r| r.comment.clone())
            .collect::<Vec<_>>() as &[Option<String>],
        &relations
            .iter()
            .map(|r| r.missing_since)
            .collect::<Vec<_>>() as &[Option<chrono::DateTime<chrono::Utc>>],
    )
    .execute(&mut **transaction)
    .await
    .map_err(DBErrorHandler::into_catalog_backend_error)?;
    sqlx::query!(
        r#"
        INSERT INTO connection_postgres_relation (relation_id, oid, kind)
        SELECT * FROM UNNEST($1::uuid[], $2::oid[], $3::connection_postgres_relation_kind[])
        ON CONFLICT (relation_id) DO UPDATE SET oid = EXCLUDED.oid, kind = EXCLUDED.kind
        "#,
        &relation_ids,
        &relations.iter().map(|r| Oid(r.oid)).collect::<Vec<_>>() as &[Oid],
        &relations.iter().map(|r| r.kind).collect::<Vec<_>>()
            as &[connections::PostgresRelationKind],
    )
    .execute(&mut **transaction)
    .await
    .map_err(DBErrorHandler::into_catalog_backend_error)?;

    let columns = &changes.upsert_columns;
    let column_ids: Vec<Uuid> = columns.iter().map(|c| *c.column_id).collect();
    sqlx::query!(
        r#"
        INSERT INTO connection_column (column_id, relation_id, name, data_type, nullable, comment)
        SELECT * FROM UNNEST($1::uuid[], $2::uuid[], $3::text[], $4::text[], $5::bool[],
            $6::text[])
        ON CONFLICT (column_id) DO UPDATE SET
            name = EXCLUDED.name, data_type = EXCLUDED.data_type,
            nullable = EXCLUDED.nullable, comment = EXCLUDED.comment
        "#,
        &column_ids,
        &columns.iter().map(|c| *c.relation_id).collect::<Vec<_>>(),
        &columns.iter().map(|c| c.name.clone()).collect::<Vec<_>>(),
        &columns
            .iter()
            .map(|c| c.data_type.clone())
            .collect::<Vec<_>>(),
        &columns.iter().map(|c| c.nullable).collect::<Vec<_>>(),
        &columns
            .iter()
            .map(|c| c.comment.clone())
            .collect::<Vec<_>>() as &[Option<String>],
    )
    .execute(&mut **transaction)
    .await
    .map_err(DBErrorHandler::into_catalog_backend_error)?;
    sqlx::query!(
        r#"
        INSERT INTO connection_postgres_column (column_id, attnum)
        SELECT * FROM UNNEST($1::uuid[], $2::int2[])
        ON CONFLICT (column_id) DO UPDATE SET attnum = EXCLUDED.attnum
        "#,
        &column_ids,
        &columns.iter().map(|c| c.attnum).collect::<Vec<_>>(),
    )
    .execute(&mut **transaction)
    .await
    .map_err(DBErrorHandler::into_catalog_backend_error)?;

    sqlx::query!(
        "UPDATE connection SET version = version + 1 WHERE connection_id = $1",
        *connection_id
    )
    .execute(&mut **transaction)
    .await
    .map_err(DBErrorHandler::into_catalog_backend_error)?;

    Ok(())
}

#[cfg(test)]
mod tests {
    use std::num::NonZeroU64;

    use chrono::{DateTime, Duration, SubsecRound, Utc};
    use lakekeeper::service::{
        CatalogStore, SecretStore, Transaction as _,
        connections::{
            Connection, ConnectionLogin, ConnectionProfile, ConnectionUpdate,
            CreateConnectionError, CreateConnectionRequest, PostgresColumn,
            PostgresConnectionProfile, PostgresConnectionSettings, PostgresDatabase,
            PostgresDatabaseIdentity, PostgresDiscoveryChanges, PostgresEndpoint, PostgresHost,
            PostgresObjects, PostgresRelation, PostgresRelationKind, PostgresSchema,
            PostgresTlsMode, SyncPostgresConnectionError, UpdateConnectionError, UpdatedConnection,
            store_postgres_discovery, sync_postgres_connection,
        },
    };
    use lakekeeper_connections_postgres::{Database, Wal, read_database_with};

    use super::*;
    use crate::{CatalogState, PostgresBackend, PostgresTransaction, SecretsState};

    fn profile(host: &str, port: u16, database: &str) -> ConnectionProfile {
        ConnectionProfile::Postgres(PostgresConnectionProfile {
            endpoint: PostgresEndpoint {
                host: PostgresHost::try_from(host.to_string()).unwrap(),
                port,
                database: database.to_string(),
                tls_mode: PostgresTlsMode::Disable,
                root_certificate: None,
            },
            settings: PostgresConnectionSettings {
                missing_object_grace_seconds: NonZeroU64::new(2 * 24 * 60 * 60).unwrap(),
            },
        })
    }

    async fn create_project(state: &CatalogState) -> ProjectId {
        let project_id = ProjectId::new_random();
        let mut t = PostgresTransaction::begin_write(state.clone())
            .await
            .unwrap();
        PostgresBackend::create_project(&project_id, "project".to_string(), t.transaction())
            .await
            .unwrap();
        t.commit().await.unwrap();
        project_id
    }

    async fn create(
        state: &CatalogState,
        request: CreateConnectionRequest,
    ) -> Result<Connection, CreateConnectionError> {
        let mut t = PostgresTransaction::begin_write(state.clone())
            .await
            .unwrap();
        let connection = PostgresBackend::create_connection_impl(request, t.transaction()).await;
        t.commit().await.unwrap();
        connection
    }

    fn request(project_id: &ProjectId, name: &str) -> CreateConnectionRequest {
        CreateConnectionRequest::builder()
            .project_id(project_id.clone())
            .name(name.to_string())
            .profile(profile("localhost", 5432, "sales"))
            .secret_id(SecretId::from(Uuid::now_v7()))
            .database(PostgresDatabaseIdentity {
                system_identifier: 7,
                database_oid: 16384,
            })
            .build()
    }

    #[lakekeeper_storage_postgres::db_test]
    async fn create_and_get_a_connection(pool: sqlx::PgPool) {
        let state = CatalogState::from_pools(pool.clone(), pool.clone());
        let project_id = create_project(&state).await;
        let secret_id = SecretId::from(Uuid::now_v7());
        let sales = create(
            &state,
            CreateConnectionRequest {
                secret_id,
                ..request(&project_id, "sales")
            },
        )
        .await
        .unwrap();
        assert_eq!(
            sales,
            Connection {
                connection_id: sales.connection_id,
                project_id: project_id.clone(),
                name: "sales".to_string(),
                profile: profile("localhost", 5432, "sales"),
                secret_id,
                version: 0,
                created_at: sales.created_at,
                updated_at: None,
            }
        );

        let got = PostgresBackend::get_connection_impl(sales.connection_id, state.clone())
            .await
            .unwrap();
        assert_eq!(got, Some(sales.clone()));
        // The connection keeps the database that its login reached, so a later login must reach it
        // too.
        assert_eq!(
            load(&state, sales.connection_id).await,
            PostgresObjects {
                database: Some(PostgresDatabase {
                    identity: request(&project_id, "sales").database,
                    wal: None,
                }),
                schemas: vec![],
                relations: vec![],
                columns: vec![],
            }
        );

        // Names compare without regard to upper and lower case, as warehouse names do.
        let err = create(&state, request(&project_id, "SALES"))
            .await
            .unwrap_err();
        assert!(matches!(
            err,
            CreateConnectionError::ConnectionAlreadyExists(_)
        ));
        let err = create(&state, request(&ProjectId::new_random(), "other"))
            .await
            .unwrap_err();
        assert!(matches!(
            err,
            CreateConnectionError::ProjectIdNotFoundError(_)
        ));
    }

    async fn update(
        state: &CatalogState,
        connection_id: ConnectionId,
        update: ConnectionUpdate,
    ) -> Result<UpdatedConnection, UpdateConnectionError> {
        let mut t = PostgresTransaction::begin_write(state.clone())
            .await
            .unwrap();
        let updated =
            PostgresBackend::update_connection_impl(connection_id, update, t.transaction()).await;
        t.commit().await.unwrap();
        updated
    }

    #[lakekeeper_storage_postgres::db_test]
    async fn a_rename_keeps_the_stored_profile_as_it_is(pool: sqlx::PgPool) {
        let state = CatalogState::from_pools(pool.clone(), pool.clone());
        let project_id = create_project(&state).await;
        let connection = create(&state, request(&project_id, "sales")).await.unwrap();
        // A key that the profile type does not know shows whether the rename wrote the profile.
        sqlx::query(
            r#"UPDATE connection SET profile = profile || '{"from-a-newer-release": true}'
            WHERE connection_id = $1"#,
        )
        .bind(*connection.connection_id)
        .execute(&pool)
        .await
        .unwrap();

        update(
            &state,
            connection.connection_id,
            ConnectionUpdate::Rename("orders".to_string()),
        )
        .await
        .unwrap();
        let kept: bool = sqlx::query_scalar(
            "SELECT profile ? 'from-a-newer-release' FROM connection WHERE connection_id = $1",
        )
        .bind(*connection.connection_id)
        .fetch_one(&pool)
        .await
        .unwrap();
        assert!(kept);
    }

    /// Reads the test database, which is also the connected database, and keeps only schema `shop`.
    async fn read_shop(pool: &sqlx::PgPool) -> Database {
        let mut connection = pool.acquire().await.unwrap();
        let mut database = read_database_with(&mut connection).await.unwrap();
        database.schemas.retain(|s| s.name == "shop");
        let shop_oid = database.schemas[0].oid;
        database.relations.retain(|r| r.schema_oid == shop_oid);
        let relation_oids: Vec<u32> = database.relations.iter().map(|r| r.oid).collect();
        database
            .columns
            .retain(|c| relation_oids.contains(&c.relation_oid));
        database
    }

    async fn load(state: &CatalogState, connection_id: ConnectionId) -> PostgresObjects {
        let mut t = PostgresTransaction::begin_write(state.clone())
            .await
            .unwrap();
        let (_, objects) =
            PostgresBackend::load_connection_postgres_objects_impl(connection_id, t.transaction())
                .await
                .unwrap();
        t.commit().await.unwrap();
        objects
    }

    async fn apply(
        state: &CatalogState,
        connection_id: ConnectionId,
        changes: &PostgresDiscoveryChanges,
    ) {
        let mut t = PostgresTransaction::begin_write(state.clone())
            .await
            .unwrap();
        PostgresBackend::apply_connection_postgres_discovery_impl(
            connection_id,
            changes,
            t.transaction(),
        )
        .await
        .unwrap();
        t.commit().await.unwrap();
    }

    async fn read_connection(state: &CatalogState, connection_id: ConnectionId) -> Connection {
        PostgresBackend::get_connection_impl(connection_id, state.clone())
            .await
            .unwrap()
            .unwrap()
    }

    /// Reads the connection, then schema `shop`, and stores the read, as a sync does.
    async fn store(
        pool: &sqlx::PgPool,
        state: &CatalogState,
        connection_id: ConnectionId,
        now: DateTime<Utc>,
    ) -> Result<PostgresDiscoveryChanges, SyncPostgresConnectionError> {
        let connection_before_read = read_connection(state, connection_id).await;
        let database = read_shop(pool).await;
        store_postgres_discovery::<PostgresBackend>(
            &connection_before_read,
            &database,
            now,
            state.clone(),
        )
        .await
    }

    async fn sync(
        pool: &sqlx::PgPool,
        state: &CatalogState,
        connection_id: ConnectionId,
        now: DateTime<Utc>,
    ) -> PostgresObjects {
        store(pool, state, connection_id, now).await.unwrap();
        load(state, connection_id).await
    }

    fn relation<'a>(objects: &'a PostgresObjects, name: &str) -> &'a PostgresRelation {
        objects.relations.iter().find(|r| r.name == name).unwrap()
    }

    fn relation_names(objects: &PostgresObjects) -> Vec<&str> {
        let mut names: Vec<&str> = objects.relations.iter().map(|r| r.name.as_str()).collect();
        names.sort_unstable();
        names
    }

    fn column<'a>(
        objects: &'a PostgresObjects,
        relation_id: ConnectionRelationId,
        name: &str,
    ) -> &'a PostgresColumn {
        objects
            .columns
            .iter()
            .find(|c| c.relation_id == relation_id && c.name == name)
            .unwrap()
    }

    /// Name, column number, type, whether nullable and comment of each column of a relation, in
    /// column order.
    fn columns_of(
        objects: &PostgresObjects,
        relation_id: ConnectionRelationId,
    ) -> Vec<(&str, i16, &str, bool, Option<&str>)> {
        let mut columns: Vec<_> = objects
            .columns
            .iter()
            .filter(|c| c.relation_id == relation_id)
            .map(|c| {
                (
                    c.name.as_str(),
                    c.attnum,
                    c.data_type.as_str(),
                    c.nullable,
                    c.comment.as_deref(),
                )
            })
            .collect();
        columns.sort_by_key(|c| c.1);
        columns
    }

    #[lakekeeper_storage_postgres::db_test]
    async fn the_store_reads_back_what_it_wrote(pool: sqlx::PgPool) {
        let state = CatalogState::from_pools(pool.clone(), pool.clone());
        let project_id = create_project(&state).await;
        let connection = create(&state, request(&project_id, "self")).await.unwrap();
        let t0 = DateTime::from_timestamp(1_800_000_000, 0).unwrap();

        let a = PostgresSchema {
            database_schema_id: ConnectionDatabaseSchemaId::new_random(),
            name: "a".to_string(),
            oid: 16400,
            comment: None,
            missing_since: None,
        };
        let b = PostgresSchema {
            database_schema_id: ConnectionDatabaseSchemaId::new_random(),
            name: "b".to_string(),
            oid: 16401,
            ..a.clone()
        };
        let gone_schema = PostgresSchema {
            database_schema_id: ConnectionDatabaseSchemaId::new_random(),
            name: "gone".to_string(),
            oid: 16402,
            ..a.clone()
        };
        let table = PostgresRelation {
            relation_id: ConnectionRelationId::new_random(),
            database_schema_id: a.database_schema_id,
            name: "t".to_string(),
            oid: 16500,
            kind: PostgresRelationKind::Table,
            comment: None,
            missing_since: None,
        };
        let partitioned = PostgresRelation {
            relation_id: ConnectionRelationId::new_random(),
            name: "p".to_string(),
            oid: 16501,
            kind: PostgresRelationKind::PartitionedTable,
            ..table.clone()
        };
        let view = PostgresRelation {
            relation_id: ConnectionRelationId::new_random(),
            database_schema_id: b.database_schema_id,
            name: "v".to_string(),
            oid: 16502,
            kind: PostgresRelationKind::View,
            ..table.clone()
        };
        let gone_relation = PostgresRelation {
            relation_id: ConnectionRelationId::new_random(),
            name: "gone".to_string(),
            oid: 16503,
            ..table.clone()
        };
        let x = PostgresColumn {
            column_id: ConnectionColumnId::new_random(),
            relation_id: table.relation_id,
            name: "x".to_string(),
            attnum: 1,
            data_type: "integer".to_string(),
            nullable: true,
            comment: None,
        };
        let y = PostgresColumn {
            column_id: ConnectionColumnId::new_random(),
            name: "y".to_string(),
            attnum: 2,
            data_type: "text".to_string(),
            nullable: false,
            ..x.clone()
        };
        let gone_column = PostgresColumn {
            column_id: ConnectionColumnId::new_random(),
            name: "gone".to_string(),
            attnum: 3,
            ..x.clone()
        };
        apply(
            &state,
            connection.connection_id,
            &PostgresDiscoveryChanges {
                upsert_database: Some(PostgresDatabase {
                    identity: PostgresDatabaseIdentity {
                        system_identifier: 7,
                        database_oid: 16384,
                    },
                    wal: Some(Wal {
                        position: 1000,
                        timeline: 1,
                    }),
                }),
                upsert_schemas: vec![a.clone(), b.clone(), gone_schema.clone()],
                upsert_relations: vec![
                    table.clone(),
                    partitioned.clone(),
                    view.clone(),
                    gone_relation.clone(),
                ],
                upsert_columns: vec![x.clone(), y.clone(), gone_column.clone()],
                ..Default::default()
            },
        )
        .await;

        // Each field changes in at least one row, except a column's relation, which a sync never
        // changes.
        let database = PostgresDatabase {
            identity: PostgresDatabaseIdentity {
                system_identifier: 8,
                database_oid: 16385,
            },
            wal: Some(Wal {
                position: 2000,
                timeline: 2,
            }),
        };
        let a = PostgresSchema {
            name: "a2".to_string(),
            oid: 16410,
            comment: Some("schema a".to_string()),
            missing_since: Some(t0),
            ..a
        };
        let table = PostgresRelation {
            database_schema_id: b.database_schema_id,
            name: "t2".to_string(),
            oid: 16510,
            kind: PostgresRelationKind::MaterializedView,
            comment: Some("relation t".to_string()),
            missing_since: Some(t0),
            ..table
        };
        let partitioned = PostgresRelation {
            kind: PostgresRelationKind::ForeignTable,
            ..partitioned
        };
        let x = PostgresColumn {
            name: "x2".to_string(),
            attnum: 5,
            data_type: "bigint".to_string(),
            nullable: false,
            comment: Some("column x".to_string()),
            ..x
        };
        let y = PostgresColumn {
            nullable: true,
            ..y
        };
        apply(
            &state,
            connection.connection_id,
            &PostgresDiscoveryChanges {
                upsert_database: Some(database),
                upsert_schemas: vec![a.clone()],
                upsert_relations: vec![table.clone(), partitioned.clone()],
                upsert_columns: vec![x.clone(), y.clone()],
                delete_schemas: vec![gone_schema.database_schema_id],
                delete_relations: vec![gone_relation.relation_id],
                delete_columns: vec![gone_column.column_id],
            },
        )
        .await;

        let mut loaded = load(&state, connection.connection_id).await;
        loaded.schemas.sort_by_key(|s| s.database_schema_id);
        loaded.relations.sort_by_key(|r| r.relation_id);
        loaded.columns.sort_by_key(|c| c.column_id);
        let mut schemas = vec![a, b];
        schemas.sort_by_key(|s| s.database_schema_id);
        let mut relations = vec![table, partitioned, view];
        relations.sort_by_key(|r| r.relation_id);
        let mut columns = vec![x, y];
        columns.sort_by_key(|c| c.column_id);
        assert_eq!(
            loaded,
            PostgresObjects {
                database: Some(database),
                schemas,
                relations,
                columns,
            }
        );
        // Each of the two applies raised the connection's version.
        assert_eq!(
            read_connection(&state, connection.connection_id)
                .await
                .version,
            2
        );
    }

    #[lakekeeper_storage_postgres::db_test]
    async fn postgres_discovery_follows_the_database(pool: sqlx::PgPool) {
        let state = CatalogState::from_pools(pool.clone(), pool.clone());
        let project_id = create_project(&state).await;
        let connection = create(&state, request(&project_id, "self")).await.unwrap();
        sqlx::raw_sql(
            r"
            CREATE SCHEMA shop;
            COMMENT ON SCHEMA shop IS 'web shop';
            CREATE TABLE shop.orders (id int PRIMARY KEY, note text);
            ALTER TABLE shop.orders ADD COLUMN dropped int;
            ALTER TABLE shop.orders DROP COLUMN dropped;
            ALTER TABLE shop.orders ADD COLUMN title varchar(200);
            COMMENT ON TABLE shop.orders IS 'one row per order';
            COMMENT ON COLUMN shop.orders.note IS 'free text';
            CREATE VIEW shop.open_orders AS SELECT id FROM shop.orders;
            CREATE TABLE shop.trigrams (t text);
            ALTER EXTENSION pg_trgm ADD TABLE shop.trigrams;
            ",
        )
        .execute(&pool)
        .await
        .unwrap();
        let (shop_oid, orders_oid, open_orders_oid): (Oid, Oid, Oid) = sqlx::query_as(
            "SELECT 'shop'::regnamespace::oid, 'shop.orders'::regclass::oid,
                'shop.open_orders'::regclass::oid",
        )
        .fetch_one(&pool)
        .await
        .unwrap();
        // Postgres keeps microseconds.
        let t0 = Utc::now().trunc_subsecs(6);

        let first = sync(&pool, &state, connection.connection_id, t0).await;
        assert_eq!(
            first.schemas,
            vec![PostgresSchema {
                database_schema_id: first.schemas[0].database_schema_id,
                name: "shop".to_string(),
                oid: shop_oid.0,
                comment: Some("web shop".to_string()),
                missing_since: None,
            }]
        );
        // A table that belongs to an extension is left out.
        assert_eq!(relation_names(&first), vec!["open_orders", "orders"]);
        let orders = relation(&first, "orders").clone();
        assert_eq!(
            orders,
            PostgresRelation {
                relation_id: orders.relation_id,
                database_schema_id: first.schemas[0].database_schema_id,
                name: "orders".to_string(),
                oid: orders_oid.0,
                kind: PostgresRelationKind::Table,
                comment: Some("one row per order".to_string()),
                missing_since: None,
            }
        );
        // The dropped column is left out but still holds column number 3, so `title` has 4.
        assert_eq!(
            columns_of(&first, orders.relation_id),
            vec![
                ("id", 1, "integer", false, None),
                ("note", 2, "text", true, Some("free text")),
                ("title", 4, "character varying(200)", true, None),
            ]
        );
        let view = relation(&first, "open_orders").clone();
        assert_eq!(
            view,
            PostgresRelation {
                relation_id: view.relation_id,
                database_schema_id: first.schemas[0].database_schema_id,
                name: "open_orders".to_string(),
                oid: open_orders_oid.0,
                kind: PostgresRelationKind::View,
                comment: None,
                missing_since: None,
            }
        );
        assert_eq!(
            columns_of(&first, view.relation_id),
            vec![("id", 1, "integer", true, None)]
        );
        let note = column(&first, orders.relation_id, "note").clone();
        let view_column = column(&first, view.relation_id, "id").clone();

        // A second sync of an unchanged database only stores the new WAL position.
        let changes = store(&pool, &state, connection.connection_id, t0)
            .await
            .unwrap();
        let first_database = first.database.unwrap();
        let first_wal = first_database.wal.unwrap();
        let wal = changes.upsert_database.unwrap().wal.unwrap();
        assert_eq!(
            changes,
            PostgresDiscoveryChanges {
                upsert_database: Some(PostgresDatabase {
                    wal: Some(Wal {
                        position: wal.position,
                        ..first_wal
                    }),
                    ..first_database
                }),
                ..Default::default()
            }
        );
        assert!(wal.position > first_wal.position);

        // The reader leaves no prepared statement behind, which PgBouncer in transaction mode
        // would hand to the next sync.
        let mut fresh =
            <sqlx::PgConnection as sqlx::Connection>::connect_with(&pool.connect_options())
                .await
                .unwrap();
        read_database_with(&mut fresh).await.unwrap();
        let prepared: i64 = sqlx::query_scalar("SELECT count(*) FROM pg_prepared_statements")
            .persistent(false)
            .fetch_one(&mut fresh)
            .await
            .unwrap();
        assert_eq!(prepared, 0);

        // Renames keep ids; a dropped view is marked missing.
        sqlx::raw_sql(
            r"
            DROP VIEW shop.open_orders;
            ALTER TABLE shop.orders RENAME TO purchases;
            ALTER TABLE shop.purchases RENAME COLUMN note TO memo;
            ",
        )
        .execute(&pool)
        .await
        .unwrap();
        let t1 = t0 + Duration::minutes(10);
        let second = sync(&pool, &state, connection.connection_id, t1).await;
        assert_eq!(
            relation(&second, "purchases").relation_id,
            orders.relation_id
        );
        assert_eq!(
            column(&second, orders.relation_id, "memo").column_id,
            note.column_id
        );
        assert_eq!(relation(&second, "open_orders").missing_since, Some(t1));

        // The view comes back under its name within the grace period: same object, and its
        // column keeps its id.
        sqlx::raw_sql("CREATE VIEW shop.open_orders AS SELECT id FROM shop.purchases")
            .execute(&pool)
            .await
            .unwrap();
        let third = sync(
            &pool,
            &state,
            connection.connection_id,
            t1 + Duration::days(1),
        )
        .await;
        let back = relation(&third, "open_orders");
        assert_eq!(back.relation_id, view.relation_id);
        assert_eq!(back.missing_since, None);
        assert_eq!(
            column(&third, view.relation_id, "id").column_id,
            view_column.column_id
        );

        // Missing for the profile's grace period of two days: removed with its columns.
        sqlx::raw_sql("DROP VIEW shop.open_orders")
            .execute(&pool)
            .await
            .unwrap();
        let t2 = t1 + Duration::days(2);
        sync(&pool, &state, connection.connection_id, t2).await;
        let last = sync(
            &pool,
            &state,
            connection.connection_id,
            t2 + Duration::days(2),
        )
        .await;
        assert_eq!(relation_names(&last), vec!["purchases"]);
        let mut columns: Vec<_> = last
            .columns
            .iter()
            .map(|c| (c.relation_id, c.name.as_str()))
            .collect();
        columns.sort_unstable();
        assert_eq!(
            columns,
            vec![
                (orders.relation_id, "id"),
                (orders.relation_id, "memo"),
                (orders.relation_id, "title"),
            ]
        );
    }

    /// Reads the test database over TCP with the login from the secret store. The login's role has
    /// only LOGIN, and gets CONNECT on the database from PUBLIC.
    #[lakekeeper_storage_postgres::db_test]
    async fn a_sync_reads_the_database_with_the_stored_login(pool: sqlx::PgPool) {
        let state = CatalogState::from_pools(pool.clone(), pool.clone());
        let secrets = SecretsState::from_pools(pool.clone(), pool.clone());
        let project_id = create_project(&state).await;
        sqlx::raw_sql(
            r"
            CREATE SCHEMA shop;
            CREATE TABLE shop.orders (id int);
            CREATE MATERIALIZED VIEW shop.order_count AS SELECT count(*) FROM shop.orders;
            CREATE TABLE shop.events (day date) PARTITION BY RANGE (day);
            CREATE TABLE shop.events_2026 PARTITION OF shop.events
                FOR VALUES FROM ('2026-01-01') TO ('2027-01-01');
            CREATE SCHEMA tools;
            ALTER EXTENSION pg_trgm ADD SCHEMA tools;
            CREATE TABLE tools.later (x int);
            ",
        )
        .execute(&pool)
        .await
        .unwrap();
        // Roles belong to the whole server, which other tests share.
        let role = format!("discovery_{}", Uuid::now_v7().simple());
        let password = "discovery-password";
        sqlx::query(sqlx::AssertSqlSafe(format!(
            r#"CREATE ROLE "{role}" LOGIN PASSWORD '{password}'"#
        )))
        .execute(&pool)
        .await
        .unwrap();
        let options = pool.connect_options();
        let secret_id = secrets
            .create_secret_impl(ConnectionLogin::Password {
                username: role.clone(),
                password: password.to_string(),
            })
            .await
            .unwrap();
        let connection = create(
            &state,
            CreateConnectionRequest {
                profile: profile(
                    options.get_host(),
                    options.get_port(),
                    options.get_database().unwrap(),
                ),
                secret_id,
                ..request(&project_id, "self")
            },
        )
        .await
        .unwrap();

        sync_postgres_connection::<PostgresBackend, _>(
            connection.connection_id,
            state.clone(),
            &secrets,
        )
        .await
        .unwrap();
        let objects = load(&state, connection.connection_id).await;
        let mut schema_names: Vec<&str> = objects.schemas.iter().map(|s| s.name.as_str()).collect();
        schema_names.sort_unstable();
        // `tools` belongs to an extension and is left out, with the table created in it later.
        assert_eq!(schema_names, vec!["public", "shop"]);
        let shop = objects.schemas.iter().find(|s| s.name == "shop").unwrap();
        // The partition is part of its parent and is left out.
        let mut shop_relations: Vec<_> = objects
            .relations
            .iter()
            .filter(|r| r.database_schema_id == shop.database_schema_id)
            .map(|r| (r.name.as_str(), r.kind))
            .collect();
        shop_relations.sort_by_key(|(name, _)| *name);
        assert_eq!(
            shop_relations,
            vec![
                ("events", PostgresRelationKind::PartitionedTable),
                ("order_count", PostgresRelationKind::MaterializedView),
                ("orders", PostgresRelationKind::Table),
            ]
        );
        let (system_identifier, database_oid, wal_timeline): (i64, Oid, i64) = sqlx::query_as(
            "SELECT (SELECT system_identifier FROM pg_control_system()),
                (SELECT oid FROM pg_database WHERE datname = current_database()),
                (SELECT timeline_id FROM pg_control_checkpoint())::int8",
        )
        .fetch_one(&pool)
        .await
        .unwrap();
        let database = objects.database.unwrap();
        assert_eq!(
            database,
            PostgresDatabase {
                identity: PostgresDatabaseIdentity {
                    system_identifier,
                    database_oid: database_oid.0,
                },
                wal: Some(Wal {
                    position: database.wal.unwrap().position,
                    timeline: wal_timeline,
                }),
            }
        );

        sqlx::query(sqlx::AssertSqlSafe(format!(r#"DROP ROLE "{role}""#)))
            .execute(&pool)
            .await
            .unwrap();
    }

    #[lakekeeper_storage_postgres::db_test]
    async fn a_sync_stores_nothing_if_another_sync_stored_first(pool: sqlx::PgPool) {
        let state = CatalogState::from_pools(pool.clone(), pool.clone());
        let project_id = create_project(&state).await;
        let connection_id = create(&state, request(&project_id, "self"))
            .await
            .unwrap()
            .connection_id;
        sqlx::raw_sql("CREATE SCHEMA shop; CREATE TABLE shop.orders (id int)")
            .execute(&pool)
            .await
            .unwrap();
        let t0 = Utc::now().trunc_subsecs(6);
        // The reads drop their WAL, which moves with every write, so that a sync that finds only a
        // new column stores nothing else.
        let without_wal = |database: Database| Database {
            wal: None,
            ..database
        };
        store_postgres_discovery::<PostgresBackend>(
            &read_connection(&state, connection_id).await,
            &without_wal(read_shop(&pool).await),
            t0,
            state.clone(),
        )
        .await
        .unwrap();

        // Syncs A and B read the connection. A reads the database; then B reads it with a new
        // column and stores first.
        let connection_before_read = read_connection(&state, connection_id).await;
        let read_by_a = without_wal(read_shop(&pool).await);
        sqlx::raw_sql("ALTER TABLE shop.orders ADD COLUMN note text")
            .execute(&pool)
            .await
            .unwrap();
        let read_by_b = without_wal(read_shop(&pool).await);
        let changes_by_b = store_postgres_discovery::<PostgresBackend>(
            &connection_before_read,
            &read_by_b,
            t0,
            state.clone(),
        )
        .await
        .unwrap();
        let stored_by_b = load(&state, connection_id).await;
        let orders = relation(&stored_by_b, "orders").relation_id;
        let note = column(&stored_by_b, orders, "note").clone();
        assert_eq!(
            changes_by_b,
            PostgresDiscoveryChanges {
                upsert_columns: vec![note.clone()],
                ..Default::default()
            }
        );

        let err = store_postgres_discovery::<PostgresBackend>(
            &connection_before_read,
            &read_by_a,
            t0,
            state.clone(),
        )
        .await
        .unwrap_err();
        assert!(
            matches!(err, SyncPostgresConnectionError::ConnectionChanged(id) if id == connection_id)
        );
        let after = load(&state, connection_id).await;
        assert_eq!(column(&after, orders, "note").column_id, note.column_id);
        assert_eq!(after, stored_by_b);
    }

    #[lakekeeper_storage_postgres::db_test]
    async fn a_sync_stores_nothing_if_the_connection_changed_after_it_began(pool: sqlx::PgPool) {
        let state = CatalogState::from_pools(pool.clone(), pool.clone());
        let project_id = create_project(&state).await;
        let connection_id = create(&state, request(&project_id, "self"))
            .await
            .unwrap()
            .connection_id;
        sqlx::raw_sql("CREATE SCHEMA shop; CREATE TABLE shop.orders (id int)")
            .execute(&pool)
            .await
            .unwrap();
        let connection_before_read = read_connection(&state, connection_id).await;
        let read = read_shop(&pool).await;
        let stored_before = load(&state, connection_id).await;

        let updated = update(
            &state,
            connection_id,
            ConnectionUpdate::Rename("renamed".to_string()),
        )
        .await
        .unwrap();
        assert_eq!(
            updated.connection.version,
            connection_before_read.version + 1
        );

        let err = store_postgres_discovery::<PostgresBackend>(
            &connection_before_read,
            &read,
            Utc::now(),
            state.clone(),
        )
        .await
        .unwrap_err();
        assert!(
            matches!(err, SyncPostgresConnectionError::ConnectionChanged(id) if id == connection_id)
        );
        assert_eq!(load(&state, connection_id).await, stored_before);
    }

    #[lakekeeper_storage_postgres::db_test]
    async fn a_new_endpoint_to_another_database_makes_the_next_sync_match_by_name(
        pool: sqlx::PgPool,
    ) {
        let state = CatalogState::from_pools(pool.clone(), pool.clone());
        let project_id = create_project(&state).await;
        let connection = create(&state, request(&project_id, "self")).await.unwrap();
        let connection_id = connection.connection_id;
        sqlx::raw_sql("CREATE SCHEMA shop; CREATE TABLE shop.orders (id int);")
            .execute(&pool)
            .await
            .unwrap();
        let t0 = Utc::now().trunc_subsecs(6);
        let first = sync(&pool, &state, connection_id, t0).await;
        let read = first.database.unwrap();
        assert!(read.wal.is_some());
        let orders = relation(&first, "orders").relation_id;
        let new_endpoint = |database| ConnectionUpdate::Endpoint {
            endpoint: connection.profile.endpoint(),
            secret_id: SecretId::from(Uuid::now_v7()),
            database,
        };

        // A new endpoint that reaches the same database keeps it, with its WAL.
        update(&state, connection_id, new_endpoint(read.identity))
            .await
            .unwrap();
        assert_eq!(load(&state, connection_id).await.database, Some(read));

        // After a new endpoint to another database, a new login must reach that one.
        let other = PostgresDatabaseIdentity {
            system_identifier: 7,
            database_oid: 16384,
        };
        update(&state, connection_id, new_endpoint(other))
            .await
            .unwrap();
        let new_login = |database| ConnectionUpdate::Login {
            secret_id: SecretId::from(Uuid::now_v7()),
            endpoint: connection.profile.endpoint(),
            database,
        };
        let err = update(&state, connection_id, new_login(read.identity))
            .await
            .unwrap_err();
        assert!(matches!(
            err,
            UpdateConnectionError::LoginReachesAnotherDatabase(_)
        ));
        update(&state, connection_id, new_login(other))
            .await
            .unwrap();

        // A second new endpoint to the same database leaves the next sync on names.
        update(&state, connection_id, new_endpoint(other))
            .await
            .unwrap();
        assert_eq!(load(&state, connection_id).await.database, None);

        // An endpoint change to another database leaves the next sync on names, even if it leads
        // back to the database that the stored objects came from: the renamed table gets a new id.
        update(&state, connection_id, new_endpoint(read.identity))
            .await
            .unwrap();
        assert_eq!(load(&state, connection_id).await.database, None);
        sqlx::raw_sql("ALTER TABLE shop.orders RENAME TO purchases")
            .execute(&pool)
            .await
            .unwrap();
        let second = sync(&pool, &state, connection_id, t0).await;
        let purchases = relation(&second, "purchases").relation_id;
        assert_ne!(purchases, orders);
        assert_eq!(
            second.database.map(|database| database.identity),
            Some(read.identity)
        );

        // That sync stored the database it read, so the next one follows oids again.
        sqlx::raw_sql("ALTER TABLE shop.purchases RENAME TO invoices")
            .execute(&pool)
            .await
            .unwrap();
        let third = sync(&pool, &state, connection_id, t0).await;
        assert_eq!(relation(&third, "invoices").relation_id, purchases);
    }
}
