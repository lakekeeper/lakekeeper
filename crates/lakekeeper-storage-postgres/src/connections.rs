//! Storage of connections and of the objects discovery found in them (tables `connection*`).

use lakekeeper::{
    ProjectId, SecretId,
    service::{CatalogBackendError, ProjectIdNotFoundError, connections},
};
use sqlx::{postgres::types::Oid, types::Json};
use uuid::Uuid;

use crate::dbutils::DBErrorHandler;

struct ConnectionRow {
    connection_id: Uuid,
    project_id: String,
    name: String,
    profile: Json<connections::ConnectionProfile>,
    secret_id: Option<Uuid>,
}

impl From<ConnectionRow> for connections::Connection {
    fn from(row: ConnectionRow) -> Self {
        connections::Connection {
            connection_id: connections::ConnectionId::new(row.connection_id),
            project_id: ProjectId::from_db_unchecked(row.project_id),
            name: row.name,
            profile: row.profile.0,
            secret_id: row.secret_id.map(SecretId::from),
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
    } = request;
    sqlx::query_as!(
        ConnectionRow,
        r#"
        INSERT INTO connection (project_id, name, profile, secret_id)
        VALUES ($1, $2, $3, $4)
        RETURNING connection_id, project_id, name,
            profile AS "profile: Json<connections::ConnectionProfile>", secret_id
        "#,
        &project_id,
        &name,
        Json(profile) as _,
        secret_id.map(|id| id.into_uuid()),
    )
    .fetch_one(&mut **transaction)
    .await
    .map(connections::Connection::from)
    .map_err(
        |e| match e.as_database_error().and_then(|d| d.constraint()) {
            Some("connection_name_unique") => {
                connections::ConnectionAlreadyExists::new(name).into()
            }
            Some("connection_project_id_fkey") => ProjectIdNotFoundError::new(project_id).into(),
            _ => e.into_catalog_backend_error().into(),
        },
    )
}

pub(crate) async fn get_connection<'e, 'c: 'e, E: sqlx::Executor<'c, Database = sqlx::Postgres>>(
    connection_id: connections::ConnectionId,
    executor: E,
) -> Result<Option<connections::Connection>, CatalogBackendError> {
    let row = sqlx::query_as!(
        ConnectionRow,
        r#"
        SELECT connection_id, project_id, name,
            profile AS "profile: Json<connections::ConnectionProfile>", secret_id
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

pub(crate) async fn load_postgres_objects(
    connection_id: connections::ConnectionId,
    transaction: &mut sqlx::Transaction<'_, sqlx::Postgres>,
) -> Result<
    (connections::Connection, connections::PostgresObjects),
    connections::StorePostgresDiscoveryError,
> {
    // Holds back other syncs of the connection, not inserts that reference it.
    let connection = sqlx::query_as!(
        ConnectionRow,
        r#"
        SELECT connection_id, project_id, name,
            profile AS "profile: Json<connections::ConnectionProfile>", secret_id
        FROM connection
        WHERE connection_id = $1
        FOR NO KEY UPDATE
        "#,
        *connection_id
    )
    .fetch_optional(&mut **transaction)
    .await
    .map_err(DBErrorHandler::into_catalog_backend_error)?
    .ok_or_else(|| connections::ConnectionIdNotFound::new(connection_id))?;

    let database = sqlx::query!(
        r#"
        SELECT system_identifier, database_oid, wal_position
        FROM connection_postgres_database
        WHERE connection_id = $1
        "#,
        *connection_id
    )
    .fetch_optional(&mut **transaction)
    .await
    .map_err(DBErrorHandler::into_catalog_backend_error)?
    .map(|r| connections::PostgresDatabase {
        identity: connections::PostgresDatabaseIdentity {
            system_identifier: r.system_identifier,
            database_oid: r.database_oid.0,
        },
        wal_position: r.wal_position,
    });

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
        database_schema_id: connections::ConnectionDatabaseSchemaId::new(r.database_schema_id),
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
        relation_id: connections::ConnectionRelationId::new(r.relation_id),
        database_schema_id: connections::ConnectionDatabaseSchemaId::new(r.database_schema_id),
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
        column_id: connections::ConnectionColumnId::new(r.column_id),
        relation_id: connections::ConnectionRelationId::new(r.relation_id),
        name: r.name,
        attnum: r.attnum,
        data_type: r.data_type,
        nullable: r.nullable,
        comment: r.comment,
    })
    .collect();

    Ok((
        connection.into(),
        connections::PostgresObjects {
            database,
            schemas,
            relations,
            columns,
        },
    ))
}

/// Deletes first, then writes parents before children, each shared row before its Postgres row.
/// Names never collide, because a row only gets a name that no remaining stored row holds.
/// Deleting a shared row deletes its Postgres row.
pub(crate) async fn apply_postgres_discovery(
    connection_id: connections::ConnectionId,
    changes: &connections::PostgresDiscoveryChanges,
    transaction: &mut sqlx::Transaction<'_, sqlx::Postgres>,
) -> Result<(), connections::StorePostgresDiscoveryError> {
    if let Some(database) = changes.upsert_database {
        sqlx::query!(
            r#"
            INSERT INTO connection_postgres_database
                (connection_id, system_identifier, database_oid, wal_position)
            VALUES ($1, $2, $3, $4)
            ON CONFLICT (connection_id) DO UPDATE SET
                system_identifier = EXCLUDED.system_identifier,
                database_oid = EXCLUDED.database_oid,
                wal_position = EXCLUDED.wal_position
            "#,
            *connection_id,
            database.identity.system_identifier,
            Oid(database.identity.database_oid) as _,
            database.wal_position,
        )
        .execute(&mut **transaction)
        .await
        .map_err(
            |e| match e.as_database_error().and_then(|d| d.constraint()) {
                Some("connection_postgres_database_identity_unique") => {
                    connections::StorePostgresDiscoveryError::from(
                        connections::PostgresDatabaseOfAnotherConnection::new(database.identity),
                    )
                }
                _ => e.into_catalog_backend_error().into(),
            },
        )?;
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

    Ok(())
}

#[cfg(test)]
mod tests {
    use std::num::NonZeroU64;

    use chrono::{DateTime, Duration, SubsecRound, Utc};
    use lakekeeper::service::{
        CatalogStore, SecretStore, Transaction as _,
        connections::{
            Connection, ConnectionId, ConnectionLogin, ConnectionProfile, ConnectionRelationId,
            CreateConnectionError, CreateConnectionRequest, PostgresColumn,
            PostgresConnectionProfile, PostgresDatabaseIdentity, PostgresDiscoveryChanges,
            PostgresHost, PostgresObjects, PostgresRelation, PostgresRelationKind, PostgresTlsMode,
            StorePostgresDiscoveryError, SyncPostgresConnectionError, store_postgres_discovery,
            sync_postgres_connection,
        },
    };
    use lakekeeper_connections_postgres::{Database, read_database_with};

    use super::*;
    use crate::{CatalogState, PostgresBackend, PostgresTransaction, SecretsState};

    fn profile(host: &str, port: u16, database: &str) -> ConnectionProfile {
        ConnectionProfile::Postgres(PostgresConnectionProfile {
            host: PostgresHost::try_from(host.to_string()).unwrap(),
            port,
            database: database.to_string(),
            tls_mode: PostgresTlsMode::Disable,
            root_certificate: None,
            missing_object_grace_seconds: NonZeroU64::new(7 * 24 * 60 * 60).unwrap(),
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
                secret_id: Some(secret_id),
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
                secret_id: Some(secret_id),
            }
        );

        let got = PostgresBackend::get_connection_impl(sales.connection_id, state.clone())
            .await
            .unwrap();
        assert_eq!(got, Some(sales));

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

    /// The test database is also the governed database; only schema `gov` is looked at.
    async fn read_gov(pool: &sqlx::PgPool) -> Database {
        let mut connection = pool.acquire().await.unwrap();
        let mut database = read_database_with(&mut connection).await.unwrap();
        database.schemas.retain(|s| s.name == "gov");
        let gov_oid = database.schemas[0].oid;
        database.relations.retain(|r| r.schema_oid == gov_oid);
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

    /// Stores a read of schema `gov`, made with the settings of `request`.
    async fn store(
        pool: &sqlx::PgPool,
        state: &CatalogState,
        connection_id: ConnectionId,
        now: DateTime<Utc>,
    ) -> Result<PostgresDiscoveryChanges, SyncPostgresConnectionError> {
        let database = read_gov(pool).await;
        store_postgres_discovery::<PostgresBackend>(
            connection_id,
            &profile("localhost", 5432, "sales"),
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

    #[lakekeeper_storage_postgres::db_test]
    async fn postgres_discovery_follows_the_database(pool: sqlx::PgPool) {
        let state = CatalogState::from_pools(pool.clone(), pool.clone());
        let project_id = create_project(&state).await;
        let connection = create(&state, request(&project_id, "self")).await.unwrap();
        sqlx::raw_sql(
            r"
            CREATE SCHEMA gov;
            COMMENT ON SCHEMA gov IS 'governed';
            CREATE TABLE gov.orders (id int PRIMARY KEY, note text);
            COMMENT ON COLUMN gov.orders.note IS 'free text';
            CREATE VIEW gov.open_orders AS SELECT id FROM gov.orders;
            ",
        )
        .execute(&pool)
        .await
        .unwrap();
        // Postgres keeps microseconds.
        let t0 = Utc::now().trunc_subsecs(6);

        let first = sync(&pool, &state, connection.connection_id, t0).await;
        assert_eq!(first.schemas.len(), 1);
        assert_eq!(first.schemas[0].comment.as_deref(), Some("governed"));
        let orders = relation(&first, "orders").clone();
        assert_eq!(
            orders,
            PostgresRelation {
                database_schema_id: first.schemas[0].database_schema_id,
                name: "orders".to_string(),
                kind: PostgresRelationKind::Table,
                comment: None,
                missing_since: None,
                ..orders.clone()
            }
        );
        let view = relation(&first, "open_orders").clone();
        assert_eq!(view.kind, PostgresRelationKind::View);
        let note = column(&first, orders.relation_id, "note").clone();
        assert_eq!(
            note,
            PostgresColumn {
                relation_id: orders.relation_id,
                name: "note".to_string(),
                attnum: 2,
                data_type: "text".to_string(),
                nullable: true,
                comment: Some("free text".to_string()),
                ..note.clone()
            }
        );
        assert!(!column(&first, orders.relation_id, "id").nullable);

        // A second sync of an unchanged database only stores the new WAL position.
        let changes = store(&pool, &state, connection.connection_id, t0)
            .await
            .unwrap();
        assert_eq!(
            changes,
            PostgresDiscoveryChanges {
                upsert_database: changes.upsert_database,
                ..Default::default()
            }
        );
        assert!(
            changes.upsert_database.unwrap().wal_position > first.database.unwrap().wal_position
        );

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

        // A read made with settings that differ from the connection's stores nothing.
        let database = read_gov(&pool).await;
        let err = store_postgres_discovery::<PostgresBackend>(
            connection.connection_id,
            &profile("localhost", 5432, "old-sales"),
            &database,
            t0,
            state.clone(),
        )
        .await
        .unwrap_err();
        assert!(
            matches!(err, SyncPostgresConnectionError::SettingsChanged(id) if id == connection.connection_id)
        );

        // Renames keep ids; a dropped view is marked missing.
        sqlx::raw_sql(
            r"
            DROP VIEW gov.open_orders;
            ALTER TABLE gov.orders RENAME TO purchases;
            ALTER TABLE gov.purchases RENAME COLUMN note TO memo;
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

        // The view comes back under its name within the grace period: same object.
        sqlx::raw_sql("CREATE VIEW gov.open_orders AS SELECT id FROM gov.purchases")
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

        // Missing for longer than the grace period: removed with its columns.
        sqlx::raw_sql("DROP VIEW gov.open_orders")
            .execute(&pool)
            .await
            .unwrap();
        let t2 = t1 + Duration::days(2);
        sync(&pool, &state, connection.connection_id, t2).await;
        let last = sync(
            &pool,
            &state,
            connection.connection_id,
            t2 + Duration::days(7),
        )
        .await;
        let names: Vec<&str> = last.relations.iter().map(|r| r.name.as_str()).collect();
        assert_eq!(names, vec!["purchases"]);
        assert_eq!(last.columns.len(), 2);
        column(&last, orders.relation_id, "id");
        column(&last, orders.relation_id, "memo");
    }

    /// Reads the test database over TCP with the login from the secret store.
    #[lakekeeper_storage_postgres::db_test]
    async fn a_sync_reads_the_database_with_the_stored_login(pool: sqlx::PgPool) {
        let state = CatalogState::from_pools(pool.clone(), pool.clone());
        let secrets = SecretsState::from_pools(pool.clone(), pool.clone());
        let project_id = create_project(&state).await;
        sqlx::raw_sql("CREATE SCHEMA gov; CREATE TABLE gov.orders (id int)")
            .execute(&pool)
            .await
            .unwrap();
        let options = pool.connect_options();
        let url = url::Url::parse(&std::env::var("DATABASE_URL").unwrap()).unwrap();
        let secret_id = secrets
            .create_secret_impl(ConnectionLogin::Password {
                username: options.get_username().to_string(),
                password: url.password().unwrap_or_default().to_string(),
            })
            .await
            .unwrap();
        let profile = profile(
            options.get_host(),
            options.get_port(),
            options.get_database().unwrap(),
        );
        let connection = create(
            &state,
            CreateConnectionRequest {
                profile: profile.clone(),
                secret_id: Some(secret_id),
                ..request(&project_id, "self")
            },
        )
        .await
        .unwrap();
        let without_login = create(
            &state,
            CreateConnectionRequest {
                profile,
                ..request(&project_id, "no-login")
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
        let gov = objects.schemas.iter().find(|s| s.name == "gov").unwrap();
        let orders = relation(&objects, "orders");
        assert_eq!(orders.database_schema_id, gov.database_schema_id);
        assert_eq!(orders.kind, PostgresRelationKind::Table);
        let (system_identifier, database_oid): (i64, Oid) = sqlx::query_as(
            "SELECT (SELECT system_identifier FROM pg_control_system()),
                (SELECT oid FROM pg_database WHERE datname = current_database())",
        )
        .fetch_one(&pool)
        .await
        .unwrap();
        let database = objects.database.unwrap();
        assert_eq!(
            database.identity,
            PostgresDatabaseIdentity {
                system_identifier,
                database_oid: database_oid.0,
            }
        );
        assert!(database.wal_position.is_some());

        let err = sync_postgres_connection::<PostgresBackend, _>(
            without_login.connection_id,
            state.clone(),
            &secrets,
        )
        .await
        .unwrap_err();
        assert!(
            matches!(err, SyncPostgresConnectionError::NoLogin(id) if id == without_login.connection_id)
        );
    }

    #[lakekeeper_storage_postgres::db_test]
    async fn a_new_identity_gets_one_sync_by_name_only(pool: sqlx::PgPool) {
        let state = CatalogState::from_pools(pool.clone(), pool.clone());
        let project_id = create_project(&state).await;
        let connection = create(&state, request(&project_id, "self")).await.unwrap();
        sqlx::raw_sql("CREATE SCHEMA gov; CREATE TABLE gov.orders (id int)")
            .execute(&pool)
            .await
            .unwrap();
        let t0 = Utc::now().trunc_subsecs(6);
        let first = sync(&pool, &state, connection.connection_id, t0).await;
        let identity = first.database.unwrap().identity;

        // As if the connection had read another cluster before.
        sqlx::raw_sql(
            "UPDATE connection_postgres_database SET system_identifier = system_identifier + 1",
        )
        .execute(&pool)
        .await
        .unwrap();
        sqlx::raw_sql("ALTER TABLE gov.orders RENAME TO invoices")
            .execute(&pool)
            .await
            .unwrap();
        let after = sync(&pool, &state, connection.connection_id, t0).await;

        assert_eq!(after.database.unwrap().identity, identity);
        assert_eq!(relation(&after, "orders").missing_since, Some(t0));
        assert_ne!(
            relation(&after, "invoices").relation_id,
            relation(&first, "orders").relation_id
        );
    }

    #[lakekeeper_storage_postgres::db_test]
    async fn only_one_connection_reads_a_database(pool: sqlx::PgPool) {
        let state = CatalogState::from_pools(pool.clone(), pool.clone());
        let project_id = create_project(&state).await;
        let connection = create(&state, request(&project_id, "self")).await.unwrap();
        let copy = create(&state, request(&project_id, "copy")).await.unwrap();
        sqlx::raw_sql("CREATE SCHEMA gov; CREATE TABLE gov.orders (id int)")
            .execute(&pool)
            .await
            .unwrap();
        let t0 = Utc::now().trunc_subsecs(6);
        let identity = sync(&pool, &state, connection.connection_id, t0)
            .await
            .database
            .unwrap()
            .identity;

        let err = store(&pool, &state, copy.connection_id, t0)
            .await
            .unwrap_err();

        assert!(matches!(
            err,
            SyncPostgresConnectionError::Store(
                StorePostgresDiscoveryError::PostgresDatabaseOfAnotherConnection(e)
            ) if e.identity == identity
        ));
        assert_eq!(load(&state, copy.connection_id).await.database, None);
    }
}
