//! Integration tests for the connection Management API. The connections point at the test's own
//! database, so every login check reaches a real server.

use http::StatusCode;
use lakekeeper::{
    ProjectId,
    api::{
        ApiContext, RequestMetadata, RequestMetadataTestBuilder,
        management::v1::{
            ApiServer,
            connection::{
                ConnectionService as _, CreateConnectionRequest, RenameConnectionRequest,
                UpdateConnectionEndpointRequest, UpdateConnectionLoginRequest,
                UpdateConnectionSettingsRequest,
            },
        },
    },
    service::{
        ConnectionId, State,
        authz::tests::HidingAuthorizer,
        connections::{ConnectionEndpoint, ConnectionLogin},
    },
};
use lakekeeper_integration_tests::{SetupTestCatalog, memory_io_profile};
use lakekeeper_storage_postgres::{PostgresBackend, SecretsState};
use serde_json::json;
use sqlx::{AssertSqlSafe, PgPool, postgres::types::Oid};

type Ctx = ApiContext<State<HidingAuthorizer, PostgresBackend, SecretsState>>;
type Server = ApiServer<PostgresBackend, HidingAuthorizer, SecretsState>;

async fn setup(pool: PgPool) -> (Ctx, ProjectId) {
    let (ctx, warehouse) = SetupTestCatalog::builder()
        .pool(pool)
        .storage_profile(memory_io_profile())
        .authorizer(HidingAuthorizer::new())
        .build()
        .setup()
        .await;
    (ctx, (*warehouse.project_id).clone())
}

fn metadata(project_id: &ProjectId) -> RequestMetadata {
    RequestMetadataTestBuilder::builder()
        .project_id(Some(project_id.clone().into()))
        .build()
}

/// The endpoint of the test's own database, with `port` in place of the real one if given.
fn endpoint(pool: &PgPool, port: Option<u16>) -> serde_json::Value {
    let options = pool.connect_options();
    json!({
        "connection-type": "postgres",
        "host": options.get_host(),
        "port": port.unwrap_or(options.get_port()),
        "database": options.get_database().unwrap(),
        "tls-mode": "disable",
    })
}

fn login(pool: &PgPool, password: Option<&str>) -> ConnectionLogin {
    let url = url::Url::parse(&std::env::var("DATABASE_URL").unwrap()).unwrap();
    // The URL holds the password percent-encoded.
    let url_password = percent_encoding::percent_decode_str(url.password().unwrap_or_default())
        .decode_utf8()
        .unwrap();
    ConnectionLogin::Password {
        username: pool.connect_options().get_username().to_string(),
        password: password.map_or_else(|| url_password.into_owned(), str::to_owned),
    }
}

async fn create(
    ctx: &Ctx,
    project_id: &ProjectId,
    name: &str,
    profile: serde_json::Value,
    login: ConnectionLogin,
) -> lakekeeper::api::Result<lakekeeper::api::management::v1::connection::Connection> {
    Server::create_connection(
        CreateConnectionRequest {
            name: name.to_string(),
            profile: serde_json::from_value(profile).unwrap(),
            login,
        },
        ctx.clone(),
        metadata(project_id),
    )
    .await
}

async fn secret_count(pool: &PgPool) -> i64 {
    sqlx::query_scalar("SELECT count(*) FROM secret")
        .fetch_one(pool)
        .await
        .unwrap()
}

/// The id of the login that the connection stores.
async fn stored_secret_id(pool: &PgPool, connection_id: ConnectionId) -> uuid::Uuid {
    sqlx::query_scalar("SELECT secret_id FROM connection WHERE connection_id = $1")
        .bind(uuid::Uuid::from(connection_id))
        .fetch_one(pool)
        .await
        .unwrap()
}

async fn secret_exists(pool: &PgPool, secret_id: uuid::Uuid) -> bool {
    sqlx::query_scalar("SELECT EXISTS (SELECT 1 FROM secret WHERE secret_id = $1)")
        .bind(secret_id)
        .fetch_one(pool)
        .await
        .unwrap()
}

#[lakekeeper_storage_postgres::db_test]
async fn test_connection_lifecycle(pool: PgPool) {
    let (ctx, project_id) = setup(pool.clone()).await;

    let created = create(
        &ctx,
        &project_id,
        "orders",
        endpoint(&pool, None),
        login(&pool, None),
    )
    .await
    .unwrap();
    assert_eq!(created.name, "orders");
    assert_eq!(created.project_id, project_id);
    assert_eq!(created.updated_at, None);
    assert_eq!(
        serde_json::to_value(&created.profile).unwrap(),
        json!({
            "connection-type": "postgres",
            "host": pool.connect_options().get_host(),
            "port": pool.connect_options().get_port(),
            "database": pool.connect_options().get_database().unwrap(),
            "tls-mode": "disable",
            "missing-object-grace-seconds": 604_800,
        })
    );
    let id = created.connection_id;

    let fetched = Server::get_connection(id, ctx.clone(), metadata(&project_id))
        .await
        .unwrap();
    assert_eq!(fetched.name, "orders");
    assert_eq!(fetched.profile, created.profile);

    let listed = Server::list_connections(ctx.clone(), metadata(&project_id))
        .await
        .unwrap();
    assert_eq!(
        listed
            .connections
            .iter()
            .map(|c| c.connection_id)
            .collect::<Vec<_>>(),
        vec![id]
    );

    let renamed = Server::rename_connection(
        id,
        RenameConnectionRequest {
            new_name: "sales".to_string(),
        },
        ctx.clone(),
        metadata(&project_id),
    )
    .await
    .unwrap();
    assert_eq!(renamed.name, "sales");
    assert!(renamed.updated_at.is_some());

    let request: UpdateConnectionSettingsRequest = serde_json::from_value(json!({
        "settings": {
            "connection-type": "postgres",
            "missing-object-grace-seconds": 60,
        },
    }))
    .unwrap();
    let updated =
        Server::update_connection_settings(id, request, ctx.clone(), metadata(&project_id))
            .await
            .unwrap();
    assert_eq!(
        serde_json::to_value(&updated.profile).unwrap()["missing-object-grace-seconds"],
        json!(60)
    );
    assert_eq!(updated.name, "sales");

    // A wrong password is refused and the stored login stays.
    let secrets = secret_count(&pool).await;
    let first_secret = stored_secret_id(&pool, id).await;
    let err = Server::update_connection_login(
        id,
        UpdateConnectionLoginRequest {
            login: login(&pool, Some("wrong")),
        },
        ctx.clone(),
        metadata(&project_id),
    )
    .await
    .unwrap_err();
    assert_eq!(err.error.r#type, "PostgresLoginCheckFailed");
    assert_eq!(err.error.code, StatusCode::BAD_REQUEST.as_u16());
    assert_eq!(stored_secret_id(&pool, id).await, first_secret);
    assert_eq!(secret_count(&pool).await, secrets);

    // A working login replaces the stored one, and the old secret is deleted.
    Server::update_connection_login(
        id,
        UpdateConnectionLoginRequest {
            login: login(&pool, None),
        },
        ctx.clone(),
        metadata(&project_id),
    )
    .await
    .unwrap();
    let second_secret = stored_secret_id(&pool, id).await;
    assert_ne!(second_secret, first_secret);
    assert!(!secret_exists(&pool, first_secret).await);
    assert_eq!(secret_count(&pool).await, secrets);

    // An endpoint nobody answers on is refused and the stored endpoint stays.
    let unreachable: ConnectionEndpoint = serde_json::from_value(endpoint(&pool, Some(1))).unwrap();
    let err = Server::update_connection_endpoint(
        id,
        UpdateConnectionEndpointRequest {
            endpoint: unreachable,
            login: login(&pool, None),
        },
        ctx.clone(),
        metadata(&project_id),
    )
    .await
    .unwrap_err();
    assert_eq!(err.error.r#type, "PostgresLoginCheckFailed");
    assert_eq!(err.error.code, StatusCode::BAD_REQUEST.as_u16());

    // A database name that the server does not have gets its own message.
    let mut missing_database = endpoint(&pool, None);
    missing_database["database"] = json!("lk_test_no_such_database");
    let err = Server::update_connection_endpoint(
        id,
        UpdateConnectionEndpointRequest {
            endpoint: serde_json::from_value(missing_database).unwrap(),
            login: login(&pool, None),
        },
        ctx.clone(),
        metadata(&project_id),
    )
    .await
    .unwrap_err();
    assert_eq!(err.error.code, StatusCode::BAD_REQUEST.as_u16());
    assert_eq!(
        err.error.message,
        "The database server accepted the login but has no database with this name."
    );
    let fetched = Server::get_connection(id, ctx.clone(), metadata(&project_id))
        .await
        .unwrap();
    assert_eq!(fetched.profile, updated.profile);

    // A move to the database `postgres` on the same server keeps the settings and replaces the
    // login.
    let mut other_database = endpoint(&pool, None);
    other_database["database"] = json!("postgres");
    let moved = Server::update_connection_endpoint(
        id,
        UpdateConnectionEndpointRequest {
            endpoint: serde_json::from_value(other_database).unwrap(),
            login: login(&pool, None),
        },
        ctx.clone(),
        metadata(&project_id),
    )
    .await
    .unwrap();
    assert_eq!(
        serde_json::to_value(&moved.profile).unwrap(),
        json!({
            "connection-type": "postgres",
            "host": pool.connect_options().get_host(),
            "port": pool.connect_options().get_port(),
            "database": "postgres",
            "tls-mode": "disable",
            "missing-object-grace-seconds": 60,
        })
    );
    let third_secret = stored_secret_id(&pool, id).await;
    assert_ne!(third_secret, second_secret);
    assert!(!secret_exists(&pool, second_secret).await);
    assert_eq!(secret_count(&pool).await, secrets);
}

/// The oid of the database that a new login of the connection must reach.
async fn stored_database_oid(pool: &PgPool, connection_id: ConnectionId) -> u32 {
    sqlx::query_scalar::<_, Oid>(
        "SELECT database_oid FROM connection_postgres_database WHERE connection_id = $1",
    )
    .bind(uuid::Uuid::from(connection_id))
    .fetch_one(pool)
    .await
    .unwrap()
    .0
}

#[lakekeeper_storage_postgres::db_test]
async fn test_a_new_login_must_reach_the_same_database(pool: PgPool) {
    let (ctx, project_id) = setup(pool.clone()).await;
    // Databases belong to the whole server, which other tests share, so the name is new for every
    // run.
    let name = format!("connection_{}", uuid::Uuid::now_v7().simple());
    let create_database = format!(r#"CREATE DATABASE "{name}" TEMPLATE template0"#);
    let drop_database = format!(r#"DROP DATABASE "{name}" WITH (FORCE)"#);
    let database_oid = async || -> u32 {
        sqlx::query_scalar::<_, Oid>("SELECT oid FROM pg_database WHERE datname = $1")
            .bind(&name)
            .fetch_one(&pool)
            .await
            .unwrap()
            .0
    };
    sqlx::query(AssertSqlSafe(create_database.clone()))
        .execute(&pool)
        .await
        .unwrap();
    let mut profile = endpoint(&pool, None);
    profile["database"] = json!(&name);
    let id = create(
        &ctx,
        &project_id,
        "orders",
        profile.clone(),
        login(&pool, None),
    )
    .await
    .unwrap()
    .connection_id;
    assert_eq!(stored_database_oid(&pool, id).await, database_oid().await);

    // A database dropped and created again under the same name is another database.
    sqlx::query(AssertSqlSafe(drop_database.clone()))
        .execute(&pool)
        .await
        .unwrap();
    sqlx::query(AssertSqlSafe(create_database))
        .execute(&pool)
        .await
        .unwrap();
    let first_secret = stored_secret_id(&pool, id).await;
    let secrets = secret_count(&pool).await;
    let update_login = async || {
        Server::update_connection_login(
            id,
            UpdateConnectionLoginRequest {
                login: login(&pool, None),
            },
            ctx.clone(),
            metadata(&project_id),
        )
        .await
    };
    let err = update_login().await.unwrap_err();
    assert_eq!(err.error.r#type, "ConnectionLoginReachesAnotherDatabase");
    assert_eq!(err.error.code, StatusCode::CONFLICT.as_u16());
    assert_eq!(stored_secret_id(&pool, id).await, first_secret);
    assert_eq!(secret_count(&pool).await, secrets);

    // Setting the endpoint again switches the connection to the new database.
    Server::update_connection_endpoint(
        id,
        UpdateConnectionEndpointRequest {
            endpoint: serde_json::from_value(profile).unwrap(),
            login: login(&pool, None),
        },
        ctx.clone(),
        metadata(&project_id),
    )
    .await
    .unwrap();
    assert_eq!(stored_database_oid(&pool, id).await, database_oid().await);
    update_login().await.unwrap();

    sqlx::query(AssertSqlSafe(drop_database))
        .execute(&pool)
        .await
        .unwrap();
}

#[lakekeeper_storage_postgres::db_test]
async fn test_create_connection_refuses_a_name_in_use(pool: PgPool) {
    let (ctx, project_id) = setup(pool.clone()).await;
    create(
        &ctx,
        &project_id,
        "orders",
        endpoint(&pool, None),
        login(&pool, None),
    )
    .await
    .unwrap();
    let secrets = secret_count(&pool).await;

    // Names that differ only in upper and lower case are the same name.
    let err = create(
        &ctx,
        &project_id,
        "Orders",
        endpoint(&pool, None),
        login(&pool, None),
    )
    .await
    .unwrap_err();
    assert_eq!(err.error.r#type, "ConnectionAlreadyExists");
    assert_eq!(err.error.code, StatusCode::CONFLICT.as_u16());

    // The failed create leaves no connection and no secret behind.
    let listed = Server::list_connections(ctx.clone(), metadata(&project_id))
        .await
        .unwrap();
    assert_eq!(
        listed
            .connections
            .iter()
            .map(|c| c.name.as_str())
            .collect::<Vec<_>>(),
        vec!["orders"]
    );
    assert_eq!(secret_count(&pool).await, secrets);
}

#[lakekeeper_storage_postgres::db_test]
async fn test_create_connection_refuses_a_wrong_login(pool: PgPool) {
    let (ctx, project_id) = setup(pool.clone()).await;
    let secrets = secret_count(&pool).await;

    let err = create(
        &ctx,
        &project_id,
        "orders",
        endpoint(&pool, None),
        login(&pool, Some("wrong")),
    )
    .await
    .unwrap_err();
    assert_eq!(err.error.r#type, "PostgresLoginCheckFailed");
    assert_eq!(err.error.code, StatusCode::BAD_REQUEST.as_u16());

    let listed = Server::list_connections(ctx.clone(), metadata(&project_id))
        .await
        .unwrap();
    assert!(listed.connections.is_empty());
    assert_eq!(secret_count(&pool).await, secrets);
}

#[lakekeeper_storage_postgres::db_test]
async fn test_get_unknown_connection_is_not_found(pool: PgPool) {
    let (ctx, project_id) = setup(pool).await;
    let err = Server::get_connection(ConnectionId::new_random(), ctx, metadata(&project_id))
        .await
        .unwrap_err();
    assert_eq!(err.error.r#type, "ConnectionNotFound");
    assert_eq!(err.error.code, StatusCode::NOT_FOUND.as_u16());
}

#[lakekeeper_storage_postgres::db_test]
async fn test_list_shows_only_the_connections_the_caller_may_see(pool: PgPool) {
    let (ctx, project_id) = setup(pool.clone()).await;
    let mut ids = Vec::new();
    for name in ["orders", "sales", "stock"] {
        let created = create(
            &ctx,
            &project_id,
            name,
            endpoint(&pool, None),
            login(&pool, None),
        )
        .await
        .unwrap();
        ids.push(created.connection_id);
    }
    ctx.v1_state.authz.hide(&format!("connection:{}", ids[1]));

    let listed = Server::list_connections(ctx.clone(), metadata(&project_id))
        .await
        .unwrap();
    assert_eq!(
        listed
            .connections
            .iter()
            .map(|c| c.connection_id)
            .collect::<Vec<_>>(),
        vec![ids[0], ids[2]]
    );
}
