//! `GET /management/v1/namespace/{namespace_id}/metadata` against a Postgres catalog.

use std::sync::Arc;

use iceberg::NamespaceIdent;
use lakekeeper::{
    WarehouseId,
    api::{
        RequestMetadata,
        iceberg::{
            types::Prefix,
            v1::{
                NamespaceParameters,
                namespace::{NamespaceDropFlags, NamespaceService as _},
            },
        },
        management::v1::{
            ApiServer,
            namespace::{MoveNamespaceRequest, NamespaceManagementService as _},
        },
    },
    axum::{
        Router,
        body::Body,
        http::{Request, StatusCode},
    },
    server::CatalogServer,
    service::{
        CatalogWarehouseOps as _, NamespaceId, WarehouseStatus, WriteTransaction,
        authz::AllowAllAuthorizer,
        warehouse_cache::{CachedWarehouse, WAREHOUSE_CACHE},
    },
};
use lakekeeper_integration_tests::{SetupTestCatalog, memory_io_profile, random_request_metadata};
use lakekeeper_storage_postgres::{PostgresBackend, SecretsState};
use serde_json::{Value, json};
use sqlx::PgPool;
use tower::ServiceExt as _;
use uuid::Uuid;

type Ctx = lakekeeper::api::ApiContext<
    lakekeeper::service::State<AllowAllAuthorizer, PostgresBackend, SecretsState>,
>;
type Server = ApiServer<PostgresBackend, AllowAllAuthorizer, SecretsState>;

async fn setup(pool: PgPool) -> (Ctx, WarehouseId, String) {
    let (ctx, warehouse) = SetupTestCatalog::builder()
        .pool(pool)
        .storage_profile(memory_io_profile())
        .authorizer(AllowAllAuthorizer::default())
        .number_of_warehouses(1)
        .build()
        .setup()
        .await;
    (
        ctx,
        warehouse.warehouse_id,
        warehouse.project_id.to_string(),
    )
}

async fn create_namespace(ctx: &Ctx, warehouse_id: WarehouseId, name: &str) -> NamespaceId {
    let response = CatalogServer::create_namespace(
        Some(Prefix(warehouse_id.to_string())),
        iceberg_ext::catalog::rest::CreateNamespaceRequest {
            namespace: NamespaceIdent::new(name.to_string()),
            properties: None,
        },
        ctx.clone(),
        random_request_metadata(),
    )
    .await
    .expect("create namespace");
    NamespaceId::new(
        response.properties.as_ref().unwrap()["namespace_id"]
            .parse::<Uuid>()
            .expect("namespace id is a uuid"),
    )
}

async fn get_metadata(ctx: &Ctx, namespace_id: Uuid) -> (StatusCode, Value) {
    let router: Router = Router::new()
        .nest("/management/v1", Server::new_v1_router(&ctx.v1_state.authz))
        .with_state(ctx.clone());
    let response = router
        .oneshot(
            Request::builder()
                .method("GET")
                .uri(format!("/management/v1/namespace/{namespace_id}/metadata"))
                .extension(random_request_metadata())
                .body(Body::empty())
                .unwrap(),
        )
        .await
        .unwrap();
    let status = response.status();
    let bytes = lakekeeper::axum::body::to_bytes(response.into_body(), usize::MAX)
        .await
        .unwrap();
    let body = if bytes.is_empty() {
        Value::Null
    } else {
        serde_json::from_slice(&bytes).expect("response is JSON")
    };
    (status, body)
}

#[lakekeeper_storage_postgres::db_test]
async fn metadata_of_existing_namespace_has_exact_fields(pool: PgPool) {
    let (ctx, warehouse_id, project_id) = setup(pool).await;
    let namespace_id = create_namespace(&ctx, warehouse_id, "Sales").await;

    let (status, body) = get_metadata(&ctx, *namespace_id).await;
    assert_eq!(status, StatusCode::OK, "{body}");
    assert_eq!(
        body,
        json!({
            "id": namespace_id.to_string(),
            "namespace": ["Sales"],
            "warehouse-id": warehouse_id.to_string(),
            "project-id": project_id,
            "protected": false,
        })
    );
    let mut keys = body
        .as_object()
        .unwrap()
        .keys()
        .map(String::as_str)
        .collect::<Vec<_>>();
    keys.sort_unstable();
    assert_eq!(
        keys,
        ["id", "namespace", "project-id", "protected", "warehouse-id"]
    );
}

#[lakekeeper_storage_postgres::db_test]
async fn missing_namespace_answers_404_no_such_namespace(pool: PgPool) {
    let (ctx, _, _) = setup(pool).await;
    let missing = NamespaceId::new_random();

    let (status, body) = get_metadata(&ctx, *missing).await;
    assert_eq!(status, StatusCode::NOT_FOUND, "{body}");
    assert_eq!(body["error"]["type"], "NoSuchNamespaceException");
    assert_eq!(body["error"]["code"], 404);
    assert_eq!(
        body["error"]["message"],
        format!("Namespace with id '{missing}' does not exist")
    );
}

#[lakekeeper_storage_postgres::db_test]
async fn dropped_namespace_answers_404(pool: PgPool) {
    let (ctx, warehouse_id, _) = setup(pool).await;
    let namespace_id = create_namespace(&ctx, warehouse_id, "dropped").await;

    CatalogServer::drop_namespace(
        NamespaceParameters {
            prefix: Some(Prefix(warehouse_id.to_string())),
            namespace: NamespaceIdent::new("dropped".to_string()),
        },
        NamespaceDropFlags::default(),
        ctx.clone(),
        random_request_metadata(),
    )
    .await
    .expect("drop namespace");

    let (status, body) = get_metadata(&ctx, *namespace_id).await;
    assert_eq!(status, StatusCode::NOT_FOUND, "{body}");
    assert_eq!(body["error"]["type"], "NoSuchNamespaceException");
}

#[lakekeeper_storage_postgres::db_test]
async fn namespace_in_inactive_warehouse_answers_404(pool: PgPool) {
    let (ctx, warehouse_id, _) = setup(pool).await;
    let namespace_id = create_namespace(&ctx, warehouse_id, "inactive").await;

    let mut transaction = WriteTransaction::<PostgresBackend>::begin(ctx.v1_state.catalog.clone())
        .await
        .unwrap();
    PostgresBackend::set_warehouse_status(
        warehouse_id,
        WarehouseStatus::Inactive,
        &mut transaction,
    )
    .await
    .unwrap();
    transaction.commit().await.unwrap();

    let (status, body) = get_metadata(&ctx, *namespace_id).await;
    assert_eq!(status, StatusCode::NOT_FOUND, "{body}");
    assert_eq!(body["error"]["type"], "NoSuchNamespaceException");
}

#[lakekeeper_storage_postgres::db_test]
async fn metadata_skips_stale_inactive_warehouse_cache(pool: PgPool) {
    let (ctx, warehouse_id, _) = setup(pool).await;
    let namespace_id = create_namespace(&ctx, warehouse_id, "stale_cache").await;

    let active = PostgresBackend::get_warehouse_by_id(
        warehouse_id,
        WarehouseStatus::active(),
        ctx.v1_state.catalog.clone(),
    )
    .await
    .expect("read warehouse")
    .expect("warehouse is active");
    let mut inactive = active.as_ref().clone();
    inactive.status = WarehouseStatus::Inactive;
    WAREHOUSE_CACHE
        .insert(
            warehouse_id,
            CachedWarehouse {
                warehouse: Arc::new(inactive),
            },
        )
        .await;

    let (status, body) = get_metadata(&ctx, *namespace_id).await;
    assert_eq!(status, StatusCode::OK, "{body}");
    assert_eq!(body["id"], namespace_id.to_string());
    assert_eq!(body["namespace"], json!(["stale_cache"]));
    assert_eq!(body["warehouse-id"], warehouse_id.to_string());
}

#[lakekeeper_storage_postgres::db_test]
async fn renamed_namespace_keeps_id_and_answers_new_path(pool: PgPool) {
    let (ctx, warehouse_id, _) = setup(pool).await;
    let namespace_id = create_namespace(&ctx, warehouse_id, "before").await;

    ApiServer::<PostgresBackend, AllowAllAuthorizer, SecretsState>::move_namespace(
        namespace_id,
        warehouse_id,
        MoveNamespaceRequest {
            destination: NamespaceIdent::new("after".to_string()),
            force: false,
        },
        ctx.clone(),
        random_request_metadata(),
    )
    .await
    .expect("rename namespace");

    let (status, body) = get_metadata(&ctx, *namespace_id).await;
    assert_eq!(status, StatusCode::OK, "{body}");
    assert_eq!(body["id"], namespace_id.to_string());
    assert_eq!(body["namespace"], json!(["after"]));
}

#[lakekeeper_storage_postgres::db_test]
async fn metadata_reflects_protection(pool: PgPool) {
    let (ctx, warehouse_id, _) = setup(pool).await;
    let namespace_id = create_namespace(&ctx, warehouse_id, "protected").await;
    ApiServer::<PostgresBackend, AllowAllAuthorizer, SecretsState>::set_namespace_protection(
        namespace_id,
        warehouse_id,
        true,
        ctx.clone(),
        RequestMetadata::new_unauthenticated(),
    )
    .await
    .expect("protect namespace");

    let (status, body) = get_metadata(&ctx, *namespace_id).await;
    assert_eq!(status, StatusCode::OK, "{body}");
    assert_eq!(body["protected"], true);
}
