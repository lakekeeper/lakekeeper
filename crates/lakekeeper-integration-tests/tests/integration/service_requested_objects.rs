//! The resolve functions against Postgres. A test outside `service` cannot open what a resolve
//! returns, so it asks a decision that allows everything and reads the decision scope.

use iceberg::NamespaceIdent;
use lakekeeper::{
    WarehouseId,
    api::RequestMetadata,
    server::NAMESPACE_ID_PROPERTY,
    service::{
        CachePolicy, CatalogWarehouseOps as _, NamespaceId, UserId, WarehouseStatus,
        WriteTransaction,
        authz::{
            AllowAllAuthorizer, AuthzNamespaceOps as _, AuthzWarehouseOps as _,
            CatalogNamespaceAction, CatalogWarehouseAction,
        },
        events::AuthorizationFailureSource as _,
        requested_objects::{
            resolve_namespace_by_id, resolve_namespace_by_name, resolve_warehouse_by_id,
        },
    },
};
use lakekeeper_integration_tests::{SetupTestCatalog, create_ns, memory_io_profile};
use lakekeeper_storage_postgres::PostgresBackend;
use sqlx::PgPool;

#[lakekeeper_storage_postgres::db_test]
async fn resolve_warehouse_by_id_reads_the_warehouse_with_the_cache_policy(pool: PgPool) {
    let (ctx, warehouse) = SetupTestCatalog::builder()
        .pool(pool)
        .storage_profile(memory_io_profile())
        .authorizer(AllowAllAuthorizer::default())
        .build()
        .setup()
        .await;
    let metadata = RequestMetadata::test_user(UserId::new_unchecked("test", "caller"));
    let state = &ctx.v1_state;
    let resolved_name = async |cache_policy, warehouse_id| {
        let resolved =
            resolve_warehouse_by_id(state, cache_policy, WarehouseStatus::active(), warehouse_id)
                .await
                .unwrap();
        state
            .authz
            .require_warehouse_action(&metadata, resolved, CatalogWarehouseAction::GetMetadata)
            .await
            .map(|scope| scope.warehouse().name.clone())
    };

    assert_eq!(
        resolved_name(CachePolicy::Use, warehouse.warehouse_id)
            .await
            .unwrap(),
        warehouse.warehouse_name
    );
    let missing = resolved_name(CachePolicy::Use, WarehouseId::new_random())
        .await
        .unwrap_err();
    assert_eq!(
        missing.into_error_model().r#type,
        "NoSuchWarehouseException"
    );

    // Another instance renames the warehouse; this instance keeps its cached entry.
    let mut transaction = WriteTransaction::<PostgresBackend>::begin(state.catalog.clone())
        .await
        .unwrap();
    PostgresBackend::rename_warehouse(warehouse.warehouse_id, "renamed", &mut transaction)
        .await
        .unwrap();
    transaction.commit_as_another_instance().await.unwrap();

    assert_eq!(
        resolved_name(CachePolicy::Use, warehouse.warehouse_id)
            .await
            .unwrap(),
        warehouse.warehouse_name
    );
    assert_eq!(
        resolved_name(CachePolicy::Skip, warehouse.warehouse_id)
            .await
            .unwrap(),
        "renamed"
    );
}

#[lakekeeper_storage_postgres::db_test]
async fn resolve_namespace_reads_the_namespace_with_its_warehouse(pool: PgPool) {
    let (ctx, warehouse) = SetupTestCatalog::builder()
        .pool(pool)
        .storage_profile(memory_io_profile())
        .authorizer(AllowAllAuthorizer::default())
        .build()
        .setup()
        .await;
    let warehouse_id = warehouse.warehouse_id;
    let created = create_ns(ctx.clone(), warehouse_id.to_string(), "ns".to_string()).await;
    let namespace_id = NamespaceId::from(
        uuid::Uuid::parse_str(&created.properties.as_ref().unwrap()[NAMESPACE_ID_PROPERTY])
            .unwrap(),
    );
    let ident = NamespaceIdent::new("ns".to_string());
    let metadata = RequestMetadata::test_user(UserId::new_unchecked("test", "caller"));
    let state = &ctx.v1_state;
    let decide = async |resolved| {
        state
            .authz
            .require_namespace_action(&metadata, resolved, CatalogNamespaceAction::GetMetadata)
            .await
            .map(|scope| scope.namespace().namespace_id())
            .map_err(|error| error.into_error_model().r#type)
    };

    let by_name = resolve_namespace_by_name(state, CachePolicy::Use, warehouse_id, &ident)
        .await
        .unwrap();
    assert_eq!(decide(by_name).await, Ok(namespace_id));
    let by_id = resolve_namespace_by_id(state, CachePolicy::Skip, warehouse_id, namespace_id)
        .await
        .unwrap();
    assert_eq!(decide(by_id).await, Ok(namespace_id));

    let in_missing_warehouse =
        resolve_namespace_by_name(state, CachePolicy::Use, WarehouseId::new_random(), &ident)
            .await
            .unwrap();
    let missing = resolve_namespace_by_id(
        state,
        CachePolicy::Use,
        warehouse_id,
        NamespaceId::new_random(),
    )
    .await
    .unwrap();
    for resolved in [in_missing_warehouse, missing] {
        assert_eq!(
            decide(resolved).await,
            Err("NoSuchNamespaceException".to_string())
        );
    }
}
