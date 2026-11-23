//! The resolve functions against Postgres. A test outside `service` cannot open what a resolve
//! returns, so it asks a decision that allows everything and reads the decision scope.

use lakekeeper::{
    WarehouseId,
    api::RequestMetadata,
    service::{
        CachePolicy, CatalogWarehouseOps as _, UserId, WarehouseStatus, WriteTransaction,
        authz::{AllowAllAuthorizer, AuthzWarehouseOps as _, CatalogWarehouseAction},
        events::AuthorizationFailureSource as _,
        requested_objects::resolve_warehouse_by_id,
    },
};
use lakekeeper_integration_tests::{SetupTestCatalog, memory_io_profile};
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
