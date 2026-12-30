//! Decisions on the scope of a generic table that the catalog holds.

use iceberg::{NamespaceIdent, TableIdent};
use lakekeeper::{
    api::ApiContext,
    service::{
        CatalogNamespaceOps, CatalogTabularOps, CatalogWarehouseOps, GenericTableIdentOrId, State,
        TabularListFlags, WarehouseId,
        authz::{
            AuthZGenericTableOps, CatalogGenericTableAction, DecidingRequest,
            tests::HidingAuthorizer,
        },
        requested_objects::GenericTableDecisionScope,
    },
};
use lakekeeper_integration_tests::{
    SetupTestCatalog, create_generic_table, create_ns, memory_io_profile, random_request_metadata,
};
use lakekeeper_storage_postgres::{PostgresBackend, SecretsState};
use sqlx::PgPool;

type TestContext = ApiContext<State<HidingAuthorizer, PostgresBackend, SecretsState>>;

const DROP: CatalogGenericTableAction = CatalogGenericTableAction::Drop {
    force: false,
    purge: false,
};

/// A catalog with the generic table `test_ns.gt1`, and the scope of that generic table.
async fn generic_table_in_catalog(
    pool: PgPool,
    authz: &HidingAuthorizer,
) -> (TestContext, GenericTableDecisionScope) {
    let (ctx, warehouse) = SetupTestCatalog::builder()
        .pool(pool)
        .authorizer(authz.clone())
        .storage_profile(memory_io_profile())
        .build()
        .setup()
        .await;
    let prefix = warehouse.warehouse_id.to_string();
    create_ns(ctx.clone(), prefix.clone(), "test_ns".to_string()).await;
    create_generic_table(ctx.clone(), &prefix, "test_ns", "gt1")
        .await
        .unwrap();
    let scope = generic_table_scope(&ctx, warehouse.warehouse_id).await;
    (ctx, scope)
}

/// The scope of the generic table `test_ns.gt1`, as the catalog holds it.
async fn generic_table_scope(
    ctx: &TestContext,
    warehouse_id: WarehouseId,
) -> GenericTableDecisionScope {
    let catalog = ctx.v1_state.catalog.clone();
    let namespace = NamespaceIdent::new("test_ns".to_string());
    let ident = TableIdent::new(namespace.clone(), "gt1".to_string());
    let generic_table = PostgresBackend::get_generic_table_info(
        warehouse_id,
        ident.clone(),
        TabularListFlags::active(),
        catalog.clone(),
    )
    .await
    .unwrap()
    .unwrap();
    let warehouse = PostgresBackend::get_active_warehouse_by_id(warehouse_id, catalog.clone())
        .await
        .unwrap()
        .unwrap();
    let namespace = PostgresBackend::get_namespace(warehouse_id, &namespace, catalog)
        .await
        .unwrap()
        .unwrap();
    GenericTableDecisionScope::new_for_tests(
        warehouse,
        namespace,
        generic_table,
        GenericTableIdentOrId::from(ident),
    )
}

#[lakekeeper_storage_postgres::db_test]
async fn test_generic_table_actions_all_allowed(pool: PgPool) {
    let authz = HidingAuthorizer::new();
    let (_ctx, scope) = generic_table_in_catalog(pool, &authz).await;

    let allowed = authz
        .are_allowed_generic_table_actions_arr(
            &DecidingRequest::unrecorded(&random_request_metadata()),
            None,
            &scope,
            [
                CatalogGenericTableAction::GetMetadata,
                CatalogGenericTableAction::ReadData,
                CatalogGenericTableAction::WriteData,
                DROP,
                CatalogGenericTableAction::IncludeInList,
            ],
        )
        .await
        .unwrap()
        .into_inner();

    assert_eq!(allowed, [true, true, true, true, true]);
}

#[lakekeeper_storage_postgres::db_test]
async fn test_generic_table_actions_hidden(pool: PgPool) {
    let authz = HidingAuthorizer::new();
    let (_ctx, scope) = generic_table_in_catalog(pool, &authz).await;
    authz.hide(&format!(
        "generic_table:{}/{}",
        scope.warehouse().warehouse_id,
        scope.tabular().tabular_id
    ));

    let allowed = authz
        .are_allowed_generic_table_actions_arr(
            &DecidingRequest::unrecorded(&random_request_metadata()),
            None,
            &scope,
            [CatalogGenericTableAction::GetMetadata, DROP],
        )
        .await
        .unwrap()
        .into_inner();

    // Both denied: the generic table is hidden.
    assert_eq!(allowed, [false, false]);
}

#[lakekeeper_storage_postgres::db_test]
async fn test_generic_table_actions_blocked(pool: PgPool) {
    let authz = HidingAuthorizer::new();
    let (_ctx, scope) = generic_table_in_catalog(pool, &authz).await;
    authz.block_action(&format!("generic_table:{DROP:?}"));

    let allowed = authz
        .are_allowed_generic_table_actions_arr(
            &DecidingRequest::unrecorded(&random_request_metadata()),
            None,
            &scope,
            [CatalogGenericTableAction::GetMetadata, DROP],
        )
        .await
        .unwrap()
        .into_inner();

    // GetMetadata allowed, Drop blocked.
    assert_eq!(allowed, [true, false]);
}
