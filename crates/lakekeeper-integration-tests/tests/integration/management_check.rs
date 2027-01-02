// Extracted from crates/lakekeeper/src/api/management/v1/check.rs.
// VAK-437 split.

use std::{
    collections::{BTreeMap, HashMap},
    sync::Arc,
};

use iceberg::TableUpdate;
use iceberg_ext::catalog::rest::{CommitTableRequest, ErrorModel};
use lakekeeper::{
    MatchedEngines, ProjectId, TrinoEngineConfig, TrustedEngine, WarehouseId,
    api::{
        ApiContext, RequestMetadata, RequestMetadataTestBuilder,
        data::v1::generic_tables::{
            GenericTableParameters, GenericTableService as _, ListGenericTablesQuery,
        },
        iceberg::{
            types::Prefix,
            v1::{
                DataAccess, DropParams, NamespaceParameters, TableParameters, ViewParameters,
                tables::TablesService, views::ViewService,
            },
        },
        management::v1::{
            check::{
                CatalogActionCheckItem, CatalogActionCheckOperation,
                CatalogActionsBatchCheckRequest, NamespaceIdentOrUuid, RoleAssignee,
                TabularIdentOrUuid, UserOrRole, check_internal,
            },
            warehouse::TabularDeleteProfile,
        },
    },
    server::CatalogServer,
    service::{
        CatalogNamespaceOps, NamespaceIdent, State, UserId,
        authz::{
            self, AllowAllAuthorizer, CatalogGenericTableAction, CatalogNamespaceAction,
            CatalogProjectAction, CatalogServerAction, CatalogTableAction, CatalogViewAction,
            CatalogWarehouseAction, TableUpdateKind, tests::HidingAuthorizer,
        },
    },
};
use lakekeeper_integration_tests::{
    create_generic_table, create_table_request, create_view_request,
};
use lakekeeper_storage_postgres::{CatalogState, PostgresBackend, SecretsState};

#[lakekeeper_storage_postgres::db_test]
async fn test_check_internal_basic_permissions(pool: sqlx::PgPool) {
    let prof = lakekeeper_integration_tests::memory_io_profile();
    let authz = HidingAuthorizer::new();

    let (api_context, test_warehouse) = lakekeeper_integration_tests::setup_simple(
        pool.clone(),
        prof,
        None,
        authz.clone(),
        TabularDeleteProfile::Hard {},
        None,
    )
    .await;

    let metadata = RequestMetadata::new_unauthenticated();

    // Create a namespace
    let ns_name = "test_namespace";
    let create_ns_resp = lakekeeper_integration_tests::create_ns(
        api_context.clone(),
        test_warehouse.warehouse_id.to_string(),
        ns_name.to_string(),
    )
    .await;

    let ns_params = NamespaceParameters {
        prefix: Some(Prefix(test_warehouse.warehouse_id.to_string())),
        namespace: create_ns_resp.namespace.clone(),
    };

    // Create a table
    let table_name = "test_table";
    let create_table_resp = CatalogServer::create_table(
        ns_params.clone(),
        create_table_request(Some(table_name.to_string()), None),
        DataAccess::not_specified(),
        api_context.clone(),
        metadata.clone(),
    )
    .await
    .unwrap();

    let table_id = create_table_resp.metadata.uuid();

    // Get the namespace ID from the catalog
    let catalog_state = CatalogState::from_pools(pool.clone(), pool.clone());
    let namespace_hierarchy = PostgresBackend::get_namespace(
        test_warehouse.warehouse_id,
        create_ns_resp.namespace.clone(),
        catalog_state.clone(),
    )
    .await
    .unwrap()
    .unwrap();
    let namespace_id = namespace_hierarchy.namespace_id();

    // Test 1: Check server action (should be allowed by default)
    let request = CatalogActionsBatchCheckRequest {
        checks: vec![CatalogActionCheckItem {
            id: Some("server-check-1".to_string()),
            identity: None,
            operation: CatalogActionCheckOperation::Server {
                action: CatalogServerAction::CreateProject {
                    name: None,
                    project_id: None,
                },
            },
        }],
        error_on_not_found: false,
    };

    let response = check_internal(api_context.clone(), metadata.clone(), request)
        .await
        .unwrap();

    assert_eq!(response.results.len(), 1);
    assert_eq!(response.results[0].id, Some("server-check-1".to_string()));
    assert!(response.results[0].allowed);

    // Test 2: Check warehouse action by ID
    let request = CatalogActionsBatchCheckRequest {
        checks: vec![CatalogActionCheckItem {
            id: Some("warehouse-check-1".to_string()),
            identity: None,
            operation: CatalogActionCheckOperation::Warehouse {
                action: CatalogWarehouseAction::Use,
                warehouse_id: test_warehouse.warehouse_id,
            },
        }],
        error_on_not_found: false,
    };

    let response = check_internal(api_context.clone(), metadata.clone(), request)
        .await
        .unwrap();

    assert_eq!(response.results.len(), 1);
    assert_eq!(
        response.results[0].id,
        Some("warehouse-check-1".to_string())
    );
    assert!(response.results[0].allowed);

    // Test 3: Check namespace action by ID
    let request = CatalogActionsBatchCheckRequest {
        checks: vec![CatalogActionCheckItem {
            id: Some("namespace-check-1".to_string()),
            identity: None,
            operation: CatalogActionCheckOperation::Namespace {
                action: CatalogNamespaceAction::CreateTable {
                    name: None,
                    table_id: None,
                    properties: Arc::default(),
                },
                namespace: NamespaceIdentOrUuid::Id {
                    namespace_id,
                    warehouse_id: test_warehouse.warehouse_id,
                },
            },
        }],
        error_on_not_found: false,
    };

    let response = check_internal(api_context.clone(), metadata.clone(), request)
        .await
        .unwrap();

    assert_eq!(response.results.len(), 1);
    assert_eq!(
        response.results[0].id,
        Some("namespace-check-1".to_string())
    );
    assert!(response.results[0].allowed);

    // Test 4: Check namespace action by name
    let request = CatalogActionsBatchCheckRequest {
        checks: vec![CatalogActionCheckItem {
            id: Some("namespace-check-2".to_string()),
            identity: None,
            operation: CatalogActionCheckOperation::Namespace {
                action: CatalogNamespaceAction::CreateTable {
                    name: None,
                    table_id: None,
                    properties: Arc::default(),
                },
                namespace: NamespaceIdentOrUuid::Name {
                    namespace: create_ns_resp.namespace.clone(),
                    warehouse_id: test_warehouse.warehouse_id,
                },
            },
        }],
        error_on_not_found: false,
    };

    let response = check_internal(api_context.clone(), metadata.clone(), request)
        .await
        .unwrap();

    assert_eq!(response.results.len(), 1);
    assert_eq!(
        response.results[0].id,
        Some("namespace-check-2".to_string())
    );
    assert!(response.results[0].allowed);

    // Test 5: Check table action by ID
    let request = CatalogActionsBatchCheckRequest {
        checks: vec![CatalogActionCheckItem {
            id: Some("table-check-1".to_string()),
            identity: None,
            operation: CatalogActionCheckOperation::Table {
                action: CatalogTableAction::ReadData,
                table: TabularIdentOrUuid::IdInWarehouse {
                    warehouse_id: test_warehouse.warehouse_id,
                    table_id,
                },
            },
        }],
        error_on_not_found: false,
    };

    let response = check_internal(api_context.clone(), metadata.clone(), request)
        .await
        .unwrap();

    assert_eq!(response.results.len(), 1);
    assert_eq!(response.results[0].id, Some("table-check-1".to_string()));
    assert!(response.results[0].allowed);

    // Test 6: Check table action by name
    let request = CatalogActionsBatchCheckRequest {
        checks: vec![CatalogActionCheckItem {
            id: Some("table-check-2".to_string()),
            identity: None,
            operation: CatalogActionCheckOperation::Table {
                action: CatalogTableAction::ReadData,
                table: TabularIdentOrUuid::Name {
                    namespace: create_ns_resp.namespace.clone(),
                    table: table_name.to_string(),
                    warehouse_id: test_warehouse.warehouse_id,
                },
            },
        }],
        error_on_not_found: false,
    };

    let response = check_internal(api_context.clone(), metadata.clone(), request)
        .await
        .unwrap();

    assert_eq!(response.results.len(), 1);
    assert_eq!(response.results[0].id, Some("table-check-2".to_string()));
    assert!(response.results[0].allowed);

    // Test 7: Batch check with multiple operations
    let request = CatalogActionsBatchCheckRequest {
        checks: vec![
            CatalogActionCheckItem {
                id: Some("batch-1".to_string()),
                identity: None,
                operation: CatalogActionCheckOperation::Server {
                    action: CatalogServerAction::CreateProject {
                        name: None,
                        project_id: None,
                    },
                },
            },
            CatalogActionCheckItem {
                id: Some("batch-2".to_string()),
                identity: None,
                operation: CatalogActionCheckOperation::Warehouse {
                    action: CatalogWarehouseAction::Use,
                    warehouse_id: test_warehouse.warehouse_id,
                },
            },
            CatalogActionCheckItem {
                id: Some("batch-3".to_string()),
                identity: None,
                operation: CatalogActionCheckOperation::Table {
                    action: CatalogTableAction::ReadData,
                    table: TabularIdentOrUuid::IdInWarehouse {
                        warehouse_id: test_warehouse.warehouse_id,
                        table_id,
                    },
                },
            },
        ],
        error_on_not_found: false,
    };

    let response = check_internal(api_context.clone(), metadata.clone(), request)
        .await
        .unwrap();

    assert_eq!(response.results.len(), 3);
    assert!(response.results.iter().all(|r| r.allowed));
    assert_eq!(response.results[0].id, Some("batch-1".to_string()));
    assert_eq!(response.results[1].id, Some("batch-2".to_string()));
    assert_eq!(response.results[2].id, Some("batch-3".to_string()));
}

#[lakekeeper_storage_postgres::db_test]
async fn test_check_internal_hidden_warehouse(pool: sqlx::PgPool) {
    let prof = lakekeeper_integration_tests::memory_io_profile();
    let authz = HidingAuthorizer::new();

    let (api_context, test_warehouse) = lakekeeper_integration_tests::setup_simple(
        pool.clone(),
        prof,
        None,
        authz.clone(),
        TabularDeleteProfile::Hard {},
        None,
    )
    .await;

    let metadata = RequestMetadata::new_unauthenticated();

    // First verify warehouse is accessible
    let request = CatalogActionsBatchCheckRequest {
        checks: vec![CatalogActionCheckItem {
            id: Some("visible-warehouse".to_string()),
            identity: None,
            operation: CatalogActionCheckOperation::Warehouse {
                action: CatalogWarehouseAction::Use,
                warehouse_id: test_warehouse.warehouse_id,
            },
        }],
        error_on_not_found: false,
    };

    let response = check_internal(api_context.clone(), metadata.clone(), request)
        .await
        .unwrap();

    assert_eq!(response.results.len(), 1);
    assert!(response.results[0].allowed); // Should be allowed initially

    // Now hide the warehouse
    authz.hide(&format!("warehouse:{}", test_warehouse.warehouse_id));

    // Check warehouse action again - should now be denied
    let request = CatalogActionsBatchCheckRequest {
        checks: vec![CatalogActionCheckItem {
            id: Some("hidden-warehouse".to_string()),
            identity: None,
            operation: CatalogActionCheckOperation::Warehouse {
                action: CatalogWarehouseAction::Use,
                warehouse_id: test_warehouse.warehouse_id,
            },
        }],
        error_on_not_found: false,
    };

    let response = check_internal(api_context.clone(), metadata.clone(), request)
        .await
        .unwrap();

    assert_eq!(response.results.len(), 1);
    assert_eq!(response.results[0].id, Some("hidden-warehouse".to_string()));
    assert!(!response.results[0].allowed); // Should now be denied
}

#[lakekeeper_storage_postgres::db_test]
async fn test_check_internal_hidden_namespace(pool: sqlx::PgPool) {
    let prof = lakekeeper_integration_tests::memory_io_profile();
    let authz = HidingAuthorizer::new();

    let (api_context, test_warehouse) = lakekeeper_integration_tests::setup_simple(
        pool.clone(),
        prof,
        None,
        authz.clone(),
        TabularDeleteProfile::Hard {},
        None,
    )
    .await;

    let metadata = RequestMetadata::new_unauthenticated();

    // Create a namespace
    let create_ns_resp = lakekeeper_integration_tests::create_ns(
        api_context.clone(),
        test_warehouse.warehouse_id.to_string(),
        "test_namespace".to_string(),
    )
    .await;

    // Get the namespace ID
    let catalog_state = CatalogState::from_pools(pool.clone(), pool.clone());
    let namespace_hierarchy = PostgresBackend::get_namespace(
        test_warehouse.warehouse_id,
        create_ns_resp.namespace.clone(),
        catalog_state.clone(),
    )
    .await
    .unwrap()
    .unwrap();
    let namespace_id = namespace_hierarchy.namespace_id();

    // First verify namespace is accessible by ID
    let request = CatalogActionsBatchCheckRequest {
        checks: vec![CatalogActionCheckItem {
            id: Some("visible-namespace-id".to_string()),
            identity: None,
            operation: CatalogActionCheckOperation::Namespace {
                action: CatalogNamespaceAction::CreateTable {
                    name: None,
                    table_id: None,
                    properties: Arc::default(),
                },
                namespace: NamespaceIdentOrUuid::Id {
                    namespace_id,
                    warehouse_id: test_warehouse.warehouse_id,
                },
            },
        }],
        error_on_not_found: false,
    };

    let response = check_internal(api_context.clone(), metadata.clone(), request)
        .await
        .unwrap();

    assert_eq!(response.results.len(), 1);
    assert!(response.results[0].allowed); // Should be allowed initially

    // Verify namespace is accessible by name
    let request = CatalogActionsBatchCheckRequest {
        checks: vec![CatalogActionCheckItem {
            id: Some("visible-namespace-name".to_string()),
            identity: None,
            operation: CatalogActionCheckOperation::Namespace {
                action: CatalogNamespaceAction::CreateTable {
                    name: None,
                    table_id: None,
                    properties: Arc::default(),
                },
                namespace: NamespaceIdentOrUuid::Name {
                    namespace: create_ns_resp.namespace.clone(),
                    warehouse_id: test_warehouse.warehouse_id,
                },
            },
        }],
        error_on_not_found: false,
    };

    let response = check_internal(api_context.clone(), metadata.clone(), request)
        .await
        .unwrap();

    assert_eq!(response.results.len(), 1);
    assert!(response.results[0].allowed); // Should be allowed initially

    // Now hide the namespace
    authz.hide(&format!("namespace:{namespace_id}"));

    // Check namespace action by ID - should now be denied
    let request = CatalogActionsBatchCheckRequest {
        checks: vec![CatalogActionCheckItem {
            id: Some("hidden-namespace-id".to_string()),
            identity: None,
            operation: CatalogActionCheckOperation::Namespace {
                action: CatalogNamespaceAction::CreateTable {
                    name: None,
                    table_id: None,
                    properties: Arc::default(),
                },
                namespace: NamespaceIdentOrUuid::Id {
                    namespace_id,
                    warehouse_id: test_warehouse.warehouse_id,
                },
            },
        }],
        error_on_not_found: false,
    };

    let response = check_internal(api_context.clone(), metadata.clone(), request)
        .await
        .unwrap();

    assert_eq!(response.results.len(), 1);
    assert!(!response.results[0].allowed); // Should now be denied

    // Check namespace action by name - should also be denied
    let request = CatalogActionsBatchCheckRequest {
        checks: vec![CatalogActionCheckItem {
            id: Some("hidden-namespace-name".to_string()),
            identity: None,
            operation: CatalogActionCheckOperation::Namespace {
                action: CatalogNamespaceAction::CreateTable {
                    name: None,
                    table_id: None,
                    properties: Arc::default(),
                },
                namespace: NamespaceIdentOrUuid::Name {
                    namespace: create_ns_resp.namespace.clone(),
                    warehouse_id: test_warehouse.warehouse_id,
                },
            },
        }],
        error_on_not_found: false,
    };

    let response = check_internal(api_context.clone(), metadata.clone(), request)
        .await
        .unwrap();

    assert_eq!(response.results.len(), 1);
    assert!(!response.results[0].allowed); // Should now be denied
}

#[lakekeeper_storage_postgres::db_test]
async fn test_check_internal_hidden_table(pool: sqlx::PgPool) {
    let prof = lakekeeper_integration_tests::memory_io_profile();
    let authz = HidingAuthorizer::new();

    let (api_context, test_warehouse) = lakekeeper_integration_tests::setup_simple(
        pool.clone(),
        prof,
        None,
        authz.clone(),
        TabularDeleteProfile::Hard {},
        None,
    )
    .await;

    let metadata = RequestMetadata::new_unauthenticated();

    // Create a namespace
    let create_ns_resp = lakekeeper_integration_tests::create_ns(
        api_context.clone(),
        test_warehouse.warehouse_id.to_string(),
        "test_namespace".to_string(),
    )
    .await;

    let ns_params = NamespaceParameters {
        prefix: Some(Prefix(test_warehouse.warehouse_id.to_string())),
        namespace: create_ns_resp.namespace.clone(),
    };

    // Create a table
    let table_name = "test_table";
    let create_table_resp = CatalogServer::create_table(
        ns_params.clone(),
        create_table_request(Some(table_name.to_string()), None),
        DataAccess::not_specified(),
        api_context.clone(),
        metadata.clone(),
    )
    .await
    .unwrap();

    let table_id = create_table_resp.metadata.uuid();

    // First verify table is accessible by ID
    let request = CatalogActionsBatchCheckRequest {
        checks: vec![CatalogActionCheckItem {
            id: Some("visible-table-id".to_string()),
            identity: None,
            operation: CatalogActionCheckOperation::Table {
                action: CatalogTableAction::ReadData,
                table: TabularIdentOrUuid::IdInWarehouse {
                    warehouse_id: test_warehouse.warehouse_id,
                    table_id,
                },
            },
        }],
        error_on_not_found: false,
    };

    let response = check_internal(api_context.clone(), metadata.clone(), request)
        .await
        .unwrap();

    assert_eq!(response.results.len(), 1);
    assert!(response.results[0].allowed); // Should be allowed initially

    // Verify table is accessible by name
    let request = CatalogActionsBatchCheckRequest {
        checks: vec![CatalogActionCheckItem {
            id: Some("visible-table-name".to_string()),
            identity: None,
            operation: CatalogActionCheckOperation::Table {
                action: CatalogTableAction::ReadData,
                table: TabularIdentOrUuid::Name {
                    namespace: create_ns_resp.namespace.clone(),
                    table: table_name.to_string(),
                    warehouse_id: test_warehouse.warehouse_id,
                },
            },
        }],
        error_on_not_found: false,
    };

    let response = check_internal(api_context.clone(), metadata.clone(), request)
        .await
        .unwrap();

    assert_eq!(response.results.len(), 1);
    assert!(response.results[0].allowed); // Should be allowed initially

    // Now hide the table
    authz.hide(&format!(
        "table:{}/{}",
        test_warehouse.warehouse_id, table_id
    ));

    // Check table action by ID - should now be denied
    let request = CatalogActionsBatchCheckRequest {
        checks: vec![CatalogActionCheckItem {
            id: Some("hidden-table-id".to_string()),
            identity: None,
            operation: CatalogActionCheckOperation::Table {
                action: CatalogTableAction::ReadData,
                table: TabularIdentOrUuid::IdInWarehouse {
                    warehouse_id: test_warehouse.warehouse_id,
                    table_id,
                },
            },
        }],
        error_on_not_found: false,
    };

    let response = check_internal(api_context.clone(), metadata.clone(), request)
        .await
        .unwrap();

    assert_eq!(response.results.len(), 1);
    assert!(!response.results[0].allowed); // Should now be denied

    // Check table action by name - should also be denied
    let request = CatalogActionsBatchCheckRequest {
        checks: vec![CatalogActionCheckItem {
            id: Some("hidden-table-name".to_string()),
            identity: None,
            operation: CatalogActionCheckOperation::Table {
                action: CatalogTableAction::ReadData,
                table: TabularIdentOrUuid::Name {
                    namespace: create_ns_resp.namespace.clone(),
                    table: table_name.to_string(),
                    warehouse_id: test_warehouse.warehouse_id,
                },
            },
        }],
        error_on_not_found: false,
    };

    let response = check_internal(api_context.clone(), metadata.clone(), request)
        .await
        .unwrap();

    assert_eq!(response.results.len(), 1);
    assert!(!response.results[0].allowed); // Should now be denied
}

#[lakekeeper_storage_postgres::db_test]
async fn test_check_internal_mixed_visibility(pool: sqlx::PgPool) {
    let prof = lakekeeper_integration_tests::memory_io_profile();
    let authz = HidingAuthorizer::new();

    let (api_context, test_warehouse) = lakekeeper_integration_tests::setup_simple(
        pool.clone(),
        prof,
        None,
        authz.clone(),
        TabularDeleteProfile::Hard {},
        None,
    )
    .await;

    let metadata = RequestMetadata::new_unauthenticated();

    // Create two namespaces
    let ns1_resp = lakekeeper_integration_tests::create_ns(
        api_context.clone(),
        test_warehouse.warehouse_id.to_string(),
        "visible_ns".to_string(),
    )
    .await;

    let ns2_resp = lakekeeper_integration_tests::create_ns(
        api_context.clone(),
        test_warehouse.warehouse_id.to_string(),
        "hidden_ns".to_string(),
    )
    .await;

    // Get namespace IDs
    let catalog_state = CatalogState::from_pools(pool.clone(), pool.clone());
    let ns1_hierarchy = PostgresBackend::get_namespace(
        test_warehouse.warehouse_id,
        ns1_resp.namespace.clone(),
        catalog_state.clone(),
    )
    .await
    .unwrap()
    .unwrap();

    let ns2_hierarchy = PostgresBackend::get_namespace(
        test_warehouse.warehouse_id,
        ns2_resp.namespace.clone(),
        catalog_state.clone(),
    )
    .await
    .unwrap()
    .unwrap();

    // Hide the second namespace
    authz.hide(&format!("namespace:{}", ns2_hierarchy.namespace_id()));

    // Batch check with mixed visibility
    let request = CatalogActionsBatchCheckRequest {
        checks: vec![
            CatalogActionCheckItem {
                id: Some("visible".to_string()),
                identity: None,
                operation: CatalogActionCheckOperation::Namespace {
                    action: CatalogNamespaceAction::CreateTable {
                        name: None,
                        table_id: None,
                        properties: Arc::default(),
                    },
                    namespace: NamespaceIdentOrUuid::Id {
                        namespace_id: ns1_hierarchy.namespace_id(),
                        warehouse_id: test_warehouse.warehouse_id,
                    },
                },
            },
            CatalogActionCheckItem {
                id: Some("hidden".to_string()),
                identity: None,
                operation: CatalogActionCheckOperation::Namespace {
                    action: CatalogNamespaceAction::CreateTable {
                        name: None,
                        table_id: None,
                        properties: Arc::default(),
                    },
                    namespace: NamespaceIdentOrUuid::Id {
                        namespace_id: ns2_hierarchy.namespace_id(),
                        warehouse_id: test_warehouse.warehouse_id,
                    },
                },
            },
        ],
        error_on_not_found: false,
    };

    let response = check_internal(api_context.clone(), metadata.clone(), request)
        .await
        .unwrap();

    assert_eq!(response.results.len(), 2);
    assert_eq!(response.results[0].id, Some("visible".to_string()));
    assert!(response.results[0].allowed); // Visible namespace should be allowed
    assert_eq!(response.results[1].id, Some("hidden".to_string()));
    assert!(!response.results[1].allowed); // Hidden namespace should be denied
}

#[lakekeeper_storage_postgres::db_test]
async fn test_check_internal_error_on_not_found(pool: sqlx::PgPool) {
    let prof = lakekeeper_integration_tests::memory_io_profile();
    let authz = HidingAuthorizer::new();

    let (api_context, test_warehouse) = lakekeeper_integration_tests::setup_simple(
        pool.clone(),
        prof,
        None,
        authz.clone(),
        TabularDeleteProfile::Hard {},
        None,
    )
    .await;

    let metadata = RequestMetadata::new_unauthenticated();

    // Check a non-existent table with error_on_not_found = false
    let non_existent_table_id = uuid::Uuid::now_v7();
    let request = CatalogActionsBatchCheckRequest {
        checks: vec![CatalogActionCheckItem {
            id: Some("not-found-no-error".to_string()),
            identity: None,
            operation: CatalogActionCheckOperation::Table {
                action: CatalogTableAction::ReadData,
                table: TabularIdentOrUuid::IdInWarehouse {
                    warehouse_id: test_warehouse.warehouse_id,
                    table_id: non_existent_table_id,
                },
            },
        }],
        error_on_not_found: false,
    };

    let response = check_internal(api_context.clone(), metadata.clone(), request)
        .await
        .unwrap();

    assert_eq!(response.results.len(), 1);
    assert!(!response.results[0].allowed); // Should be denied but not error

    // Check a non-existent table with error_on_not_found = true
    let request = CatalogActionsBatchCheckRequest {
        checks: vec![CatalogActionCheckItem {
            id: Some("not-found-with-error".to_string()),
            identity: None,
            operation: CatalogActionCheckOperation::Table {
                action: CatalogTableAction::ReadData,
                table: TabularIdentOrUuid::IdInWarehouse {
                    warehouse_id: test_warehouse.warehouse_id,
                    table_id: non_existent_table_id,
                },
            },
        }],
        error_on_not_found: true,
    };

    let result = check_internal(api_context.clone(), metadata.clone(), request).await;
    assert!(result.is_err()); // Should return an error
}

#[lakekeeper_storage_postgres::db_test]
async fn test_check_internal_missing_project_is_denied_or_not_found(pool: sqlx::PgPool) {
    use lakekeeper::service::events::{AuthorizationFailureReason, EventListener};
    use lakekeeper_integration_tests::CapturingAuthzListener;

    let authz = HidingAuthorizer::new();
    let (api_context, _test_warehouse) = lakekeeper_integration_tests::setup_simple(
        pool,
        lakekeeper_integration_tests::memory_io_profile(),
        None,
        authz.clone(),
        TabularDeleteProfile::Hard {},
        None,
    )
    .await;
    let listener = Arc::new(CapturingAuthzListener::default());
    api_context
        .v1_state
        .events
        .append(listener.clone() as Arc<dyn EventListener>)
        .await;

    let missing_project = ProjectId::new_random();
    let check = || CatalogActionCheckItem {
        id: None,
        identity: None,
        operation: CatalogActionCheckOperation::Project {
            action: CatalogProjectAction::GetMetadata,
            project_id: Some(missing_project.clone()),
        },
    };

    let response = check_internal(
        api_context.clone(),
        RequestMetadata::new_unauthenticated(),
        CatalogActionsBatchCheckRequest {
            checks: vec![check()],
            error_on_not_found: false,
        },
    )
    .await
    .unwrap();
    assert_eq!(response.results.len(), 1);
    assert!(!response.results[0].allowed);
    assert!(response.results[0].determined_by.is_empty());
    assert_eq!(listener.settled_counts(1, 0).await, (1, 0));

    let err = check_internal(
        api_context.clone(),
        RequestMetadata::new_unauthenticated(),
        CatalogActionsBatchCheckRequest {
            checks: vec![check()],
            error_on_not_found: true,
        },
    )
    .await
    .unwrap_err();
    assert_eq!(err.code, 404);
    assert_eq!(err.r#type, "ProjectNotFound");
    assert_eq!(
        err.message,
        format!("Project with id {missing_project} not found.")
    );
    assert_eq!(listener.settled_counts(1, 1).await, (1, 1));
    assert_eq!(
        listener.failure_reasons(),
        vec![AuthorizationFailureReason::ResourceNotFound]
    );
    assert_eq!(listener.failure_entity_types(), vec![None]);
}

#[lakekeeper_storage_postgres::db_test]
async fn test_check_internal_existing_project_is_allowed_or_denied(pool: sqlx::PgPool) {
    let authz = HidingAuthorizer::new();
    let (api_context, test_warehouse) = lakekeeper_integration_tests::setup_simple(
        pool,
        lakekeeper_integration_tests::memory_io_profile(),
        None,
        authz.clone(),
        TabularDeleteProfile::Hard {},
        None,
    )
    .await;
    let project_id = test_warehouse.project_id;
    let check = |identity: Option<UserOrRole>| CatalogActionCheckItem {
        id: None,
        identity,
        operation: CatalogActionCheckOperation::Project {
            action: CatalogProjectAction::GetMetadata,
            project_id: Some((*project_id).clone()),
        },
    };
    let decide = |identity: Option<UserOrRole>, error_on_not_found: bool| {
        check_internal(
            api_context.clone(),
            RequestMetadata::new_unauthenticated(),
            CatalogActionsBatchCheckRequest {
                checks: vec![check(identity)],
                error_on_not_found,
            },
        )
    };

    for error_on_not_found in [false, true] {
        let response = decide(None, error_on_not_found).await.unwrap();
        assert_eq!(response.results.len(), 1);
        assert!(response.results[0].allowed);
    }

    authz.hide(&format!("project:{project_id}"));
    let other_user = UserOrRole::User(UserId::new_unchecked("oidc", "other-user"));
    for error_on_not_found in [false, true] {
        for identity in [None, Some(other_user.clone())] {
            let response = decide(identity, error_on_not_found).await.unwrap();
            assert_eq!(response.results.len(), 1);
            assert!(!response.results[0].allowed);
            assert!(response.results[0].determined_by.is_empty());
        }
    }
}

#[lakekeeper_storage_postgres::db_test]
async fn test_check_internal_project_check_uses_request_metadata_project_id(pool: sqlx::PgPool) {
    let (api_context, test_warehouse) = lakekeeper_integration_tests::setup_simple(
        pool,
        lakekeeper_integration_tests::memory_io_profile(),
        None,
        HidingAuthorizer::new(),
        TabularDeleteProfile::Hard {},
        None,
    )
    .await;
    let project_id = test_warehouse.project_id;
    let metadata = RequestMetadataTestBuilder::builder()
        .project_id(Some(project_id.clone()))
        .build();
    let check = || CatalogActionCheckItem {
        id: None,
        identity: None,
        operation: CatalogActionCheckOperation::Project {
            action: CatalogProjectAction::GetMetadata,
            project_id: None,
        },
    };
    let decide = |metadata: RequestMetadata, error_on_not_found: bool| {
        check_internal(
            api_context.clone(),
            metadata,
            CatalogActionsBatchCheckRequest {
                checks: vec![check()],
                error_on_not_found,
            },
        )
    };

    for error_on_not_found in [false, true] {
        let response = decide(metadata.clone(), error_on_not_found).await.unwrap();
        assert_eq!(response.results.len(), 1);
        assert!(response.results[0].allowed);
    }

    let missing_project = ProjectId::new_random();
    let missing_metadata = RequestMetadataTestBuilder::builder()
        .project_id(Some(Arc::new(missing_project.clone())))
        .build();
    let response = decide(missing_metadata.clone(), false).await.unwrap();
    assert_eq!(response.results.len(), 1);
    assert!(!response.results[0].allowed);
    let err = decide(missing_metadata, true).await.unwrap_err();
    assert_eq!(err.code, 404);
    assert_eq!(err.r#type, "ProjectNotFound");
    assert_eq!(
        err.message,
        format!("Project with id {missing_project} not found.")
    );
}

#[lakekeeper_storage_postgres::db_test]
async fn test_check_internal_allow_all_resolves_projects(pool: sqlx::PgPool) {
    let (api_context, test_warehouse) = lakekeeper_integration_tests::setup_simple(
        pool,
        lakekeeper_integration_tests::memory_io_profile(),
        None,
        AllowAllAuthorizer::default(),
        TabularDeleteProfile::Hard {},
        None,
    )
    .await;
    let existing_project = test_warehouse.project_id;
    let missing_project = ProjectId::new_random();
    let check = |project_id: ProjectId| CatalogActionCheckItem {
        id: None,
        identity: None,
        operation: CatalogActionCheckOperation::Project {
            action: CatalogProjectAction::GetMetadata,
            project_id: Some(project_id),
        },
    };
    let decide = |project_id: ProjectId, error_on_not_found: bool| {
        check_internal(
            api_context.clone(),
            RequestMetadata::new_unauthenticated(),
            CatalogActionsBatchCheckRequest {
                checks: vec![check(project_id)],
                error_on_not_found,
            },
        )
    };

    let response = decide(missing_project.clone(), false).await.unwrap();
    assert_eq!(response.results.len(), 1);
    assert!(!response.results[0].allowed);

    let err = decide(missing_project, true).await.unwrap_err();
    assert_eq!((err.code, err.r#type.as_str()), (404, "ProjectNotFound"));

    for error_on_not_found in [false, true] {
        let response = decide((*existing_project).clone(), error_on_not_found)
            .await
            .unwrap();
        assert_eq!(response.results.len(), 1);
        assert!(response.results[0].allowed);
    }
}

#[lakekeeper_storage_postgres::db_test]
async fn test_check_internal_no_id_defaults_to_index(pool: sqlx::PgPool) {
    let prof = lakekeeper_integration_tests::memory_io_profile();
    let authz = HidingAuthorizer::new();

    let (api_context, test_warehouse) = lakekeeper_integration_tests::setup_simple(
        pool.clone(),
        prof,
        None,
        authz.clone(),
        TabularDeleteProfile::Hard {},
        None,
    )
    .await;

    let metadata = RequestMetadata::new_unauthenticated();

    // Check without providing IDs - should use None
    let request = CatalogActionsBatchCheckRequest {
        checks: vec![
            CatalogActionCheckItem {
                id: None,
                identity: None,
                operation: CatalogActionCheckOperation::Server {
                    action: CatalogServerAction::CreateProject {
                        name: None,
                        project_id: None,
                    },
                },
            },
            CatalogActionCheckItem {
                id: None,
                identity: None,
                operation: CatalogActionCheckOperation::Warehouse {
                    action: CatalogWarehouseAction::Use,
                    warehouse_id: test_warehouse.warehouse_id,
                },
            },
        ],
        error_on_not_found: false,
    };

    let response = check_internal(api_context.clone(), metadata.clone(), request)
        .await
        .unwrap();

    assert_eq!(response.results.len(), 2);
    assert_eq!(response.results[0].id, None);
    assert_eq!(response.results[1].id, None);
    assert!(response.results[0].allowed);
    assert!(response.results[1].allowed);
}

#[lakekeeper_storage_postgres::db_test]
async fn test_check_internal_max_checks_limit(pool: sqlx::PgPool) {
    let prof = lakekeeper_integration_tests::memory_io_profile();
    let authz = HidingAuthorizer::new();

    let (api_context, _test_warehouse) = lakekeeper_integration_tests::setup_simple(
        pool.clone(),
        prof,
        None,
        authz.clone(),
        TabularDeleteProfile::Hard {},
        None,
    )
    .await;

    let metadata = RequestMetadata::new_unauthenticated();

    // Create more than MAX_CHECKS (1000) checks
    let checks = (0..1001)
        .map(|i| CatalogActionCheckItem {
            id: Some(format!("check-{i}")),
            identity: None,
            operation: CatalogActionCheckOperation::Server {
                action: CatalogServerAction::CreateProject {
                    name: None,
                    project_id: None,
                },
            },
        })
        .collect();

    let request = CatalogActionsBatchCheckRequest {
        checks,
        error_on_not_found: false,
    };

    let result = check_internal(api_context.clone(), metadata.clone(), request).await;
    assert!(result.is_err());
    let err = result.unwrap_err();
    assert_eq!(err.r#type, "TooManyChecks");
}

#[test]
fn test_table_action_update_property_serde() {
    // Trino may send non-string properties (such as int `format_version`) to OPA, which then forwards to lakekeeper.
    let expected = serde_json::json!({
        "checks":[
            {
                "identity":{
                    "user":"oidc~9410d0bf-4487-4177-a34f-af364cac0a59"
                },
                "operation":{
                    "table":{
                        "action":{
                            "action":"commit",
                            "removed_properties":[],
                            "updated_properties":{"format_version":2}
                        },
                        "namespace":["test_set_properties_trino"],
                        "table":"my_table",
                        "warehouse-id":"e2c21690-dce9-11f0-9036-c3bdc0f3ba79"
                    }
                }
            }],
            "error-on-not-found":false});
    let action = CatalogTableAction::Commit {
        removed_properties: Arc::new(vec![]),
        updated_properties: Arc::new({
            let mut map = BTreeMap::new();
            map.insert("format_version".to_string(), "2".to_string());
            map
        }),
        target_refs: Arc::default(),
        update_kinds: Arc::default(),
        commit_facts: authz::CommitFacts::default(),
    };
    let item = CatalogActionCheckItem {
        id: None,
        identity: Some(UserOrRole::User(UserId::new_unchecked(
            "oidc",
            "9410d0bf-4487-4177-a34f-af364cac0a59",
        ))),
        operation: CatalogActionCheckOperation::Table {
            action,
            table: TabularIdentOrUuid::Name {
                namespace: NamespaceIdent::from_strs(vec!["test_set_properties_trino".to_string()])
                    .unwrap(),
                table: "my_table".to_string(),
                warehouse_id: uuid::Uuid::parse_str("e2c21690-dce9-11f0-9036-c3bdc0f3ba79")
                    .unwrap()
                    .into(),
            },
        },
    };
    let request = CatalogActionsBatchCheckRequest {
        checks: vec![item],
        error_on_not_found: false,
    };
    let deserialized: CatalogActionsBatchCheckRequest = serde_json::from_value(expected).unwrap();
    assert_eq!(request, deserialized);
}

#[lakekeeper_storage_postgres::db_test]
async fn test_check_internal_role_based_identity(pool: sqlx::PgPool) {
    use lakekeeper::api::management::v1::{
        ApiServer,
        role::{CreateRoleRequest, Service as RoleService},
    };

    let prof = lakekeeper_integration_tests::memory_io_profile();
    let authz = HidingAuthorizer::new();

    let (api_context, test_warehouse) = lakekeeper_integration_tests::setup_simple(
        pool.clone(),
        prof,
        None,
        authz.clone(),
        TabularDeleteProfile::Hard {},
        None,
    )
    .await;

    let metadata = RequestMetadata::new_unauthenticated();

    // Create a role in the project so fetch_identity_roles can resolve it.
    let role = ApiServer::<PostgresBackend, _, _>::create_role(
        CreateRoleRequest {
            name: "test-role".to_string(),
            description: None,
            project_id: Some((*test_warehouse.project_id).clone()),
            provider_id: None,
            source_id: None,
        },
        api_context.clone(),
        metadata.clone(),
    )
    .await
    .unwrap();
    let role_id = role.id;

    // Test 1: server action with role identity — exercises fetch_identity_roles +
    // resolve_identity end-to-end.
    let request = CatalogActionsBatchCheckRequest {
        checks: vec![CatalogActionCheckItem {
            id: Some("role-server-check".to_string()),
            identity: Some(UserOrRole::Role(RoleAssignee::from_role(role_id))),
            operation: CatalogActionCheckOperation::Server {
                action: CatalogServerAction::CreateProject {
                    name: None,
                    project_id: None,
                },
            },
        }],
        error_on_not_found: false,
    };

    let response = check_internal(api_context.clone(), metadata.clone(), request)
        .await
        .unwrap();

    assert_eq!(response.results.len(), 1);
    assert_eq!(
        response.results[0].id,
        Some("role-server-check".to_string())
    );
    assert!(response.results[0].allowed);

    // Test 2: warehouse action with role identity — allowed before hiding.
    let request = CatalogActionsBatchCheckRequest {
        checks: vec![CatalogActionCheckItem {
            id: Some("role-warehouse-allow".to_string()),
            identity: Some(UserOrRole::Role(RoleAssignee::from_role(role_id))),
            operation: CatalogActionCheckOperation::Warehouse {
                action: CatalogWarehouseAction::Use,
                warehouse_id: test_warehouse.warehouse_id,
            },
        }],
        error_on_not_found: false,
    };

    let response = check_internal(api_context.clone(), metadata.clone(), request)
        .await
        .unwrap();

    assert_eq!(response.results.len(), 1);
    assert_eq!(
        response.results[0].id,
        Some("role-warehouse-allow".to_string())
    );
    assert!(response.results[0].allowed);

    // Test 3: hide the warehouse, then recheck with role identity — should be denied.
    authz.hide(&format!("warehouse:{}", test_warehouse.warehouse_id));

    let request = CatalogActionsBatchCheckRequest {
        checks: vec![CatalogActionCheckItem {
            id: Some("role-warehouse-deny".to_string()),
            identity: Some(UserOrRole::Role(RoleAssignee::from_role(role_id))),
            operation: CatalogActionCheckOperation::Warehouse {
                action: CatalogWarehouseAction::Use,
                warehouse_id: test_warehouse.warehouse_id,
            },
        }],
        error_on_not_found: false,
    };

    let response = check_internal(api_context.clone(), metadata.clone(), request)
        .await
        .unwrap();

    assert_eq!(response.results.len(), 1);
    assert_eq!(
        response.results[0].id,
        Some("role-warehouse-deny".to_string())
    );
    assert!(!response.results[0].allowed);

    // Test 4: batch mixing role identity with no-identity on the same server action —
    // both must succeed, confirming prefetch deduplication works.
    let request = CatalogActionsBatchCheckRequest {
        checks: vec![
            CatalogActionCheckItem {
                id: Some("batch-role".to_string()),
                identity: Some(UserOrRole::Role(RoleAssignee::from_role(role_id))),
                operation: CatalogActionCheckOperation::Server {
                    action: CatalogServerAction::CreateProject {
                        name: None,
                        project_id: None,
                    },
                },
            },
            CatalogActionCheckItem {
                id: Some("batch-no-identity".to_string()),
                identity: None,
                operation: CatalogActionCheckOperation::Server {
                    action: CatalogServerAction::CreateProject {
                        name: None,
                        project_id: None,
                    },
                },
            },
        ],
        error_on_not_found: false,
    };

    let response = check_internal(api_context.clone(), metadata.clone(), request)
        .await
        .unwrap();

    assert_eq!(response.results.len(), 2);
    assert!(response.results.iter().all(|r| r.allowed));
    assert_eq!(response.results[0].id, Some("batch-role".to_string()));
    assert_eq!(
        response.results[1].id,
        Some("batch-no-identity".to_string())
    );
}

#[lakekeeper_storage_postgres::db_test]
async fn test_check_internal_generic_table_operation(pool: sqlx::PgPool) {
    use lakekeeper::{
        api::data::v1::generic_tables::{GenericTableService as _, ListGenericTablesQuery},
        service::authz::AllowAllAuthorizer,
    };

    let (api_context, test_warehouse) = lakekeeper_integration_tests::setup_simple(
        pool.clone(),
        lakekeeper_integration_tests::memory_io_profile(),
        None,
        AllowAllAuthorizer::default(),
        TabularDeleteProfile::Hard {},
        None,
    )
    .await;
    let metadata = RequestMetadata::new_unauthenticated();
    let prefix = test_warehouse.warehouse_id.to_string();
    let ns_name = "gt_check_ns";
    lakekeeper_integration_tests::create_ns(
        api_context.clone(),
        prefix.clone(),
        ns_name.to_string(),
    )
    .await;

    let gt_name = "my-gt";
    create_generic_table(api_context.clone(), prefix.clone(), ns_name, gt_name)
        .await
        .unwrap();

    let listed = CatalogServer::list_generic_tables(
        NamespaceParameters {
            prefix: Some(Prefix(prefix.clone())),
            namespace: NamespaceIdent::new(ns_name.to_string()),
        },
        ListGenericTablesQuery::default(),
        api_context.clone(),
        metadata.clone(),
    )
    .await
    .unwrap();
    let gt_id = listed
        .identifiers
        .iter()
        .find(|i| i.name == gt_name)
        .and_then(|i| i.id)
        .expect("generic table id");

    let request = CatalogActionsBatchCheckRequest {
        checks: vec![
            CatalogActionCheckItem {
                id: Some("by-name".to_string()),
                identity: None,
                operation: CatalogActionCheckOperation::GenericTable {
                    action: CatalogGenericTableAction::Drop {
                        force: false,
                        purge: false,
                    },
                    generic_table: TabularIdentOrUuid::Name {
                        namespace: NamespaceIdent::new(ns_name.to_string()),
                        table: gt_name.to_string(),
                        warehouse_id: test_warehouse.warehouse_id,
                    },
                },
            },
            CatalogActionCheckItem {
                id: Some("by-id".to_string()),
                identity: None,
                operation: CatalogActionCheckOperation::GenericTable {
                    action: CatalogGenericTableAction::ReadData,
                    generic_table: TabularIdentOrUuid::IdInWarehouse {
                        warehouse_id: test_warehouse.warehouse_id,
                        table_id: *gt_id,
                    },
                },
            },
        ],
        error_on_not_found: true,
    };

    let response = check_internal(api_context, metadata, request)
        .await
        .unwrap();
    assert_eq!(response.results.len(), 2);
    assert!(response.results.iter().all(|r| r.allowed));
    assert_eq!(response.results[0].id, Some("by-name".to_string()));
    assert_eq!(response.results[1].id, Some("by-id".to_string()));
}

/// Paths inside actions, such as a move's destination, are decided and recorded as stored,
/// however the check spells them. A check whose path names a namespace that is missing
/// answers no; with `error-on-not-found` it fails the batch. A check whose path names a
/// namespace the caller may not see answers no, with or without `error-on-not-found`. Both
/// keep the request's spelling. A check on a missing object is not decided, and still records
/// its path as stored. A namespace move to the warehouse root names no namespace in its path.
#[lakekeeper_storage_postgres::db_test]
async fn test_check_internal_decides_paths_in_actions_as_stored(pool: sqlx::PgPool) {
    use lakekeeper::service::events::{
        AuthorizationFailureReason, EventListener,
        context::{ActionContextKey, EntityType},
    };
    use lakekeeper_integration_tests::{CapturingAuthzListener, RecordedAction};

    let authz = HidingAuthorizer::new();
    let (api_context, test_warehouse) = lakekeeper_integration_tests::setup_simple(
        pool.clone(),
        lakekeeper_integration_tests::memory_io_profile(),
        None,
        authz.clone(),
        TabularDeleteProfile::Hard {},
        None,
    )
    .await;
    let warehouse_id = test_warehouse.warehouse_id;
    let prefix = warehouse_id.to_string();
    for namespace in ["Source_Ns", "Archive", "Hidden", "Open"] {
        lakekeeper_integration_tests::create_ns(
            api_context.clone(),
            prefix.clone(),
            namespace.to_string(),
        )
        .await;
    }
    lakekeeper_integration_tests::create_table(
        api_context.clone(),
        &prefix,
        "source_ns",
        "tbl",
        false,
    )
    .await
    .unwrap();
    let hidden = PostgresBackend::get_namespace(
        warehouse_id,
        NamespaceIdent::new("Hidden".to_string()),
        CatalogState::from_pools(pool.clone(), pool),
    )
    .await
    .unwrap()
    .unwrap();
    authz.hide(&format!("namespace:{}", hidden.namespace_id()));
    let listener = Arc::new(CapturingAuthzListener::default());
    api_context
        .v1_state
        .events
        .append(listener.clone() as Arc<dyn EventListener>)
        .await;

    // Prefix matches on the checked actions: only the stored paths are refused.
    authz.block_action("table:Move { destination: [\"Archive\"]");
    authz.block_action("namespace:Move { destination: [\"Archive\", \"Moved\"]");
    authz.block_action("namespace:AcceptMovedTabular { source: [\"Source_Ns\"]");

    let namespace = |name: &str| NamespaceIdentOrUuid::Name {
        namespace: NamespaceIdent::new(name.to_string()),
        warehouse_id,
    };
    let path = |parts: &[&str]| Arc::new(parts.iter().map(ToString::to_string).collect());
    let check = |operation| CatalogActionCheckItem {
        id: None,
        identity: None,
        operation,
    };
    let move_named_table = |table: &str, destination: &str| {
        check(CatalogActionCheckOperation::Table {
            action: CatalogTableAction::Move {
                destination: path(&[destination]),
            },
            table: TabularIdentOrUuid::Name {
                namespace: NamespaceIdent::new("source_ns".to_string()),
                table: table.to_string(),
                warehouse_id,
            },
        })
    };
    let move_table = |destination: &str| move_named_table("tbl", destination);
    let checks = vec![
        move_table("archive"),
        check(CatalogActionCheckOperation::Namespace {
            action: CatalogNamespaceAction::Move {
                destination: path(&["ARCHIVE", "Moved"]),
                force: false,
            },
            namespace: namespace("source_ns"),
        }),
        check(CatalogActionCheckOperation::Namespace {
            action: CatalogNamespaceAction::AcceptMovedTabular {
                source: path(&["SOURCE_NS"]),
            },
            namespace: namespace("Archive"),
        }),
        move_table("nowhere"),
        move_table("hidden"),
        move_table("open"),
        check(CatalogActionCheckOperation::Namespace {
            action: CatalogNamespaceAction::GetMetadata,
            namespace: namespace("Archive"),
        }),
        move_named_table("missing_tbl", "archive"),
        check(CatalogActionCheckOperation::Namespace {
            action: CatalogNamespaceAction::Move {
                destination: path(&["Rooted"]),
                force: false,
            },
            namespace: namespace("open"),
        }),
    ];
    let request = CatalogActionsBatchCheckRequest {
        checks: checks.clone(),
        error_on_not_found: false,
    };

    let response = check_internal(
        api_context.clone(),
        RequestMetadata::new_unauthenticated(),
        request,
    )
    .await
    .unwrap();
    let allowed: Vec<bool> = response.results.iter().map(|r| r.allowed).collect();
    assert_eq!(
        allowed,
        vec![false, false, false, false, false, true, true, false, true]
    );

    assert_eq!(listener.settled_counts(1, 0).await, (1, 0));
    let recorded = |action_name: &str, context: Vec<ActionContextKey>| RecordedAction {
        action_name: action_name.to_string(),
        context,
    };
    let destination = |parts: &[&str]| {
        ActionContextKey::Destination(parts.iter().map(ToString::to_string).collect())
    };
    assert_eq!(
        listener.recorded_decision_actions(),
        (
            vec![vec![
                recorded("move", vec![destination(&["Archive"])]),
                recorded(
                    "move",
                    vec![
                        destination(&["Archive", "Moved"]),
                        ActionContextKey::Force(false),
                    ],
                ),
                recorded(
                    "accept_moved_tabular",
                    vec![ActionContextKey::Source(vec!["Source_Ns".to_string()])],
                ),
                recorded("move", vec![destination(&["nowhere"])]),
                recorded("move", vec![destination(&["hidden"])]),
                recorded("move", vec![destination(&["Open"])]),
                recorded("get_metadata", vec![]),
                recorded("move", vec![destination(&["Archive"])]),
                recorded(
                    "move",
                    vec![destination(&["Rooted"]), ActionContextKey::Force(false)],
                ),
            ]],
            vec![],
        )
    );

    let request = CatalogActionsBatchCheckRequest {
        checks: vec![checks[8].clone()],
        error_on_not_found: true,
    };
    let response = check_internal(
        api_context.clone(),
        RequestMetadata::new_unauthenticated(),
        request,
    )
    .await
    .unwrap();
    let allowed: Vec<bool> = response.results.iter().map(|r| r.allowed).collect();
    assert_eq!(allowed, vec![true]);
    assert_eq!(listener.settled_counts(2, 0).await, (2, 0));

    let request = CatalogActionsBatchCheckRequest {
        checks: vec![checks[4].clone()],
        error_on_not_found: true,
    };
    let response = check_internal(
        api_context.clone(),
        RequestMetadata::new_unauthenticated(),
        request,
    )
    .await
    .unwrap();
    let allowed: Vec<bool> = response.results.iter().map(|r| r.allowed).collect();
    assert_eq!(allowed, vec![false]);
    assert_eq!(listener.settled_counts(3, 0).await, (3, 0));

    let request = CatalogActionsBatchCheckRequest {
        checks: vec![checks[3].clone()],
        error_on_not_found: true,
    };
    let err = check_internal(
        api_context.clone(),
        RequestMetadata::new_unauthenticated(),
        request,
    )
    .await
    .unwrap_err();
    assert_eq!(
        (err.code, err.r#type.as_str()),
        (404, "NoSuchNamespaceException")
    );
    assert_eq!(listener.settled_counts(3, 1).await, (3, 1));
    assert_eq!(
        listener.failure_reasons(),
        vec![AuthorizationFailureReason::ResourceNotFound]
    );
    assert_eq!(
        listener.failure_entity_types(),
        vec![Some(EntityType::Namespace)]
    );
    assert_eq!(
        listener.failed_error_types(),
        vec!["NoSuchNamespaceException".to_string()]
    );
}

/// For a check for another identity whose path names a namespace, whether that namespace may be
/// seen is asked for the caller. The identity the check is for may not see `Shared`, the caller
/// may: the check is decided on its action alone and records `Shared` as stored, and the caller
/// needs no right to inspect that identity's permissions on the namespace. The caller may not
/// see `Secret`: the check answers no and records the request's spelling. The batch runs
/// without and with `error-on-not-found`, first while the caller may inspect the permissions
/// of other identities and then while it may not, and gets the same answers and records each
/// time.
#[lakekeeper_storage_postgres::db_test]
async fn test_check_internal_decides_a_path_namespace_for_the_caller(pool: sqlx::PgPool) {
    use lakekeeper::service::{
        authz::UserOrRoleId,
        events::{EventListener, context::ActionContextKey},
    };
    use lakekeeper_integration_tests::{CapturingAuthzListener, RecordedAction, RecordedDecision};

    let authz = HidingAuthorizer::new();
    let (api_context, test_warehouse) = lakekeeper_integration_tests::setup_simple(
        pool.clone(),
        lakekeeper_integration_tests::memory_io_profile(),
        None,
        authz.clone(),
        TabularDeleteProfile::Hard {},
        None,
    )
    .await;
    let warehouse_id = test_warehouse.warehouse_id;
    let prefix = warehouse_id.to_string();
    for namespace in ["Source_Ns", "Shared", "Secret"] {
        lakekeeper_integration_tests::create_ns(
            api_context.clone(),
            prefix.clone(),
            namespace.to_string(),
        )
        .await;
    }
    lakekeeper_integration_tests::create_table(
        api_context.clone(),
        &prefix,
        "source_ns",
        "tbl",
        false,
    )
    .await
    .unwrap();
    let namespace_object = |name: &str| {
        let pool = pool.clone();
        let name = name.to_string();
        async move {
            let namespace = PostgresBackend::get_namespace(
                warehouse_id,
                NamespaceIdent::new(name),
                CatalogState::from_pools(pool.clone(), pool),
            )
            .await
            .unwrap()
            .unwrap();
            format!("namespace:{}", namespace.namespace_id())
        }
    };
    let caller = UserId::new_unchecked("oidc", "bridge");
    let checked = UserId::new_unchecked("oidc", "engine-user");
    authz.hide_for_user(
        &authz::UserOrRole::User(checked.clone()),
        &namespace_object("Shared").await,
    );
    authz.hide_for_user(
        &authz::UserOrRole::User(caller.clone()),
        &namespace_object("Secret").await,
    );
    let listener = Arc::new(CapturingAuthzListener::default());
    api_context
        .v1_state
        .events
        .append(listener.clone() as Arc<dyn EventListener>)
        .await;

    let move_table = |destination: &str| CatalogActionCheckItem {
        id: None,
        identity: Some(UserOrRole::User(checked.clone())),
        operation: CatalogActionCheckOperation::Table {
            action: CatalogTableAction::Move {
                destination: Arc::new(vec![destination.to_string()]),
            },
            table: TabularIdentOrUuid::Name {
                namespace: NamespaceIdent::new("source_ns".to_string()),
                table: "tbl".to_string(),
                warehouse_id,
            },
        },
    };
    let decide = |error_on_not_found| {
        check_internal(
            api_context.clone(),
            RequestMetadata::test_user(caller.clone()),
            CatalogActionsBatchCheckRequest {
                checks: vec![move_table("shared"), move_table("secret")],
                error_on_not_found,
            },
        )
    };
    let destination = |name: &str| RecordedAction {
        action_name: "move".to_string(),
        context: vec![ActionContextKey::Destination(vec![name.to_string()])],
    };
    let decision = |allowed: bool| RecordedDecision {
        action_name: "move".to_string(),
        for_principal: Some(UserOrRoleId::User(checked.clone())),
        allowed: Some(allowed),
    };

    let mut records = 0;
    for may_inspect_permissions in [true, false] {
        if !may_inspect_permissions {
            // The caller may not inspect the permissions of other identities on namespaces.
            authz.block_action("namespace:ReadGrants");
        }
        for error_on_not_found in [false, true] {
            let response = decide(error_on_not_found).await.unwrap();
            let allowed: Vec<bool> = response.results.iter().map(|r| r.allowed).collect();
            assert_eq!(
                allowed,
                vec![true, false],
                "may inspect permissions: {may_inspect_permissions}, error-on-not-found: \
                 {error_on_not_found}"
            );
            records += 1;
            assert_eq!(listener.settled_counts(records, 0).await, (records, 0));
        }
    }
    assert_eq!(
        listener.recorded_decision_actions(),
        (
            vec![vec![destination("Shared"), destination("secret")]; records],
            vec![]
        )
    );
    assert_eq!(
        listener.recorded_decisions(),
        (vec![vec![decision(true), decision(false)]; records], vec![])
    );
}

/// One batch may name a namespace in several spellings; each check finds it.
#[lakekeeper_storage_postgres::db_test]
async fn test_check_internal_finds_a_namespace_in_each_spelling(pool: sqlx::PgPool) {
    let (api_context, test_warehouse) = lakekeeper_integration_tests::setup_simple(
        pool,
        lakekeeper_integration_tests::memory_io_profile(),
        None,
        HidingAuthorizer::new(),
        TabularDeleteProfile::Hard {},
        None,
    )
    .await;
    let warehouse_id = test_warehouse.warehouse_id;
    lakekeeper_integration_tests::create_ns(
        api_context.clone(),
        warehouse_id.to_string(),
        "Archive".to_string(),
    )
    .await;
    let check = |name: &str| CatalogActionCheckItem {
        id: None,
        identity: None,
        operation: CatalogActionCheckOperation::Namespace {
            action: CatalogNamespaceAction::GetMetadata,
            namespace: NamespaceIdentOrUuid::Name {
                namespace: NamespaceIdent::new(name.to_string()),
                warehouse_id,
            },
        },
    };
    let request = CatalogActionsBatchCheckRequest {
        checks: vec![check("Archive"), check("archive"), check("ARCHIVE")],
        error_on_not_found: true,
    };

    let response = check_internal(
        api_context.clone(),
        RequestMetadata::new_unauthenticated(),
        request,
    )
    .await
    .unwrap();
    let allowed: Vec<bool> = response.results.iter().map(|r| r.allowed).collect();
    assert_eq!(allowed, vec![true, true, true]);
}

/// A batch whose table checks name one namespace in two spellings finds the namespace under
/// each. So with `error-on-not-found`, a missing table is recorded as missing itself, not as
/// missing its namespace, whichever spelling and position it has.
#[lakekeeper_storage_postgres::db_test]
async fn test_check_internal_a_missing_table_in_two_spellings_keeps_its_namespace(
    pool: sqlx::PgPool,
) {
    use lakekeeper::service::events::{AuthorizationFailureReason, EventListener};
    use lakekeeper_integration_tests::CapturingAuthzListener;

    let (api_context, test_warehouse) = lakekeeper_integration_tests::setup_simple(
        pool,
        lakekeeper_integration_tests::memory_io_profile(),
        None,
        HidingAuthorizer::new(),
        TabularDeleteProfile::Hard {},
        None,
    )
    .await;
    let warehouse_id = test_warehouse.warehouse_id;
    let prefix = warehouse_id.to_string();
    lakekeeper_integration_tests::create_ns(api_context.clone(), prefix.clone(), "Sales".into())
        .await;
    lakekeeper_integration_tests::create_table(api_context.clone(), &prefix, "Sales", "t", false)
        .await
        .unwrap();
    let listener = Arc::new(CapturingAuthzListener::default());
    api_context
        .v1_state
        .events
        .append(listener.clone() as Arc<dyn EventListener>)
        .await;
    let check = |namespace: &str, table: &str| CatalogActionCheckItem {
        id: None,
        identity: None,
        operation: CatalogActionCheckOperation::Table {
            action: CatalogTableAction::ReadData,
            table: TabularIdentOrUuid::Name {
                namespace: NamespaceIdent::new(namespace.to_string()),
                table: table.to_string(),
                warehouse_id,
            },
        },
    };

    let batches = [
        vec![check("Sales", "t"), check("sales", "missing_t")],
        vec![check("sales", "t"), check("Sales", "missing_t")],
        vec![check("sales", "missing_t"), check("Sales", "t")],
        vec![check("Sales", "missing_t"), check("sales", "t")],
    ];
    for checks in batches {
        let err = check_internal(
            api_context.clone(),
            RequestMetadata::new_unauthenticated(),
            CatalogActionsBatchCheckRequest {
                checks,
                error_on_not_found: true,
            },
        )
        .await
        .unwrap_err();
        assert_eq!(
            (err.code, err.r#type.as_str()),
            (404, "NoSuchTableException")
        );
    }

    assert_eq!(listener.settled_counts(0, 4).await, (0, 4));
    assert_eq!(
        listener.failure_reasons(),
        vec![AuthorizationFailureReason::ResourceNotFound; 4]
    );
    assert_eq!(listener.failure_entity_types(), vec![None; 4]);
}

type HidingContext = ApiContext<State<HidingAuthorizer, PostgresBackend, SecretsState>>;

#[derive(Debug, Clone, Copy)]
enum TabularKind {
    Table,
    View,
    GenericTable,
}

/// A warehouse with soft deletion and one namespace, in which `name` was created and
/// dropped three times as `kind`.
struct DroppedTabulars {
    api_context: HidingContext,
    authz: HidingAuthorizer,
    warehouse_id: WarehouseId,
    namespace: NamespaceIdent,
    kind: TabularKind,
    name: &'static str,
    dropped_ids: Vec<uuid::Uuid>,
}

impl DroppedTabulars {
    async fn new(pool: sqlx::PgPool, kind: TabularKind, name: &'static str) -> Self {
        let authz = HidingAuthorizer::new();
        let (api_context, test_warehouse) = lakekeeper_integration_tests::setup_simple(
            pool,
            lakekeeper_integration_tests::memory_io_profile(),
            None,
            authz.clone(),
            TabularDeleteProfile::Soft {
                expiration_seconds: chrono::Duration::seconds(3600),
            },
            None,
        )
        .await;
        let warehouse_id = test_warehouse.warehouse_id;
        let namespace = lakekeeper_integration_tests::create_ns(
            api_context.clone(),
            warehouse_id.to_string(),
            "test_namespace".to_string(),
        )
        .await
        .namespace;

        let mut setup = Self {
            api_context,
            authz,
            warehouse_id,
            namespace,
            kind,
            name,
            dropped_ids: Vec::new(),
        };
        for _ in 0..3 {
            let id = setup.create().await;
            setup.drop().await;
            setup.dropped_ids.push(id);
        }
        setup
    }

    fn prefix(&self) -> Option<Prefix> {
        Some(Prefix(self.warehouse_id.to_string()))
    }

    fn ident(&self) -> iceberg::TableIdent {
        iceberg::TableIdent::new(self.namespace.clone(), self.name.to_string())
    }

    async fn create(&self) -> uuid::Uuid {
        let parameters = NamespaceParameters {
            prefix: self.prefix(),
            namespace: self.namespace.clone(),
        };
        let metadata = RequestMetadata::new_unauthenticated();
        match self.kind {
            TabularKind::Table => CatalogServer::create_table(
                parameters,
                create_table_request(Some(self.name.to_string()), None),
                DataAccess::not_specified(),
                self.api_context.clone(),
                metadata,
            )
            .await
            .unwrap()
            .metadata
            .uuid(),
            TabularKind::View => CatalogServer::create_view(
                parameters,
                create_view_request(Some(self.name), None),
                self.api_context.clone(),
                DataAccess::not_specified(),
                metadata,
            )
            .await
            .unwrap()
            .metadata
            .uuid(),
            TabularKind::GenericTable => {
                create_generic_table(
                    self.api_context.clone(),
                    self.warehouse_id.to_string(),
                    self.namespace_name(),
                    self.name,
                )
                .await
                .unwrap();
                self.live_generic_table_id().await
            }
        }
    }

    fn namespace_name(&self) -> String {
        self.namespace.as_ref()[0].clone()
    }

    /// Generic-table responses carry no id; the listing names the live generic table.
    async fn live_generic_table_id(&self) -> uuid::Uuid {
        let listed = CatalogServer::list_generic_tables(
            NamespaceParameters {
                prefix: self.prefix(),
                namespace: self.namespace.clone(),
            },
            ListGenericTablesQuery::default(),
            self.api_context.clone(),
            RequestMetadata::new_unauthenticated(),
        )
        .await
        .unwrap();
        let ids = listed
            .identifiers
            .iter()
            .filter(|ident| ident.name == self.name)
            .map(|ident| ident.id.expect("generic table id"))
            .collect::<Vec<_>>();
        assert_eq!(ids.len(), 1);
        *ids[0]
    }

    async fn drop(&self) {
        let drop_params = DropParams {
            purge_requested: false,
            force: false,
        };
        let metadata = RequestMetadata::new_unauthenticated();
        match self.kind {
            TabularKind::Table => CatalogServer::drop_table(
                TableParameters {
                    prefix: self.prefix(),
                    table: self.ident(),
                },
                drop_params,
                self.api_context.clone(),
                metadata,
            )
            .await
            .unwrap(),
            TabularKind::View => CatalogServer::drop_view(
                ViewParameters {
                    prefix: self.prefix(),
                    view: self.ident(),
                },
                drop_params,
                self.api_context.clone(),
                metadata,
            )
            .await
            .unwrap(),
            TabularKind::GenericTable => CatalogServer::drop_generic_table(
                GenericTableParameters {
                    prefix: self.prefix(),
                    namespace: self.namespace.clone(),
                    table_name: self.name.to_string(),
                },
                drop_params,
                self.api_context.clone(),
                metadata,
            )
            .await
            .unwrap(),
        }
    }

    fn authz_object(&self, id: uuid::Uuid) -> String {
        match self.kind {
            TabularKind::Table => format!("table:{}/{id}", self.warehouse_id),
            TabularKind::View => format!("view:{}/{id}", self.warehouse_id),
            TabularKind::GenericTable => format!("generic_table:{}/{id}", self.warehouse_id),
        }
    }

    fn check_by_name(&self, identity: Option<UserOrRole>) -> CatalogActionCheckItem {
        self.check_by_other_name(self.name, identity)
    }

    fn check_by_other_name(
        &self,
        name: &str,
        identity: Option<UserOrRole>,
    ) -> CatalogActionCheckItem {
        let tabular = TabularIdentOrUuid::Name {
            namespace: self.namespace.clone(),
            table: name.to_string(),
            warehouse_id: self.warehouse_id,
        };
        let operation = match self.kind {
            TabularKind::Table => CatalogActionCheckOperation::Table {
                action: CatalogTableAction::ReadData,
                table: tabular,
            },
            TabularKind::View => CatalogActionCheckOperation::View {
                action: CatalogViewAction::Select,
                view: tabular,
            },
            TabularKind::GenericTable => CatalogActionCheckOperation::GenericTable {
                action: CatalogGenericTableAction::ReadData,
                generic_table: tabular,
            },
        };
        CatalogActionCheckItem {
            id: None,
            identity,
            operation,
        }
    }

    async fn check(
        &self,
        checks: Vec<CatalogActionCheckItem>,
        error_on_not_found: bool,
    ) -> Result<Vec<bool>, ErrorModel> {
        check_internal(
            self.api_context.clone(),
            RequestMetadata::new_unauthenticated(),
            CatalogActionsBatchCheckRequest {
                checks,
                error_on_not_found,
            },
        )
        .await
        .map(|response| response.results.iter().map(|r| r.allowed).collect())
    }
}

/// A by-name check is decided on the live tabular only. Each user is blind to one side:
/// a check decided on a dropped tabular would allow the first user and deny the second.
async fn assert_by_name_check_decides_on_live(pool: sqlx::PgPool, kind: TabularKind) {
    let setup = DroppedTabulars::new(pool, kind, "shared_name").await;
    let live_id = setup.create().await;
    assert!(!setup.dropped_ids.contains(&live_id));

    let blind_to_live = UserId::new_unchecked("oidc", "blind-to-live");
    let blind_to_dropped = UserId::new_unchecked("oidc", "blind-to-dropped");
    setup.authz.hide_for_user(
        &authz::UserOrRole::User(blind_to_live.clone()),
        &setup.authz_object(live_id),
    );
    for id in &setup.dropped_ids {
        setup.authz.hide_for_user(
            &authz::UserOrRole::User(blind_to_dropped.clone()),
            &setup.authz_object(*id),
        );
    }

    let allowed = setup
        .check(
            vec![
                setup.check_by_name(Some(UserOrRole::User(blind_to_live))),
                setup.check_by_name(Some(UserOrRole::User(blind_to_dropped))),
            ],
            true,
        )
        .await
        .unwrap();
    assert_eq!(allowed, vec![false, true]);
}

/// A name whose tabulars were all dropped addresses nothing.
async fn assert_by_name_check_ignores_dropped(
    pool: sqlx::PgPool,
    kind: TabularKind,
    not_found_type: &str,
) {
    let setup = DroppedTabulars::new(pool, kind, "dropped_name").await;

    let err = setup
        .check(vec![setup.check_by_name(None)], true)
        .await
        .unwrap_err();
    assert_eq!(err.code, 404);
    assert_eq!(err.r#type, not_found_type);

    let allowed = setup
        .check(vec![setup.check_by_name(None)], false)
        .await
        .unwrap();
    assert_eq!(allowed, vec![false]);
}

#[lakekeeper_storage_postgres::db_test]
async fn test_check_internal_by_name_decides_on_live_table(pool: sqlx::PgPool) {
    assert_by_name_check_decides_on_live(pool, TabularKind::Table).await;
}

#[lakekeeper_storage_postgres::db_test]
async fn test_check_internal_by_name_decides_on_live_view(pool: sqlx::PgPool) {
    assert_by_name_check_decides_on_live(pool, TabularKind::View).await;
}

#[lakekeeper_storage_postgres::db_test]
async fn test_check_internal_by_name_ignores_dropped_table(pool: sqlx::PgPool) {
    assert_by_name_check_ignores_dropped(pool, TabularKind::Table, "NoSuchTableException").await;
}

#[lakekeeper_storage_postgres::db_test]
async fn test_check_internal_by_name_ignores_dropped_view(pool: sqlx::PgPool) {
    assert_by_name_check_ignores_dropped(pool, TabularKind::View, "NoSuchViewException").await;
}

#[lakekeeper_storage_postgres::db_test]
async fn test_check_internal_by_name_decides_on_live_generic_table(pool: sqlx::PgPool) {
    assert_by_name_check_decides_on_live(pool, TabularKind::GenericTable).await;
}

#[lakekeeper_storage_postgres::db_test]
async fn test_check_internal_by_name_ignores_dropped_generic_table(pool: sqlx::PgPool) {
    assert_by_name_check_ignores_dropped(
        pool,
        TabularKind::GenericTable,
        "NoSuchGenericTableException",
    )
    .await;
}

/// With `error_on_not_found`, a by-name check tells every caller whether the name is
/// taken, before any authorization. The Trino bridge relies on it to tell a free name
/// apart from a denied check.
async fn assert_by_name_check_reports_free_names(
    pool: sqlx::PgPool,
    kind: TabularKind,
    not_found_type: &str,
    read_grants: &str,
) {
    let setup = DroppedTabulars::new(pool, kind, "taken_name").await;
    setup.create().await;
    let other_user = UserOrRole::User(UserId::new_unchecked("oidc", "other-user"));
    let free_name = || setup.check_by_other_name("free_name", Some(other_user.clone()));
    let taken_name = || setup.check_by_name(Some(other_user.clone()));

    let err = setup.check(vec![free_name()], true).await.unwrap_err();
    assert_eq!((err.code, err.r#type.as_str()), (404, not_found_type));
    assert_eq!(
        setup.check(vec![taken_name()], true).await.unwrap(),
        vec![true]
    );

    // From here on, the caller may not inspect the permissions of other principals.
    setup.authz.block_action(read_grants);
    let err = setup.check(vec![taken_name()], true).await.unwrap_err();
    assert_eq!(
        (err.code, err.r#type.as_str()),
        (403, "CannotInspectPermissions")
    );
    let err = setup.check(vec![free_name()], true).await.unwrap_err();
    assert_eq!((err.code, err.r#type.as_str()), (404, not_found_type));
}

#[lakekeeper_storage_postgres::db_test]
async fn test_check_internal_by_name_reports_free_table_names(pool: sqlx::PgPool) {
    assert_by_name_check_reports_free_names(
        pool,
        TabularKind::Table,
        "NoSuchTableException",
        "table:ReadGrants",
    )
    .await;
}

#[lakekeeper_storage_postgres::db_test]
async fn test_check_internal_by_name_reports_free_view_names(pool: sqlx::PgPool) {
    assert_by_name_check_reports_free_names(
        pool,
        TabularKind::View,
        "NoSuchViewException",
        "view:ReadGrants",
    )
    .await;
}

#[lakekeeper_storage_postgres::db_test]
async fn test_check_internal_by_name_reports_free_generic_table_names(pool: sqlx::PgPool) {
    assert_by_name_check_reports_free_names(
        pool,
        TabularKind::GenericTable,
        "NoSuchGenericTableException",
        "generic_table:ReadGrants",
    )
    .await;
}

/// A staged table that was not committed yet is addressed by its id only.
#[lakekeeper_storage_postgres::db_test]
async fn test_check_internal_by_name_ignores_staged_table(pool: sqlx::PgPool) {
    let setup = DroppedTabulars::new(pool, TabularKind::Table, "staged_name").await;
    let mut request = create_table_request(Some(setup.name.to_string()), None);
    request.stage_create = Some(true);
    let staged_id = CatalogServer::create_table(
        NamespaceParameters {
            prefix: setup.prefix(),
            namespace: setup.namespace.clone(),
        },
        request,
        DataAccess::not_specified(),
        setup.api_context.clone(),
        RequestMetadata::new_unauthenticated(),
    )
    .await
    .unwrap()
    .metadata
    .uuid();

    let err = setup
        .check(vec![setup.check_by_name(None)], true)
        .await
        .unwrap_err();
    assert_eq!(err.code, 404);
    assert_eq!(err.r#type, "NoSuchTableException");

    let by_id = CatalogActionCheckItem {
        id: None,
        identity: None,
        operation: CatalogActionCheckOperation::Table {
            action: CatalogTableAction::ReadData,
            table: TabularIdentOrUuid::IdInWarehouse {
                warehouse_id: setup.warehouse_id,
                table_id: staged_id,
            },
        },
    };
    assert_eq!(setup.check(vec![by_id], true).await.unwrap(), vec![true]);
}

/// A namespace with a live table `live` and a staged table `staged`, and an authorizer that
/// allows everything until a test blocks something.
struct StagedAndLive {
    api_context: HidingContext,
    authz: HidingAuthorizer,
    warehouse_id: WarehouseId,
    namespace: NamespaceIdent,
    ids: HashMap<&'static str, uuid::Uuid>,
}

impl StagedAndLive {
    async fn new(pool: sqlx::PgPool) -> Self {
        let authz = HidingAuthorizer::new();
        let (api_context, test_warehouse) = lakekeeper_integration_tests::setup_simple(
            pool,
            lakekeeper_integration_tests::memory_io_profile(),
            None,
            authz.clone(),
            TabularDeleteProfile::Hard {},
            None,
        )
        .await;
        let warehouse_id = test_warehouse.warehouse_id;
        let namespace = lakekeeper_integration_tests::create_ns(
            api_context.clone(),
            warehouse_id.to_string(),
            "test_namespace".to_string(),
        )
        .await
        .namespace;
        let mut ids = HashMap::new();
        for (name, stage_create) in [("live", false), ("staged", true)] {
            let mut request = create_table_request(Some(name.to_string()), None);
            request.stage_create = Some(stage_create);
            let id = CatalogServer::create_table(
                NamespaceParameters {
                    prefix: Some(Prefix(warehouse_id.to_string())),
                    namespace: namespace.clone(),
                },
                request,
                DataAccess::not_specified(),
                api_context.clone(),
                RequestMetadata::new_unauthenticated(),
            )
            .await
            .unwrap()
            .metadata
            .uuid();
            ids.insert(name, id);
        }
        Self {
            api_context,
            authz,
            warehouse_id,
            namespace,
            ids,
        }
    }

    /// Batch-check of a commit check on `table`, addressed by id.
    async fn check(&self, table: &str, updates: &[TableUpdate]) -> bool {
        let updated_properties = updates
            .iter()
            .filter_map(|u| match u {
                TableUpdate::SetProperties { updates } => Some(updates.clone()),
                _ => None,
            })
            .flatten()
            .collect();
        let action = CatalogTableAction::Commit {
            updated_properties: Arc::new(updated_properties),
            removed_properties: Arc::default(),
            target_refs: Arc::default(),
            update_kinds: Arc::new(updates.iter().map(TableUpdateKind::from).collect()),
            commit_facts: authz::CommitFacts::default(),
        };
        let results = check_internal(
            self.api_context.clone(),
            RequestMetadata::new_unauthenticated(),
            CatalogActionsBatchCheckRequest {
                checks: vec![CatalogActionCheckItem {
                    id: None,
                    identity: None,
                    operation: CatalogActionCheckOperation::Table {
                        action,
                        table: TabularIdentOrUuid::IdInWarehouse {
                            warehouse_id: self.warehouse_id,
                            table_id: self.ids[table],
                        },
                    },
                }],
                error_on_not_found: true,
            },
        )
        .await
        .unwrap()
        .results;
        assert_eq!(results.len(), 1);
        results[0].allowed
    }

    /// The server's answer to a commit request with `updates` to `table`: allowed, or the
    /// HTTP status of the refusal.
    async fn commit(&self, table: &str, updates: Vec<TableUpdate>) -> Result<(), u16> {
        let ident = iceberg::TableIdent::new(self.namespace.clone(), table.to_string());
        CatalogServer::commit_table(
            TableParameters {
                prefix: Some(Prefix(self.warehouse_id.to_string())),
                table: ident.clone(),
            },
            CommitTableRequest {
                identifier: Some(ident),
                requirements: vec![],
                updates,
            },
            self.api_context.clone(),
            RequestMetadata::new_unauthenticated(),
        )
        .await
        .map(|_| ())
        .map_err(|e| e.error.code)
    }
}

fn set_owner() -> TableUpdate {
    TableUpdate::SetProperties {
        updates: HashMap::from([("owner".to_string(), "team".to_string())]),
    }
}

/// A commit check on a staged table asks the authorizer what the server asks for a commit
/// request with the same content. This authorizer allows a commit only if it sets a property.
#[lakekeeper_storage_postgres::db_test]
async fn test_check_internal_commit_on_staged_table_decides_as_the_server(pool: sqlx::PgPool) {
    let setup = StagedAndLive::new(pool).await;
    setup
        .authz
        .block_action("table:Commit { updated_properties: {}");
    let remove = TableUpdate::RemoveProperties {
        removals: vec!["owner".to_string()],
    };

    assert!(!setup.check("staged", std::slice::from_ref(&remove)).await);
    assert_eq!(setup.commit("staged", vec![remove]).await, Err(403));

    assert!(setup.check("staged", &[set_owner()]).await);
    assert_eq!(setup.commit("staged", vec![set_owner()]).await, Ok(()));
}

/// With an authorizer that allows data commits only, as a policy on the data-commit context
/// can, batch-check and the server agree: a data commit to a live table is allowed, and the
/// same commit to a staged table is refused, because it finishes the table's creation.
#[lakekeeper_storage_postgres::db_test]
async fn test_check_internal_data_commit_decides_as_the_server(pool: sqlx::PgPool) {
    let setup = StagedAndLive::new(pool).await;
    setup.authz.block_structural_commits();
    // A data commit that changes nothing on a live table.
    let data_commit = [TableUpdate::RemoveStatistics { snapshot_id: 1 }];

    assert!(setup.check("live", &data_commit).await);
    assert_eq!(setup.commit("live", data_commit.to_vec()).await, Ok(()));

    assert!(!setup.check("staged", &data_commit).await);
    assert_eq!(setup.commit("staged", data_commit.to_vec()).await, Err(403));

    assert!(!setup.check("live", &[set_owner()]).await);
    assert_eq!(setup.commit("live", vec![set_owner()]).await, Err(403));
}

/// `view-in-definer-view` allows a view only if it has an engine owner property and the
/// identity may select it. The authorizer is asked about `Select`, outside delegated
/// execution, and never about a view without an owner.
#[lakekeeper_storage_postgres::db_test]
async fn test_check_internal_view_in_definer_view_needs_an_owner(pool: sqlx::PgPool) {
    let authz = HidingAuthorizer::new();
    let (api_context, test_warehouse) = lakekeeper_integration_tests::setup_simple(
        pool,
        lakekeeper_integration_tests::memory_io_profile(),
        None,
        authz.clone(),
        TabularDeleteProfile::Hard {},
        None,
    )
    .await;
    let warehouse_id = test_warehouse.warehouse_id;
    let namespace = lakekeeper_integration_tests::create_ns(
        api_context.clone(),
        warehouse_id.to_string(),
        "ns".to_string(),
    )
    .await
    .namespace;
    // Only a trusted engine may write the owner property.
    let mut engine = RequestMetadata::test_user(UserId::new_unchecked("oidc", "trino"));
    engine.set_engines(MatchedEngines::single(TrustedEngine::Trino(
        TrinoEngineConfig {
            owner_property: "trino.run-as-owner".to_string(),
            identities: HashMap::new(),
        },
    )));
    let mut view_ids = HashMap::new();
    for (name, owner) in [("definer", Some("bob")), ("invoker", None)] {
        let mut request = create_view_request(Some(name), None);
        if let Some(owner) = owner {
            request
                .properties
                .insert("trino.run-as-owner".to_string(), owner.to_string());
        }
        let view_id = CatalogServer::create_view(
            NamespaceParameters {
                prefix: Some(Prefix(warehouse_id.to_string())),
                namespace: namespace.clone(),
            },
            request,
            api_context.clone(),
            DataAccess::not_specified(),
            engine.clone(),
        )
        .await
        .unwrap()
        .metadata
        .uuid();
        view_ids.insert(name, view_id);
    }
    let bob = UserOrRole::User(UserId::new_unchecked("oidc", "bob"));
    let check = |name: &str| CatalogActionCheckItem {
        id: None,
        identity: Some(bob.clone()),
        operation: CatalogActionCheckOperation::ViewInDefinerView {
            view: TabularIdentOrUuid::Name {
                namespace: namespace.clone(),
                table: name.to_string(),
                warehouse_id,
            },
        },
    };
    let decide = |checks: Vec<CatalogActionCheckItem>| {
        check_internal(
            api_context.clone(),
            RequestMetadata::new_unauthenticated(),
            CatalogActionsBatchCheckRequest {
                checks,
                error_on_not_found: false,
            },
        )
    };

    let since = authz.tabular_checks().len();
    let response = decide(vec![check("definer"), check("invoker")])
        .await
        .unwrap();
    assert_eq!(
        response
            .results
            .iter()
            .map(|r| r.allowed)
            .collect::<Vec<_>>(),
        vec![true, false]
    );
    assert_eq!(
        authz.tabular_checks()[since..].to_vec(),
        vec![vec![authz::tests::RecordedTabularCheck {
            object: format!("view:{warehouse_id}/{}", view_ids["definer"]),
            action: "Select".to_string(),
            user: Some(authz::UserOrRole::User(UserId::new_unchecked(
                "oidc", "bob"
            ))),
            is_delegated_execution: false,
            consistency: authz::DecisionConsistency::Eventual,
        }]]
    );

    // The owner property is necessary, not sufficient.
    authz.hide(&format!("view:{warehouse_id}/{}", view_ids["definer"]));
    let response = decide(vec![check("definer")]).await.unwrap();
    assert!(!response.results[0].allowed);
}

/// `view-replace` asks `commit`, and `change_security_mode` too for a view that runs as a user
/// other than the identity. A free name is reported as not found.
#[lakekeeper_storage_postgres::db_test]
async fn test_check_internal_view_replace_of_another_users_definer_view(pool: sqlx::PgPool) {
    let authz = HidingAuthorizer::new();
    let (api_context, test_warehouse) = lakekeeper_integration_tests::setup_simple(
        pool,
        lakekeeper_integration_tests::memory_io_profile(),
        None,
        authz.clone(),
        TabularDeleteProfile::Hard {},
        None,
    )
    .await;
    let warehouse_id = test_warehouse.warehouse_id;
    let namespace = lakekeeper_integration_tests::create_ns(
        api_context.clone(),
        warehouse_id.to_string(),
        "ns".to_string(),
    )
    .await
    .namespace;
    let mut view_ids = HashMap::new();
    for (name, owner) in [
        ("bobs", Some("bob")),
        ("alices", Some("alice")),
        ("invoker", None),
    ] {
        let mut request = create_view_request(Some(name), None);
        if let Some(owner) = owner {
            request
                .properties
                .insert("trino.run-as-owner".to_string(), owner.to_string());
        }
        let view_id = CatalogServer::create_view(
            NamespaceParameters {
                prefix: Some(Prefix(warehouse_id.to_string())),
                namespace: namespace.clone(),
            },
            request,
            api_context.clone(),
            DataAccess::not_specified(),
            lakekeeper_integration_tests::trino_engine_request(),
        )
        .await
        .unwrap()
        .metadata
        .uuid();
        view_ids.insert(name, view_id);
    }
    let alice = UserId::new_unchecked("oidc", "alice");
    let check = |name: &str| CatalogActionCheckItem {
        id: None,
        identity: Some(UserOrRole::User(alice.clone())),
        operation: CatalogActionCheckOperation::ViewReplace {
            view: TabularIdentOrUuid::Name {
                namespace: namespace.clone(),
                table: name.to_string(),
                warehouse_id,
            },
        },
    };
    let decide = |checks: Vec<CatalogActionCheckItem>, error_on_not_found: bool| {
        check_internal(
            api_context.clone(),
            RequestMetadata::new_unauthenticated(),
            CatalogActionsBatchCheckRequest {
                checks,
                error_on_not_found,
            },
        )
    };
    let allowed =
        |response: lakekeeper::api::management::v1::check::CatalogActionsBatchCheckResponse| {
            response
                .results
                .iter()
                .map(|r| r.allowed)
                .collect::<Vec<_>>()
        };
    let recorded = |name: &str, action: &str| authz::tests::RecordedTabularCheck {
        object: format!("view:{warehouse_id}/{}", view_ids[name]),
        action: action.to_string(),
        user: Some(authz::UserOrRole::User(alice.clone())),
        is_delegated_execution: false,
        consistency: authz::DecisionConsistency::Eventual,
    };
    let commit = "Commit { updated_properties: {}, removed_properties: [] }";
    let all = || vec![check("bobs"), check("alices"), check("invoker")];

    let since = authz.tabular_checks().len();
    assert_eq!(allowed(decide(all(), false).await.unwrap()), vec![true; 3]);
    let mut asked: Vec<_> = authz.tabular_checks()[since..]
        .iter()
        .flatten()
        .cloned()
        .collect();
    asked.sort_by(|a, b| (&a.object, &a.action).cmp(&(&b.object, &b.action)));
    let mut expected = vec![
        recorded("bobs", "ChangeSecurityMode"),
        recorded("bobs", commit),
        recorded("alices", commit),
        recorded("invoker", commit),
    ];
    expected.sort_by(|a, b| (&a.object, &a.action).cmp(&(&b.object, &b.action)));
    assert_eq!(asked, expected);

    // Both actions must be allowed: a denied `commit` denies, whatever the other decides.
    authz.block_action("view:Commit");
    assert_eq!(
        allowed(decide(vec![check("bobs")], false).await.unwrap()),
        vec![false]
    );
    authz.unblock_action("view:Commit");

    authz.block_action("view:ChangeSecurityMode");
    assert_eq!(
        allowed(decide(all(), false).await.unwrap()),
        vec![false, true, true]
    );

    // `commit` decides as well.
    authz.hide(&format!("view:{warehouse_id}/{}", view_ids["alices"]));
    assert_eq!(
        allowed(decide(vec![check("alices")], false).await.unwrap()),
        vec![false]
    );

    // A free name: the bridge treats it as a create.
    let error = decide(vec![check("free")], true)
        .await
        .expect_err("a free name is not found");
    assert_eq!(error.code, 404);
    assert_eq!(error.r#type, "NoSuchViewException");
}

/// With `error_on_not_found`, the first check in request order whose object is missing
/// answers, whatever the kind of the object and its warehouse.
#[lakekeeper_storage_postgres::db_test]
async fn with_error_on_not_found_the_first_missing_object_answers(pool: sqlx::PgPool) {
    let (api_context, test_warehouse) = lakekeeper_integration_tests::setup_simple(
        pool,
        lakekeeper_integration_tests::memory_io_profile(),
        None,
        HidingAuthorizer::new(),
        TabularDeleteProfile::Hard {},
        None,
    )
    .await;
    let warehouse_id = test_warehouse.warehouse_id;
    let missing_table = |warehouse_id| CatalogActionCheckItem {
        id: None,
        identity: None,
        operation: CatalogActionCheckOperation::Table {
            action: CatalogTableAction::ReadData,
            table: TabularIdentOrUuid::IdInWarehouse {
                warehouse_id,
                table_id: uuid::Uuid::now_v7(),
            },
        },
    };
    let missing_namespace = CatalogActionCheckItem {
        id: None,
        identity: None,
        operation: CatalogActionCheckOperation::Namespace {
            action: CatalogNamespaceAction::GetMetadata,
            namespace: NamespaceIdentOrUuid::Id {
                namespace_id: uuid::Uuid::now_v7().into(),
                warehouse_id,
            },
        },
    };
    let missing_warehouse = WarehouseId::new_random();
    let missing_project = || CatalogActionCheckItem {
        id: None,
        identity: None,
        operation: CatalogActionCheckOperation::Project {
            action: CatalogProjectAction::GetMetadata,
            project_id: Some(ProjectId::new_random()),
        },
    };
    let cases = [
        (
            vec![missing_table(warehouse_id), missing_namespace.clone()],
            "NoSuchTableException",
        ),
        (
            vec![missing_namespace.clone(), missing_table(warehouse_id)],
            "NoSuchNamespaceException",
        ),
        (
            vec![
                missing_table(warehouse_id),
                missing_table(missing_warehouse),
            ],
            "NoSuchTableException",
        ),
        (
            vec![
                missing_table(missing_warehouse),
                missing_table(warehouse_id),
            ],
            "NoSuchWarehouseException",
        ),
        (
            vec![missing_project(), missing_table(warehouse_id)],
            "ProjectNotFound",
        ),
        (
            vec![missing_table(warehouse_id), missing_project()],
            "NoSuchTableException",
        ),
        (
            vec![missing_project(), missing_namespace.clone()],
            "ProjectNotFound",
        ),
        (
            vec![missing_namespace.clone(), missing_project()],
            "NoSuchNamespaceException",
        ),
        (
            vec![missing_project(), missing_table(missing_warehouse)],
            "ProjectNotFound",
        ),
        (
            vec![missing_table(missing_warehouse), missing_project()],
            "NoSuchWarehouseException",
        ),
    ];
    for (checks, expected) in cases {
        let request = CatalogActionsBatchCheckRequest {
            checks,
            error_on_not_found: true,
        };
        let err = check_internal(
            api_context.clone(),
            RequestMetadata::new_unauthenticated(),
            request,
        )
        .await
        .unwrap_err();
        assert_eq!((err.code, err.r#type.as_str()), (404, expected));
    }
}

/// A check on a table decides on a warehouse at least as new as the table needs: a cached
/// warehouse that is older is loaded again.
#[lakekeeper_storage_postgres::db_test]
async fn a_check_on_a_table_reloads_a_warehouse_older_than_the_table(pool: sqlx::PgPool) {
    use lakekeeper::service::{
        CatalogWarehouseOps as _, WarehouseStatus, WriteTransaction,
        warehouse_cache::WAREHOUSE_CACHE,
    };

    let authz = HidingAuthorizer::new();
    let (api_context, test_warehouse) = lakekeeper_integration_tests::setup_simple(
        pool,
        lakekeeper_integration_tests::memory_io_profile(),
        None,
        authz.clone(),
        TabularDeleteProfile::Hard {},
        None,
    )
    .await;
    let warehouse_id = test_warehouse.warehouse_id;
    let metadata = RequestMetadata::new_unauthenticated();
    let ns = lakekeeper_integration_tests::create_ns(
        api_context.clone(),
        warehouse_id.to_string(),
        "ns".to_string(),
    )
    .await;
    let table_id = CatalogServer::create_table(
        NamespaceParameters {
            prefix: Some(Prefix(warehouse_id.to_string())),
            namespace: ns.namespace,
        },
        create_table_request(Some("t".to_string()), None),
        DataAccess::not_specified(),
        api_context.clone(),
        metadata.clone(),
    )
    .await
    .unwrap()
    .metadata
    .uuid();
    let cached = PostgresBackend::get_warehouse_by_id(
        warehouse_id,
        WarehouseStatus::active(),
        api_context.v1_state.catalog.clone(),
    )
    .await
    .unwrap()
    .unwrap();

    // Another instance renames the warehouse; this instance keeps its cached entry.
    let mut transaction =
        WriteTransaction::<PostgresBackend>::begin(api_context.v1_state.catalog.clone())
            .await
            .unwrap();
    let renamed = PostgresBackend::rename_warehouse(warehouse_id, "renamed", &mut transaction)
        .await
        .unwrap();
    transaction.commit_as_another_instance().await.unwrap();
    assert_eq!(*renamed.version, *cached.version + 1);
    assert_eq!(
        WAREHOUSE_CACHE
            .get(&warehouse_id)
            .await
            .unwrap()
            .warehouse
            .version,
        cached.version
    );

    let request = CatalogActionsBatchCheckRequest {
        checks: vec![CatalogActionCheckItem {
            id: None,
            identity: None,
            operation: CatalogActionCheckOperation::Table {
                action: CatalogTableAction::ReadData,
                table: TabularIdentOrUuid::IdInWarehouse {
                    warehouse_id,
                    table_id,
                },
            },
        }],
        error_on_not_found: true,
    };
    let response = check_internal(api_context.clone(), metadata, request)
        .await
        .unwrap();
    assert!(response.results[0].allowed);

    let refreshed = WAREHOUSE_CACHE.get(&warehouse_id).await.unwrap().warehouse;
    assert_eq!(refreshed.version, renamed.version);
    assert_eq!(refreshed.name, "renamed");
}
