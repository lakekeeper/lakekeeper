use std::{collections::HashMap, sync::Arc};

use iceberg::NamespaceIdent;
use iceberg_ext::catalog::rest::{
    UpdateNamespacePropertiesRequest, UpdateNamespacePropertiesResponse,
};
use lakekeeper::{
    WarehouseId,
    api::{
        RequestMetadata,
        iceberg::v1::{NamespaceParameters, namespace::NamespaceService},
        management::v1::{
            ApiServer,
            namespace::{MoveNamespaceRequest, NamespaceManagementService as _},
        },
    },
    server::CatalogServer,
    service::{
        CachePolicy, CatalogNamespaceOps, CatalogStore, CreateNamespaceRequest, NamespaceId,
        NamespaceVersion, Transaction, WriteTransaction, authz::AllowAllAuthorizer,
        namespace_cache::NAMESPACE_CACHE,
    },
};
use lakekeeper_integration_tests::{SetupTestCatalog, memory_io_profile, random_request_metadata};
use lakekeeper_storage_postgres::{CatalogState, PostgresBackend};
use sqlx::PgPool;

/// Update the properties as another instance does: the change is recorded, and this
/// instance keeps its cached entry until its poller evicts it.
async fn update_properties_on_another_instance(
    catalog: CatalogState,
    warehouse_id: WarehouseId,
    namespace_id: NamespaceId,
    updates: std::collections::HashMap<String, String>,
) {
    let mut transaction = WriteTransaction::<PostgresBackend>::begin(catalog)
        .await
        .unwrap();
    PostgresBackend::update_namespace_properties(
        warehouse_id,
        namespace_id,
        &updates,
        &[],
        &mut transaction,
    )
    .await
    .unwrap();
    transaction.commit_as_another_instance().await.unwrap();
}

/// Test basic namespace creation
#[lakekeeper_storage_postgres::db_test]
async fn test_create_namespace(pool: PgPool) {
    let storage_profile = memory_io_profile();
    let (ctx, warehouse_resp) = SetupTestCatalog::builder()
        .pool(pool.clone())
        .storage_profile(storage_profile.clone())
        .authorizer(AllowAllAuthorizer::default())
        .number_of_warehouses(1)
        .build()
        .setup()
        .await;

    let mut transaction =
        <PostgresBackend as CatalogStore>::Transaction::begin_write(ctx.v1_state.catalog.clone())
            .await
            .unwrap();

    let namespace_ident = NamespaceIdent::from_vec(vec!["test_namespace".to_string()]).unwrap();

    // Create namespace
    let namespace = PostgresBackend::create_namespace(
        warehouse_resp.warehouse_id,
        NamespaceId::new_random(),
        CreateNamespaceRequest {
            namespace: namespace_ident.clone(),
            properties: None,
        },
        transaction.transaction(),
    )
    .await
    .unwrap();

    transaction.commit().await.unwrap();

    // Verify namespace was created
    assert_eq!(namespace.requested_namespace_ident(), &namespace_ident);
    assert!(!namespace.is_protected());
    assert_eq!(namespace.properties(), None);
    assert_eq!(*namespace.version(), 0);
}

/// Test creating namespace with properties
#[lakekeeper_storage_postgres::db_test]
async fn test_create_namespace_with_properties(pool: PgPool) {
    let storage_profile = memory_io_profile();
    let (ctx, warehouse_resp) = SetupTestCatalog::builder()
        .pool(pool.clone())
        .storage_profile(storage_profile.clone())
        .authorizer(AllowAllAuthorizer::default())
        .number_of_warehouses(1)
        .build()
        .setup()
        .await;

    let mut transaction =
        <PostgresBackend as CatalogStore>::Transaction::begin_write(ctx.v1_state.catalog.clone())
            .await
            .unwrap();

    let namespace_ident = NamespaceIdent::from_vec(vec!["test_ns_props".to_string()]).unwrap();
    let properties = std::collections::HashMap::from([
        ("owner".to_string(), "test-user".to_string()),
        ("created_by".to_string(), "test-system".to_string()),
    ]);

    // Create namespace with properties
    let namespace = PostgresBackend::create_namespace(
        warehouse_resp.warehouse_id,
        NamespaceId::new_random(),
        CreateNamespaceRequest {
            namespace: namespace_ident.clone(),
            properties: Some(properties.clone()),
        },
        transaction.transaction(),
    )
    .await
    .unwrap();

    transaction.commit().await.unwrap();

    assert_eq!(namespace.properties(), Some(&properties));
}

/// Test that creating namespace with duplicate name fails
#[lakekeeper_storage_postgres::db_test]
async fn test_create_namespace_duplicate_name(pool: PgPool) {
    let storage_profile = memory_io_profile();
    let (ctx, warehouse_resp) = SetupTestCatalog::builder()
        .pool(pool.clone())
        .storage_profile(storage_profile.clone())
        .authorizer(AllowAllAuthorizer::default())
        .number_of_warehouses(1)
        .build()
        .setup()
        .await;

    let namespace_ident = NamespaceIdent::from_vec(vec!["duplicate_ns".to_string()]).unwrap();

    // Create first namespace
    let mut transaction =
        <PostgresBackend as CatalogStore>::Transaction::begin_write(ctx.v1_state.catalog.clone())
            .await
            .unwrap();

    PostgresBackend::create_namespace(
        warehouse_resp.warehouse_id,
        NamespaceId::new_random(),
        CreateNamespaceRequest {
            namespace: namespace_ident.clone(),
            properties: None,
        },
        transaction.transaction(),
    )
    .await
    .unwrap();

    transaction.commit().await.unwrap();

    // Try to create duplicate namespace
    let mut transaction =
        <PostgresBackend as CatalogStore>::Transaction::begin_write(ctx.v1_state.catalog.clone())
            .await
            .unwrap();

    let result = PostgresBackend::create_namespace(
        warehouse_resp.warehouse_id,
        NamespaceId::new_random(),
        CreateNamespaceRequest {
            namespace: namespace_ident.clone(),
            properties: None,
        },
        transaction.transaction(),
    )
    .await;

    assert!(result.is_err());
    let err = result.unwrap_err();
    assert!(matches!(
        err,
        lakekeeper::service::CatalogCreateNamespaceError::NamespaceAlreadyExists(_)
    ));
}

/// Test get namespace by ID
#[lakekeeper_storage_postgres::db_test]
async fn test_get_namespace_by_id(pool: PgPool) {
    let storage_profile = memory_io_profile();
    let (ctx, warehouse_resp) = SetupTestCatalog::builder()
        .pool(pool.clone())
        .storage_profile(storage_profile.clone())
        .authorizer(AllowAllAuthorizer::default())
        .number_of_warehouses(1)
        .build()
        .setup()
        .await;

    let namespace_ident = NamespaceIdent::from_vec(vec!["test_get_by_id".to_string()]).unwrap();
    let namespace_id = NamespaceId::new_random();

    // Create namespace
    let mut transaction =
        <PostgresBackend as CatalogStore>::Transaction::begin_write(ctx.v1_state.catalog.clone())
            .await
            .unwrap();

    PostgresBackend::create_namespace(
        warehouse_resp.warehouse_id,
        namespace_id,
        CreateNamespaceRequest {
            namespace: namespace_ident.clone(),
            properties: None,
        },
        transaction.transaction(),
    )
    .await
    .unwrap();

    transaction.commit().await.unwrap();

    // Get namespace by ID
    let namespace_hierarchy = PostgresBackend::get_namespace(
        warehouse_resp.warehouse_id,
        namespace_id,
        ctx.v1_state.catalog.clone(),
    )
    .await
    .unwrap();

    assert!(namespace_hierarchy.is_some());
    let namespace_hierarchy = namespace_hierarchy.unwrap();
    assert_eq!(namespace_hierarchy.namespace_id(), namespace_id);
    assert_eq!(
        namespace_hierarchy.requested_namespace_ident(),
        &namespace_ident
    );
}

/// Test get namespace by name
#[lakekeeper_storage_postgres::db_test]
async fn test_get_namespace_by_name(pool: PgPool) {
    let storage_profile = memory_io_profile();
    let (ctx, warehouse_resp) = SetupTestCatalog::builder()
        .pool(pool.clone())
        .storage_profile(storage_profile.clone())
        .authorizer(AllowAllAuthorizer::default())
        .number_of_warehouses(1)
        .build()
        .setup()
        .await;

    let namespace_ident = NamespaceIdent::from_vec(vec!["test_get_by_name".to_string()]).unwrap();
    let namespace_id = NamespaceId::new_random();

    // Create namespace
    let mut transaction =
        <PostgresBackend as CatalogStore>::Transaction::begin_write(ctx.v1_state.catalog.clone())
            .await
            .unwrap();

    PostgresBackend::create_namespace(
        warehouse_resp.warehouse_id,
        namespace_id,
        CreateNamespaceRequest {
            namespace: namespace_ident.clone(),
            properties: None,
        },
        transaction.transaction(),
    )
    .await
    .unwrap();

    transaction.commit().await.unwrap();

    // Get namespace by name
    let namespace_hierarchy = PostgresBackend::get_namespace(
        warehouse_resp.warehouse_id,
        &namespace_ident,
        ctx.v1_state.catalog.clone(),
    )
    .await
    .unwrap();

    assert!(namespace_hierarchy.is_some());
    let namespace_hierarchy = namespace_hierarchy.unwrap();
    assert_eq!(namespace_hierarchy.namespace_id(), namespace_id);
    assert_eq!(
        namespace_hierarchy.requested_namespace_ident(),
        &namespace_ident
    );
}

/// Test get non-existent namespace
#[lakekeeper_storage_postgres::db_test]
async fn test_get_namespace_not_found(pool: PgPool) {
    let storage_profile = memory_io_profile();
    let (ctx, warehouse_resp) = SetupTestCatalog::builder()
        .pool(pool.clone())
        .storage_profile(storage_profile.clone())
        .authorizer(AllowAllAuthorizer::default())
        .number_of_warehouses(1)
        .build()
        .setup()
        .await;

    let non_existent_id = NamespaceId::new_random();

    // Get non-existent namespace by ID
    let namespace = PostgresBackend::get_namespace(
        warehouse_resp.warehouse_id,
        non_existent_id,
        ctx.v1_state.catalog.clone(),
    )
    .await
    .unwrap();

    assert!(namespace.is_none());

    // Get non-existent namespace by name
    let namespace = PostgresBackend::get_namespace(
        warehouse_resp.warehouse_id,
        NamespaceIdent::from_vec(vec!["nonexistent".to_string()]).unwrap(),
        ctx.v1_state.catalog.clone(),
    )
    .await
    .unwrap();

    assert!(namespace.is_none());
}

// ==================== Cache Tests ====================

/// Test cache is populated by `get_namespace`
#[lakekeeper_storage_postgres::db_test]
async fn test_namespace_cache_populated_by_get_id(pool: PgPool) {
    let storage_profile = memory_io_profile();
    let (ctx, warehouse_resp) = SetupTestCatalog::builder()
        .pool(pool.clone())
        .storage_profile(storage_profile.clone())
        .authorizer(AllowAllAuthorizer::default())
        .number_of_warehouses(1)
        .build()
        .setup()
        .await;

    let namespace_ident = NamespaceIdent::from_vec(vec!["cache_test".to_string()]).unwrap();
    let namespace_id = NamespaceId::new_random();

    // Create namespace
    let mut transaction =
        <PostgresBackend as CatalogStore>::Transaction::begin_write(ctx.v1_state.catalog.clone())
            .await
            .unwrap();

    PostgresBackend::create_namespace(
        warehouse_resp.warehouse_id,
        namespace_id,
        CreateNamespaceRequest {
            namespace: namespace_ident.clone(),
            properties: None,
        },
        transaction.transaction(),
    )
    .await
    .unwrap();

    transaction.commit().await.unwrap();

    // Clear cache first
    NAMESPACE_CACHE.invalidate(&namespace_id).await;

    // Verify cache is empty
    let cached_before = NAMESPACE_CACHE.get(&namespace_id).await;
    assert!(cached_before.is_none());

    // Get namespace by ID - should populate cache
    let namespace = PostgresBackend::get_namespace(
        warehouse_resp.warehouse_id,
        namespace_id,
        ctx.v1_state.catalog.clone(),
    )
    .await
    .unwrap()
    .unwrap();

    // Verify cache is now populated
    let cached_after = NAMESPACE_CACHE.get(&namespace_id).await;
    assert!(cached_after.is_some());

    // Verify by getting the namespace again - should hit cache
    let namespace2 = PostgresBackend::get_namespace(
        warehouse_resp.warehouse_id,
        namespace_id,
        ctx.v1_state.catalog.clone(),
    )
    .await
    .unwrap()
    .unwrap();

    assert_eq!(namespace2.namespace_id(), namespace.namespace_id());
    assert_eq!(
        namespace2.requested_namespace_ident(),
        namespace.requested_namespace_ident()
    );
}

/// Test cache respects version
#[lakekeeper_storage_postgres::db_test]
async fn test_cache_respects_min_version(pool: PgPool) {
    let storage_profile = memory_io_profile();
    let (ctx, warehouse_resp) = SetupTestCatalog::builder()
        .pool(pool.clone())
        .storage_profile(storage_profile.clone())
        .authorizer(AllowAllAuthorizer::default())
        .number_of_warehouses(1)
        .build()
        .setup()
        .await;

    let namespace_ident = NamespaceIdent::from_vec(vec!["version_test".to_string()]).unwrap();
    let namespace_id = NamespaceId::new_random();

    // Create namespace via PostgresBackend (does not run hooks)
    let mut transaction =
        <PostgresBackend as CatalogStore>::Transaction::begin_write(ctx.v1_state.catalog.clone())
            .await
            .unwrap();

    PostgresBackend::create_namespace(
        warehouse_resp.warehouse_id,
        namespace_id,
        CreateNamespaceRequest {
            namespace: namespace_ident.clone(),
            properties: None,
        },
        transaction.transaction(),
    )
    .await
    .unwrap();

    transaction.commit().await.unwrap();

    // First get - populates cache
    let namespace1 = PostgresBackend::get_namespace(
        warehouse_resp.warehouse_id,
        namespace_id,
        ctx.v1_state.catalog.clone(),
    )
    .await
    .unwrap()
    .unwrap();

    let original_version = *namespace1.version();

    // Another instance updates the namespace properties.
    let new_props = std::collections::HashMap::from([("updated".to_string(), "true".to_string())]);

    update_properties_on_another_instance(
        ctx.v1_state.catalog.clone(),
        warehouse_resp.warehouse_id,
        namespace_id,
        new_props.clone(),
    )
    .await;

    // Get namespace using the cache, should return stale data
    let namespace_cached = PostgresBackend::get_namespace_cache_aware(
        warehouse_resp.warehouse_id,
        namespace_id,
        CachePolicy::Use,
        ctx.v1_state.catalog.clone(),
    )
    .await
    .unwrap()
    .unwrap();
    assert_eq!(*namespace_cached.version(), original_version);

    // Get with CachePolicy::RequireMinimumVersion using a version higher than original
    // This should fetch fresh data since the namespace was updated
    let namespace_fresh = PostgresBackend::get_namespace_cache_aware(
        warehouse_resp.warehouse_id,
        namespace_id,
        CachePolicy::RequireMinimumVersion(original_version + 1),
        ctx.v1_state.catalog.clone(),
    )
    .await
    .unwrap()
    .unwrap();

    // version should be incremented
    assert_eq!(*namespace_fresh.version(), original_version + 1);
    assert_eq!(namespace_fresh.properties(), Some(&new_props));
}

/// Test `CachePolicy::Skip` bypasses cache
#[lakekeeper_storage_postgres::db_test]
async fn test_cache_policy_skip_bypasses_cache(pool: PgPool) {
    let storage_profile = memory_io_profile();
    let (ctx, warehouse_resp) = SetupTestCatalog::builder()
        .pool(pool.clone())
        .storage_profile(storage_profile.clone())
        .authorizer(AllowAllAuthorizer::default())
        .number_of_warehouses(1)
        .build()
        .setup()
        .await;

    let namespace_ident = NamespaceIdent::from_vec(vec!["skip_cache".to_string()]).unwrap();
    let namespace_id = NamespaceId::new_random();

    // Create namespace
    let mut transaction =
        <PostgresBackend as CatalogStore>::Transaction::begin_write(ctx.v1_state.catalog.clone())
            .await
            .unwrap();

    PostgresBackend::create_namespace(
        warehouse_resp.warehouse_id,
        namespace_id,
        CreateNamespaceRequest {
            namespace: namespace_ident.clone(),
            properties: None,
        },
        transaction.transaction(),
    )
    .await
    .unwrap();

    transaction.commit().await.unwrap();

    // Populate cache
    let original_namespace = PostgresBackend::get_namespace(
        warehouse_resp.warehouse_id,
        namespace_id,
        ctx.v1_state.catalog.clone(),
    )
    .await
    .unwrap()
    .unwrap();

    // Update namespace directly (simulating external update)
    let updated_props =
        std::collections::HashMap::from([("external_update".to_string(), "yes".to_string())]);

    update_properties_on_another_instance(
        ctx.v1_state.catalog.clone(),
        warehouse_resp.warehouse_id,
        namespace_id,
        updated_props.clone(),
    )
    .await;

    let cached_namespace = PostgresBackend::get_namespace_cache_aware(
        warehouse_resp.warehouse_id,
        namespace_id,
        CachePolicy::Use,
        ctx.v1_state.catalog.clone(),
    )
    .await
    .unwrap()
    .unwrap();
    assert_eq!(cached_namespace.version(), original_namespace.version());

    let namespace_fresh = PostgresBackend::get_namespace_cache_aware(
        warehouse_resp.warehouse_id,
        namespace_id,
        CachePolicy::Skip,
        ctx.v1_state.catalog.clone(),
    )
    .await
    .unwrap()
    .unwrap();

    assert_eq!(
        *namespace_fresh.version(),
        *original_namespace.version() + 1
    );
    assert_eq!(namespace_fresh.properties(), Some(&updated_props));
}

/// Test cache invalidation when updating namespace properties via `ApiServer`
#[lakekeeper_storage_postgres::db_test]
async fn test_cache_invalidation_on_api_update_properties(pool: PgPool) {
    let storage_profile = memory_io_profile();
    let (ctx, warehouse_resp) = SetupTestCatalog::builder()
        .pool(pool.clone())
        .storage_profile(storage_profile.clone())
        .authorizer(AllowAllAuthorizer::default())
        .number_of_warehouses(1)
        .build()
        .setup()
        .await;

    let namespace_ident = NamespaceIdent::from_vec(vec!["api_update".to_string()]).unwrap();

    // Create namespace via ApiServer
    let namespace = CatalogServer::<PostgresBackend, _, _>::create_namespace(
        Some(warehouse_resp.warehouse_id.to_string().into()),
        CreateNamespaceRequest {
            namespace: namespace_ident.clone(),
            properties: None,
        },
        ctx.clone(),
        random_request_metadata(),
    )
    .await
    .unwrap();
    assert_eq!(&namespace.namespace, &namespace_ident);

    // Update properties via ApiServer (this triggers hooks and updates cache)
    let new_props = std::collections::HashMap::from([("key1".to_string(), "value1".to_string())]);

    let update_response = CatalogServer::<PostgresBackend, _, _>::update_namespace_properties(
        NamespaceParameters {
            prefix: Some(warehouse_resp.warehouse_id.to_string().into()),
            namespace: namespace_ident.clone(),
        },
        UpdateNamespacePropertiesRequest {
            removals: None,
            updates: Some(new_props.clone()),
        },
        ctx.clone(),
        random_request_metadata(),
    )
    .await
    .unwrap();
    assert_eq!(update_response.updated, vec!["key1".to_string()]);

    // Give the async event handler time to run
    tokio::time::sleep(std::time::Duration::from_millis(50)).await;

    // Get from cache - should have updated properties
    let namespace_after = PostgresBackend::get_namespace(
        warehouse_resp.warehouse_id,
        namespace_ident,
        ctx.v1_state.catalog.clone(),
    )
    .await
    .unwrap()
    .unwrap();

    assert_eq!(namespace_after.properties().unwrap()["key1"], "value1");
}

/// Test cache invalidation when setting namespace protection via `ApiServer`
#[lakekeeper_storage_postgres::db_test]
async fn test_cache_invalidation_on_api_set_protection(pool: PgPool) {
    let storage_profile = memory_io_profile();
    let (ctx, warehouse_resp) = SetupTestCatalog::builder()
        .pool(pool.clone())
        .storage_profile(storage_profile.clone())
        .authorizer(AllowAllAuthorizer::default())
        .number_of_warehouses(1)
        .build()
        .setup()
        .await;

    let namespace_ident = NamespaceIdent::from_vec(vec!["protect_test".to_string()]).unwrap();

    // Create namespace via ApiServer
    let namespace = CatalogServer::<PostgresBackend, _, _>::create_namespace(
        Some(warehouse_resp.warehouse_id.to_string().into()),
        CreateNamespaceRequest {
            namespace: namespace_ident.clone(),
            properties: None,
        },
        ctx.clone(),
        random_request_metadata(),
    )
    .await
    .unwrap();
    assert_eq!(&namespace.namespace, &namespace_ident);

    // Populate cache
    let namespace_before = PostgresBackend::get_namespace(
        warehouse_resp.warehouse_id,
        namespace_ident.clone(),
        ctx.v1_state.catalog.clone(),
    )
    .await
    .unwrap()
    .unwrap();

    assert!(!namespace_before.is_protected());

    // Set protection via ApiServer (this triggers hooks)
    ApiServer::set_namespace_protection(
        namespace_before.namespace_id(),
        warehouse_resp.warehouse_id,
        true,
        ctx.clone(),
        RequestMetadata::new_unauthenticated(),
    )
    .await
    .unwrap();

    // Give the async event handler time to run
    tokio::time::sleep(std::time::Duration::from_millis(50)).await;

    // Get from cache - should have updated protection
    let namespace_after = PostgresBackend::get_namespace(
        warehouse_resp.warehouse_id,
        namespace_before.namespace_id(),
        ctx.v1_state.catalog.clone(),
    )
    .await
    .unwrap()
    .unwrap();

    assert!(namespace_after.is_protected());

    // Unset protection
    ApiServer::set_namespace_protection(
        namespace_before.namespace_id(),
        warehouse_resp.warehouse_id,
        false,
        ctx.clone(),
        RequestMetadata::new_unauthenticated(),
    )
    .await
    .unwrap();

    // Give the async event handler time to run
    tokio::time::sleep(std::time::Duration::from_millis(50)).await;

    let namespace_final = PostgresBackend::get_namespace(
        warehouse_resp.warehouse_id,
        namespace_ident,
        ctx.v1_state.catalog.clone(),
    )
    .await
    .unwrap()
    .unwrap();

    assert!(!namespace_final.is_protected());
}

/// Test `get_by_name` uses cache
#[lakekeeper_storage_postgres::db_test]
async fn test_get_by_name_uses_cache(pool: PgPool) {
    let storage_profile = memory_io_profile();
    let (ctx, warehouse_resp) = SetupTestCatalog::builder()
        .pool(pool.clone())
        .storage_profile(storage_profile.clone())
        .authorizer(AllowAllAuthorizer::default())
        .number_of_warehouses(1)
        .build()
        .setup()
        .await;

    let namespace_ident = NamespaceIdent::from_vec(vec!["name_cache".to_string()]).unwrap();
    let namespace_id = NamespaceId::new_random();

    // Create namespace
    let mut transaction =
        <PostgresBackend as CatalogStore>::Transaction::begin_write(ctx.v1_state.catalog.clone())
            .await
            .unwrap();

    PostgresBackend::create_namespace(
        warehouse_resp.warehouse_id,
        namespace_id,
        CreateNamespaceRequest {
            namespace: namespace_ident.clone(),
            properties: None,
        },
        transaction.transaction(),
    )
    .await
    .unwrap();

    transaction.commit().await.unwrap();

    let namespace1 = PostgresBackend::get_namespace(
        warehouse_resp.warehouse_id,
        namespace_id,
        ctx.v1_state.catalog.clone(),
    )
    .await
    .unwrap()
    .unwrap();

    assert!(!namespace1.is_protected());

    let new_props = std::collections::HashMap::from([("db_update".to_string(), "yes".to_string())]);

    update_properties_on_another_instance(
        ctx.v1_state.catalog.clone(),
        warehouse_resp.warehouse_id,
        namespace_id,
        new_props.clone(),
    )
    .await;

    // Get by name - should return STALE cached data
    let namespace2 = PostgresBackend::get_namespace(
        warehouse_resp.warehouse_id,
        &namespace_ident,
        ctx.v1_state.catalog.clone(),
    )
    .await
    .unwrap()
    .unwrap();

    // Should still have no properties from cache
    assert_eq!(namespace2.namespace_id(), namespace_id);
    assert_eq!(namespace2.properties(), None);
}

/// Test cache with hierarchical namespaces
#[lakekeeper_storage_postgres::db_test]
async fn test_cache_with_hierarchical_namespaces(pool: PgPool) {
    let storage_profile = memory_io_profile();
    let (ctx, warehouse_resp) = SetupTestCatalog::builder()
        .pool(pool.clone())
        .storage_profile(storage_profile.clone())
        .authorizer(AllowAllAuthorizer::default())
        .number_of_warehouses(1)
        .build()
        .setup()
        .await;

    // Create parent namespace
    let parent_ident = NamespaceIdent::from_vec(vec!["parent".to_string()]).unwrap();
    let parent_id = NamespaceId::new_random();

    let mut transaction =
        <PostgresBackend as CatalogStore>::Transaction::begin_write(ctx.v1_state.catalog.clone())
            .await
            .unwrap();

    PostgresBackend::create_namespace(
        warehouse_resp.warehouse_id,
        parent_id,
        CreateNamespaceRequest {
            namespace: parent_ident.clone(),
            properties: None,
        },
        transaction.transaction(),
    )
    .await
    .unwrap();

    transaction.commit().await.unwrap();

    // Create child namespace
    let child_ident =
        NamespaceIdent::from_vec(vec!["parent".to_string(), "child".to_string()]).unwrap();
    let child_id = NamespaceId::new_random();

    let mut transaction =
        <PostgresBackend as CatalogStore>::Transaction::begin_write(ctx.v1_state.catalog.clone())
            .await
            .unwrap();

    PostgresBackend::create_namespace(
        warehouse_resp.warehouse_id,
        child_id,
        CreateNamespaceRequest {
            namespace: child_ident.clone(),
            properties: None,
        },
        transaction.transaction(),
    )
    .await
    .unwrap();

    transaction.commit().await.unwrap();

    // Clear cache
    NAMESPACE_CACHE.invalidate(&parent_id).await;
    NAMESPACE_CACHE.invalidate(&child_id).await;

    // Get child namespace - should populate cache with both parent and child
    let child_hierarchy = PostgresBackend::get_namespace(
        warehouse_resp.warehouse_id,
        child_id,
        ctx.v1_state.catalog.clone(),
    )
    .await
    .unwrap()
    .unwrap();

    assert_eq!(child_hierarchy.depth(), 1);
    assert_eq!(child_hierarchy.namespace_id(), child_id);
    assert_eq!(child_hierarchy.parent().unwrap().namespace_id(), parent_id);

    // Verify both are now in cache
    let cached_child = NAMESPACE_CACHE.get(&child_id).await;
    assert!(cached_child.is_some());

    let cached_parent = NAMESPACE_CACHE.get(&parent_id).await;
    assert!(cached_parent.is_some());
}

/// Test that cache is invalidated when parent version is stale
#[lakekeeper_storage_postgres::db_test]
async fn test_namespace_cache_parent_version_staleness(pool: PgPool) {
    let storage_profile = memory_io_profile();
    let (ctx, warehouse_resp) = SetupTestCatalog::builder()
        .pool(pool.clone())
        .storage_profile(storage_profile.clone())
        .authorizer(AllowAllAuthorizer::default())
        .number_of_warehouses(1)
        .build()
        .setup()
        .await;

    let warehouse_id = warehouse_resp.warehouse_id;

    // Create parent namespace
    let mut transaction =
        <PostgresBackend as CatalogStore>::Transaction::begin_write(ctx.v1_state.catalog.clone())
            .await
            .unwrap();

    let parent_ident = NamespaceIdent::from_vec(vec!["parent_stale".to_string()]).unwrap();
    let parent_id = NamespaceId::new_random();

    let parent_ns = PostgresBackend::create_namespace(
        warehouse_id,
        parent_id,
        CreateNamespaceRequest {
            namespace: parent_ident.clone(),
            properties: None,
        },
        transaction.transaction(),
    )
    .await
    .unwrap();

    let parent_version = parent_ns.namespace.version;
    transaction.commit().await.unwrap();

    // Create child namespace
    let mut transaction =
        <PostgresBackend as CatalogStore>::Transaction::begin_write(ctx.v1_state.catalog.clone())
            .await
            .unwrap();

    let child_ident =
        NamespaceIdent::from_vec(vec!["parent_stale".to_string(), "child".to_string()]).unwrap();
    let child_id = NamespaceId::new_random();

    let child_ns = PostgresBackend::create_namespace(
        warehouse_id,
        child_id,
        CreateNamespaceRequest {
            namespace: child_ident.clone(),
            properties: None,
        },
        transaction.transaction(),
    )
    .await
    .unwrap();

    transaction.commit().await.unwrap();

    // Insert child into cache
    NAMESPACE_CACHE.insert(child_id, child_ns.clone()).await;

    // Insert parent with OLDER version (stale) into cache
    let mut stale_parent_ns = (*parent_ns.namespace).clone();
    stale_parent_ns.version = NamespaceVersion::from(*parent_version - 1);

    let stale_parent = lakekeeper::service::NamespaceWithParent {
        namespace: Arc::new(stale_parent_ns),
        parent: None,
        requested_ident: None,
    };

    NAMESPACE_CACHE.insert(parent_id, stale_parent).await;

    // Try to get child - should fail because parent version is stale
    let hierarchy =
        PostgresBackend::get_namespace(warehouse_id, child_id, ctx.v1_state.catalog.clone())
            .await
            .unwrap()
            .unwrap();

    if let Some(parent) = hierarchy.parent() {
        assert!(
            parent.namespace.version >= parent_version,
            "Should not use stale cached parent"
        );
    }

    // Verify child was invalidated due to stale parent
    let cached_child_after = NAMESPACE_CACHE.get(&child_id).await;
    // Child should either be invalidated or refetched with correct data
    if let Some(cached) = cached_child_after {
        // If still cached, parent must be correct version
        if let Some((_, cached_parent_version)) = cached.parent {
            assert!(
                cached_parent_version >= parent_version,
                "Cached child should not reference stale parent version"
            );
        }
    }
}

/// Test deep namespace hierarchies (4+ levels)
#[lakekeeper_storage_postgres::db_test]
async fn test_namespace_deep_hierarchy(pool: PgPool) {
    let storage_profile = memory_io_profile();
    let (ctx, warehouse_resp) = SetupTestCatalog::builder()
        .pool(pool.clone())
        .storage_profile(storage_profile.clone())
        .authorizer(AllowAllAuthorizer::default())
        .number_of_warehouses(1)
        .build()
        .setup()
        .await;

    let warehouse_id = warehouse_resp.warehouse_id;

    // Create 5-level hierarchy: a.b.c.d.e
    let levels = ["a", "b", "c", "d", "e"];
    let mut namespace_ids = Vec::new();

    for i in 0..levels.len() {
        let mut transaction = <PostgresBackend as CatalogStore>::Transaction::begin_write(
            ctx.v1_state.catalog.clone(),
        )
        .await
        .unwrap();

        let ident_parts: Vec<String> = levels[0..=i].iter().map(ToString::to_string).collect();
        let ident = NamespaceIdent::from_vec(ident_parts).unwrap();
        let id = NamespaceId::new_random();

        PostgresBackend::create_namespace(
            warehouse_id,
            id,
            CreateNamespaceRequest {
                namespace: ident.clone(),
                properties: None,
            },
            transaction.transaction(),
        )
        .await
        .unwrap();

        transaction.commit().await.unwrap();
        namespace_ids.push(id);
    }

    // Clear cache and get deepest namespace
    for id in &namespace_ids {
        NAMESPACE_CACHE.invalidate(id).await;
    }

    let deepest_hierarchy = PostgresBackend::get_namespace(
        warehouse_id,
        namespace_ids[4],
        ctx.v1_state.catalog.clone(),
    )
    .await
    .unwrap()
    .unwrap();

    // Verify all 4 parents are present
    assert_eq!(deepest_hierarchy.depth(), 4, "Should have depth 4");

    // Verify hierarchy is correct
    assert_eq!(deepest_hierarchy.namespace_id(), namespace_ids[4]);
    assert_eq!(deepest_hierarchy.parents.len(), 4);

    // Check that parent order is correct
    let mut all_namespaces = vec![deepest_hierarchy.namespace];
    all_namespaces.extend(deepest_hierarchy.parents);
    for (i, ns) in all_namespaces.iter().enumerate() {
        assert_eq!(
            ns.namespace_id(),
            namespace_ids[4 - i],
            "Namespace ID at level {i} should match",
        );
        // Validate that parent linkage is correct
        if i < all_namespaces.len() - 1 {
            let expected_parent_id = namespace_ids[4 - (i + 1)];
            if let Some((parent_id, _)) = ns.parent {
                assert_eq!(parent_id, expected_parent_id);
            } else {
                panic!("Namespace at level {i} should have a parent");
            }
        }
    }

    // Verify all are cached
    for id in &namespace_ids {
        let cached = NAMESPACE_CACHE.get(id).await;
        assert!(
            cached.is_some(),
            "All namespaces in hierarchy should be cached"
        );
    }
}

/// Test that parent version is correctly tracked when child is created
#[lakekeeper_storage_postgres::db_test]
async fn test_parent_version_tracking(pool: PgPool) {
    let storage_profile = memory_io_profile();
    let (ctx, warehouse_resp) = SetupTestCatalog::builder()
        .pool(pool.clone())
        .storage_profile(storage_profile.clone())
        .authorizer(AllowAllAuthorizer::default())
        .number_of_warehouses(1)
        .build()
        .setup()
        .await;

    let warehouse_id = warehouse_resp.warehouse_id;

    // Create parent
    let mut transaction =
        <PostgresBackend as CatalogStore>::Transaction::begin_write(ctx.v1_state.catalog.clone())
            .await
            .unwrap();

    let parent_ident = NamespaceIdent::from_vec(vec!["track_parent".to_string()]).unwrap();
    let parent_id = NamespaceId::new_random();

    let parent_ns = PostgresBackend::create_namespace(
        warehouse_id,
        parent_id,
        CreateNamespaceRequest {
            namespace: parent_ident.clone(),
            properties: Some(std::collections::HashMap::from([(
                "version".to_string(),
                "1".to_string(),
            )])),
        },
        transaction.transaction(),
    )
    .await
    .unwrap();

    let initial_parent_version = parent_ns.namespace.version;
    transaction.commit().await.unwrap();

    // Create first child - should capture initial parent version
    let mut transaction =
        <PostgresBackend as CatalogStore>::Transaction::begin_write(ctx.v1_state.catalog.clone())
            .await
            .unwrap();

    let child1_ident =
        NamespaceIdent::from_vec(vec!["track_parent".to_string(), "child1".to_string()]).unwrap();

    let child1_ns = PostgresBackend::create_namespace(
        warehouse_id,
        NamespaceId::new_random(),
        CreateNamespaceRequest {
            namespace: child1_ident.clone(),
            properties: None,
        },
        transaction.transaction(),
    )
    .await
    .unwrap();

    transaction.commit().await.unwrap();

    // Verify first child has initial parent version
    assert!(child1_ns.parent.is_some(), "Child should have parent info");
    let (captured_parent_id, captured_parent_version) = child1_ns.parent.as_ref().unwrap();
    assert_eq!(*captured_parent_id, parent_id);
    assert_eq!(*captured_parent_version, initial_parent_version);

    // Update parent (increments version)
    let mut transaction = WriteTransaction::<PostgresBackend>::begin(ctx.v1_state.catalog.clone())
        .await
        .unwrap();

    PostgresBackend::update_namespace_properties(
        warehouse_id,
        parent_id,
        &std::collections::HashMap::from([("version".to_string(), "2".to_string())]),
        &[],
        &mut transaction,
    )
    .await
    .unwrap();

    transaction.commit().await.unwrap();

    // Create second child - should capture UPDATED parent version
    let mut transaction =
        <PostgresBackend as CatalogStore>::Transaction::begin_write(ctx.v1_state.catalog.clone())
            .await
            .unwrap();

    let child2_ident =
        NamespaceIdent::from_vec(vec!["track_parent".to_string(), "child2".to_string()]).unwrap();

    let child2_ns = PostgresBackend::create_namespace(
        warehouse_id,
        NamespaceId::new_random(),
        CreateNamespaceRequest {
            namespace: child2_ident.clone(),
            properties: None,
        },
        transaction.transaction(),
    )
    .await
    .unwrap();

    transaction.commit().await.unwrap();

    // Verify second child has NEWER parent version
    let (_, captured_parent_version2) = child2_ns.parent.as_ref().unwrap();
    assert!(
        *captured_parent_version2 > initial_parent_version,
        "Second child should capture updated parent version"
    );

    // Verify first child still references original version (snapshot at creation)
    assert_eq!(
        *captured_parent_version, initial_parent_version,
        "First child's parent version should remain unchanged"
    );
}

/// Test cache eviction invalidates ident-to-id mapping
#[lakekeeper_storage_postgres::db_test]
async fn test_cache_eviction_invalidates_mapping(pool: PgPool) {
    use lakekeeper::service::namespace_cache::IDENT_TO_ID_CACHE;

    let storage_profile = memory_io_profile();
    let (ctx, warehouse_resp) = SetupTestCatalog::builder()
        .pool(pool.clone())
        .storage_profile(storage_profile.clone())
        .authorizer(AllowAllAuthorizer::default())
        .number_of_warehouses(1)
        .build()
        .setup()
        .await;

    let warehouse_id = warehouse_resp.warehouse_id;

    // Create namespace
    let mut transaction =
        <PostgresBackend as CatalogStore>::Transaction::begin_write(ctx.v1_state.catalog.clone())
            .await
            .unwrap();

    let ident = NamespaceIdent::from_vec(vec!["evict_test".to_string()]).unwrap();
    let id = NamespaceId::new_random();

    PostgresBackend::create_namespace(
        warehouse_id,
        id,
        CreateNamespaceRequest {
            namespace: ident.clone(),
            properties: None,
        },
        transaction.transaction(),
    )
    .await
    .unwrap();

    transaction.commit().await.unwrap();

    // Populate cache by getting namespace
    PostgresBackend::get_namespace(warehouse_id, id, ctx.v1_state.catalog.clone())
        .await
        .unwrap();

    // Verify both caches have the entry
    assert!(NAMESPACE_CACHE.get(&id).await.is_some());

    let cache_key: Vec<String> = ident.as_ref().clone();
    assert!(
        IDENT_TO_ID_CACHE
            .get(&(warehouse_id, cache_key.clone()))
            .await
            .is_some()
    );

    // Invalidate main cache entry
    NAMESPACE_CACHE.invalidate(&id).await;

    // Give eviction listener time to run
    tokio::time::sleep(tokio::time::Duration::from_millis(100)).await;

    // Verify ident-to-id mapping is also invalidated
    assert!(
        IDENT_TO_ID_CACHE
            .get(&(warehouse_id, cache_key))
            .await
            .is_none(),
        "Ident-to-id mapping should be invalidated when main entry is evicted"
    );
}

/// Test root namespaces (no parent) are handled correctly
#[lakekeeper_storage_postgres::db_test]
async fn test_root_namespace_null_parent(pool: PgPool) {
    let storage_profile = memory_io_profile();
    let (ctx, warehouse_resp) = SetupTestCatalog::builder()
        .pool(pool.clone())
        .storage_profile(storage_profile.clone())
        .authorizer(AllowAllAuthorizer::default())
        .number_of_warehouses(1)
        .build()
        .setup()
        .await;

    let warehouse_id = warehouse_resp.warehouse_id;

    // Create root namespace
    let mut transaction =
        <PostgresBackend as CatalogStore>::Transaction::begin_write(ctx.v1_state.catalog.clone())
            .await
            .unwrap();

    let root_ident = NamespaceIdent::from_vec(vec!["root_test".to_string()]).unwrap();
    let root_id = NamespaceId::new_random();

    let root_ns = PostgresBackend::create_namespace(
        warehouse_id,
        root_id,
        CreateNamespaceRequest {
            namespace: root_ident.clone(),
            properties: None,
        },
        transaction.transaction(),
    )
    .await
    .unwrap();

    transaction.commit().await.unwrap();

    // Verify root has no parent
    assert!(
        root_ns.parent.is_none(),
        "Root namespace should have no parent"
    );

    // Verify it can be cached and retrieved
    let hierarchy =
        PostgresBackend::get_namespace(warehouse_id, root_id, ctx.v1_state.catalog.clone())
            .await
            .unwrap()
            .unwrap();

    assert_eq!(hierarchy.depth(), 0, "Root should have depth 0");
    assert!(hierarchy.parent().is_none(), "Root should have no parent");
}

// =========================== move_namespace ===========================
//
// End-to-end through `ApiServer::move_namespace`, so validation, both authorization
// gates, the storage-layout guard, the commit and the post-commit event all run.
// The storage-layer branch coverage lives in `lakekeeper-storage-postgres`.

/// Set up one warehouse and return `(ctx, warehouse_id)`.
async fn move_test_ctx(
    pool: PgPool,
    authorizer: AllowAllAuthorizer,
) -> (
    lakekeeper::api::ApiContext<
        lakekeeper::service::State<
            AllowAllAuthorizer,
            PostgresBackend,
            lakekeeper_storage_postgres::SecretsState,
        >,
    >,
    lakekeeper::WarehouseId,
) {
    let (ctx, warehouse_resp) = SetupTestCatalog::builder()
        .pool(pool)
        .storage_profile(memory_io_profile())
        .authorizer(authorizer)
        .number_of_warehouses(1)
        .build()
        .setup()
        .await;
    (ctx, warehouse_resp.warehouse_id)
}

async fn create_ns<A: lakekeeper::service::authz::Authorizer>(
    ctx: &lakekeeper::api::ApiContext<
        lakekeeper::service::State<A, PostgresBackend, lakekeeper_storage_postgres::SecretsState>,
    >,
    warehouse_id: lakekeeper::WarehouseId,
    parts: &[&str],
) -> NamespaceId {
    create_ns_with_properties(ctx, warehouse_id, &ns_ident(parts), None).await
}

async fn create_ns_with_properties<A: lakekeeper::service::authz::Authorizer>(
    ctx: &lakekeeper::api::ApiContext<
        lakekeeper::service::State<A, PostgresBackend, lakekeeper_storage_postgres::SecretsState>,
    >,
    warehouse_id: lakekeeper::WarehouseId,
    namespace: &NamespaceIdent,
    properties: Option<HashMap<String, String>>,
) -> NamespaceId {
    let mut transaction =
        <PostgresBackend as CatalogStore>::Transaction::begin_write(ctx.v1_state.catalog.clone())
            .await
            .unwrap();
    let ns = PostgresBackend::create_namespace(
        warehouse_id,
        NamespaceId::new_random(),
        CreateNamespaceRequest {
            namespace: namespace.clone(),
            properties,
        },
        transaction.transaction(),
    )
    .await
    .unwrap();
    transaction.commit().await.unwrap();
    ns.namespace_id()
}

fn ns_ident(parts: &[&str]) -> NamespaceIdent {
    NamespaceIdent::from_vec(parts.iter().map(ToString::to_string).collect()).unwrap()
}

#[lakekeeper_storage_postgres::db_test]
async fn test_move_namespace_reparents(pool: PgPool) {
    let (ctx, warehouse_id) = move_test_ctx(pool, AllowAllAuthorizer::default()).await;
    create_ns(&ctx, warehouse_id, &["old"]).await;
    let new_parent = create_ns(&ctx, warehouse_id, &["new"]).await;
    let child = create_ns(&ctx, warehouse_id, &["old", "child"]).await;

    let response = ApiServer::move_namespace(
        child,
        warehouse_id,
        MoveNamespaceRequest {
            destination: ns_ident(&["new", "child"]),
            force: false,
        },
        ctx.clone(),
        RequestMetadata::new_unauthenticated(),
    )
    .await
    .unwrap();

    assert_eq!(response.namespace, ns_ident(&["new", "child"]));
    assert_eq!(response.namespace_id, child);
    assert_eq!(response.parent_namespace_id, Some(new_parent));

    // And the catalog agrees, read authoritatively.
    let reloaded = PostgresBackend::get_namespace_cache_aware(
        warehouse_id,
        child,
        CachePolicy::Skip,
        ctx.v1_state.catalog.clone(),
    )
    .await
    .unwrap()
    .unwrap();
    assert_eq!(
        reloaded.requested_namespace_ident(),
        &ns_ident(&["new", "child"])
    );
}

#[lakekeeper_storage_postgres::db_test]
async fn test_move_namespace_renames_in_place(pool: PgPool) {
    let (ctx, warehouse_id) = move_test_ctx(pool, AllowAllAuthorizer::default()).await;
    let parent = create_ns(&ctx, warehouse_id, &["parent"]).await;
    let child = create_ns(&ctx, warehouse_id, &["parent", "before"]).await;

    let response = ApiServer::move_namespace(
        child,
        warehouse_id,
        MoveNamespaceRequest {
            destination: ns_ident(&["parent", "after"]),
            force: false,
        },
        ctx.clone(),
        RequestMetadata::new_unauthenticated(),
    )
    .await
    .unwrap();

    assert_eq!(response.namespace, ns_ident(&["parent", "after"]));
    assert_eq!(
        response.parent_namespace_id,
        Some(parent),
        "a rename must keep the parent"
    );
}

#[lakekeeper_storage_postgres::db_test]
async fn test_move_namespace_to_warehouse_root(pool: PgPool) {
    let (ctx, warehouse_id) = move_test_ctx(pool, AllowAllAuthorizer::default()).await;
    create_ns(&ctx, warehouse_id, &["parent"]).await;
    let child = create_ns(&ctx, warehouse_id, &["parent", "child"]).await;

    let response = ApiServer::move_namespace(
        child,
        warehouse_id,
        MoveNamespaceRequest {
            destination: ns_ident(&["child"]),
            force: false,
        },
        ctx.clone(),
        RequestMetadata::new_unauthenticated(),
    )
    .await
    .unwrap();

    assert_eq!(response.namespace, ns_ident(&["child"]));
    assert_eq!(
        response.parent_namespace_id, None,
        "moving to the root clears the parent"
    );
}

/// End-to-end: after a move, this replica resolves the new path and no longer the old one.
///
/// Covers the common case, where a primary `NAMESPACE_CACHE` entry exists. A secondary-index
/// entry outliving its primary entry, which the two caches' independent jittered TTLs allow,
/// is covered by `test_committed_move_retires_old_ident_without_primary_entry`.
#[lakekeeper_storage_postgres::db_test]
async fn test_move_namespace_invalidates_cached_old_path(pool: PgPool) {
    let (ctx, warehouse_id) = move_test_ctx(pool, AllowAllAuthorizer::default()).await;
    create_ns(&ctx, warehouse_id, &["src_parent"]).await;
    create_ns(&ctx, warehouse_id, &["dst_parent"]).await;
    let child = create_ns(&ctx, warehouse_id, &["src_parent", "movable"]).await;

    let old_path = ns_ident(&["src_parent", "movable"]);
    let new_path = ns_ident(&["dst_parent", "movable"]);

    // Warm both caches on the pre-move path.
    let warmed = PostgresBackend::get_namespace_cache_aware(
        warehouse_id,
        old_path.clone(),
        CachePolicy::Use,
        ctx.v1_state.catalog.clone(),
    )
    .await
    .unwrap();
    assert!(warmed.is_some(), "precondition: old path resolves");
    assert!(NAMESPACE_CACHE.get(&child).await.is_some());

    ApiServer::move_namespace(
        child,
        warehouse_id,
        MoveNamespaceRequest {
            destination: new_path.clone(),
            force: false,
        },
        ctx.clone(),
        RequestMetadata::new_unauthenticated(),
    )
    .await
    .unwrap();

    // The event listener runs on a spawned task.
    tokio::time::sleep(std::time::Duration::from_millis(100)).await;

    // `CachePolicy::Use` deliberately: a stale entry would be served here, so this asserts
    // the cache itself was corrected rather than that the DB is right.
    let by_old_path = PostgresBackend::get_namespace_cache_aware(
        warehouse_id,
        old_path,
        CachePolicy::Use,
        ctx.v1_state.catalog.clone(),
    )
    .await
    .unwrap();
    assert!(
        by_old_path.is_none(),
        "the pre-move path must not resolve after the move, got {by_old_path:?}"
    );

    let by_new_path = PostgresBackend::get_namespace_cache_aware(
        warehouse_id,
        new_path.clone(),
        CachePolicy::Use,
        ctx.v1_state.catalog.clone(),
    )
    .await
    .unwrap()
    .expect("the post-move path must resolve");
    assert_eq!(by_new_path.namespace_id(), child);
    assert_eq!(by_new_path.requested_namespace_ident(), &new_path);
}

#[lakekeeper_storage_postgres::db_test]
async fn test_move_namespace_protected_requires_force(pool: PgPool) {
    let (ctx, warehouse_id) = move_test_ctx(pool, AllowAllAuthorizer::default()).await;
    let ns = create_ns(&ctx, warehouse_id, &["protected_ns"]).await;

    ApiServer::set_namespace_protection(
        ns,
        warehouse_id,
        true,
        ctx.clone(),
        RequestMetadata::new_unauthenticated(),
    )
    .await
    .unwrap();

    let err = ApiServer::move_namespace(
        ns,
        warehouse_id,
        MoveNamespaceRequest {
            destination: ns_ident(&["moved_ns"]),
            force: false,
        },
        ctx.clone(),
        RequestMetadata::new_unauthenticated(),
    )
    .await
    .unwrap_err();
    assert_eq!(err.error.code, 409, "expected conflict, got {err:?}");
    assert_eq!(err.error.r#type, "NamespaceProtected");

    // Same request with force succeeds, and protection survives the move.
    let response = ApiServer::move_namespace(
        ns,
        warehouse_id,
        MoveNamespaceRequest {
            destination: ns_ident(&["moved_ns"]),
            force: true,
        },
        ctx.clone(),
        RequestMetadata::new_unauthenticated(),
    )
    .await
    .unwrap();
    assert_eq!(response.namespace, ns_ident(&["moved_ns"]));

    let reloaded = PostgresBackend::get_namespace_cache_aware(
        warehouse_id,
        ns,
        CachePolicy::Skip,
        ctx.v1_state.catalog.clone(),
    )
    .await
    .unwrap()
    .unwrap();
    assert!(
        reloaded.is_protected(),
        "force moves the namespace but must not clear protection"
    );
}

#[lakekeeper_storage_postgres::db_test]
async fn test_move_namespace_rejects_namespace_with_children(pool: PgPool) {
    let (ctx, warehouse_id) = move_test_ctx(pool, AllowAllAuthorizer::default()).await;
    let parent = create_ns(&ctx, warehouse_id, &["with_children"]).await;
    create_ns(&ctx, warehouse_id, &["with_children", "kid"]).await;

    let err = ApiServer::move_namespace(
        parent,
        warehouse_id,
        MoveNamespaceRequest {
            destination: ns_ident(&["relocated"]),
            force: false,
        },
        ctx.clone(),
        RequestMetadata::new_unauthenticated(),
    )
    .await
    .unwrap_err();
    assert_eq!(err.error.code, 409, "expected conflict, got {err:?}");
    assert_eq!(err.error.r#type, "NamespaceHasChildren");
}

#[lakekeeper_storage_postgres::db_test]
async fn test_move_namespace_rejects_existing_destination(pool: PgPool) {
    let (ctx, warehouse_id) = move_test_ctx(pool, AllowAllAuthorizer::default()).await;
    let source = create_ns(&ctx, warehouse_id, &["source"]).await;
    create_ns(&ctx, warehouse_id, &["occupied"]).await;

    let err = ApiServer::move_namespace(
        source,
        warehouse_id,
        MoveNamespaceRequest {
            destination: ns_ident(&["occupied"]),
            force: false,
        },
        ctx.clone(),
        RequestMetadata::new_unauthenticated(),
    )
    .await
    .unwrap_err();
    assert_eq!(err.error.code, 409, "expected conflict, got {err:?}");
}

#[lakekeeper_storage_postgres::db_test]
async fn test_move_namespace_rejects_reserved_destination(pool: PgPool) {
    let (ctx, warehouse_id) = move_test_ctx(pool, AllowAllAuthorizer::default()).await;
    let ns = create_ns(&ctx, warehouse_id, &["ordinary"]).await;

    // `system` is reserved; `create_namespace` refuses it and so must a move, otherwise a
    // move produces a namespace that could not have been created and cannot be dropped.
    let err = ApiServer::move_namespace(
        ns,
        warehouse_id,
        MoveNamespaceRequest {
            destination: ns_ident(&["system"]),
            force: false,
        },
        ctx.clone(),
        RequestMetadata::new_unauthenticated(),
    )
    .await
    .unwrap_err();
    assert_eq!(err.error.code, 400, "expected bad request, got {err:?}");
    assert_eq!(err.error.r#type, "ReservedNamespace");
}

/// A destination equal to the current path must succeed, so retrying a request that already
/// went through does not fail with a spurious conflict against the namespace itself.
#[lakekeeper_storage_postgres::db_test]
async fn test_move_namespace_is_retryable(pool: PgPool) {
    let (ctx, warehouse_id) = move_test_ctx(pool, AllowAllAuthorizer::default()).await;
    create_ns(&ctx, warehouse_id, &["a"]).await;
    create_ns(&ctx, warehouse_id, &["b"]).await;
    let movable = create_ns(&ctx, warehouse_id, &["a", "movable"]).await;

    let request = || MoveNamespaceRequest {
        destination: ns_ident(&["b", "movable"]),
        force: false,
    };

    let first = ApiServer::move_namespace(
        movable,
        warehouse_id,
        request(),
        ctx.clone(),
        RequestMetadata::new_unauthenticated(),
    )
    .await
    .unwrap();

    let replay = ApiServer::move_namespace(
        movable,
        warehouse_id,
        request(),
        ctx.clone(),
        RequestMetadata::new_unauthenticated(),
    )
    .await
    .expect("replaying an identical move must succeed");

    assert_eq!(first.namespace, replay.namespace);
    assert_eq!(first.parent_namespace_id, replay.parent_namespace_id);
}

/// Denying `Move` on the namespace itself must block the request, even though the caller can
/// create at the destination. This is the gate that makes re-parenting require grant-level
/// authority rather than plain write access.
#[lakekeeper_storage_postgres::db_test]
async fn test_move_namespace_denied_without_move_permission(pool: PgPool) {
    use lakekeeper::service::authz::tests::HidingAuthorizer;

    let authz = HidingAuthorizer::new();
    let (ctx, test_warehouse) = lakekeeper_integration_tests::setup_simple(
        pool.clone(),
        memory_io_profile(),
        None,
        authz.clone(),
        lakekeeper::api::management::v1::warehouse::TabularDeleteProfile::Hard {},
        None,
    )
    .await;
    let warehouse_id = test_warehouse.warehouse_id;

    let source = create_ns(&ctx, warehouse_id, &["src"]).await;
    create_ns(&ctx, warehouse_id, &["dst"]).await;

    // Prefix match: the recorded action carries its fields.
    authz.block_action("namespace:Move");

    let err = ApiServer::move_namespace(
        source,
        warehouse_id,
        MoveNamespaceRequest {
            destination: ns_ident(&["dst", "src"]),
            force: false,
        },
        ctx.clone(),
        RequestMetadata::new_unauthenticated(),
    )
    .await
    .unwrap_err();
    assert_eq!(err.error.code, 403, "expected forbidden, got {err:?}");

    // The namespace did not move.
    let reloaded = PostgresBackend::get_namespace_cache_aware(
        warehouse_id,
        source,
        CachePolicy::Skip,
        ctx.v1_state.catalog.clone(),
    )
    .await
    .unwrap()
    .unwrap();
    assert_eq!(reloaded.requested_namespace_ident(), &ns_ident(&["src"]));
}

/// A move is checked and recorded with the destination as it will be stored: the parent's
/// stored path and the new name, however the request spells the parent. This holds for a
/// refused move and for an allowed one.
#[lakekeeper_storage_postgres::db_test]
async fn test_move_namespace_is_checked_on_the_stored_destination(pool: PgPool) {
    use lakekeeper::service::{
        authz::tests::HidingAuthorizer,
        events::{EventListener, context::ActionContextKey},
    };
    use lakekeeper_integration_tests::{CapturingAuthzListener, RecordedAction};

    let authz = HidingAuthorizer::new();
    let (ctx, test_warehouse) = lakekeeper_integration_tests::setup_simple(
        pool.clone(),
        memory_io_profile(),
        None,
        authz.clone(),
        lakekeeper::api::management::v1::warehouse::TabularDeleteProfile::Hard {},
        None,
    )
    .await;
    let warehouse_id = test_warehouse.warehouse_id;

    let source = create_ns(&ctx, warehouse_id, &["src"]).await;
    create_ns(&ctx, warehouse_id, &["Dst"]).await;
    let listener = Arc::new(CapturingAuthzListener::default());
    ctx.v1_state
        .events
        .append(listener.clone() as Arc<dyn EventListener>)
        .await;
    // Prefix match on the checked action: only a move to the stored path is refused.
    authz.block_action("namespace:Move { destination: [\"Dst\", \"Moved\"]");

    let err = ApiServer::move_namespace(
        source,
        warehouse_id,
        MoveNamespaceRequest {
            destination: ns_ident(&["DST", "Moved"]),
            force: false,
        },
        ctx.clone(),
        RequestMetadata::new_unauthenticated(),
    )
    .await
    .unwrap_err();
    assert_eq!(err.error.r#type, "NamespaceActionForbidden", "{err:?}");

    authz.unblock_action("namespace:Move { destination: [\"Dst\", \"Moved\"]");
    ApiServer::move_namespace(
        source,
        warehouse_id,
        MoveNamespaceRequest {
            destination: ns_ident(&["dst", "Moved"]),
            force: false,
        },
        ctx.clone(),
        RequestMetadata::new_unauthenticated(),
    )
    .await
    .unwrap();

    assert_eq!(listener.settled_counts(1, 1).await, (1, 1));
    let recorded_move = vec![RecordedAction {
        action_name: "move".to_string(),
        context: vec![
            ActionContextKey::Destination(vec!["Dst".to_string(), "Moved".to_string()]),
            ActionContextKey::Force(false),
        ],
    }];
    assert_eq!(
        listener.recorded_actions(),
        (vec![recorded_move.clone()], vec![recorded_move])
    );
}

/// A move whose destination parent is replaced while the move is decided fails with a
/// conflict, and the namespace stays where it was.
#[lakekeeper_storage_postgres::db_test]
async fn test_move_namespace_conflicts_when_the_parent_changes_while_decided(pool: PgPool) {
    use std::sync::Mutex;

    use futures::future::BoxFuture;
    use lakekeeper::service::authz::tests::HidingAuthorizer;

    let replace_parent: Arc<Mutex<Option<BoxFuture<'static, ()>>>> = Arc::default();
    let hook = replace_parent.clone();
    let authz = HidingAuthorizer::new().with_check_hook(move || {
        let replace = hook.lock().unwrap().take();
        Box::pin(async move {
            if let Some(replace) = replace {
                replace.await;
            }
        })
    });
    let (ctx, test_warehouse) = lakekeeper_integration_tests::setup_simple(
        pool.clone(),
        memory_io_profile(),
        None,
        authz,
        lakekeeper::api::management::v1::warehouse::TabularDeleteProfile::Hard {},
        None,
    )
    .await;
    let warehouse_id = test_warehouse.warehouse_id;
    let source = create_ns(&ctx, warehouse_id, &["src"]).await;
    let parent = create_ns(&ctx, warehouse_id, &["dst"]).await;

    // During the first check, rename the parent away and create another under its name.
    let replacing = ctx.clone();
    *replace_parent.lock().unwrap() = Some(Box::pin(async move {
        ApiServer::move_namespace(
            parent,
            warehouse_id,
            MoveNamespaceRequest {
                destination: ns_ident(&["old"]),
                force: false,
            },
            replacing.clone(),
            RequestMetadata::new_unauthenticated(),
        )
        .await
        .unwrap();
        create_ns(&replacing, warehouse_id, &["dst"]).await;
    }));

    let err = ApiServer::move_namespace(
        source,
        warehouse_id,
        MoveNamespaceRequest {
            destination: ns_ident(&["dst", "src"]),
            force: false,
        },
        ctx.clone(),
        RequestMetadata::new_unauthenticated(),
    )
    .await
    .unwrap_err();
    assert_eq!(
        (err.error.code, err.error.r#type.as_str()),
        (409, "DestinationNamespaceChanged"),
        "{err:?}"
    );

    let reloaded = PostgresBackend::get_namespace_cache_aware(
        warehouse_id,
        source,
        CachePolicy::Skip,
        ctx.v1_state.catalog.clone(),
    )
    .await
    .unwrap()
    .unwrap();
    assert_eq!(reloaded.requested_namespace_ident(), &ns_ident(&["src"]));
    assert_eq!(reloaded.namespace.parent_namespaces_id(), None);
}

/// A move whose destination parent is renamed in upper and lower case only while the move is
/// decided fails with a conflict: it would land on a path the move was not decided on.
#[lakekeeper_storage_postgres::db_test]
async fn test_move_namespace_conflicts_when_the_parent_changes_case_while_decided(pool: PgPool) {
    use std::sync::Mutex;

    use futures::future::BoxFuture;
    use lakekeeper::service::authz::tests::HidingAuthorizer;

    let rename_parent: Arc<Mutex<Option<BoxFuture<'static, ()>>>> = Arc::default();
    let hook = rename_parent.clone();
    let authz = HidingAuthorizer::new().with_check_hook(move || {
        let rename = hook.lock().unwrap().take();
        Box::pin(async move {
            if let Some(rename) = rename {
                rename.await;
            }
        })
    });
    let (ctx, test_warehouse) = lakekeeper_integration_tests::setup_simple(
        pool.clone(),
        memory_io_profile(),
        None,
        authz,
        lakekeeper::api::management::v1::warehouse::TabularDeleteProfile::Hard {},
        None,
    )
    .await;
    let warehouse_id = test_warehouse.warehouse_id;
    let source = create_ns(&ctx, warehouse_id, &["src"]).await;
    let parent = create_ns(&ctx, warehouse_id, &["dst"]).await;

    // During the first check, rename the parent in upper and lower case only.
    let renaming = ctx.clone();
    *rename_parent.lock().unwrap() = Some(Box::pin(async move {
        ApiServer::move_namespace(
            parent,
            warehouse_id,
            MoveNamespaceRequest {
                destination: ns_ident(&["DST"]),
                force: false,
            },
            renaming,
            RequestMetadata::new_unauthenticated(),
        )
        .await
        .unwrap();
    }));

    let err = ApiServer::move_namespace(
        source,
        warehouse_id,
        MoveNamespaceRequest {
            destination: ns_ident(&["dst", "src"]),
            force: false,
        },
        ctx.clone(),
        RequestMetadata::new_unauthenticated(),
    )
    .await
    .unwrap_err();
    assert_eq!(
        (err.error.code, err.error.r#type.as_str()),
        (409, "DestinationNamespaceChanged"),
        "{err:?}"
    );

    let reloaded = PostgresBackend::get_namespace_cache_aware(
        warehouse_id,
        source,
        CachePolicy::Skip,
        ctx.v1_state.catalog.clone(),
    )
    .await
    .unwrap()
    .unwrap();
    assert_eq!(reloaded.requested_namespace_ident(), &ns_ident(&["src"]));
    assert_eq!(reloaded.namespace.parent_namespaces_id(), None);
}

/// A move whose namespace another request moves while the move is decided fails with a
/// conflict, and the namespace stays where the other request put it.
#[lakekeeper_storage_postgres::db_test]
async fn test_move_namespace_conflicts_when_the_namespace_moves_while_decided(pool: PgPool) {
    use std::sync::Mutex;

    use futures::future::BoxFuture;
    use lakekeeper::service::authz::tests::HidingAuthorizer;

    let move_away: Arc<Mutex<Option<BoxFuture<'static, ()>>>> = Arc::default();
    let hook = move_away.clone();
    let authz = HidingAuthorizer::new().with_check_hook(move || {
        let move_away = hook.lock().unwrap().take();
        Box::pin(async move {
            if let Some(move_away) = move_away {
                move_away.await;
            }
        })
    });
    let (ctx, test_warehouse) = lakekeeper_integration_tests::setup_simple(
        pool.clone(),
        memory_io_profile(),
        None,
        authz,
        lakekeeper::api::management::v1::warehouse::TabularDeleteProfile::Hard {},
        None,
    )
    .await;
    let warehouse_id = test_warehouse.warehouse_id;
    let source = create_ns(&ctx, warehouse_id, &["src"]).await;
    let other = create_ns(&ctx, warehouse_id, &["other"]).await;
    create_ns(&ctx, warehouse_id, &["dst"]).await;

    // During the first check, another request moves the namespace below `other`.
    let mover = ctx.clone();
    *move_away.lock().unwrap() = Some(Box::pin(async move {
        ApiServer::move_namespace(
            source,
            warehouse_id,
            MoveNamespaceRequest {
                destination: ns_ident(&["other", "src"]),
                force: false,
            },
            mover,
            RequestMetadata::new_unauthenticated(),
        )
        .await
        .unwrap();
    }));

    let err = ApiServer::move_namespace(
        source,
        warehouse_id,
        MoveNamespaceRequest {
            destination: ns_ident(&["dst", "src"]),
            force: false,
        },
        ctx.clone(),
        RequestMetadata::new_unauthenticated(),
    )
    .await
    .unwrap_err();
    assert_eq!(
        (err.error.code, err.error.r#type.as_str()),
        (409, "NamespacePathChanged"),
        "{err:?}"
    );

    let reloaded = PostgresBackend::get_namespace_cache_aware(
        warehouse_id,
        source,
        CachePolicy::Skip,
        ctx.v1_state.catalog.clone(),
    )
    .await
    .unwrap()
    .unwrap();
    assert_eq!(
        reloaded.requested_namespace_ident(),
        &ns_ident(&["other", "src"])
    );
    assert_eq!(reloaded.namespace.parent_namespaces_id(), Some(other));
}

/// A move answers for its two ends in request order, the moved namespace first: an end that
/// is hidden answers "not found" before a refusal. Each record names the destination as stored.
#[lakekeeper_storage_postgres::db_test]
async fn test_move_namespace_answers_for_a_hidden_end_first(pool: PgPool) {
    use lakekeeper::service::{
        NamespaceIdentOrId,
        authz::{CatalogNamespaceAction, tests::HidingAuthorizer},
        events::{AuthorizationFailureReason, EventListener, context::ActionContextKey},
    };
    use lakekeeper_integration_tests::{CapturingAuthzListener, RecordedAction};

    let authz = HidingAuthorizer::new();
    let (ctx, test_warehouse) = lakekeeper_integration_tests::setup_simple(
        pool.clone(),
        memory_io_profile(),
        None,
        authz.clone(),
        lakekeeper::api::management::v1::warehouse::TabularDeleteProfile::Hard {},
        None,
    )
    .await;
    let warehouse_id = test_warehouse.warehouse_id;
    let source = create_ns(&ctx, warehouse_id, &["src"]).await;
    let parent = create_ns(&ctx, warehouse_id, &["Dst"]).await;
    let listener = Arc::new(CapturingAuthzListener::default());
    ctx.v1_state
        .events
        .append(listener.clone() as Arc<dyn EventListener>)
        .await;

    let stored_destination = vec!["Dst".to_string(), "Moved".to_string()];
    let not_found = |namespace: NamespaceIdentOrId| {
        format!("Namespace with {namespace} does not exist in warehouse '{warehouse_id}'")
    };
    let moved_not_found = not_found(NamespaceIdentOrId::Id(source));
    let destination_not_found = not_found(NamespaceIdentOrId::Name(ns_ident(&["DST"])));
    let move_action = CatalogNamespaceAction::Move {
        destination: Arc::new(stored_destination.clone()),
        force: false,
    };
    let move_forbidden = format!(
        "Namespace action `{move_action}` forbidden on namespace with id '{source}' in warehouse `{warehouse_id}`"
    );
    let hidden_reason = AuthorizationFailureReason::CannotSeeResource;
    // (case, hidden namespaces, refused actions, answer, recorded reason)
    let cases = [
        (
            "the moved namespace hidden",
            &[source][..],
            &[][..],
            (404, "NoSuchNamespaceException", moved_not_found.clone()),
            hidden_reason.clone(),
        ),
        (
            "both ends hidden",
            &[source, parent][..],
            &[][..],
            (404, "NoSuchNamespaceException", moved_not_found),
            hidden_reason.clone(),
        ),
        (
            "the destination hidden",
            &[parent][..],
            &[][..],
            (
                404,
                "NoSuchNamespaceException",
                destination_not_found.clone(),
            ),
            hidden_reason.clone(),
        ),
        (
            "the move refused and the destination hidden",
            &[parent][..],
            &["namespace:Move"][..],
            (404, "NoSuchNamespaceException", destination_not_found),
            hidden_reason,
        ),
        (
            "both ends refused",
            &[][..],
            &["namespace:Move", "namespace:CreateNamespace"][..],
            (403, "NamespaceActionForbidden", move_forbidden),
            AuthorizationFailureReason::ActionForbidden,
        ),
    ];
    for (failed, (case, hidden, refused, (code, error_type, message), reason)) in
        cases.into_iter().enumerate()
    {
        for namespace in hidden {
            authz.hide(&format!("namespace:{namespace}"));
        }
        for action in refused {
            authz.block_action(action);
        }

        let err = ApiServer::move_namespace(
            source,
            warehouse_id,
            MoveNamespaceRequest {
                destination: ns_ident(&["DST", "Moved"]),
                force: false,
            },
            ctx.clone(),
            RequestMetadata::new_unauthenticated(),
        )
        .await
        .unwrap_err();
        assert_eq!(
            (err.error.code, err.error.r#type.as_str(), err.error.message),
            (code, error_type, message),
            "case: {case}"
        );

        let failed = failed + 1;
        assert_eq!(listener.settled_counts(0, failed).await, (0, failed));
        let (_, recorded) = listener.recorded_actions();
        assert_eq!(
            recorded.last(),
            Some(&vec![RecordedAction {
                action_name: "move".to_string(),
                context: vec![
                    ActionContextKey::Destination(stored_destination.clone()),
                    ActionContextKey::Force(false),
                ],
            }]),
            "case: {case}"
        );
        assert_eq!(
            listener.failure_reasons().last(),
            Some(&reason),
            "case: {case}"
        );

        for namespace in hidden {
            authz.unhide(&format!("namespace:{namespace}"));
        }
        for action in refused {
            authz.unblock_action(action);
        }
    }
}

/// Denying `CreateNamespace` at the destination must block the request even when `Move` on
/// the namespace is allowed — otherwise a caller could push a namespace into a subtree they
/// have no right to add to.
#[lakekeeper_storage_postgres::db_test]
async fn test_move_namespace_denied_without_create_at_destination(pool: PgPool) {
    use lakekeeper::service::authz::tests::HidingAuthorizer;

    let authz = HidingAuthorizer::new();
    let (ctx, test_warehouse) = lakekeeper_integration_tests::setup_simple(
        pool.clone(),
        memory_io_profile(),
        None,
        authz.clone(),
        lakekeeper::api::management::v1::warehouse::TabularDeleteProfile::Hard {},
        None,
    )
    .await;
    let warehouse_id = test_warehouse.warehouse_id;

    let source = create_ns(&ctx, warehouse_id, &["src2"]).await;
    create_ns(&ctx, warehouse_id, &["dst2"]).await;

    authz.block_action("namespace:CreateNamespace");

    let err = ApiServer::move_namespace(
        source,
        warehouse_id,
        MoveNamespaceRequest {
            destination: ns_ident(&["dst2", "src2"]),
            force: false,
        },
        ctx.clone(),
        RequestMetadata::new_unauthenticated(),
    )
    .await
    .unwrap_err();
    assert_eq!(err.error.code, 403, "expected forbidden, got {err:?}");
}

/// Under a layout that renders one directory per namespace level, re-parenting would leave
/// later-created children physically outside the moved namespace, so the move is refused.
#[lakekeeper_storage_postgres::db_test]
async fn test_move_namespace_refused_for_hierarchy_deriving_storage_layout(pool: PgPool) {
    use lakekeeper::service::storage::{
        MemoryProfile, StorageProfile, storage_layout::StorageLayout,
    };

    let mut profile = MemoryProfile::default();
    profile.settings.storage_layout = Some(
        StorageLayout::try_new_full("{name}-{uuid}".to_string(), "{uuid}".to_string()).unwrap(),
    );
    let storage_profile: StorageProfile = profile.into();

    let (ctx, warehouse_resp) = SetupTestCatalog::builder()
        .pool(pool.clone())
        .storage_profile(storage_profile)
        .authorizer(AllowAllAuthorizer::default())
        .number_of_warehouses(1)
        .build()
        .setup()
        .await;
    let warehouse_id = warehouse_resp.warehouse_id;

    create_ns(&ctx, warehouse_id, &["p1"]).await;
    create_ns(&ctx, warehouse_id, &["p2"]).await;
    let movable = create_ns(&ctx, warehouse_id, &["p1", "movable"]).await;

    let err = ApiServer::move_namespace(
        movable,
        warehouse_id,
        MoveNamespaceRequest {
            destination: ns_ident(&["p2", "movable"]),
            force: false,
        },
        ctx.clone(),
        RequestMetadata::new_unauthenticated(),
    )
    .await
    .unwrap_err();
    assert_eq!(err.error.code, 400, "expected bad request, got {err:?}");
    assert_eq!(err.error.r#type, "StorageLayoutForbidsNamespaceMove");
}

/// The restriction above keys on whether the namespace is re-parented. A destination that spells an
/// ancestor with different casing re-parents nothing — the parent is matched case-insensitively and
/// two collation-equal paths cannot both exist, so it names the same parent row. Comparing the
/// paths byte-wise would report a re-parent and reject a request that changes nothing, and only on
/// hierarchy-deriving layouts, so the same request would behave differently per warehouse.
#[lakekeeper_storage_postgres::db_test]
async fn test_move_namespace_ancestor_case_only_allowed_on_hierarchy_deriving_layout(pool: PgPool) {
    use lakekeeper::service::storage::{
        MemoryProfile, StorageProfile, storage_layout::StorageLayout,
    };

    let mut profile = MemoryProfile::default();
    profile.settings.storage_layout = Some(
        StorageLayout::try_new_full("{name}-{uuid}".to_string(), "{uuid}".to_string()).unwrap(),
    );
    let storage_profile: StorageProfile = profile.into();

    let (ctx, warehouse_resp) = SetupTestCatalog::builder()
        .pool(pool.clone())
        .storage_profile(storage_profile)
        .authorizer(AllowAllAuthorizer::default())
        .number_of_warehouses(1)
        .build()
        .setup()
        .await;
    let warehouse_id = warehouse_resp.warehouse_id;

    create_ns(&ctx, warehouse_id, &["p1"]).await;
    let movable = create_ns(&ctx, warehouse_id, &["p1", "movable"]).await;

    let response = ApiServer::move_namespace(
        movable,
        warehouse_id,
        MoveNamespaceRequest {
            destination: ns_ident(&["P1", "movable"]),
            force: false,
        },
        ctx.clone(),
        RequestMetadata::new_unauthenticated(),
    )
    .await
    .expect("an ancestor-case-only destination re-parents nothing and must not be refused");

    assert_eq!(
        response.namespace,
        ns_ident(&["p1", "movable"]),
        "the stored path must be unchanged, with the parent's own casing"
    );

    // A genuine rename on the same layout is still refused when the template contains `{name}`.
    let err = ApiServer::move_namespace(
        movable,
        warehouse_id,
        MoveNamespaceRequest {
            destination: ns_ident(&["p1", "renamed"]),
            force: false,
        },
        ctx.clone(),
        RequestMetadata::new_unauthenticated(),
    )
    .await
    .unwrap_err();
    assert_eq!(err.error.r#type, "StorageLayoutForbidsNamespaceMove");
}

/// The default layout emits no namespace directories at all, so the restriction above must
/// not fire for it — otherwise the feature would be unusable on ordinary warehouses.
#[lakekeeper_storage_postgres::db_test]
async fn test_move_namespace_allowed_for_default_storage_layout(pool: PgPool) {
    let (ctx, warehouse_id) = move_test_ctx(pool, AllowAllAuthorizer::default()).await;
    create_ns(&ctx, warehouse_id, &["q1"]).await;
    create_ns(&ctx, warehouse_id, &["q2"]).await;
    let movable = create_ns(&ctx, warehouse_id, &["q1", "movable"]).await;

    ApiServer::move_namespace(
        movable,
        warehouse_id,
        MoveNamespaceRequest {
            destination: ns_ident(&["q2", "movable"]),
            force: false,
        },
        ctx.clone(),
        RequestMetadata::new_unauthenticated(),
    )
    .await
    .expect("the default (flat) layout must not block moves");
}

/// Tables belong to their namespace by id, so a move must not disturb them: the table stays
/// loadable and is listed under the namespace's new path, and the old path stops resolving.
/// This is what makes the single `UPDATE` in the storage layer sufficient.
#[lakekeeper_storage_postgres::db_test]
async fn test_move_namespace_keeps_contained_tables_reachable(pool: PgPool) {
    use iceberg::TableIdent;
    use lakekeeper::api::iceberg::{
        types::PageToken,
        v1::{
            ListTablesQuery, Prefix, TableParameters,
            tables::{LoadTableRequest, LoadTableResultOrNotModified, TablesService as _},
        },
    };

    let (ctx, test_warehouse) = lakekeeper_integration_tests::setup_simple(
        pool.clone(),
        memory_io_profile(),
        None,
        AllowAllAuthorizer::default(),
        lakekeeper::api::management::v1::warehouse::TabularDeleteProfile::Hard {},
        None,
    )
    .await;
    let warehouse_id = test_warehouse.warehouse_id;
    let prefix = warehouse_id.to_string();

    // A top-level namespace holding one table, plus a destination parent.
    lakekeeper_integration_tests::create_ns(ctx.clone(), prefix.clone(), "movable".to_string())
        .await;
    lakekeeper_integration_tests::create_ns(ctx.clone(), prefix.clone(), "newroot".to_string())
        .await;
    lakekeeper_integration_tests::create_table(ctx.clone(), &prefix, "movable", "tbl", false)
        .await
        .unwrap();

    let movable_id = PostgresBackend::get_namespace_cache_aware(
        warehouse_id,
        ns_ident(&["movable"]),
        CachePolicy::Skip,
        ctx.v1_state.catalog.clone(),
    )
    .await
    .unwrap()
    .unwrap()
    .namespace_id();

    ApiServer::move_namespace(
        movable_id,
        warehouse_id,
        MoveNamespaceRequest {
            destination: ns_ident(&["newroot", "movable"]),
            force: false,
        },
        ctx.clone(),
        RequestMetadata::new_unauthenticated(),
    )
    .await
    .unwrap();

    tokio::time::sleep(std::time::Duration::from_millis(100)).await;

    let new_ns = ns_ident(&["newroot", "movable"]);

    // Loadable under the new path.
    let loaded = CatalogServer::load_table(
        TableParameters {
            prefix: Some(Prefix(prefix.clone())),
            table: TableIdent {
                namespace: new_ns.clone(),
                name: "tbl".to_string(),
            },
        },
        LoadTableRequest::builder().build(),
        ctx.clone(),
        random_request_metadata(),
    )
    .await
    .expect("table must remain loadable at the namespace's new path");
    assert!(matches!(
        loaded,
        LoadTableResultOrNotModified::LoadTableResult(_)
    ));

    // Listed under the new path.
    let listed = CatalogServer::list_tables(
        NamespaceParameters {
            prefix: Some(Prefix(prefix.clone())),
            namespace: new_ns,
        },
        ListTablesQuery {
            page_token: PageToken::NotSpecified,
            page_size: None,
            return_uuids: false,
            return_protection_status: false,
        },
        ctx.clone(),
        random_request_metadata(),
    )
    .await
    .unwrap();
    assert_eq!(
        listed.identifiers.len(),
        1,
        "expected exactly the moved table, got {:?}",
        listed.identifiers
    );
    assert_eq!(listed.identifiers[0].name, "tbl");

    // And the pre-move namespace path is gone.
    let stale = CatalogServer::list_tables(
        NamespaceParameters {
            prefix: Some(Prefix(prefix)),
            namespace: ns_ident(&["movable"]),
        },
        ListTablesQuery {
            page_token: PageToken::NotSpecified,
            page_size: None,
            return_uuids: false,
            return_protection_status: false,
        },
        ctx.clone(),
        random_request_metadata(),
    )
    .await;
    assert!(
        stale.is_err(),
        "listing under the pre-move namespace path must fail, got {stale:?}"
    );
}

/// The destination needs grant authority, not just `create`. Blocking only
/// `AcceptMovedNamespace` — leaving `CreateNamespace` allowed — must still refuse the move.
///
/// This is the gate that stops a namespace being populated and granted under a permissive
/// parent and then moved into a subtree where the actor could not have issued those grants.
#[lakekeeper_storage_postgres::db_test]
async fn test_move_namespace_denied_without_grant_authority_at_destination(pool: PgPool) {
    use lakekeeper::service::authz::tests::HidingAuthorizer;

    let authz = HidingAuthorizer::new();
    let (ctx, test_warehouse) = lakekeeper_integration_tests::setup_simple(
        pool.clone(),
        memory_io_profile(),
        None,
        authz.clone(),
        lakekeeper::api::management::v1::warehouse::TabularDeleteProfile::Hard {},
        None,
    )
    .await;
    let warehouse_id = test_warehouse.warehouse_id;

    let source = create_ns(&ctx, warehouse_id, &["src3"]).await;
    create_ns(&ctx, warehouse_id, &["dst3"]).await;

    authz.block_action("namespace:AcceptMovedNamespace");

    let err = ApiServer::move_namespace(
        source,
        warehouse_id,
        MoveNamespaceRequest {
            destination: ns_ident(&["dst3", "src3"]),
            force: false,
        },
        ctx.clone(),
        RequestMetadata::new_unauthenticated(),
    )
    .await
    .unwrap_err();
    assert_eq!(err.error.code, 403, "expected forbidden, got {err:?}");
}

/// Same rule at the warehouse root: a `managed_access` warehouse is equally a destination
/// whose grants are centrally controlled, so moving to the root needs grant authority there.
#[lakekeeper_storage_postgres::db_test]
async fn test_move_namespace_to_root_denied_without_grant_authority(pool: PgPool) {
    use lakekeeper::service::authz::tests::HidingAuthorizer;

    let authz = HidingAuthorizer::new();
    let (ctx, test_warehouse) = lakekeeper_integration_tests::setup_simple(
        pool.clone(),
        memory_io_profile(),
        None,
        authz.clone(),
        lakekeeper::api::management::v1::warehouse::TabularDeleteProfile::Hard {},
        None,
    )
    .await;
    let warehouse_id = test_warehouse.warehouse_id;

    create_ns(&ctx, warehouse_id, &["p4"]).await;
    let movable = create_ns(&ctx, warehouse_id, &["p4", "movable"]).await;

    authz.block_action("warehouse:AcceptMovedNamespace");

    let err = ApiServer::move_namespace(
        movable,
        warehouse_id,
        MoveNamespaceRequest {
            destination: ns_ident(&["movable"]),
            force: false,
        },
        ctx.clone(),
        RequestMetadata::new_unauthenticated(),
    )
    .await
    .unwrap_err();
    assert_eq!(err.error.code, 403, "expected forbidden, got {err:?}");
}

/// An empty `destination` must be a clean 400, not a panic.
///
/// `NamespaceIdent` derives `Deserialize` over a `Vec<String>`, so `{"destination": []}` is
/// accepted by serde. Anything that indexes element 0, such as the reserved-namespace lookup,
/// would panic into a 500 without the empty check.
#[lakekeeper_storage_postgres::db_test]
async fn test_move_namespace_rejects_empty_destination(pool: PgPool) {
    let (ctx, warehouse_id) = move_test_ctx(pool, AllowAllAuthorizer::default()).await;
    let ns = create_ns(&ctx, warehouse_id, &["some_ns"]).await;

    let err = ApiServer::move_namespace(
        ns,
        warehouse_id,
        MoveNamespaceRequest {
            destination: NamespaceIdent::from_vec(vec![]).unwrap_or_else(|_| {
                // If `from_vec` rejects empty, build it the way serde would.
                serde_json::from_str::<NamespaceIdent>("[]").expect("serde accepts an empty ident")
            }),
            force: false,
        },
        ctx.clone(),
        RequestMetadata::new_unauthenticated(),
    )
    .await
    .unwrap_err();

    assert_eq!(err.error.code, 400, "expected bad request, got {err:?}");
    assert_eq!(err.error.r#type, "NamespaceEmpty");
}

/// An empty namespace in a create request must be a clean 400, not a panic.
#[lakekeeper_storage_postgres::db_test]
async fn test_create_namespace_rejects_empty_namespace(pool: PgPool) {
    let (ctx, warehouse_id) = move_test_ctx(pool, AllowAllAuthorizer::default()).await;
    let prefix = lakekeeper::api::iceberg::types::Prefix(warehouse_id.to_string());

    let err = CatalogServer::create_namespace(
        Some(prefix),
        CreateNamespaceRequest {
            namespace: serde_json::from_str::<NamespaceIdent>("[]").unwrap(),
            properties: None,
        },
        ctx.clone(),
        random_request_metadata(),
    )
    .await
    .unwrap_err();

    assert_eq!(err.error.code, 400, "expected bad request, got {err:?}");
    assert_eq!(err.error.r#type, "NamespaceEmpty");
}

/// Create reports the path that was stored, which for a nested namespace can differ from the
/// request: the ancestor segments come from the parent row. That keeps create consistent with
/// `list_namespaces` and `move_namespace`, so a client can diff a listing against what create told
/// it. A read addressed by an explicit path still echoes that path, and this pins both halves —
/// they are deliberately different contracts, not an inconsistency.
#[lakekeeper_storage_postgres::db_test]
async fn test_create_namespace_under_case_variant_parent_reports_stored_path(pool: PgPool) {
    let (ctx, warehouse_id) = move_test_ctx(pool, AllowAllAuthorizer::default()).await;
    let prefix = lakekeeper::api::iceberg::types::Prefix(warehouse_id.to_string());

    for path in [vec!["a"], vec!["a", "B"]] {
        CatalogServer::create_namespace(
            Some(prefix.clone()),
            CreateNamespaceRequest {
                namespace: ns_ident(&path),
                properties: None,
            },
            ctx.clone(),
            random_request_metadata(),
        )
        .await
        .unwrap();
    }

    // Caller spells the parent `a/b`; the stored parent row is `a/B`.
    let created = CatalogServer::create_namespace(
        Some(prefix.clone()),
        CreateNamespaceRequest {
            namespace: ns_ident(&["a", "b", "c"]),
            properties: None,
        },
        ctx.clone(),
        random_request_metadata(),
    )
    .await
    .unwrap();

    assert_eq!(
        created.namespace,
        ns_ident(&["a", "B", "c"]),
        "create must report where the namespace actually is, with the parent's stored casing"
    );

    // A read addressed by an explicit path still echoes that path — a different contract.
    let loaded = CatalogServer::load_namespace_metadata(
        NamespaceParameters {
            prefix: Some(prefix.clone()),
            namespace: ns_ident(&["a", "b", "c"]),
        },
        lakekeeper::api::iceberg::v1::namespace::GetNamespacePropertiesQuery { return_uuid: false },
        ctx.clone(),
        random_request_metadata(),
    )
    .await
    .unwrap();
    assert_eq!(
        loaded.namespace,
        ns_ident(&["a", "b", "c"]),
        "a by-name read echoes the path the caller addressed, unchanged by this fix"
    );

    // An idempotent replay must answer exactly what the first call answered. The replay branch
    // resolves by the caller's path, so without taking the canonical ident it would echo `a/b/c`
    // and the same key would produce two different answers.
    let key =
        lakekeeper::service::idempotency::IdempotencyKey::parse(&uuid::Uuid::now_v7().to_string())
            .unwrap();
    let mut metadata = RequestMetadata::new_unauthenticated();
    metadata.with_idempotency_key(key);

    let first = CatalogServer::create_namespace(
        Some(prefix.clone()),
        CreateNamespaceRequest {
            namespace: ns_ident(&["a", "b", "replayed"]),
            properties: None,
        },
        ctx.clone(),
        metadata.clone(),
    )
    .await
    .unwrap();
    let replay = CatalogServer::create_namespace(
        Some(prefix),
        CreateNamespaceRequest {
            namespace: ns_ident(&["a", "b", "replayed"]),
            properties: None,
        },
        ctx.clone(),
        metadata,
    )
    .await
    .unwrap();

    assert_eq!(first.namespace, ns_ident(&["a", "B", "replayed"]));
    assert_eq!(
        replay.namespace, first.namespace,
        "the replay must report the same path as the first call"
    );
}

/// A new namespace's location is built from the stored names of its ancestors, so it lies under
/// its parent's location whatever spelling the request uses for them.
#[lakekeeper_storage_postgres::db_test]
async fn test_create_namespace_under_case_variant_parent_uses_stored_names_in_location(
    pool: PgPool,
) {
    use lakekeeper::service::storage::{
        MemoryProfile, StorageProfile, storage_layout::StorageLayout,
    };

    let mut profile = MemoryProfile::default();
    profile.settings.storage_layout =
        Some(StorageLayout::try_new_full("{name}".to_string(), "{uuid}".to_string()).unwrap());
    let storage_profile: StorageProfile = profile.into();
    let base = storage_profile.base_location().unwrap();

    let (ctx, warehouse_resp) = SetupTestCatalog::builder()
        .pool(pool.clone())
        .storage_profile(storage_profile)
        .authorizer(AllowAllAuthorizer::default())
        .number_of_warehouses(1)
        .build()
        .setup()
        .await;
    let prefix = lakekeeper::api::iceberg::types::Prefix(warehouse_resp.warehouse_id.to_string());

    let mut locations = Vec::new();
    for path in [&["Sales"][..], &["sales", "EU"], &["SALES", "eu", "Berlin"]] {
        let created = CatalogServer::create_namespace(
            Some(prefix.clone()),
            CreateNamespaceRequest {
                namespace: ns_ident(path),
                properties: None,
            },
            ctx.clone(),
            random_request_metadata(),
        )
        .await
        .unwrap();
        locations.push(created.properties.unwrap()["location"].clone());
    }

    let under_base = |segments: &[&str]| {
        let mut location = base.clone();
        location.extend(segments);
        location.as_str().to_string()
    };
    assert_eq!(
        locations,
        vec![
            under_base(&["Sales"]),
            under_base(&["Sales", "EU"]),
            under_base(&["Sales", "EU", "Berlin"]),
        ]
    );
}

// Concurrent `update_namespace_properties` calls through the handler. Each call changes only
// the keys it names, and its response describes the properties it replaced.

type PropertiesTestCtx = lakekeeper::api::ApiContext<
    lakekeeper::service::State<
        AllowAllAuthorizer,
        PostgresBackend,
        lakekeeper_storage_postgres::SecretsState,
    >,
>;

fn string_map(entries: &[(&str, &str)]) -> HashMap<String, String> {
    entries
        .iter()
        .map(|(k, v)| ((*k).to_string(), (*v).to_string()))
        .collect()
}

/// Send all requests at the same time and return the responses in request order.
async fn update_properties_concurrently(
    ctx: &PropertiesTestCtx,
    warehouse_id: WarehouseId,
    namespace: &NamespaceIdent,
    requests: Vec<UpdateNamespacePropertiesRequest>,
) -> Vec<UpdateNamespacePropertiesResponse> {
    let barrier = Arc::new(tokio::sync::Barrier::new(requests.len()));
    let tasks: Vec<_> = requests
        .into_iter()
        .map(|request| {
            let (ctx, barrier) = (ctx.clone(), barrier.clone());
            let parameters = NamespaceParameters {
                prefix: Some(warehouse_id.to_string().into()),
                namespace: namespace.clone(),
            };
            tokio::spawn(async move {
                barrier.wait().await;
                CatalogServer::<PostgresBackend, _, _>::update_namespace_properties(
                    parameters,
                    request,
                    ctx,
                    random_request_metadata(),
                )
                .await
                .unwrap()
            })
        })
        .collect();
    let mut responses = Vec::with_capacity(tasks.len());
    for task in tasks {
        responses.push(task.await.unwrap());
    }
    responses
}

async fn stored_properties(
    ctx: &PropertiesTestCtx,
    warehouse_id: WarehouseId,
    namespace_id: NamespaceId,
) -> Option<HashMap<String, String>> {
    PostgresBackend::get_namespace_cache_aware(
        warehouse_id,
        namespace_id,
        CachePolicy::Skip,
        ctx.v1_state.catalog.clone(),
    )
    .await
    .unwrap()
    .unwrap()
    .properties()
    .cloned()
}

fn set_request(key: &str) -> UpdateNamespacePropertiesRequest {
    UpdateNamespacePropertiesRequest {
        updates: Some(string_map(&[(key, "1")])),
        removals: None,
    }
}

fn remove_request(key: &str) -> UpdateNamespacePropertiesRequest {
    UpdateNamespacePropertiesRequest {
        updates: None,
        removals: Some(vec![key.to_string()]),
    }
}

fn expected_response(
    updated: &[&str],
    removed: &[&str],
    missing: &[&str],
) -> UpdateNamespacePropertiesResponse {
    let strings = |keys: &[&str]| keys.iter().map(ToString::to_string).collect::<Vec<_>>();
    UpdateNamespacePropertiesResponse {
        updated: strings(updated),
        removed: strings(removed),
        missing: (!missing.is_empty()).then(|| strings(missing)),
    }
}

#[lakekeeper_storage_postgres::db_test]
async fn test_concurrent_property_updates_keep_every_key(pool: PgPool) {
    let (ctx, warehouse_id) = move_test_ctx(pool, AllowAllAuthorizer::default()).await;
    let namespace = ns_ident(&["concurrent_updates"]);
    let properties = string_map(&[("seed", "0")]);
    let namespace_id =
        create_ns_with_properties(&ctx, warehouse_id, &namespace, Some(properties)).await;

    let keys: Vec<String> = (0..20).map(|i| format!("k{i:02}")).collect();
    let requests = keys.iter().map(|k| set_request(k)).collect();
    let responses = update_properties_concurrently(&ctx, warehouse_id, &namespace, requests).await;

    for (key, response) in keys.iter().zip(responses) {
        assert_eq!(response, expected_response(&[key.as_str()], &[], &[]));
    }
    let mut expected = string_map(&[("seed", "0")]);
    expected.extend(keys.iter().map(|k| (k.clone(), "1".to_string())));
    assert_eq!(
        stored_properties(&ctx, warehouse_id, namespace_id).await,
        Some(expected)
    );
}

#[lakekeeper_storage_postgres::db_test]
async fn test_concurrent_property_removals_and_updates_all_apply(pool: PgPool) {
    let (ctx, warehouse_id) = move_test_ctx(pool, AllowAllAuthorizer::default()).await;
    let namespace = ns_ident(&["removals_and_updates"]);
    let removed: Vec<String> = (0..10).map(|i| format!("r{i:02}")).collect();
    let added: Vec<String> = (0..10).map(|i| format!("a{i:02}")).collect();
    let properties = removed
        .iter()
        .map(|k| (k.clone(), "0".to_string()))
        .collect();
    let namespace_id =
        create_ns_with_properties(&ctx, warehouse_id, &namespace, Some(properties)).await;

    // Each removal races an update of another key.
    let requests = removed
        .iter()
        .zip(&added)
        .flat_map(|(r, a)| [remove_request(r), set_request(a)])
        .collect();
    let responses = update_properties_concurrently(&ctx, warehouse_id, &namespace, requests).await;

    let expected_responses: Vec<_> = removed
        .iter()
        .zip(&added)
        .flat_map(|(r, a)| {
            [
                expected_response(&[], &[r.as_str()], &[]),
                expected_response(&[a.as_str()], &[], &[]),
            ]
        })
        .collect();
    assert_eq!(responses, expected_responses);
    let expected = added.iter().map(|k| (k.clone(), "1".to_string())).collect();
    assert_eq!(
        stored_properties(&ctx, warehouse_id, namespace_id).await,
        Some(expected)
    );
}

/// Each response is computed from the properties its own update replaced.
#[lakekeeper_storage_postgres::db_test]
async fn test_concurrent_removals_of_one_key_report_it_removed_once(pool: PgPool) {
    let (ctx, warehouse_id) = move_test_ctx(pool, AllowAllAuthorizer::default()).await;
    let namespace = ns_ident(&["concurrent_removals"]);
    let properties = string_map(&[("seed", "0")]);
    let namespace_id =
        create_ns_with_properties(&ctx, warehouse_id, &namespace, Some(properties)).await;

    let requests = (0..10).map(|_| remove_request("seed")).collect();
    let responses = update_properties_concurrently(&ctx, warehouse_id, &namespace, requests).await;

    let removed = responses
        .iter()
        .filter(|r| **r == expected_response(&[], &["seed"], &[]))
        .count();
    let missing = responses
        .iter()
        .filter(|r| **r == expected_response(&[], &[], &["seed"]))
        .count();
    assert_eq!((removed, missing), (1, 9));
    // An empty map is read back as no properties.
    assert_eq!(
        stored_properties(&ctx, warehouse_id, namespace_id).await,
        None
    );
}
