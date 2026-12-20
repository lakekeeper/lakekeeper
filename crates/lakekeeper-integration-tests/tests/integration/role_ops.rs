use lakekeeper::{
    ProjectId,
    api::{
        RequestMetadata, RequestMetadataTestBuilder,
        iceberg::v1::PaginationQuery,
        management::v1::{
            ApiServer,
            role::{
                CreateRoleRequest, DeleteRoleQuery, Service as _, UpdateRoleRequest,
                UpdateRoleSourceSystemRequest,
            },
            role_membership::{
                AddRoleMembersRequest, ListMembersQuery, ListRolesPageQuery, RoleMemberRef,
                RoleMemberType, Service as _,
            },
            user::{UserLastUpdatedWith, UserType},
        },
    },
    service::{
        ArcProjectId, CachePolicy, CatalogCreateRoleRequest, CatalogGrantOps as _,
        CatalogListRolesByIdFilter, CatalogRoleAssignmentOps, CatalogRoleOps, CatalogStore, RoleId,
        RoleProviderId, RoleSourceId, SYSTEM_ROLE_PROVIDER_ID, SystemRoleSeederCap, SystemRoleSpec,
        Transaction, UserId, UserUpsertMode, WriteTransaction,
        authz::{AllowAllAuthorizer, GrantResource, GrantSpec, UserOrRoleId},
        cache_invalidation::CacheKey,
        events::{AuthorizationFailureReason, EventListener},
        role_cache::ROLE_CACHE,
    },
};
use lakekeeper_integration_tests::{
    CapturingAuthzListener, SetupTestCatalog, memory_io_profile, random_request_metadata,
};
use lakekeeper_storage_postgres::{
    PostgresBackend,
    test_utils::{change, committed_changes},
};
use sqlx::PgPool;

fn request_metadata_with_project(project_id: &ProjectId) -> RequestMetadata {
    RequestMetadataTestBuilder::builder()
        .project_id(Some(project_id.clone().into()))
        .build()
}

fn make_provider() -> RoleProviderId {
    RoleProviderId::try_new("lakekeeper").unwrap()
}

fn make_source_id(s: &str) -> RoleSourceId {
    RoleSourceId::try_new(s).unwrap()
}

/// Create a role directly via `PostgresBackend` (no events fired, no cache update).
async fn db_create_role(
    ctx: &lakekeeper::api::ApiContext<
        lakekeeper::service::State<
            AllowAllAuthorizer,
            PostgresBackend,
            lakekeeper_storage_postgres::SecretsState,
        >,
    >,
    project_id: &ProjectId,
    role_name: &str,
    source_id: &str,
) -> std::sync::Arc<lakekeeper::service::Role> {
    let provider_id = make_provider();
    let sid = make_source_id(source_id);
    let role_id = RoleId::new_random();

    let mut tx =
        <PostgresBackend as CatalogStore>::Transaction::begin_write(ctx.v1_state.catalog.clone())
            .await
            .unwrap();
    let role = PostgresBackend::create_role(
        project_id,
        CatalogCreateRoleRequest::builder()
            .role_id(role_id)
            .role_name(role_name)
            .source_id(&sid)
            .provider_id(&provider_id)
            .build(),
        tx.transaction(),
    )
    .await
    .unwrap();
    tx.commit().await.unwrap();
    role
}

// ==================== Basic CRUD tests ====================

/// Test basic role creation via `PostgresBackend`
#[lakekeeper_storage_postgres::db_test]
async fn test_create_role(pool: PgPool) {
    let (ctx, warehouse_resp) = SetupTestCatalog::builder()
        .pool(pool.clone())
        .storage_profile(memory_io_profile())
        .authorizer(AllowAllAuthorizer::default())
        .number_of_warehouses(1)
        .build()
        .setup()
        .await;

    let role = db_create_role(&ctx, &warehouse_resp.project_id, "my-role", "src-create").await;

    assert_eq!(role.name(), "my-role");
    assert_eq!(*role.project_id(), *warehouse_resp.project_id);
    assert_eq!(*role.version, 0);
}

/// Test `list_roles` returns the created role
#[lakekeeper_storage_postgres::db_test]
async fn test_list_roles(pool: PgPool) {
    let (ctx, warehouse_resp) = SetupTestCatalog::builder()
        .pool(pool.clone())
        .storage_profile(memory_io_profile())
        .authorizer(AllowAllAuthorizer::default())
        .number_of_warehouses(1)
        .build()
        .setup()
        .await;

    let role = db_create_role(&ctx, &warehouse_resp.project_id, "list-role", "src-list").await;
    let project_id = warehouse_resp.project_id.clone();

    let result = PostgresBackend::list_roles(
        project_id.clone(),
        CatalogListRolesByIdFilter::builder().build(),
        PaginationQuery::new_with_page_size(100),
        ctx.v1_state.catalog.clone(),
    )
    .await
    .unwrap();

    assert!(result.roles.iter().any(|r| r.id() == role.id()));
}

/// Test `delete_role` removes the role
#[lakekeeper_storage_postgres::db_test]
async fn test_delete_role(pool: PgPool) {
    let (ctx, warehouse_resp) = SetupTestCatalog::builder()
        .pool(pool.clone())
        .storage_profile(memory_io_profile())
        .authorizer(AllowAllAuthorizer::default())
        .number_of_warehouses(1)
        .build()
        .setup()
        .await;

    let role = db_create_role(&ctx, &warehouse_resp.project_id, "del-role", "src-del").await;
    let role_id = role.id();

    let mut tx = WriteTransaction::<PostgresBackend>::begin(ctx.v1_state.catalog.clone())
        .await
        .unwrap();
    PostgresBackend::delete_role(&warehouse_resp.project_id, role_id, &mut tx)
        .await
        .unwrap();
    tx.commit().await.unwrap();

    let err = PostgresBackend::get_role_by_id(
        &warehouse_resp.project_id,
        role_id,
        ctx.v1_state.catalog.clone(),
    )
    .await
    .unwrap_err();

    assert!(matches!(
        err,
        lakekeeper::service::GetRoleInProjectError::RoleIdNotFoundInProject(_)
    ));
}

/// Test `update_role` changes the name and increments version
#[lakekeeper_storage_postgres::db_test]
async fn test_update_role(pool: PgPool) {
    let (ctx, warehouse_resp) = SetupTestCatalog::builder()
        .pool(pool.clone())
        .storage_profile(memory_io_profile())
        .authorizer(AllowAllAuthorizer::default())
        .number_of_warehouses(1)
        .build()
        .setup()
        .await;

    let role = db_create_role(&ctx, &warehouse_resp.project_id, "upd-role", "src-upd").await;
    let original_version = *role.version;

    let mut tx = WriteTransaction::<PostgresBackend>::begin(ctx.v1_state.catalog.clone())
        .await
        .unwrap();
    let updated = PostgresBackend::update_role(
        &warehouse_resp.project_id,
        role.id(),
        "upd-role-v2",
        Some("new desc"),
        &mut tx,
    )
    .await
    .unwrap();
    tx.commit().await.unwrap();

    assert_eq!(updated.name(), "upd-role-v2");
    assert_eq!(updated.description.as_deref(), Some("new desc"));
    assert_eq!(*updated.version, original_version + 1);
}

// ==================== Cache population tests ====================

/// Test that `get_role_by_id` populates `ROLE_CACHE`
#[lakekeeper_storage_postgres::db_test]
async fn test_role_cache_populated_by_get_id(pool: PgPool) {
    let (ctx, warehouse_resp) = SetupTestCatalog::builder()
        .pool(pool.clone())
        .storage_profile(memory_io_profile())
        .authorizer(AllowAllAuthorizer::default())
        .number_of_warehouses(1)
        .build()
        .setup()
        .await;

    let role = db_create_role(
        &ctx,
        &warehouse_resp.project_id,
        "cache-get",
        "src-cache-get",
    )
    .await;
    let role_id = role.id();

    // Clear cache
    ROLE_CACHE.invalidate(&role_id).await;
    assert!(ROLE_CACHE.get(&role_id).await.is_none());

    // get_role_by_id should populate cache
    let fetched = PostgresBackend::get_role_by_id(
        &warehouse_resp.project_id,
        role_id,
        ctx.v1_state.catalog.clone(),
    )
    .await
    .unwrap();
    assert_eq!(fetched.id(), role_id);

    // Cache should now have the entry
    let cached = ROLE_CACHE.get(&role_id).await;
    assert!(cached.is_some());
    assert_eq!(cached.unwrap().id(), role_id);

    // Second call should hit cache (same result)
    let fetched2 = PostgresBackend::get_role_by_id(
        &warehouse_resp.project_id,
        role_id,
        ctx.v1_state.catalog.clone(),
    )
    .await
    .unwrap();
    assert_eq!(fetched2.id(), role_id);
    assert_eq!(fetched2.name(), fetched.name());
}

/// Test that `get_role_by_ident` populates `ROLE_CACHE`
#[lakekeeper_storage_postgres::db_test]
async fn test_role_cache_populated_by_get_ident(pool: PgPool) {
    let (ctx, warehouse_resp) = SetupTestCatalog::builder()
        .pool(pool.clone())
        .storage_profile(memory_io_profile())
        .authorizer(AllowAllAuthorizer::default())
        .number_of_warehouses(1)
        .build()
        .setup()
        .await;

    let role = db_create_role(
        &ctx,
        &warehouse_resp.project_id,
        "ident-role",
        "src-ident-get",
    )
    .await;
    let role_id = role.id();

    // Clear cache
    ROLE_CACHE.invalidate(&role_id).await;
    assert!(ROLE_CACHE.get(&role_id).await.is_none());

    let project_id: ArcProjectId = warehouse_resp.project_id.clone();

    // get_role_by_ident should populate ROLE_CACHE (and IDENT_TO_ID_CACHE internally)
    let fetched = PostgresBackend::get_role_by_ident(
        project_id.clone(),
        role.ident_arc(),
        ctx.v1_state.catalog.clone(),
    )
    .await
    .unwrap();
    assert_eq!(fetched.id(), role_id);

    // Primary cache should now have the entry
    let cached = ROLE_CACHE.get(&role_id).await;
    assert!(cached.is_some());
    assert_eq!(cached.unwrap().id(), role_id);
}

/// Test that `get_role_by_ident` returns stale data from cache when DB is updated
#[lakekeeper_storage_postgres::db_test]
async fn test_get_role_by_ident_uses_cache(pool: PgPool) {
    let (ctx, warehouse_resp) = SetupTestCatalog::builder()
        .pool(pool.clone())
        .storage_profile(memory_io_profile())
        .authorizer(AllowAllAuthorizer::default())
        .number_of_warehouses(1)
        .build()
        .setup()
        .await;

    let role = db_create_role(
        &ctx,
        &warehouse_resp.project_id,
        "ident-cache",
        "src-ident-cache",
    )
    .await;
    let project_id: ArcProjectId = warehouse_resp.project_id.clone();

    // Populate cache via get_role_by_ident
    let v1 = PostgresBackend::get_role_by_ident(
        project_id.clone(),
        role.ident_arc(),
        ctx.v1_state.catalog.clone(),
    )
    .await
    .unwrap();
    assert_eq!(v1.name(), "ident-cache");

    // Another instance renames the role; this instance keeps its cached entry.
    let mut tx = WriteTransaction::<PostgresBackend>::begin(ctx.v1_state.catalog.clone())
        .await
        .unwrap();
    PostgresBackend::update_role(
        &warehouse_resp.project_id,
        role.id(),
        "ident-cache-v2",
        None,
        &mut tx,
    )
    .await
    .unwrap();
    tx.commit_as_another_instance().await.unwrap();

    // get_role_by_ident should still return stale cached data
    let v2 = PostgresBackend::get_role_by_ident(
        project_id.clone(),
        role.ident_arc(),
        ctx.v1_state.catalog.clone(),
    )
    .await
    .unwrap();
    assert_eq!(v2.name(), "ident-cache");
    assert_eq!(*v2.version, 0);
}

// ==================== CachePolicy tests ====================

/// Test `CachePolicy::Use` returns stale data and
/// `CachePolicy::RequireMinimumVersion` fetches fresh
#[lakekeeper_storage_postgres::db_test]
async fn test_cache_respects_min_version(pool: PgPool) {
    let (ctx, warehouse_resp) = SetupTestCatalog::builder()
        .pool(pool.clone())
        .storage_profile(memory_io_profile())
        .authorizer(AllowAllAuthorizer::default())
        .number_of_warehouses(1)
        .build()
        .setup()
        .await;

    let role = db_create_role(&ctx, &warehouse_resp.project_id, "ver-role", "src-ver").await;

    // First get — populates cache
    let v0 = PostgresBackend::get_role_by_id(
        &warehouse_resp.project_id,
        role.id(),
        ctx.v1_state.catalog.clone(),
    )
    .await
    .unwrap();
    let original_version = *v0.version;

    // Another instance updates the role; this instance keeps its cached entry.
    let mut tx = WriteTransaction::<PostgresBackend>::begin(ctx.v1_state.catalog.clone())
        .await
        .unwrap();
    PostgresBackend::update_role(
        &warehouse_resp.project_id,
        role.id(),
        "ver-role-updated",
        None,
        &mut tx,
    )
    .await
    .unwrap();
    tx.commit_as_another_instance().await.unwrap();

    // CachePolicy::Use — should return stale cached data
    let stale = PostgresBackend::get_role_by_id_cache_aware(
        &warehouse_resp.project_id,
        role.id(),
        CachePolicy::Use,
        ctx.v1_state.catalog.clone(),
    )
    .await
    .unwrap();
    assert_eq!(*stale.version, original_version);
    assert_eq!(stale.name(), "ver-role");

    // CachePolicy::RequireMinimumVersion — should fetch fresh data
    let fresh = PostgresBackend::get_role_by_id_cache_aware(
        &warehouse_resp.project_id,
        role.id(),
        CachePolicy::RequireMinimumVersion(original_version + 1),
        ctx.v1_state.catalog.clone(),
    )
    .await
    .unwrap();
    assert_eq!(*fresh.version, original_version + 1);
    assert_eq!(fresh.name(), "ver-role-updated");
}

/// Test `CachePolicy::Skip` bypasses cache read but still re-populates cache after DB fetch
#[lakekeeper_storage_postgres::db_test]
async fn test_cache_policy_skip_bypasses_cache(pool: PgPool) {
    let (ctx, warehouse_resp) = SetupTestCatalog::builder()
        .pool(pool.clone())
        .storage_profile(memory_io_profile())
        .authorizer(AllowAllAuthorizer::default())
        .number_of_warehouses(1)
        .build()
        .setup()
        .await;

    let role = db_create_role(&ctx, &warehouse_resp.project_id, "skip-role", "src-skip").await;

    // Populate cache
    let original = PostgresBackend::get_role_by_id(
        &warehouse_resp.project_id,
        role.id(),
        ctx.v1_state.catalog.clone(),
    )
    .await
    .unwrap();

    // Another instance updates the role; this instance keeps its cached entry.
    let mut tx = WriteTransaction::<PostgresBackend>::begin(ctx.v1_state.catalog.clone())
        .await
        .unwrap();
    PostgresBackend::update_role(
        &warehouse_resp.project_id,
        role.id(),
        "skip-role-v2",
        None,
        &mut tx,
    )
    .await
    .unwrap();
    tx.commit_as_another_instance().await.unwrap();

    // CachePolicy::Use returns stale
    let cached = PostgresBackend::get_role_by_id_cache_aware(
        &warehouse_resp.project_id,
        role.id(),
        CachePolicy::Use,
        ctx.v1_state.catalog.clone(),
    )
    .await
    .unwrap();
    assert_eq!(cached.version, original.version);

    // CachePolicy::Skip goes to DB and re-populates cache with fresh data
    let fresh = PostgresBackend::get_role_by_id_cache_aware(
        &warehouse_resp.project_id,
        role.id(),
        CachePolicy::Skip,
        ctx.v1_state.catalog.clone(),
    )
    .await
    .unwrap();
    assert_eq!(*fresh.version, *original.version + 1);
    assert_eq!(fresh.name(), "skip-role-v2");

    // After Skip, CachePolicy::Use should now return the fresh cached data
    let now_fresh = PostgresBackend::get_role_by_id_cache_aware(
        &warehouse_resp.project_id,
        role.id(),
        CachePolicy::Use,
        ctx.v1_state.catalog.clone(),
    )
    .await
    .unwrap();
    assert_eq!(*now_fresh.version, *original.version + 1);
    assert_eq!(now_fresh.name(), "skip-role-v2");
}

// ==================== List from cache tests ====================

/// Test that `list_roles` with `role_ids` filter serves results from cache on second call
#[lakekeeper_storage_postgres::db_test]
async fn test_list_roles_with_role_ids_served_from_cache(pool: PgPool) {
    let (ctx, warehouse_resp) = SetupTestCatalog::builder()
        .pool(pool.clone())
        .storage_profile(memory_io_profile())
        .authorizer(AllowAllAuthorizer::default())
        .number_of_warehouses(1)
        .build()
        .setup()
        .await;

    let role1 = db_create_role(&ctx, &warehouse_resp.project_id, "list-cache-1", "src-lc1").await;
    let role2 = db_create_role(&ctx, &warehouse_resp.project_id, "list-cache-2", "src-lc2").await;
    let role_ids = [role1.id(), role2.id()];

    let project_id: ArcProjectId = warehouse_resp.project_id.clone();

    // Clear cache entries
    ROLE_CACHE.invalidate(&role1.id()).await;
    ROLE_CACHE.invalidate(&role2.id()).await;

    // First call — goes to DB, populates cache
    let result1 = PostgresBackend::list_roles(
        project_id.clone(),
        CatalogListRolesByIdFilter::builder()
            .role_ids(Some(&role_ids))
            .build(),
        PaginationQuery::new_with_page_size(100),
        ctx.v1_state.catalog.clone(),
    )
    .await
    .unwrap();
    assert_eq!(result1.roles.len(), 2);

    // Both should now be in cache
    assert!(ROLE_CACHE.get(&role1.id()).await.is_some());
    assert!(ROLE_CACHE.get(&role2.id()).await.is_some());

    // Update one role in DB without updating cache
    let mut tx = WriteTransaction::<PostgresBackend>::begin(ctx.v1_state.catalog.clone())
        .await
        .unwrap();
    PostgresBackend::update_role(
        &warehouse_resp.project_id,
        role1.id(),
        "list-cache-1-updated",
        None,
        &mut tx,
    )
    .await
    .unwrap();
    tx.commit_as_another_instance().await.unwrap();

    // Second call — should be served from cache (stale data)
    let result2 = PostgresBackend::list_roles(
        project_id.clone(),
        CatalogListRolesByIdFilter::builder()
            .role_ids(Some(&role_ids))
            .build(),
        PaginationQuery::new_with_page_size(100),
        ctx.v1_state.catalog.clone(),
    )
    .await
    .unwrap();

    // Should still see old name from cache
    let r1_cached = result2.roles.iter().find(|r| r.id() == role1.id()).unwrap();
    assert_eq!(r1_cached.name(), "list-cache-1");
}

/// Test `list_roles_across_projects` with `role_ids` filter populates cache
#[lakekeeper_storage_postgres::db_test]
async fn test_list_roles_across_projects_cache_populated(pool: PgPool) {
    let (ctx, warehouse_resp) = SetupTestCatalog::builder()
        .pool(pool.clone())
        .storage_profile(memory_io_profile())
        .authorizer(AllowAllAuthorizer::default())
        .number_of_warehouses(1)
        .build()
        .setup()
        .await;

    let role = db_create_role(&ctx, &warehouse_resp.project_id, "cross-proj", "src-cross").await;

    ROLE_CACHE.invalidate(&role.id()).await;
    assert!(ROLE_CACHE.get(&role.id()).await.is_none());

    let role_ids = [role.id()];
    let result = PostgresBackend::list_roles_across_projects(
        CatalogListRolesByIdFilter::builder()
            .role_ids(Some(&role_ids))
            .build(),
        PaginationQuery::new_with_page_size(100),
        ctx.v1_state.catalog.clone(),
    )
    .await
    .unwrap();

    assert_eq!(result.roles.len(), 1);
    assert!(ROLE_CACHE.get(&role.id()).await.is_some());
}

// ==================== API event-driven cache tests ====================

/// Test that `ApiServer::update_role` fires an event that updates the cache
#[lakekeeper_storage_postgres::db_test]
async fn test_cache_updated_on_api_update(pool: PgPool) {
    let (ctx, warehouse_resp) = SetupTestCatalog::builder()
        .pool(pool.clone())
        .storage_profile(memory_io_profile())
        .authorizer(AllowAllAuthorizer::default())
        .number_of_warehouses(1)
        .build()
        .setup()
        .await;

    // Create via API (fires create event → populates cache)
    let created = ApiServer::create_role(
        CreateRoleRequest {
            name: "api-upd-role".to_string(),
            description: None,
            project_id: Some((*warehouse_resp.project_id).clone()),
            provider_id: None,
            source_id: None,
        },
        ctx.clone(),
        random_request_metadata(),
    )
    .await
    .unwrap();

    let role_id = created.id;

    // Give the async event handler time to run
    tokio::time::sleep(std::time::Duration::from_millis(50)).await;

    // Cache should be populated
    let before = ROLE_CACHE.get(&role_id).await;
    assert!(before.is_some());
    let before_version = *before.unwrap().version;

    // Update via ApiServer (fires update event → cache updated)
    ApiServer::update_role(
        ctx.clone(),
        request_metadata_with_project(&warehouse_resp.project_id),
        role_id,
        UpdateRoleRequest {
            name: "api-upd-role-v2".to_string(),
            description: Some("updated".to_string()),
        },
    )
    .await
    .unwrap();

    // Give the async event handler time to run
    tokio::time::sleep(std::time::Duration::from_millis(50)).await;

    // Cache should now contain the updated role
    let after = ROLE_CACHE.get(&role_id).await;
    assert!(after.is_some());
    let after_role = after.unwrap();
    assert_eq!(after_role.name(), "api-upd-role-v2");
    assert_eq!(*after_role.version, before_version + 1);
}

/// `ApiServer::delete_role` evicts the deleted role from the cache
#[lakekeeper_storage_postgres::db_test]
async fn test_cache_invalidated_on_api_delete(pool: PgPool) {
    let (ctx, warehouse_resp) = SetupTestCatalog::builder()
        .pool(pool.clone())
        .storage_profile(memory_io_profile())
        .authorizer(AllowAllAuthorizer::default())
        .number_of_warehouses(1)
        .build()
        .setup()
        .await;

    // Create via API (fires create event → populates cache)
    let created = ApiServer::create_role(
        CreateRoleRequest {
            name: "api-del-role".to_string(),
            description: None,
            project_id: Some((*warehouse_resp.project_id).clone()),
            provider_id: None,
            source_id: None,
        },
        ctx.clone(),
        random_request_metadata(),
    )
    .await
    .unwrap();

    let role_id = created.id;

    // Give the async event handler time to run
    tokio::time::sleep(std::time::Duration::from_millis(50)).await;

    // Verify cache is populated
    assert!(ROLE_CACHE.get(&role_id).await.is_some());

    // Also populate IDENT_TO_ID_CACHE by doing a get_role_by_ident
    let project_id: ArcProjectId = warehouse_resp.project_id.clone();
    let ident = ROLE_CACHE.get(&role_id).await.unwrap().ident_arc();
    PostgresBackend::get_role_by_ident(
        project_id.clone(),
        ident.clone(),
        ctx.v1_state.catalog.clone(),
    )
    .await
    .unwrap();

    // Delete via ApiServer; the commit evicts the role
    ApiServer::delete_role(
        ctx.clone(),
        request_metadata_with_project(&warehouse_resp.project_id),
        role_id,
        DeleteRoleQuery::default(),
    )
    .await
    .unwrap();

    // Give the async event handler time to run
    tokio::time::sleep(std::time::Duration::from_millis(50)).await;

    // Primary cache should be empty
    assert!(ROLE_CACHE.get(&role_id).await.is_none());

    // After eviction, get_role_by_ident should return not-found (goes to DB, role deleted)
    let result =
        PostgresBackend::get_role_by_ident(project_id, ident, ctx.v1_state.catalog.clone()).await;
    assert!(result.is_err());
}

/// Test that invalidating `ROLE_CACHE` cascades to the secondary ident-to-id cache,
/// so subsequent `get_role_by_ident` lookups re-fetch from DB rather than serving a
/// stale ident mapping.
#[lakekeeper_storage_postgres::db_test]
async fn test_cache_eviction_invalidates_ident_lookup(pool: PgPool) {
    let (ctx, warehouse_resp) = SetupTestCatalog::builder()
        .pool(pool.clone())
        .storage_profile(memory_io_profile())
        .authorizer(AllowAllAuthorizer::default())
        .number_of_warehouses(1)
        .build()
        .setup()
        .await;

    let role = db_create_role(&ctx, &warehouse_resp.project_id, "evict-role", "src-evict").await;
    let project_id: ArcProjectId = warehouse_resp.project_id.clone();
    let ident = role.ident_arc();

    // Populate both caches via get_role_by_ident
    let v1 = PostgresBackend::get_role_by_ident(
        project_id.clone(),
        ident.clone(),
        ctx.v1_state.catalog.clone(),
    )
    .await
    .unwrap();
    assert_eq!(*v1.version, 0);

    // Update name in DB (version bumped to 1)
    let mut tx = WriteTransaction::<PostgresBackend>::begin(ctx.v1_state.catalog.clone())
        .await
        .unwrap();
    PostgresBackend::update_role(
        &warehouse_resp.project_id,
        role.id(),
        "evict-role-v2",
        None,
        &mut tx,
    )
    .await
    .unwrap();
    tx.commit().await.unwrap();

    // Explicitly invalidate the primary cache entry (simulates eviction)
    lakekeeper::service::role_cache::role_cache_invalidate(role.id()).await;

    // Give the eviction listener time to cascade to IDENT_TO_ID_CACHE
    tokio::time::sleep(tokio::time::Duration::from_millis(100)).await;

    // Primary cache should be empty
    assert!(ROLE_CACHE.get(&role.id()).await.is_none());

    // get_role_by_ident should now go to DB (both caches are clear) and return fresh
    let v2 = PostgresBackend::get_role_by_ident(
        project_id.clone(),
        ident.clone(),
        ctx.v1_state.catalog.clone(),
    )
    .await
    .unwrap();
    assert_eq!(*v2.version, 1);
    assert_eq!(v2.name(), "evict-role-v2");
}

/// Test that `get_role_by_id_across_projects` populates `ROLE_CACHE`
#[lakekeeper_storage_postgres::db_test]
async fn test_role_cache_populated_by_get_across_projects(pool: PgPool) {
    let (ctx, warehouse_resp) = SetupTestCatalog::builder()
        .pool(pool.clone())
        .storage_profile(memory_io_profile())
        .authorizer(AllowAllAuthorizer::default())
        .number_of_warehouses(1)
        .build()
        .setup()
        .await;

    let role = db_create_role(
        &ctx,
        &warehouse_resp.project_id,
        "cross-proj-get",
        "src-cpg",
    )
    .await;

    // Clear cache
    ROLE_CACHE.invalidate(&role.id()).await;
    assert!(ROLE_CACHE.get(&role.id()).await.is_none());

    // get_role_by_id_across_projects should populate cache
    let fetched =
        PostgresBackend::get_role_by_id_across_projects(role.id(), ctx.v1_state.catalog.clone())
            .await
            .unwrap();
    assert_eq!(fetched.id(), role.id());

    // Cache should now have the entry
    assert!(ROLE_CACHE.get(&role.id()).await.is_some());
}

/// Test `list_roles` with `role_ids` and `source_ids` filters applies post-cache filtering
#[lakekeeper_storage_postgres::db_test]
async fn test_list_roles_cache_source_id_filter(pool: PgPool) {
    let (ctx, warehouse_resp) = SetupTestCatalog::builder()
        .pool(pool.clone())
        .storage_profile(memory_io_profile())
        .authorizer(AllowAllAuthorizer::default())
        .number_of_warehouses(1)
        .build()
        .setup()
        .await;

    let role_a = db_create_role(
        &ctx,
        &warehouse_resp.project_id,
        "flt-role-a",
        "src-filter-a",
    )
    .await;
    let role_b = db_create_role(
        &ctx,
        &warehouse_resp.project_id,
        "flt-role-b",
        "src-filter-b",
    )
    .await;
    let role_ids = [role_a.id(), role_b.id()];
    let project_id: ArcProjectId = warehouse_resp.project_id.clone();

    // Populate cache via first list call
    PostgresBackend::list_roles(
        project_id.clone(),
        CatalogListRolesByIdFilter::builder()
            .role_ids(Some(&role_ids))
            .build(),
        PaginationQuery::new_with_page_size(100),
        ctx.v1_state.catalog.clone(),
    )
    .await
    .unwrap();

    // Both roles should be in cache now
    assert!(ROLE_CACHE.get(&role_a.id()).await.is_some());
    assert!(ROLE_CACHE.get(&role_b.id()).await.is_some());

    // List with role_ids + source_id filter — cache should apply the filter
    let src_a = make_source_id("src-filter-a");
    let src_a_ref: &RoleSourceId = &src_a;
    let result = PostgresBackend::list_roles(
        project_id.clone(),
        CatalogListRolesByIdFilter::builder()
            .role_ids(Some(&role_ids))
            .source_ids(Some(&[src_a_ref]))
            .build(),
        PaginationQuery::new_with_page_size(100),
        ctx.v1_state.catalog.clone(),
    )
    .await
    .unwrap();

    // Only role_a matches the source_id filter
    assert_eq!(result.roles.len(), 1);
    assert_eq!(result.roles[0].id(), role_a.id());
}

// ==================== System role rejection tests ====================

/// `create_role` rejects requests with `provider_id = "system"`, recorded as the
/// request's one denial.
#[lakekeeper_storage_postgres::db_test]
async fn test_create_role_rejects_system_provider_id(pool: PgPool) {
    let (ctx, warehouse_resp) = SetupTestCatalog::builder()
        .pool(pool.clone())
        .storage_profile(memory_io_profile())
        .authorizer(AllowAllAuthorizer::default())
        .number_of_warehouses(1)
        .build()
        .setup()
        .await;
    let listener = std::sync::Arc::new(CapturingAuthzListener::default());
    ctx.v1_state
        .events
        .append(listener.clone() as std::sync::Arc<dyn EventListener>)
        .await;

    let err = ApiServer::create_role(
        CreateRoleRequest {
            name: "my-attempted-system-role".to_string(),
            description: None,
            project_id: Some((*warehouse_resp.project_id).clone()),
            provider_id: Some((*SYSTEM_ROLE_PROVIDER_ID).clone()),
            source_id: Some("custom-admin".parse().unwrap()),
        },
        ctx.clone(),
        random_request_metadata(),
    )
    .await
    .unwrap_err();

    assert_eq!(err.error.r#type, "RoleProviderIdReserved");
    assert_eq!(err.error.code, http::StatusCode::BAD_REQUEST.as_u16());
    assert_eq!(listener.settled_counts(0, 1).await, (0, 1));
}

/// A caller who may not create roles is refused by the authorizer before the
/// provider guard runs, so a reserved `provider_id` reveals nothing to them.
#[lakekeeper_storage_postgres::db_test]
async fn test_create_role_authz_denial_precedes_provider_guard(pool: PgPool) {
    use lakekeeper::service::authz::tests::HidingAuthorizer;

    let authorizer = HidingAuthorizer::new();
    authorizer.block_action("project:CreateRole");
    let (ctx, warehouse_resp) = SetupTestCatalog::builder()
        .pool(pool.clone())
        .storage_profile(memory_io_profile())
        .authorizer(authorizer)
        .number_of_warehouses(1)
        .build()
        .setup()
        .await;
    let listener = std::sync::Arc::new(CapturingAuthzListener::default());
    ctx.v1_state
        .events
        .append(listener.clone() as std::sync::Arc<dyn EventListener>)
        .await;

    let err = ApiServer::create_role(
        create_request(
            &warehouse_resp.project_id,
            "my-attempted-system-role",
            Some(("system", "custom-admin")),
        ),
        ctx.clone(),
        random_request_metadata(),
    )
    .await
    .unwrap_err();

    assert_eq!(err.error.code, http::StatusCode::FORBIDDEN.as_u16());
    assert_ne!(err.error.r#type, "RoleProviderIdReserved");
    assert_eq!(listener.settled_counts(0, 1).await, (0, 1));
}

/// Create a system role directly via the catalog layer (bypasses the
/// `reject_role_provider_target` API guard). Used as fixture by tests that need
/// an existing system row to verify the immutability guards.
async fn seed_test_system_role(
    ctx: &lakekeeper::api::ApiContext<
        lakekeeper::service::State<
            AllowAllAuthorizer,
            PostgresBackend,
            lakekeeper_storage_postgres::SecretsState,
        >,
    >,
    project_id: &ProjectId,
    source_id: &str,
) -> RoleId {
    let source: RoleSourceId = source_id.parse().unwrap();
    let name = format!("Test {source_id}");
    let request = CatalogCreateRoleRequest::builder()
        .role_id(RoleId::new_random())
        .role_name(&name)
        .source_id(&source)
        .provider_id(&SYSTEM_ROLE_PROVIDER_ID)
        .build();
    let mut tx =
        <PostgresBackend as CatalogStore>::Transaction::begin_write(ctx.v1_state.catalog.clone())
            .await
            .unwrap();
    let created = PostgresBackend::create_roles(project_id, vec![request], tx.transaction())
        .await
        .unwrap();
    tx.commit().await.unwrap();
    created[0].id()
}

/// `delete_role` rejects a system role with `SystemRoleImmutable`.
#[lakekeeper_storage_postgres::db_test]
async fn test_delete_role_rejects_system_role(pool: PgPool) {
    let (ctx, warehouse_resp) = SetupTestCatalog::builder()
        .pool(pool.clone())
        .storage_profile(memory_io_profile())
        .authorizer(AllowAllAuthorizer::default())
        .number_of_warehouses(1)
        .build()
        .setup()
        .await;

    let role_id = seed_test_system_role(&ctx, &warehouse_resp.project_id, "test_admin").await;

    let err = ApiServer::delete_role(
        ctx.clone(),
        request_metadata_with_project(&warehouse_resp.project_id),
        role_id,
        DeleteRoleQuery::default(),
    )
    .await
    .unwrap_err();

    assert_eq!(err.error.r#type, "SystemRoleImmutable");
    assert_eq!(err.error.code, http::StatusCode::BAD_REQUEST.as_u16());

    // Row is still present.
    let still_there = PostgresBackend::get_role_by_id(
        &warehouse_resp.project_id,
        role_id,
        ctx.v1_state.catalog.clone(),
    )
    .await
    .unwrap();
    assert_eq!(still_there.id(), role_id);
}

/// `update_role` rejects a system role with `SystemRoleImmutable`.
#[lakekeeper_storage_postgres::db_test]
async fn test_update_role_rejects_system_role(pool: PgPool) {
    let (ctx, warehouse_resp) = SetupTestCatalog::builder()
        .pool(pool.clone())
        .storage_profile(memory_io_profile())
        .authorizer(AllowAllAuthorizer::default())
        .number_of_warehouses(1)
        .build()
        .setup()
        .await;

    let role_id = seed_test_system_role(&ctx, &warehouse_resp.project_id, "test_admin").await;

    let err = ApiServer::update_role(
        ctx.clone(),
        request_metadata_with_project(&warehouse_resp.project_id),
        role_id,
        UpdateRoleRequest {
            name: "Renamed".to_string(),
            description: Some("nope".to_string()),
        },
    )
    .await
    .unwrap_err();

    assert_eq!(err.error.r#type, "SystemRoleImmutable");
    assert_eq!(err.error.code, http::StatusCode::BAD_REQUEST.as_u16());
}

/// `update_role_source_system` rejects when the target role is a system role.
#[lakekeeper_storage_postgres::db_test]
async fn test_update_role_source_system_rejects_system_target(pool: PgPool) {
    let (ctx, warehouse_resp) = SetupTestCatalog::builder()
        .pool(pool.clone())
        .storage_profile(memory_io_profile())
        .authorizer(AllowAllAuthorizer::default())
        .number_of_warehouses(1)
        .build()
        .setup()
        .await;

    let role_id = seed_test_system_role(&ctx, &warehouse_resp.project_id, "test_admin").await;

    let err = ApiServer::update_role_source_system(
        ctx.clone(),
        request_metadata_with_project(&warehouse_resp.project_id),
        role_id,
        UpdateRoleSourceSystemRequest {
            provider_id: "oidc".parse().unwrap(),
            source_id: "moved-out".parse().unwrap(),
        },
    )
    .await
    .unwrap_err();

    assert_eq!(err.error.r#type, "SystemRoleImmutable");
}

/// `update_role_source_system` rejects when the *new* `provider_id` is `system`.
#[lakekeeper_storage_postgres::db_test]
async fn test_update_role_source_system_rejects_system_provider(pool: PgPool) {
    let (ctx, warehouse_resp) = SetupTestCatalog::builder()
        .pool(pool.clone())
        .storage_profile(memory_io_profile())
        .authorizer(AllowAllAuthorizer::default())
        .number_of_warehouses(1)
        .build()
        .setup()
        .await;

    // Create a customer role that we'll try to rebind into the system namespace.
    let role = db_create_role(
        &ctx,
        &warehouse_resp.project_id,
        "customer-role",
        "src-customer",
    )
    .await;

    let err = ApiServer::update_role_source_system(
        ctx.clone(),
        request_metadata_with_project(&warehouse_resp.project_id),
        role.id(),
        UpdateRoleSourceSystemRequest {
            provider_id: (*SYSTEM_ROLE_PROVIDER_ID).clone(),
            source_id: "smuggled".parse().unwrap(),
        },
    )
    .await
    .unwrap_err();

    assert_eq!(err.error.r#type, "RoleProviderIdReserved");
}

/// The `Role` API response surfaces a system role's identity via
/// `provider-id = "system"`. Customer-created roles default to
/// `provider-id = "lakekeeper"`.
#[lakekeeper_storage_postgres::db_test]
async fn test_role_response_provider_id_distinguishes_system_from_customer(pool: PgPool) {
    let (ctx, warehouse_resp) = SetupTestCatalog::builder()
        .pool(pool.clone())
        .storage_profile(memory_io_profile())
        .authorizer(AllowAllAuthorizer::default())
        .number_of_warehouses(1)
        .build()
        .setup()
        .await;

    // Customer role via the API: defaults to provider-id = "lakekeeper".
    let customer = ApiServer::create_role(
        CreateRoleRequest {
            name: "my-customer-role".to_string(),
            description: None,
            project_id: Some((*warehouse_resp.project_id).clone()),
            provider_id: None,
            source_id: None,
        },
        ctx.clone(),
        random_request_metadata(),
    )
    .await
    .unwrap();
    assert_eq!(customer.provider_id.as_str(), "lakekeeper");

    // System role seeded via the catalog (bypassing the API guard):
    // provider-id = "system".
    let system_role_id =
        seed_test_system_role(&ctx, &warehouse_resp.project_id, "example_role").await;
    let role = ApiServer::get_role(
        ctx.clone(),
        request_metadata_with_project(&warehouse_resp.project_id),
        system_role_id,
    )
    .await
    .unwrap();
    assert_eq!(role.provider_id.as_str(), "system");
    assert_eq!(role.source_id.as_str(), "example_role");
}

fn system_role_spec(source_id: &'static str, name: &'static str) -> SystemRoleSpec {
    SystemRoleSpec {
        source_id: RoleSourceId::try_new(source_id).unwrap(),
        name,
        description: "test system role",
    }
}

/// `upsert_system_roles` inserts new specs and refreshes only the rows that
/// actually changed, and records those roles as changed. The same call twice in a
/// row returns an empty Vec and records nothing.
#[lakekeeper_storage_postgres::db_test]
async fn test_upsert_system_roles_via_trait(pool: PgPool) {
    let (ctx, warehouse_resp) = SetupTestCatalog::builder()
        .pool(pool.clone())
        .storage_profile(memory_io_profile())
        .authorizer(AllowAllAuthorizer::default())
        .number_of_warehouses(1)
        .build()
        .setup()
        .await;
    let project_id = &warehouse_resp.project_id;
    let cap = SystemRoleSeederCap::for_storage_backend_seeding();
    let upsert = |specs: Vec<SystemRoleSpec>| {
        let catalog = ctx.v1_state.catalog.clone();
        let pool = pool.clone();
        async move {
            let mut tx = WriteTransaction::<PostgresBackend>::begin(catalog)
                .await
                .unwrap();
            let roles = PostgresBackend::upsert_system_roles(project_id, &specs, cap, &mut tx)
                .await
                .unwrap();
            (roles, committed_changes(tx, &pool).await)
        }
    };

    // First call: inserts both rows.
    let (inserted, inserted_changes) = upsert(vec![
        system_role_spec("svc_admin", "Service Admin"),
        system_role_spec("svc_user", "Service User"),
    ])
    .await;
    // Second call with identical specs: no-op upsert, empty Vec.
    let (nochange, nochange_changes) = upsert(vec![
        system_role_spec("svc_admin", "Service Admin"),
        system_role_spec("svc_user", "Service User"),
    ])
    .await;
    // Third call with one changed name: only the changed row is returned.
    let (changed, changed_changes) = upsert(vec![
        SystemRoleSpec {
            source_id: RoleSourceId::try_new("svc_admin").unwrap(),
            name: "Renamed Admin",
            description: "test system role",
        },
        system_role_spec("svc_user", "Service User"),
    ])
    .await;

    assert_eq!(inserted.len(), 2);
    assert_eq!(
        inserted_changes,
        vec![change(
            "role",
            &[&inserted[0].id.to_string(), &inserted[1].id.to_string()]
        )]
    );
    assert_eq!(nochange.len(), 0, "idempotent re-seed must be a no-op");
    assert_eq!(nochange_changes, Vec::new());
    assert_eq!(changed.len(), 1);
    assert_eq!(changed[0].name, "Renamed Admin");
    assert_eq!(changed[0].ident.source_id().as_str(), "svc_admin");
    assert_eq!(
        changed_changes,
        vec![change("role", &[&changed[0].id.to_string()])]
    );
}

/// `delete_system_roles` removes rows by `source_id`, records them, every user's
/// assignments and the ancestor sets as changed, and is idempotent: a second call
/// returns an empty Vec and records nothing.
#[lakekeeper_storage_postgres::db_test]
async fn test_delete_system_roles_via_trait(pool: PgPool) {
    let (ctx, warehouse_resp) = SetupTestCatalog::builder()
        .pool(pool.clone())
        .storage_profile(memory_io_profile())
        .authorizer(AllowAllAuthorizer::default())
        .number_of_warehouses(1)
        .build()
        .setup()
        .await;
    let project_id = &warehouse_resp.project_id;
    let cap = SystemRoleSeederCap::for_storage_backend_seeding();
    let begin = || WriteTransaction::<PostgresBackend>::begin(ctx.v1_state.catalog.clone());

    // Seed one row.
    let mut tx = begin().await.unwrap();
    let seeded = PostgresBackend::upsert_system_roles(
        project_id,
        &[system_role_spec("retired_role", "Retired")],
        cap,
        &mut tx,
    )
    .await
    .unwrap();
    tx.commit().await.unwrap();

    let source_id = RoleSourceId::try_new("retired_role").unwrap();
    let mut tx = begin().await.unwrap();
    let deleted = PostgresBackend::delete_system_roles(project_id, &[&source_id], cap, &mut tx)
        .await
        .unwrap();
    let deleted_changes = committed_changes(tx, &pool).await;
    let mut tx = begin().await.unwrap();
    let again = PostgresBackend::delete_system_roles(project_id, &[&source_id], cap, &mut tx)
        .await
        .unwrap();
    let again_changes = committed_changes(tx, &pool).await;

    assert_eq!(deleted, vec![seeded[0].id]);
    assert_eq!(
        deleted_changes,
        vec![
            change("role", &[&seeded[0].id.to_string()]),
            change("user_assignments", &[]),
            change("role_ancestors", &[]),
        ]
    );
    assert_eq!(again.len(), 0);
    assert_eq!(again_changes, Vec::new());
}

/// Updating, rebinding and deleting a role record the role, and a rebind also the
/// ident it had. A rebind and a delete also record the users holding the role and the
/// ancestor sets.
#[lakekeeper_storage_postgres::db_test]
async fn role_writes_record_their_cache_keys(pool: PgPool) {
    let (ctx, warehouse_resp) = SetupTestCatalog::builder()
        .pool(pool.clone())
        .storage_profile(memory_io_profile())
        .authorizer(AllowAllAuthorizer::default())
        .number_of_warehouses(1)
        .build()
        .setup()
        .await;
    let project_id = &warehouse_resp.project_id;
    let begin = || WriteTransaction::<PostgresBackend>::begin(ctx.v1_state.catalog.clone());
    let source_id = RoleSourceId::try_new("recorded").unwrap();
    let mut tx =
        <PostgresBackend as CatalogStore>::Transaction::begin_write(ctx.v1_state.catalog.clone())
            .await
            .unwrap();
    let role = PostgresBackend::create_role(
        project_id,
        CatalogCreateRoleRequest::builder()
            .role_id(RoleId::new_random())
            .role_name("recorded")
            .source_id(&source_id)
            .provider_id(&make_provider())
            .build(),
        tx.transaction(),
    )
    .await
    .unwrap();
    tx.commit().await.unwrap();
    let alice = UserId::new_unchecked("oidc", "alice");
    let mut tx =
        <PostgresBackend as CatalogStore>::Transaction::begin_write(ctx.v1_state.catalog.clone())
            .await
            .unwrap();
    PostgresBackend::create_or_update_user(
        &alice,
        "Alice",
        None,
        UserLastUpdatedWith::RoleProvider,
        UserType::Human,
        UserUpsertMode::Overwrite,
        tx.transaction(),
    )
    .await
    .unwrap();
    tx.commit().await.unwrap();
    PostgresBackend::add_user_role_assignments_and_invalidate(
        project_id,
        role.id,
        std::slice::from_ref(&alice),
        ctx.v1_state.catalog.clone(),
    )
    .await
    .unwrap();
    let id = role.id.to_string();
    let holder = CacheKey::UserAssignments(alice.clone()).encode();
    let mut logged = Vec::new();

    let mut tx = begin().await.unwrap();
    PostgresBackend::update_role(project_id, role.id, "renamed", None, &mut tx)
        .await
        .unwrap();
    logged.push(committed_changes(tx, &pool).await);

    let mut tx = begin().await.unwrap();
    PostgresBackend::set_role_source_system(
        project_id,
        role.id,
        &UpdateRoleSourceSystemRequest {
            provider_id: make_provider(),
            source_id: RoleSourceId::try_new("rebound").unwrap(),
        },
        &mut tx,
    )
    .await
    .unwrap();
    logged.push(committed_changes(tx, &pool).await);

    let mut tx = begin().await.unwrap();
    let holding = PostgresBackend::delete_role(project_id, role.id, &mut tx)
        .await
        .unwrap();
    logged.push(committed_changes(tx, &pool).await);

    let previous_ident = CacheKey::RoleIdent {
        project_id: (**project_id).clone(),
        ident: (*role.ident).clone(),
    }
    .encode();
    assert_eq!(holding, vec![alice]);
    assert_eq!(
        logged,
        vec![
            vec![change("role", &[&id])],
            vec![
                change("role", &[&id, &previous_ident]),
                change("user_assignments", &[&holder]),
                change("role_ancestors", &[]),
            ],
            vec![
                change("role", &[&id]),
                change("user_assignments", &[&holder]),
                change("role_ancestors", &[]),
            ],
        ]
    );
}

/// `upsert_system_roles` rejects duplicate `source_ids` in a single batch
/// with `RoleSourceIdConflict`. Without this check, Postgres would raise
/// a `cardinality_violation` (`ON CONFLICT DO UPDATE` can't touch the
/// same row twice) and surface it as an opaque backend error.
#[lakekeeper_storage_postgres::db_test]
async fn test_upsert_system_roles_rejects_duplicate_source_ids(pool: PgPool) {
    let (ctx, warehouse_resp) = SetupTestCatalog::builder()
        .pool(pool.clone())
        .storage_profile(memory_io_profile())
        .authorizer(AllowAllAuthorizer::default())
        .number_of_warehouses(1)
        .build()
        .setup()
        .await;
    let project_id = &warehouse_resp.project_id;
    let cap = SystemRoleSeederCap::for_storage_backend_seeding();

    let specs = vec![
        system_role_spec("dup", "First"),
        system_role_spec("dup", "Second"),
    ];
    let mut tx = WriteTransaction::<PostgresBackend>::begin(ctx.v1_state.catalog.clone())
        .await
        .unwrap();
    let err = PostgresBackend::upsert_system_roles(project_id, &specs, cap, &mut tx)
        .await
        .unwrap_err();
    assert!(
        matches!(
            err,
            lakekeeper::service::CreateRoleError::RoleSourceIdConflict(_)
        ),
        "expected RoleSourceIdConflict, got: {err:?}"
    );
}

// ==================== Audit ordering ====================

/// A write that fails *after* authorization succeeded must still record the
/// authorization outcome as a success — the write failure is not an
/// authorization failure.
///
/// The second request is identical to the first, so `require_project_action`
/// passes again while the catalog rejects the duplicate `provider~source_id` —
/// a write failure reachable only once authorization has already been decided.
#[lakekeeper_storage_postgres::db_test]
async fn test_create_role_audits_authz_before_failing_write(pool: PgPool) {
    let (ctx, warehouse_resp) = SetupTestCatalog::builder()
        .pool(pool.clone())
        .storage_profile(memory_io_profile())
        .authorizer(AllowAllAuthorizer::default())
        .number_of_warehouses(1)
        .build()
        .setup()
        .await;

    // Attach after setup so only the two calls below are captured.
    let listener = std::sync::Arc::new(CapturingAuthzListener::default());
    ctx.v1_state
        .events
        .append(listener.clone() as std::sync::Arc<dyn EventListener>)
        .await;

    let request = || CreateRoleRequest {
        name: "audit-order-role".to_string(),
        description: None,
        project_id: Some((*warehouse_resp.project_id).clone()),
        provider_id: Some(make_provider()),
        source_id: Some(make_source_id("src-audit-order")),
    };

    ApiServer::create_role(request(), ctx.clone(), random_request_metadata())
        .await
        .expect("first create succeeds");
    assert_eq!(
        listener.settled_counts(1, 0).await,
        (1, 0),
        "the successful call must be audited exactly once"
    );

    let write_error = ApiServer::create_role(request(), ctx.clone(), random_request_metadata())
        .await
        .expect_err("re-creating the same role must fail");

    assert_eq!(
        listener.settled_counts(2, 0).await,
        (2, 0),
        "the second authorization attempt must be audited as a success even though \
         the write that followed it failed: {write_error:?}"
    );
}

/// Same contract on the update path: renaming onto an existing name is rejected
/// by the write, after `require_role_action` has already allowed the update.
#[lakekeeper_storage_postgres::db_test]
async fn test_update_role_audits_authz_before_failing_write(pool: PgPool) {
    let (ctx, warehouse_resp) = SetupTestCatalog::builder()
        .pool(pool.clone())
        .storage_profile(memory_io_profile())
        .authorizer(AllowAllAuthorizer::default())
        .number_of_warehouses(1)
        .build()
        .setup()
        .await;
    let project_id = &warehouse_resp.project_id;

    db_create_role(&ctx, project_id, "taken-name", "src-taken").await;
    let victim = db_create_role(&ctx, project_id, "renamable", "src-renamable").await;

    // Attach after setup so only the call below is captured.
    let listener = std::sync::Arc::new(CapturingAuthzListener::default());
    ctx.v1_state
        .events
        .append(listener.clone() as std::sync::Arc<dyn EventListener>)
        .await;

    let write_error = ApiServer::update_role(
        ctx.clone(),
        request_metadata_with_project(project_id),
        victim.id,
        UpdateRoleRequest {
            name: "taken-name".to_string(),
            description: None,
        },
    )
    .await
    .expect_err("renaming onto an existing name must fail");

    assert_eq!(
        listener.settled_counts(1, 0).await,
        (1, 0),
        "the authorization attempt must be audited as a success even though the \
         write that followed it failed: {write_error:?}"
    );
}

/// An identity guard refuses a role the authorizer already allowed the action on.
/// That refusal *is* the authorization outcome, so it must be audited as a denial
/// — an `AuthorizationFailedEvent` and no success event — rather than an
/// "allowed" record for a change that never happened.
///
/// Covers all three lifecycle endpoints: the guard lives in `check_role_action`,
/// which they share, so each must produce the same single verdict. Counts are
/// cumulative over one listener, so a stray success event from any step fails the
/// next assertion too.
///
/// The two assertion kinds pin different things. The counts pin the *shape* — one
/// verdict, no stray success — and catch the guard being evaluated after the emit
/// rather than inside the check. The `failure_reasons` assertion pins the *label*:
/// routed through the `DeleteRoleError`/`UpdateRoleError` wrappers these report
/// `InternalCatalogError` ("no verdict was reached"), which is what a deliberate
/// refusal must not say.
#[lakekeeper_storage_postgres::db_test]
async fn test_system_role_lifecycle_guards_audit_as_denials(pool: PgPool) {
    let (ctx, warehouse_resp) = SetupTestCatalog::builder()
        .pool(pool.clone())
        .storage_profile(memory_io_profile())
        .authorizer(AllowAllAuthorizer::default())
        .number_of_warehouses(1)
        .build()
        .setup()
        .await;
    let project_id = &warehouse_resp.project_id;
    // Every call below is refused, so one seeded role serves all three.
    let role_id = seed_test_system_role(&ctx, project_id, "test_admin").await;

    // Attach after setup so only the calls below are captured.
    let listener = std::sync::Arc::new(CapturingAuthzListener::default());
    ctx.v1_state
        .events
        .append(listener.clone() as std::sync::Arc<dyn EventListener>)
        .await;

    let delete_err = ApiServer::delete_role(
        ctx.clone(),
        request_metadata_with_project(project_id),
        role_id,
        DeleteRoleQuery::default(),
    )
    .await
    .unwrap_err();
    assert_eq!(delete_err.error.r#type, "SystemRoleImmutable");
    assert_eq!(
        listener.settled_counts(0, 1).await,
        (0, 1),
        "delete_role: the refusal is the authorization outcome — one denial, no success event"
    );

    let update_err = ApiServer::update_role(
        ctx.clone(),
        request_metadata_with_project(project_id),
        role_id,
        UpdateRoleRequest {
            name: "renamed".to_string(),
            description: None,
        },
    )
    .await
    .unwrap_err();
    assert_eq!(update_err.error.r#type, "SystemRoleImmutable");
    assert_eq!(
        listener.settled_counts(0, 2).await,
        (0, 2),
        "update_role: same guard, same single-denial verdict"
    );

    let rebind_err = ApiServer::update_role_source_system(
        ctx.clone(),
        request_metadata_with_project(project_id),
        role_id,
        UpdateRoleSourceSystemRequest {
            provider_id: make_provider(),
            source_id: make_source_id("rebound"),
        },
    )
    .await
    .unwrap_err();
    assert_eq!(rebind_err.error.r#type, "SystemRoleImmutable");
    assert_eq!(
        listener.settled_counts(0, 3).await,
        (0, 3),
        "update_role_source_system: same guard, same single-denial verdict"
    );

    assert_eq!(
        listener.failure_reasons(),
        vec![lakekeeper::service::events::AuthorizationFailureReason::ActionForbidden; 3],
        "a deliberate refusal is `ActionForbidden`, not an internal-catalog-error non-verdict"
    );
}

/// The other arm of the same guard: a role whose provider namespace is owned by a
/// configured role provider cannot be renamed or rebound, and that refusal is the
/// authorization outcome — a single denial, labelled `ActionForbidden`. Deleting it
/// is allowed: the provider recreates the role on its next sync if the group still
/// exists.
///
/// Needs a non-`AllowAll` authorizer because the deny-set comes from
/// `Authorizer::managed_role_provider_ids`, and needs store-level seeding because
/// `reject_role_provider_target` refuses a managed provider-id on create, so the API
/// cannot produce this state.
#[lakekeeper_storage_postgres::db_test]
async fn test_managed_role_refuses_edits_allows_delete(pool: PgPool) {
    use lakekeeper::service::authz::tests::HidingAuthorizer;

    let provider: RoleProviderId = "corporate-ldap".parse().unwrap();
    let (ctx, warehouse_resp) = SetupTestCatalog::builder()
        .pool(pool.clone())
        .storage_profile(memory_io_profile())
        .authorizer(HidingAuthorizer::new().with_managed_role_providers([provider.clone()]))
        .number_of_warehouses(1)
        .build()
        .setup()
        .await;
    let project_id = &warehouse_resp.project_id;
    let role_id = seed_role(&ctx, project_id, &provider, "ldap-1", "ldap-role").await;

    // Attach after setup so only the calls below are captured.
    let listener = std::sync::Arc::new(CapturingAuthzListener::default());
    ctx.v1_state
        .events
        .append(listener.clone() as std::sync::Arc<dyn EventListener>)
        .await;

    let update_err = ApiServer::update_role(
        ctx.clone(),
        request_metadata_with_project(project_id),
        role_id,
        UpdateRoleRequest {
            name: "renamed".to_string(),
            description: None,
        },
    )
    .await
    .unwrap_err();
    assert_eq!(update_err.error.r#type, "ManagedRoleImmutable");
    assert_eq!(
        listener.settled_counts(0, 1).await,
        (0, 1),
        "a provider-managed role is refused as the authorization outcome — one \
         denial, no success event"
    );

    let rebind_err = ApiServer::update_role_source_system(
        ctx.clone(),
        request_metadata_with_project(project_id),
        role_id,
        UpdateRoleSourceSystemRequest {
            provider_id: make_provider(),
            source_id: make_source_id("rebound"),
        },
    )
    .await
    .unwrap_err();
    assert_eq!(rebind_err.error.r#type, "ManagedRoleImmutable");
    assert_eq!(listener.settled_counts(0, 2).await, (0, 2));
    assert_eq!(
        listener.failure_reasons(),
        vec![lakekeeper::service::events::AuthorizationFailureReason::ActionForbidden; 2],
    );

    // A provider-managed role holding a grant needs `force`, like any other role.
    PostgresBackend::apply_grants(
        &[GrantSpec {
            principal: UserOrRoleId::Role(role_id),
            resource: GrantResource::Warehouse(warehouse_resp.warehouse_id),
            privilege: "get_metadata".to_string(),
        }],
        &[],
        ctx.v1_state.catalog.clone(),
    )
    .await
    .unwrap();
    let delete_err = ApiServer::delete_role(
        ctx.clone(),
        request_metadata_with_project(project_id),
        role_id,
        DeleteRoleQuery::default(),
    )
    .await
    .unwrap_err();
    assert_eq!(delete_err.error.r#type, "RoleHasGrants");
    assert_eq!(listener.settled_counts(1, 2).await, (1, 2));

    ApiServer::delete_role(
        ctx.clone(),
        request_metadata_with_project(project_id),
        role_id,
        DeleteRoleQuery::builder().force().build(),
    )
    .await
    .expect("a provider-managed role can be deleted");
    assert_eq!(listener.settled_counts(2, 2).await, (2, 2));
    assert!(
        PostgresBackend::get_role_by_id(project_id, role_id, ctx.v1_state.catalog.clone())
            .await
            .is_err(),
        "the role row is gone"
    );
}

/// Sync `user_id` in `project_id` for `provider` into one group, straight to the
/// catalog store.
async fn sync_into_group(
    ctx: &lakekeeper::api::ApiContext<
        lakekeeper::service::State<
            impl lakekeeper::service::authz::Authorizer,
            PostgresBackend,
            lakekeeper_storage_postgres::SecretsState,
        >,
    >,
    user_id: &lakekeeper::service::UserId,
    project_id: &ProjectId,
    provider: &RoleProviderId,
    group: &str,
) -> RoleId {
    use lakekeeper::{
        api::management::v1::user::UserLastUpdatedWith,
        service::{
            CatalogRoleAssignmentOps as _, CatalogRoleForAssignment, CatalogUserRoleAssignmentUser,
            RoleIdent, SyncFor,
        },
    };

    let ident = std::sync::Arc::new(RoleIdent::new_unchecked(provider.as_str(), group));
    let user_id = std::sync::Arc::new(user_id.clone());
    let synced = PostgresBackend::sync_user_role_assignments(
        CatalogUserRoleAssignmentUser {
            user_id: &user_id,
            name: None,
            email: None,
            user_type: None,
            updated_with: UserLastUpdatedWith::RoleProvider,
        },
        SyncFor::Caller,
        project_id,
        provider,
        &[CatalogRoleForAssignment {
            ident: &ident,
            name: None,
            description: None,
        }],
        ctx.v1_state.catalog.clone(),
        &ctx.v1_state.events,
    )
    .await
    .unwrap();
    synced
        .assignments
        .roles
        .iter()
        .find(|r| r.project_id.as_ref() == project_id)
        .expect("the synced group is assigned")
        .role_id
}

/// Every `role_assignment_sync` row as `(user_id, project_id, provider_id)`, sorted.
async fn sync_records(pool: &PgPool) -> Vec<(String, String, String)> {
    sqlx::query_as(
        "SELECT user_id, project_id, provider_id FROM role_assignment_sync \
         ORDER BY user_id, project_id, provider_id",
    )
    .fetch_all(pool)
    .await
    .unwrap()
}

/// Deleting a provider-managed role expires its members' sync records for that
/// provider in that project, so the provider re-syncs them on their next request.
/// Their records for other projects and other providers, and the records of users
/// outside the role, stay.
#[lakekeeper_storage_postgres::db_test]
async fn test_delete_provider_role_expires_member_syncs(pool: PgPool) {
    use lakekeeper::service::{
        CatalogRoleAssignmentOps as _, UserId, authz::tests::HidingAuthorizer,
    };

    let provider: RoleProviderId = "corporate-ldap".parse().unwrap();
    let other_provider: RoleProviderId = "corporate-okta".parse().unwrap();
    let (ctx, warehouse_resp) = SetupTestCatalog::builder()
        .pool(pool.clone())
        .storage_profile(memory_io_profile())
        .authorizer(
            HidingAuthorizer::new()
                .with_managed_role_providers([provider.clone(), other_provider.clone()]),
        )
        .number_of_warehouses(1)
        .build()
        .setup()
        .await;
    let project_id = &warehouse_resp.project_id;
    let other_project = ProjectId::new_random();
    let mut tx =
        <PostgresBackend as CatalogStore>::Transaction::begin_write(ctx.v1_state.catalog.clone())
            .await
            .unwrap();
    PostgresBackend::create_project(&other_project, "Other".to_string(), tx.transaction())
        .await
        .unwrap();
    tx.commit().await.unwrap();

    let alice = UserId::new_unchecked("oidc", "alice");
    let bob = UserId::new_unchecked("oidc", "bob");
    let carol = UserId::new_unchecked("oidc", "carol");
    let role_id = sync_into_group(&ctx, &alice, project_id, &provider, "contractors").await;
    sync_into_group(&ctx, &bob, project_id, &provider, "contractors").await;
    sync_into_group(&ctx, &alice, &other_project, &provider, "contractors").await;
    sync_into_group(&ctx, &alice, project_id, &other_provider, "engineering").await;
    sync_into_group(&ctx, &carol, project_id, &provider, "staff").await;
    assert_eq!(sync_records(&pool).await.len(), 5);

    ApiServer::delete_role(
        ctx.clone(),
        request_metadata_with_project(project_id),
        role_id,
        DeleteRoleQuery::default(),
    )
    .await
    .unwrap();

    let p = project_id.to_string();
    let other = other_project.to_string();
    let record = |user: &UserId, project: &str, provider: &RoleProviderId| {
        (user.to_string(), project.to_string(), provider.to_string())
    };
    let mut expected = vec![
        record(&alice, &other, &provider),
        record(&alice, &p, &other_provider),
        record(&carol, &p, &provider),
    ];
    expected.sort();
    assert_eq!(sync_records(&pool).await, expected);

    let after = PostgresBackend::list_role_assignments_for_user(&bob, ctx.v1_state.catalog.clone())
        .await
        .unwrap();
    assert!(after.roles.is_empty());
    assert!(after.provider_sync_times.is_empty());
}

/// Deleting a `lakekeeper` role leaves its members' provider sync records alone.
#[lakekeeper_storage_postgres::db_test]
async fn test_delete_lakekeeper_role_keeps_member_syncs(pool: PgPool) {
    use lakekeeper::service::UserId;

    let provider: RoleProviderId = "corporate-ldap".parse().unwrap();
    let (ctx, warehouse_resp) = SetupTestCatalog::builder()
        .pool(pool.clone())
        .storage_profile(memory_io_profile())
        .authorizer(AllowAllAuthorizer::default())
        .number_of_warehouses(1)
        .build()
        .setup()
        .await;
    let project_id = &warehouse_resp.project_id;
    let alice = UserId::new_unchecked("oidc", "alice");
    sync_into_group(&ctx, &alice, project_id, &provider, "contractors").await;

    let role = db_create_role(&ctx, project_id, "lk-role", "src-lk").await;
    PostgresBackend::add_user_role_assignments_and_invalidate(
        project_id,
        role.id(),
        std::slice::from_ref(&alice),
        ctx.v1_state.catalog.clone(),
    )
    .await
    .unwrap();

    ApiServer::delete_role(
        ctx.clone(),
        request_metadata_with_project(project_id),
        role.id(),
        DeleteRoleQuery::default(),
    )
    .await
    .unwrap();

    assert_eq!(
        sync_records(&pool).await,
        vec![(
            alice.to_string(),
            project_id.to_string(),
            provider.to_string()
        )]
    );
}

/// Under an authorizer with its own grant store, rows in the catalog's grant table
/// confer nothing, so they need no `force`; the delete removes them with the role.
#[lakekeeper_storage_postgres::db_test]
async fn test_delete_role_ignores_catalog_grants_under_own_grant_store(pool: PgPool) {
    use lakekeeper::service::authz::tests::HidingAuthorizer;

    let (ctx, warehouse_resp) = SetupTestCatalog::builder()
        .pool(pool.clone())
        .storage_profile(memory_io_profile())
        .authorizer(HidingAuthorizer::new().with_own_grant_store())
        .number_of_warehouses(1)
        .build()
        .setup()
        .await;
    let project_id = &warehouse_resp.project_id;
    let role_id = seed_role(&ctx, project_id, &make_provider(), "leftover", "leftover").await;
    PostgresBackend::apply_grants(
        &[GrantSpec {
            principal: UserOrRoleId::Role(role_id),
            resource: GrantResource::Warehouse(warehouse_resp.warehouse_id),
            privilege: "get_metadata".to_string(),
        }],
        &[],
        ctx.v1_state.catalog.clone(),
    )
    .await
    .unwrap();

    ApiServer::delete_role(
        ctx.clone(),
        request_metadata_with_project(project_id),
        role_id,
        DeleteRoleQuery::default(),
    )
    .await
    .expect("catalog grant rows do not hold up the delete");
    let remaining: i64 = sqlx::query_scalar("SELECT count(*) FROM grant_assignment")
        .fetch_one(&pool)
        .await
        .unwrap();
    assert_eq!(remaining, 0);
}

// ==================== Provider namespaces the API may manage ====================

type TestCtx<A> = lakekeeper::api::ApiContext<
    lakekeeper::service::State<A, PostgresBackend, lakekeeper_storage_postgres::SecretsState>,
>;

/// Create a role in any namespace directly via `PostgresBackend`, as a provider
/// sync or an older deployment would have left it.
async fn seed_role<A: lakekeeper::service::authz::Authorizer>(
    ctx: &TestCtx<A>,
    project_id: &ProjectId,
    provider_id: &RoleProviderId,
    source_id: &str,
    name: &str,
) -> RoleId {
    let source_id = make_source_id(source_id);
    let mut tx =
        <PostgresBackend as CatalogStore>::Transaction::begin_write(ctx.v1_state.catalog.clone())
            .await
            .unwrap();
    let role = PostgresBackend::create_role(
        project_id,
        CatalogCreateRoleRequest::builder()
            .role_id(RoleId::new_random())
            .role_name(name)
            .source_id(&source_id)
            .provider_id(provider_id)
            .build(),
        tx.transaction(),
    )
    .await
    .unwrap();
    tx.commit().await.unwrap();
    role.id()
}

fn create_request(
    project_id: &ProjectId,
    name: &str,
    provider_and_source: Option<(&str, &str)>,
) -> CreateRoleRequest {
    CreateRoleRequest {
        name: name.to_string(),
        description: None,
        project_id: Some(project_id.clone()),
        provider_id: provider_and_source.map(|(p, _)| p.parse().unwrap()),
        source_id: provider_and_source.map(|(_, s)| make_source_id(s)),
    }
}

/// Under `LakekeeperOnly`, create accepts `lakekeeper` roles only, and every
/// refused provider is recorded as the request's one denial.
#[lakekeeper_storage_postgres::db_test]
async fn test_create_role_lakekeeper_only(pool: PgPool) {
    use lakekeeper::service::authz::{ApiRoleProviders, tests::HidingAuthorizer};

    let (ctx, warehouse_resp) = SetupTestCatalog::builder()
        .pool(pool.clone())
        .storage_profile(memory_io_profile())
        .authorizer(
            HidingAuthorizer::new()
                .with_managed_role_providers(["corporate-ldap".parse().unwrap()])
                .with_api_role_providers(ApiRoleProviders::LakekeeperOnly),
        )
        .number_of_warehouses(1)
        .build()
        .setup()
        .await;
    let project_id = &warehouse_resp.project_id;
    let listener = std::sync::Arc::new(CapturingAuthzListener::default());
    ctx.v1_state
        .events
        .append(listener.clone() as std::sync::Arc<dyn EventListener>)
        .await;

    let defaulted = ApiServer::create_role(
        create_request(project_id, "defaulted", None),
        ctx.clone(),
        random_request_metadata(),
    )
    .await
    .unwrap();
    assert_eq!(defaulted.provider_id, RoleProviderId::lakekeeper());
    assert_eq!(defaulted.source_id.as_str(), defaulted.id.to_string());

    let named = ApiServer::create_role(
        create_request(project_id, "named", Some(("lakekeeper", "analysts"))),
        ctx.clone(),
        random_request_metadata(),
    )
    .await
    .unwrap();
    assert_eq!(named.source_id.as_str(), "analysts");

    for (provider, expected) in [
        ("entra", "RoleProviderNotApiManaged"),
        ("corporate-ldap", "ManagedRoleImmutable"),
        ("system", "RoleProviderIdReserved"),
    ] {
        let err = ApiServer::create_role(
            create_request(project_id, provider, Some((provider, "admins"))),
            ctx.clone(),
            random_request_metadata(),
        )
        .await
        .unwrap_err();
        assert_eq!(err.error.r#type, expected, "provider `{provider}`");
        assert_eq!(err.error.code, http::StatusCode::BAD_REQUEST.as_u16());
    }

    assert_eq!(listener.settled_counts(2, 3).await, (2, 3));
    assert_eq!(
        listener.failure_reasons(),
        vec![lakekeeper::service::events::AuthorizationFailureReason::ActionForbidden; 3],
    );
}

/// The default, `AnyUnmanaged`, keeps namespaces no provider owns writable, so
/// external provisioning can label roles with its own provider id.
#[lakekeeper_storage_postgres::db_test]
async fn test_create_and_rebind_into_unmanaged_namespace_by_default(pool: PgPool) {
    let (ctx, warehouse_resp) = SetupTestCatalog::builder()
        .pool(pool.clone())
        .storage_profile(memory_io_profile())
        .authorizer(AllowAllAuthorizer::default())
        .number_of_warehouses(1)
        .build()
        .setup()
        .await;
    let project_id = &warehouse_resp.project_id;

    let created = ApiServer::create_role(
        create_request(project_id, "external", Some(("entra", "group-1"))),
        ctx.clone(),
        random_request_metadata(),
    )
    .await
    .unwrap();
    assert_eq!(created.provider_id.as_str(), "entra");

    let native = ApiServer::create_role(
        create_request(project_id, "native", None),
        ctx.clone(),
        random_request_metadata(),
    )
    .await
    .unwrap();
    let rebound = ApiServer::update_role_source_system(
        ctx.clone(),
        request_metadata_with_project(project_id),
        native.id,
        UpdateRoleSourceSystemRequest {
            provider_id: "entra".parse().unwrap(),
            source_id: make_source_id("group-2"),
        },
    )
    .await
    .unwrap();
    assert_eq!(rebound.provider_id.as_str(), "entra");
}

/// Under `LakekeeperOnly`, a rebind must start and end in `lakekeeper`. A role left
/// in another namespace can still be renamed and deleted, so it can be cleaned up.
#[lakekeeper_storage_postgres::db_test]
async fn test_rebind_and_cleanup_lakekeeper_only(pool: PgPool) {
    use lakekeeper::service::authz::{ApiRoleProviders, tests::HidingAuthorizer};

    let (ctx, warehouse_resp) = SetupTestCatalog::builder()
        .pool(pool.clone())
        .storage_profile(memory_io_profile())
        .authorizer(
            HidingAuthorizer::new().with_api_role_providers(ApiRoleProviders::LakekeeperOnly),
        )
        .number_of_warehouses(1)
        .build()
        .setup()
        .await;
    let project_id = &warehouse_resp.project_id;
    let listener = std::sync::Arc::new(CapturingAuthzListener::default());
    ctx.v1_state
        .events
        .append(listener.clone() as std::sync::Arc<dyn EventListener>)
        .await;

    let native = seed_role(&ctx, project_id, &make_provider(), "analysts", "analysts").await;
    let err = ApiServer::update_role_source_system(
        ctx.clone(),
        request_metadata_with_project(project_id),
        native,
        UpdateRoleSourceSystemRequest {
            provider_id: "entra".parse().unwrap(),
            source_id: make_source_id("admins"),
        },
    )
    .await
    .unwrap_err();
    assert_eq!(err.error.r#type, "RoleProviderNotApiManaged");

    let renamed = ApiServer::update_role_source_system(
        ctx.clone(),
        request_metadata_with_project(project_id),
        native,
        UpdateRoleSourceSystemRequest {
            provider_id: make_provider(),
            source_id: make_source_id("data-analysts"),
        },
    )
    .await
    .unwrap();
    assert_eq!(renamed.source_id.as_str(), "data-analysts");

    let orphan_provider: RoleProviderId = "retired-ldap".parse().unwrap();
    let orphan = seed_role(&ctx, project_id, &orphan_provider, "admins", "old-admins").await;
    let err = ApiServer::update_role_source_system(
        ctx.clone(),
        request_metadata_with_project(project_id),
        orphan,
        UpdateRoleSourceSystemRequest {
            provider_id: make_provider(),
            source_id: make_source_id("admins"),
        },
    )
    .await
    .unwrap_err();
    assert_eq!(err.error.r#type, "RoleProviderNotApiManaged");
    assert_eq!(listener.settled_counts(1, 2).await, (1, 2));

    ApiServer::update_role(
        ctx.clone(),
        request_metadata_with_project(project_id),
        orphan,
        UpdateRoleRequest {
            name: "retired admins".to_string(),
            description: None,
        },
    )
    .await
    .expect("a role in a namespace nothing syncs can be renamed");
    ApiServer::delete_role(
        ctx.clone(),
        request_metadata_with_project(project_id),
        orphan,
        DeleteRoleQuery::default(),
    )
    .await
    .expect("a role in a namespace nothing syncs can be deleted");
}

/// An error from the authorizer's `create_role` hook reaches the caller with its
/// own status, and the role is rolled back. Authorization had already allowed the
/// request, so it stays the one recorded verdict.
#[lakekeeper_storage_postgres::db_test]
async fn test_create_role_hook_error_passes_through(pool: PgPool) {
    use lakekeeper::service::authz::tests::HidingAuthorizer;

    let (ctx, warehouse_resp) = SetupTestCatalog::builder()
        .pool(pool.clone())
        .storage_profile(memory_io_profile())
        .authorizer(HidingAuthorizer::new().with_create_role_rejection("TestHookRejected"))
        .number_of_warehouses(1)
        .build()
        .setup()
        .await;
    let project_id = &warehouse_resp.project_id;
    let listener = std::sync::Arc::new(CapturingAuthzListener::default());
    ctx.v1_state
        .events
        .append(listener.clone() as std::sync::Arc<dyn EventListener>)
        .await;

    let err = ApiServer::create_role(
        create_request(project_id, "rejected", None),
        ctx.clone(),
        random_request_metadata(),
    )
    .await
    .unwrap_err();
    assert_eq!(err.error.r#type, "TestHookRejected");
    assert_eq!(err.error.code, http::StatusCode::CONFLICT.as_u16());
    assert_eq!(listener.settled_counts(1, 0).await, (1, 0));

    let roles = PostgresBackend::list_roles(
        project_id.clone(),
        CatalogListRolesByIdFilter::builder().build(),
        PaginationQuery::empty(),
        ctx.v1_state.catalog.clone(),
    )
    .await
    .unwrap();
    assert!(
        roles.roles.iter().all(|r| r.name != "rejected"),
        "the role is rolled back"
    );
}

// ==================== Missing, foreign and forbidden roles ====================

/// A route that decides on one role of the request's project.
#[derive(Debug, Clone, Copy)]
enum RoleRoute {
    Get,
    Update,
    Delete,
    UpdateSourceSystem,
    ListMembers,
    AddMembers,
    RemoveMember,
    ListMemberOf,
    ListTransitiveMembers,
    ListTransitiveMemberOf,
}

impl RoleRoute {
    const ALL: [Self; 10] = [
        Self::Get,
        Self::Update,
        Self::Delete,
        Self::UpdateSourceSystem,
        Self::ListMembers,
        Self::AddMembers,
        Self::RemoveMember,
        Self::ListMemberOf,
        Self::ListTransitiveMembers,
        Self::ListTransitiveMemberOf,
    ];

    /// Calls the route on `role_id`, and returns its error.
    async fn error(
        self,
        ctx: &TestCtx<AllowAllAuthorizer>,
        metadata: RequestMetadata,
        role_id: RoleId,
    ) -> iceberg_ext::catalog::rest::ErrorModel {
        let ctx = ctx.clone();
        let members = ListMembersQuery {
            r#type: None,
            page_token: None,
            page_size: None,
        };
        let roles = ListRolesPageQuery {
            page_token: None,
            page_size: None,
        };
        let result = match self {
            Self::Get => ApiServer::get_role(ctx, metadata, role_id).await.map(drop),
            Self::Update => {
                let request = UpdateRoleRequest {
                    name: "renamed".to_string(),
                    description: None,
                };
                ApiServer::update_role(ctx, metadata, role_id, request)
                    .await
                    .map(drop)
            }
            Self::Delete => {
                ApiServer::delete_role(ctx, metadata, role_id, DeleteRoleQuery::default()).await
            }
            Self::UpdateSourceSystem => {
                let request = UpdateRoleSourceSystemRequest {
                    provider_id: make_provider(),
                    source_id: make_source_id("rebound"),
                };
                ApiServer::update_role_source_system(ctx, metadata, role_id, request)
                    .await
                    .map(drop)
            }
            Self::ListMembers => ApiServer::list_role_members(ctx, metadata, role_id, members)
                .await
                .map(drop),
            Self::AddMembers => {
                let request = AddRoleMembersRequest {
                    members: vec![RoleMemberRef::User {
                        id: UserId::new_unchecked("oidc", "alice"),
                    }],
                };
                ApiServer::add_role_members(ctx, metadata, role_id, request)
                    .await
                    .map(drop)
            }
            Self::RemoveMember => {
                let member = "oidc~alice".to_string();
                ApiServer::remove_role_member(ctx, metadata, role_id, RoleMemberType::User, member)
                    .await
            }
            Self::ListMemberOf => ApiServer::list_role_member_of(ctx, metadata, role_id, roles)
                .await
                .map(drop),
            Self::ListTransitiveMembers => {
                ApiServer::list_role_transitive_members(ctx, metadata, role_id, members)
                    .await
                    .map(drop)
            }
            Self::ListTransitiveMemberOf => {
                ApiServer::list_role_transitive_member_of(ctx, metadata, role_id, roles)
                    .await
                    .map(drop)
            }
        };
        result.expect_err("the route must refuse").error
    }
}

/// A role that does not exist, and a role of another project, answer 404
/// `RoleNotFoundInProject` on every route that decides on one role of the request's
/// project, recorded as `resource_not_found`.
#[lakekeeper_storage_postgres::db_test]
async fn a_missing_or_foreign_role_answers_not_found_on_every_role_route(pool: PgPool) {
    let (ctx, warehouse_resp) = SetupTestCatalog::builder()
        .pool(pool.clone())
        .storage_profile(memory_io_profile())
        .authorizer(AllowAllAuthorizer::default())
        .number_of_warehouses(1)
        .build()
        .setup()
        .await;
    let project_id = &warehouse_resp.project_id;
    let role = db_create_role(&ctx, project_id, "analysts", "src-analysts").await;
    let other_project = ProjectId::new_random();

    let listener = std::sync::Arc::new(CapturingAuthzListener::default());
    ctx.v1_state
        .events
        .append(listener.clone() as std::sync::Arc<dyn EventListener>)
        .await;

    let mut denials = 0;
    for route in RoleRoute::ALL {
        let cases: [(&str, &ProjectId, RoleId); 2] = [
            ("missing", project_id, RoleId::new_random()),
            ("of another project", &other_project, role.id),
        ];
        for (case, request_project, role_id) in cases {
            let metadata = request_metadata_with_project(request_project);
            let error = route.error(&ctx, metadata, role_id).await;
            assert_eq!(
                (error.code, error.r#type.as_str()),
                (404, "RoleNotFoundInProject"),
                "{route:?}, {case}"
            );
            denials += 1;
            assert_eq!(
                listener.settled_counts(0, denials).await,
                (0, denials),
                "{route:?}, {case}"
            );
        }
    }
    assert_eq!(
        listener.failure_reasons(),
        vec![AuthorizationFailureReason::ResourceNotFound; 20]
    );
}

/// A caller who may neither see nor update a role gets 403 `RoleActionForbidden` for
/// the update, recorded as `action_forbidden`: a role the caller cannot see answers as
/// one that exists.
#[lakekeeper_storage_postgres::db_test]
async fn a_caller_who_may_neither_see_nor_update_a_role_gets_403(pool: PgPool) {
    use lakekeeper::service::authz::tests::HidingAuthorizer;

    let authz = HidingAuthorizer::new();
    let (ctx, warehouse_resp) = SetupTestCatalog::builder()
        .pool(pool.clone())
        .storage_profile(memory_io_profile())
        .authorizer(authz.clone())
        .number_of_warehouses(1)
        .build()
        .setup()
        .await;
    let project_id = &warehouse_resp.project_id;
    let role_id = seed_role(&ctx, project_id, &make_provider(), "src-hidden", "hidden").await;
    authz.hide(&format!("role:{role_id}"));

    let listener = std::sync::Arc::new(CapturingAuthzListener::default());
    ctx.v1_state
        .events
        .append(listener.clone() as std::sync::Arc<dyn EventListener>)
        .await;

    let request = UpdateRoleRequest {
        name: "renamed".to_string(),
        description: None,
    };
    let error = ApiServer::update_role(
        ctx.clone(),
        request_metadata_with_project(project_id),
        role_id,
        request,
    )
    .await
    .unwrap_err()
    .error;
    assert_eq!(
        (error.code, error.r#type.as_str()),
        (403, "RoleActionForbidden")
    );
    assert_eq!(listener.settled_counts(0, 1).await, (0, 1));
    assert_eq!(
        listener.failure_reasons(),
        [AuthorizationFailureReason::ActionForbidden]
    );
}

/// A role that does not exist answers 404 `RoleIdNotFound` on the metadata route, which
/// reads a role of any project, recorded as `resource_not_found`.
#[lakekeeper_storage_postgres::db_test]
async fn a_missing_role_on_the_metadata_route_is_recorded_as_not_found(pool: PgPool) {
    let (ctx, warehouse_resp) = SetupTestCatalog::builder()
        .pool(pool.clone())
        .storage_profile(memory_io_profile())
        .authorizer(AllowAllAuthorizer::default())
        .number_of_warehouses(1)
        .build()
        .setup()
        .await;
    let project_id = &warehouse_resp.project_id;

    let listener = std::sync::Arc::new(CapturingAuthzListener::default());
    ctx.v1_state
        .events
        .append(listener.clone() as std::sync::Arc<dyn EventListener>)
        .await;

    let error = ApiServer::get_role_metadata(
        ctx.clone(),
        request_metadata_with_project(project_id),
        RoleId::new_random(),
    )
    .await
    .unwrap_err()
    .error;
    assert_eq!((error.code, error.r#type.as_str()), (404, "RoleIdNotFound"));
    assert_eq!(listener.settled_counts(0, 1).await, (0, 1));
    assert_eq!(
        listener.failure_reasons(),
        [AuthorizationFailureReason::ResourceNotFound]
    );
}

/// A failing read of the role answers 503 `CatalogBackendError`, recorded once as
/// `internal_catalog_error`, with each line of the catalog store's stack once.
#[lakekeeper_storage_postgres::db_test]
async fn a_failing_role_read_is_recorded_as_internal_catalog_error(pool: PgPool) {
    let (ctx, warehouse_resp) = SetupTestCatalog::builder()
        .pool(pool.clone())
        .storage_profile(memory_io_profile())
        .authorizer(AllowAllAuthorizer::default())
        .number_of_warehouses(1)
        .build()
        .setup()
        .await;
    let project_id = &warehouse_resp.project_id;

    let listener = std::sync::Arc::new(CapturingAuthzListener::default());
    ctx.v1_state
        .events
        .append(listener.clone() as std::sync::Arc<dyn EventListener>)
        .await;
    pool.close().await;

    let error = ApiServer::get_role(
        ctx.clone(),
        request_metadata_with_project(project_id),
        RoleId::new_random(),
    )
    .await
    .unwrap_err()
    .error;
    assert_eq!(
        (error.code, error.r#type.as_str()),
        (503, "CatalogBackendError")
    );
    assert_eq!(
        error.stack,
        [
            "Error listing Roles catalog",
            "Error getting Role from catalog"
        ]
    );
    assert_eq!(listener.settled_counts(0, 1).await, (0, 1));
    assert_eq!(
        listener.failure_reasons(),
        [AuthorizationFailureReason::InternalCatalogError]
    );
}

/// Several roles by id load in chunks of at most `pagination_size_max` (default 1000): 1001
/// roles in two projects are each found once, keyed by id. A repeated id counts once, and an
/// unknown id is left out.
#[lakekeeper_storage_postgres::db_test]
async fn the_role_helper_finds_every_role_past_one_page(pool: PgPool) {
    let (ctx, warehouse_resp) = SetupTestCatalog::builder()
        .pool(pool.clone())
        .storage_profile(memory_io_profile())
        .authorizer(AllowAllAuthorizer::default())
        .number_of_warehouses(1)
        .build()
        .setup()
        .await;
    let other_project = ProjectId::new_random();
    let provider_id = make_provider();
    let mut tx =
        <PostgresBackend as CatalogStore>::Transaction::begin_write(ctx.v1_state.catalog.clone())
            .await
            .unwrap();
    PostgresBackend::create_project(&other_project, "Other".to_string(), tx.transaction())
        .await
        .unwrap();
    let mut created = Vec::new();
    let project_id: &ProjectId = &warehouse_resp.project_id;
    for (project_id, count) in [(project_id, 600), (&other_project, 401)] {
        let names: Vec<String> = (0..count).map(|i| format!("role-{i}")).collect();
        let source_ids: Vec<RoleSourceId> = names.iter().map(|name| make_source_id(name)).collect();
        let requests = names
            .iter()
            .zip(&source_ids)
            .map(|(name, source_id)| {
                CatalogCreateRoleRequest::builder()
                    .role_id(RoleId::new_random())
                    .role_name(name)
                    .source_id(source_id)
                    .provider_id(&provider_id)
                    .build()
            })
            .collect();
        let roles = PostgresBackend::create_roles(project_id, requests, tx.transaction())
            .await
            .unwrap();
        created.extend(roles.iter().map(|role| role.id));
    }
    tx.commit().await.unwrap();
    assert_eq!(created.len(), 1001);

    let unknown = RoleId::new_random();
    let mut asked = created.clone();
    asked.extend([created[0], created[600], created[1000], unknown]);
    let found =
        PostgresBackend::get_roles_by_ids_across_projects(&asked, ctx.v1_state.catalog.clone())
            .await
            .unwrap();

    assert_eq!(found.len(), created.len());
    assert_eq!(
        found
            .keys()
            .copied()
            .collect::<std::collections::HashSet<_>>(),
        created.iter().copied().collect()
    );
    assert!(found.iter().all(|(id, role)| role.id == *id));
}
