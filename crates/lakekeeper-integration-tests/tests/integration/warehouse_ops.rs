use iceberg_ext::catalog::rest::ErrorModel;
use lakekeeper::{
    ProjectId, SecretId, WarehouseId,
    api::{
        RequestMetadata,
        management::v1::{
            ApiServer, DeleteWarehouseQuery,
            warehouse::{
                CreateWarehouseRequest, RenameWarehouseRequest, Service,
                SetWarehouseManagedByRequest, TabularDeleteProfile,
                UpdateWarehouseCredentialRequest, UpdateWarehouseDeleteProfileRequest,
                UpdateWarehouseFormatVersionPolicyRequest, UpdateWarehouseStorageRequest,
            },
        },
    },
    service::{
        CachePolicy, CatalogCreateWarehouseRequest, CatalogStore, CatalogWarehouseOps, ManagedBy,
        Transaction, UserId, WarehouseStatus, WarehouseVersion, WriteTransaction,
        authz::AllowAllAuthorizer, storage::StorageSettingsPatch, warehouse_cache::WAREHOUSE_CACHE,
    },
};
use lakekeeper_integration_tests::{
    SetupTestCatalog, create_ns, create_s3_test_secret, memory_io_profile, random_request_metadata,
    s3_test_credential, stored_warehouse,
};
use lakekeeper_storage_postgres::{CatalogState, PostgresBackend};
use sqlx::PgPool;
use uuid::Uuid;

/// Test basic warehouse creation
#[lakekeeper_storage_postgres::db_test]
async fn test_create_warehouse(pool: PgPool) {
    let storage_profile = memory_io_profile();
    let (ctx, _) = SetupTestCatalog::builder()
        .pool(pool.clone())
        .storage_profile(storage_profile.clone())
        .authorizer(AllowAllAuthorizer::default())
        .number_of_warehouses(1)
        .build()
        .setup()
        .await;

    let project_id = ProjectId::from(Uuid::nil());
    let mut transaction = WriteTransaction::<PostgresBackend>::begin(ctx.v1_state.catalog.clone())
        .await
        .unwrap();

    // Create warehouse
    let warehouse = PostgresBackend::create_warehouse(
        &project_id,
        CatalogCreateWarehouseRequest::builder()
            .warehouse_name(format!("test-warehouse-{}", Uuid::now_v7()))
            .storage_profile(storage_profile.clone())
            .delete_profile(TabularDeleteProfile::Hard {})
            .build(),
        &mut transaction,
    )
    .await
    .unwrap();

    transaction.commit().await.unwrap();

    // Verify warehouse was created
    assert_eq!(*warehouse.project_id, project_id);
    assert_eq!(warehouse.status, WarehouseStatus::Active);
    assert!(matches!(
        warehouse.tabular_delete_profile,
        TabularDeleteProfile::Hard {}
    ));
    assert_eq!(warehouse.storage_secret_id, None);
    assert!(!warehouse.protected);
}

/// Test creating warehouse with storage secret
#[lakekeeper_storage_postgres::db_test]
async fn test_create_warehouse_with_secret(pool: PgPool) {
    let storage_profile = memory_io_profile();
    let (ctx, _) = SetupTestCatalog::builder()
        .pool(pool.clone())
        .storage_profile(storage_profile.clone())
        .authorizer(AllowAllAuthorizer::default())
        .number_of_warehouses(1)
        .build()
        .setup()
        .await;

    let project_id = ProjectId::from(Uuid::nil());
    let secret_id = SecretId::from(Uuid::now_v7());
    let mut transaction = WriteTransaction::<PostgresBackend>::begin(ctx.v1_state.catalog.clone())
        .await
        .unwrap();

    // Create warehouse with secret
    let warehouse = PostgresBackend::create_warehouse(
        &project_id,
        CatalogCreateWarehouseRequest::builder()
            .warehouse_name(format!("test-warehouse-secret-{}", Uuid::now_v7()))
            .storage_profile(storage_profile.clone())
            .storage_secret_id(Some(secret_id))
            .delete_profile(TabularDeleteProfile::Soft {
                expiration_seconds: chrono::TimeDelta::seconds(86400),
            })
            .build(),
        &mut transaction,
    )
    .await
    .unwrap();

    transaction.commit().await.unwrap();

    assert_eq!(warehouse.storage_secret_id, Some(secret_id));
    assert!(matches!(
        warehouse.tabular_delete_profile,
        TabularDeleteProfile::Soft { .. }
    ));
}

/// Test that creating warehouse with duplicate name fails
#[lakekeeper_storage_postgres::db_test]
async fn test_create_warehouse_duplicate_name(pool: PgPool) {
    let storage_profile = memory_io_profile();
    let (ctx, warehouse_resp) = SetupTestCatalog::builder()
        .pool(pool.clone())
        .storage_profile(storage_profile.clone())
        .authorizer(AllowAllAuthorizer::default())
        .number_of_warehouses(1)
        .build()
        .setup()
        .await;

    let project_id = ProjectId::from(Uuid::nil());
    let mut transaction = WriteTransaction::<PostgresBackend>::begin(ctx.v1_state.catalog.clone())
        .await
        .unwrap();

    // Try to create warehouse with same name
    let result = PostgresBackend::create_warehouse(
        &project_id,
        CatalogCreateWarehouseRequest::builder()
            .warehouse_name(warehouse_resp.warehouse_name.clone())
            .storage_profile(storage_profile.clone())
            .delete_profile(TabularDeleteProfile::Hard {})
            .build(),
        &mut transaction,
    )
    .await;

    assert!(result.is_err());
    let err = result.unwrap_err();
    assert!(matches!(
        err,
        lakekeeper::service::CatalogCreateWarehouseError::WarehouseAlreadyExists(_)
    ));
}

#[lakekeeper_storage_postgres::db_test]
async fn test_get_warehouse_by_id(pool: PgPool) {
    let storage_profile = memory_io_profile();
    let (ctx, warehouse_resp) = SetupTestCatalog::builder()
        .pool(pool.clone())
        .storage_profile(storage_profile.clone())
        .authorizer(AllowAllAuthorizer::default())
        .number_of_warehouses(1)
        .build()
        .setup()
        .await;

    // Get warehouse by ID
    let warehouse = PostgresBackend::get_warehouse_by_id(
        warehouse_resp.warehouse_id,
        WarehouseStatus::active(),
        ctx.v1_state.catalog.clone(),
    )
    .await
    .unwrap();

    assert!(warehouse.is_some());
    let warehouse = warehouse.unwrap();
    assert_eq!(warehouse.warehouse_id, warehouse_resp.warehouse_id);
    assert_eq!(warehouse.name, warehouse_resp.warehouse_name);
}

#[lakekeeper_storage_postgres::db_test]
async fn test_get_warehouse_by_id_not_found(pool: PgPool) {
    let storage_profile = memory_io_profile();
    let (ctx, _) = SetupTestCatalog::builder()
        .pool(pool.clone())
        .storage_profile(storage_profile.clone())
        .authorizer(AllowAllAuthorizer::default())
        .number_of_warehouses(1)
        .build()
        .setup()
        .await;

    let non_existent_id = WarehouseId::new_random();

    // Get warehouse by non-existent ID
    let warehouse = PostgresBackend::get_warehouse_by_id(
        non_existent_id,
        WarehouseStatus::active(),
        ctx.v1_state.catalog.clone(),
    )
    .await
    .unwrap();

    assert!(warehouse.is_none());
}

#[lakekeeper_storage_postgres::db_test]
async fn test_require_warehouse_by_id(pool: PgPool) {
    let storage_profile = memory_io_profile();
    let (ctx, warehouse_resp) = SetupTestCatalog::builder()
        .pool(pool.clone())
        .storage_profile(storage_profile.clone())
        .authorizer(AllowAllAuthorizer::default())
        .number_of_warehouses(1)
        .build()
        .setup()
        .await;

    // Require warehouse (should succeed)
    let warehouse = PostgresBackend::get_warehouse_by_id(
        warehouse_resp.warehouse_id,
        WarehouseStatus::active(),
        ctx.v1_state.catalog.clone(),
    )
    .await
    .unwrap()
    .expect("Warehouse should exist");

    assert_eq!(warehouse.warehouse_id, warehouse_resp.warehouse_id);

    // Require non-existent warehouse (should fail)
    let non_existent_id = WarehouseId::new_random();
    let result = PostgresBackend::get_warehouse_by_id(
        non_existent_id,
        WarehouseStatus::active(),
        ctx.v1_state.catalog.clone(),
    )
    .await
    .unwrap();

    assert!(result.is_none());
}

#[lakekeeper_storage_postgres::db_test]
async fn test_get_warehouse_by_name(pool: PgPool) {
    let storage_profile = memory_io_profile();
    let (ctx, warehouse_resp) = SetupTestCatalog::builder()
        .pool(pool.clone())
        .storage_profile(storage_profile.clone())
        .authorizer(AllowAllAuthorizer::default())
        .number_of_warehouses(1)
        .build()
        .setup()
        .await;

    let project_id = std::sync::Arc::new(ProjectId::from(Uuid::nil()));

    // Get warehouse by name
    let warehouse = PostgresBackend::get_warehouse_by_name(
        &warehouse_resp.warehouse_name,
        &project_id,
        WarehouseStatus::active(),
        ctx.v1_state.catalog.clone(),
    )
    .await
    .unwrap();

    assert!(warehouse.is_some());
    let warehouse = warehouse.unwrap();
    assert_eq!(warehouse.name, warehouse_resp.warehouse_name);
    assert_eq!(warehouse.warehouse_id, warehouse_resp.warehouse_id);
}

#[lakekeeper_storage_postgres::db_test]
async fn test_get_warehouse_by_name_not_found(pool: PgPool) {
    let storage_profile = memory_io_profile();
    let (ctx, _) = SetupTestCatalog::builder()
        .pool(pool.clone())
        .storage_profile(storage_profile.clone())
        .authorizer(AllowAllAuthorizer::default())
        .number_of_warehouses(1)
        .build()
        .setup()
        .await;

    let project_id = std::sync::Arc::new(ProjectId::from(Uuid::nil()));

    // Get warehouse by non-existent name
    let warehouse = PostgresBackend::get_warehouse_by_name(
        "non-existent-warehouse",
        &project_id,
        WarehouseStatus::active(),
        ctx.v1_state.catalog.clone(),
    )
    .await
    .unwrap();

    assert!(warehouse.is_none());
}

#[lakekeeper_storage_postgres::db_test]
async fn test_list_warehouses(pool: PgPool) {
    let storage_profile = memory_io_profile();
    let (ctx, warehouse_resp) = SetupTestCatalog::builder()
        .pool(pool.clone())
        .storage_profile(storage_profile.clone())
        .authorizer(AllowAllAuthorizer::default())
        .number_of_warehouses(3)
        .build()
        .setup()
        .await;

    let project_id = ProjectId::from(Uuid::nil());

    // List all active warehouses
    let warehouses = PostgresBackend::list_warehouses(
        &project_id,
        WarehouseStatus::active(),
        ctx.v1_state.catalog.clone(),
    )
    .await
    .unwrap();

    assert_eq!(warehouses.len(), 3);

    // Verify all warehouses are active
    for warehouse in &warehouses {
        assert_eq!(warehouse.status, WarehouseStatus::Active);
        assert_eq!(*warehouse.project_id, project_id);
    }

    // Verify main warehouse is in the list
    assert!(
        warehouses
            .iter()
            .any(|w| w.warehouse_id == warehouse_resp.warehouse_id)
    );
}

#[lakekeeper_storage_postgres::db_test]
async fn test_list_warehouses_include_inactive(pool: PgPool) {
    let storage_profile = memory_io_profile();
    let (ctx, warehouse_resp) = SetupTestCatalog::builder()
        .pool(pool.clone())
        .storage_profile(storage_profile.clone())
        .authorizer(AllowAllAuthorizer::default())
        .number_of_warehouses(2)
        .build()
        .setup()
        .await;

    let project_id = ProjectId::from(Uuid::nil());

    // Set one warehouse to inactive
    let mut transaction = WriteTransaction::<PostgresBackend>::begin(ctx.v1_state.catalog.clone())
        .await
        .unwrap();
    PostgresBackend::set_warehouse_status(
        warehouse_resp.warehouse_id,
        WarehouseStatus::Inactive,
        &mut transaction,
    )
    .await
    .unwrap();
    transaction.commit().await.unwrap();

    // List only active warehouses
    let active_warehouses = PostgresBackend::list_warehouses(
        &project_id,
        WarehouseStatus::active(),
        ctx.v1_state.catalog.clone(),
    )
    .await
    .unwrap();

    assert_eq!(active_warehouses.len(), 1);
    assert!(
        active_warehouses
            .iter()
            .all(|w| w.status == WarehouseStatus::Active)
    );

    // List all warehouses (active and inactive)
    let all_warehouses = PostgresBackend::list_warehouses(
        &project_id,
        WarehouseStatus::active_and_inactive(),
        ctx.v1_state.catalog.clone(),
    )
    .await
    .unwrap();

    assert_eq!(all_warehouses.len(), 2);
}

#[lakekeeper_storage_postgres::db_test]
async fn test_rename_warehouse_not_found(pool: PgPool) {
    let storage_profile = memory_io_profile();
    let (ctx, _) = SetupTestCatalog::builder()
        .pool(pool.clone())
        .storage_profile(storage_profile.clone())
        .authorizer(AllowAllAuthorizer::default())
        .number_of_warehouses(1)
        .build()
        .setup()
        .await;

    let non_existent_id = WarehouseId::new_random();
    let mut transaction = WriteTransaction::<PostgresBackend>::begin(ctx.v1_state.catalog.clone())
        .await
        .unwrap();

    // Try to rename non-existent warehouse
    let result =
        PostgresBackend::rename_warehouse(non_existent_id, "new-name", &mut transaction).await;

    assert!(result.is_err());
    let err = result.unwrap_err();
    assert!(matches!(
        err,
        lakekeeper::service::CatalogRenameWarehouseError::WarehouseIdNotFound(_)
    ));
}

#[lakekeeper_storage_postgres::db_test]
async fn test_set_warehouse_status(pool: PgPool) {
    let storage_profile = memory_io_profile();
    let (ctx, warehouse_resp) = SetupTestCatalog::builder()
        .pool(pool.clone())
        .storage_profile(storage_profile.clone())
        .authorizer(AllowAllAuthorizer::default())
        .number_of_warehouses(1)
        .build()
        .setup()
        .await;

    let mut transaction = WriteTransaction::<PostgresBackend>::begin(ctx.v1_state.catalog.clone())
        .await
        .unwrap();

    // Set warehouse to inactive
    let updated_warehouse = PostgresBackend::set_warehouse_status(
        warehouse_resp.warehouse_id,
        WarehouseStatus::Inactive,
        &mut transaction,
    )
    .await
    .unwrap();

    transaction.commit().await.unwrap();

    assert_eq!(updated_warehouse.status, WarehouseStatus::Inactive);
    assert_eq!(updated_warehouse.warehouse_id, warehouse_resp.warehouse_id);

    // Verify the status persisted
    let warehouses = PostgresBackend::list_warehouses(
        &updated_warehouse.project_id,
        WarehouseStatus::inactive(),
        ctx.v1_state.catalog.clone(),
    )
    .await
    .unwrap();

    let warehouse = warehouses
        .into_iter()
        .find(|w| w.warehouse_id == warehouse_resp.warehouse_id)
        .unwrap();

    assert_eq!(warehouse.status, WarehouseStatus::Inactive);

    // Verify get respects status
    let warehouse = PostgresBackend::get_warehouse_by_id(
        warehouse_resp.warehouse_id,
        WarehouseStatus::inactive(),
        ctx.v1_state.catalog.clone(),
    )
    .await
    .unwrap()
    .expect("Warehouse should exist");

    assert_eq!(warehouse.status, WarehouseStatus::Inactive);

    let warehouse_none = PostgresBackend::get_warehouse_by_id(
        warehouse_resp.warehouse_id,
        WarehouseStatus::active(),
        ctx.v1_state.catalog.clone(),
    )
    .await
    .unwrap();

    assert!(warehouse_none.is_none());

    let warehouse = PostgresBackend::get_warehouse_by_name(
        &warehouse_resp.warehouse_name,
        &updated_warehouse.project_id,
        WarehouseStatus::active_and_inactive(),
        ctx.v1_state.catalog.clone(),
    )
    .await
    .unwrap()
    .expect("Warehouse should exist");

    assert_eq!(warehouse.status, WarehouseStatus::Inactive);
}

#[lakekeeper_storage_postgres::db_test]
async fn test_set_warehouse_status_reactivate(pool: PgPool) {
    let storage_profile = memory_io_profile();
    let (ctx, warehouse_resp) = SetupTestCatalog::builder()
        .pool(pool.clone())
        .storage_profile(storage_profile.clone())
        .authorizer(AllowAllAuthorizer::default())
        .number_of_warehouses(1)
        .build()
        .setup()
        .await;

    // Set to inactive
    let mut transaction = WriteTransaction::<PostgresBackend>::begin(ctx.v1_state.catalog.clone())
        .await
        .unwrap();
    let inactive_warehouse = PostgresBackend::set_warehouse_status(
        warehouse_resp.warehouse_id,
        WarehouseStatus::Inactive,
        &mut transaction,
    )
    .await
    .unwrap();
    transaction.commit().await.unwrap();
    let version = inactive_warehouse.version;

    // Set back to active
    let mut transaction = WriteTransaction::<PostgresBackend>::begin(ctx.v1_state.catalog.clone())
        .await
        .unwrap();
    let updated_warehouse = PostgresBackend::set_warehouse_status(
        warehouse_resp.warehouse_id,
        WarehouseStatus::Active,
        &mut transaction,
    )
    .await
    .unwrap();
    transaction.commit().await.unwrap();
    assert_eq!(updated_warehouse.status, WarehouseStatus::Active);
    assert_eq!(*updated_warehouse.version, *version + 1);

    let warehouse = stored_warehouse(
        ctx.v1_state.catalog.clone(),
        warehouse_resp.warehouse_id,
        WarehouseStatus::active(),
    )
    .await;

    assert_eq!(warehouse.status, WarehouseStatus::Active);
    assert_eq!(*warehouse.version, *version + 1);
}

#[lakekeeper_storage_postgres::db_test]
async fn test_set_warehouse_deletion_profile(pool: PgPool) {
    let storage_profile = memory_io_profile();
    let (ctx, warehouse_resp) = SetupTestCatalog::builder()
        .pool(pool.clone())
        .storage_profile(storage_profile.clone())
        .authorizer(AllowAllAuthorizer::default())
        .delete_profile(TabularDeleteProfile::Hard {})
        .number_of_warehouses(1)
        .build()
        .setup()
        .await;

    // Change to soft delete
    let new_profile = TabularDeleteProfile::Soft {
        expiration_seconds: chrono::TimeDelta::seconds(3600),
    };
    let updated_warehouse = ApiServer::update_warehouse_delete_profile(
        warehouse_resp.warehouse_id,
        UpdateWarehouseDeleteProfileRequest {
            delete_profile: new_profile,
        },
        ctx.clone(),
        random_request_metadata(),
    )
    .await
    .unwrap();

    assert!(matches!(
        updated_warehouse.delete_profile,
        TabularDeleteProfile::Soft { .. }
    ));

    // Give the async event handler time to run
    tokio::time::sleep(std::time::Duration::from_millis(50)).await;

    // Verify the profile persisted
    let warehouse = PostgresBackend::get_warehouse_by_id(
        warehouse_resp.warehouse_id,
        WarehouseStatus::active(),
        ctx.v1_state.catalog.clone(),
    )
    .await
    .unwrap()
    .unwrap();

    assert!(matches!(
        warehouse.tabular_delete_profile,
        TabularDeleteProfile::Soft { .. }
    ));
    assert_eq!(*warehouse.version, 1);
}

#[lakekeeper_storage_postgres::db_test]
async fn test_update_storage_profile(pool: PgPool) {
    let storage_profile = memory_io_profile();
    let (ctx, warehouse_resp) = SetupTestCatalog::builder()
        .pool(pool.clone())
        .storage_profile(storage_profile.clone())
        .authorizer(AllowAllAuthorizer::default())
        .number_of_warehouses(1)
        .build()
        .setup()
        .await;

    let new_secret_id = SecretId::from(Uuid::now_v7());
    let before = stored_warehouse(
        ctx.v1_state.catalog.clone(),
        warehouse_resp.warehouse_id,
        WarehouseStatus::active(),
    )
    .await;
    let mut transaction = WriteTransaction::<PostgresBackend>::begin(ctx.v1_state.catalog.clone())
        .await
        .unwrap();

    // Update storage profile with a secret
    let updated_warehouse = PostgresBackend::update_storage_profile(
        warehouse_resp.warehouse_id,
        before.version,
        storage_profile.clone(),
        Some(new_secret_id),
        &mut transaction,
    )
    .await
    .unwrap();

    transaction.commit().await.unwrap();

    assert_eq!(
        updated_warehouse.warehouse.storage_secret_id,
        Some(new_secret_id)
    );

    // Verify the update persisted
    let warehouse = stored_warehouse(
        ctx.v1_state.catalog.clone(),
        warehouse_resp.warehouse_id,
        WarehouseStatus::active(),
    )
    .await;

    assert_eq!(warehouse.storage_secret_id, Some(new_secret_id));
    assert_eq!(*warehouse.version, 1);
}

/// A storage profile write with a stale version fails and changes nothing.
#[lakekeeper_storage_postgres::db_test]
async fn test_update_storage_profile_refuses_stale_version(pool: PgPool) {
    use lakekeeper::service::{
        UpdateWarehouseStorageProfileError,
        storage::{MemoryProfile, StorageProfile, storage_layout::StorageLayout},
    };

    let (ctx, warehouse_resp) = SetupTestCatalog::builder()
        .pool(pool.clone())
        .storage_profile(memory_io_profile())
        .authorizer(AllowAllAuthorizer::default())
        .number_of_warehouses(1)
        .build()
        .setup()
        .await;
    let warehouse_id = warehouse_resp.warehouse_id;
    let catalog = ctx.v1_state.catalog.clone();
    let secret_id = create_s3_test_secret(&ctx.v1_state.secrets).await;

    let stale = stored_warehouse(catalog.clone(), warehouse_id, WarehouseStatus::active()).await;
    let mut transaction = WriteTransaction::<PostgresBackend>::begin(catalog.clone())
        .await
        .unwrap();
    PostgresBackend::update_storage_profile(
        warehouse_id,
        stale.version,
        memory_io_profile(),
        Some(secret_id),
        &mut transaction,
    )
    .await
    .unwrap();
    transaction.commit().await.unwrap();
    let current = stored_warehouse(catalog.clone(), warehouse_id, WarehouseStatus::active()).await;
    assert_eq!(*current.version, *stale.version + 1);

    let mut other_profile = MemoryProfile::default();
    other_profile.settings.storage_layout =
        Some(StorageLayout::try_new_flat("{uuid}".to_string()).unwrap());
    let mut transaction = WriteTransaction::<PostgresBackend>::begin(catalog.clone())
        .await
        .unwrap();
    let err = PostgresBackend::update_storage_profile(
        warehouse_id,
        stale.version,
        StorageProfile::from(other_profile),
        None,
        &mut transaction,
    )
    .await
    .unwrap_err();
    transaction.rollback().await.unwrap();
    assert!(
        matches!(
            err,
            UpdateWarehouseStorageProfileError::WarehouseConcurrentUpdate(_)
        ),
        "{err:?}"
    );
    let err = ErrorModel::from(err);
    assert_eq!(err.code, 409);
    assert_eq!(err.r#type, "ConcurrentUpdateError");
    assert_eq!(
        err.message,
        format!("Warehouse {warehouse_id} was changed by another request. Retry the request.")
    );

    let after = stored_warehouse(catalog, warehouse_id, WarehouseStatus::active()).await;
    assert_eq!(after.storage_profile, current.storage_profile);
    assert_eq!(after.storage_secret_id, Some(secret_id));
    assert_eq!(after.version, current.version);
}

#[lakekeeper_storage_postgres::db_test]
async fn test_set_warehouse_protection(pool: PgPool) {
    let storage_profile = memory_io_profile();
    let (ctx, warehouse_resp) = SetupTestCatalog::builder()
        .pool(pool.clone())
        .storage_profile(storage_profile.clone())
        .authorizer(AllowAllAuthorizer::default())
        .number_of_warehouses(1)
        .build()
        .setup()
        .await;

    // Protect warehouse
    let updated_warehouse = ApiServer::set_warehouse_protection(
        warehouse_resp.warehouse_id,
        true,
        ctx.clone(),
        RequestMetadata::new_unauthenticated(),
    )
    .await
    .unwrap();
    assert!(updated_warehouse.protected);

    // Give the async event handler time to run
    tokio::time::sleep(std::time::Duration::from_millis(50)).await;

    // Unprotect warehouse
    let updated_warehouse = ApiServer::set_warehouse_protection(
        warehouse_resp.warehouse_id,
        false,
        ctx.clone(),
        RequestMetadata::new_unauthenticated(),
    )
    .await
    .unwrap();
    assert!(!updated_warehouse.protected);

    // Give the async event handler time to run
    tokio::time::sleep(std::time::Duration::from_millis(50)).await;

    let warehouse = PostgresBackend::get_warehouse_by_id_cache_aware(
        warehouse_resp.warehouse_id,
        WarehouseStatus::active(),
        CachePolicy::Use,
        ctx.v1_state.catalog.clone(),
    )
    .await
    .unwrap()
    .unwrap();

    assert!(!warehouse.protected);
    assert_eq!(*warehouse.version, 2);
}

/// Test operations on non-existent warehouse return appropriate errors
#[lakekeeper_storage_postgres::db_test]
async fn test_operations_on_nonexistent_warehouse(pool: PgPool) {
    let storage_profile = memory_io_profile();
    let (ctx, _) = SetupTestCatalog::builder()
        .pool(pool.clone())
        .storage_profile(storage_profile.clone())
        .authorizer(AllowAllAuthorizer::default())
        .number_of_warehouses(1)
        .build()
        .setup()
        .await;

    let non_existent_id = WarehouseId::new_random();

    // Test set_warehouse_status
    let mut transaction = WriteTransaction::<PostgresBackend>::begin(ctx.v1_state.catalog.clone())
        .await
        .unwrap();
    let result = PostgresBackend::set_warehouse_status(
        non_existent_id,
        WarehouseStatus::Inactive,
        &mut transaction,
    )
    .await;
    assert!(result.is_err());

    // Test set_warehouse_deletion_profile
    let mut transaction = WriteTransaction::<PostgresBackend>::begin(ctx.v1_state.catalog.clone())
        .await
        .unwrap();
    let result = PostgresBackend::set_warehouse_deletion_profile(
        non_existent_id,
        &TabularDeleteProfile::Hard {},
        &mut transaction,
    )
    .await;
    assert!(result.is_err());

    // Test update_storage_profile
    let mut transaction = WriteTransaction::<PostgresBackend>::begin(ctx.v1_state.catalog.clone())
        .await
        .unwrap();
    let result = PostgresBackend::update_storage_profile(
        non_existent_id,
        WarehouseVersion::new(0),
        storage_profile.clone(),
        None,
        &mut transaction,
    )
    .await;
    assert!(result.is_err());

    // Test set_warehouse_protected
    let mut transaction = WriteTransaction::<PostgresBackend>::begin(ctx.v1_state.catalog.clone())
        .await
        .unwrap();
    let result =
        PostgresBackend::set_warehouse_protected(non_existent_id, true, &mut transaction).await;
    assert!(result.is_err());
}

#[lakekeeper_storage_postgres::db_test]
async fn test_warehouse_cache_populated_by_get_id(pool: PgPool) {
    let storage_profile = memory_io_profile();
    let (ctx, warehouse_resp) = SetupTestCatalog::builder()
        .pool(pool.clone())
        .storage_profile(storage_profile.clone())
        .authorizer(AllowAllAuthorizer::default())
        .number_of_warehouses(1)
        .build()
        .setup()
        .await;

    // Clear cache first
    WAREHOUSE_CACHE
        .invalidate(&warehouse_resp.warehouse_id)
        .await;

    // Verify cache is empty
    let cached_before = WAREHOUSE_CACHE.get(&warehouse_resp.warehouse_id).await;
    assert!(cached_before.is_none());

    // Get warehouse by ID - should populate cache
    let warehouse = PostgresBackend::get_warehouse_by_id(
        warehouse_resp.warehouse_id,
        WarehouseStatus::active(),
        ctx.v1_state.catalog.clone(),
    )
    .await
    .unwrap()
    .unwrap();

    // Verify cache is now populated
    let cached_after = WAREHOUSE_CACHE.get(&warehouse_resp.warehouse_id).await;
    assert!(cached_after.is_some());

    // Verify by getting the warehouse again - should hit cache
    let warehouse2 = PostgresBackend::get_warehouse_by_id(
        warehouse_resp.warehouse_id,
        WarehouseStatus::active(),
        ctx.v1_state.catalog.clone(),
    )
    .await
    .unwrap()
    .unwrap();

    assert_eq!(warehouse2.warehouse_id, warehouse.warehouse_id);
    assert_eq!(warehouse2.name, warehouse.name);
}

#[lakekeeper_storage_postgres::db_test]
async fn test_warehouse_cache_populated_by_list(pool: PgPool) {
    let storage_profile = memory_io_profile();
    let (ctx, warehouse_resp) = SetupTestCatalog::builder()
        .pool(pool.clone())
        .storage_profile(storage_profile.clone())
        .authorizer(AllowAllAuthorizer::default())
        .number_of_warehouses(2)
        .build()
        .setup()
        .await;

    let project_id = ProjectId::from(Uuid::nil());

    // Clear cache
    WAREHOUSE_CACHE
        .invalidate(&warehouse_resp.warehouse_id)
        .await;
    for (_, wh_id, _) in &warehouse_resp.additional_warehouses {
        WAREHOUSE_CACHE.invalidate(wh_id).await;
    }

    // List warehouses - should populate cache
    let warehouses = PostgresBackend::list_warehouses(
        &project_id,
        WarehouseStatus::active(),
        ctx.v1_state.catalog.clone(),
    )
    .await
    .unwrap();

    assert_eq!(warehouses.len(), 2);

    // Verify all warehouses are now in cache by checking cache contains them
    for warehouse in &warehouses {
        let cached = WAREHOUSE_CACHE.get(&warehouse.warehouse_id).await;
        assert!(
            cached.is_some(),
            "Warehouse {} should be in cache",
            warehouse.warehouse_id
        );
    }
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

    // First get - populates cache
    let warehouse1 = PostgresBackend::get_warehouse_by_id(
        warehouse_resp.warehouse_id,
        WarehouseStatus::active(),
        ctx.v1_state.catalog.clone(),
    )
    .await
    .unwrap()
    .unwrap();

    let original_version = *warehouse1.version;

    // Another instance updates the warehouse, which increments its version.
    set_delete_profile_on_another_instance(
        ctx.v1_state.catalog.clone(),
        warehouse_resp.warehouse_id,
        &TabularDeleteProfile::Soft {
            expiration_seconds: chrono::TimeDelta::seconds(7200),
        },
    )
    .await;

    // Get warehouse using the cache, should return stale data
    let warehouse_cached = PostgresBackend::get_warehouse_by_id_cache_aware(
        warehouse_resp.warehouse_id,
        WarehouseStatus::active(),
        CachePolicy::Use,
        ctx.v1_state.catalog.clone(),
    )
    .await
    .unwrap()
    .unwrap();
    assert_eq!(*warehouse_cached.version, original_version);

    // Get with CachePolicy::RequireMinimumVersion using a version higher than original
    // This should fetch fresh data since the warehouse was updated
    let warehouse_fresh = PostgresBackend::get_warehouse_by_id_cache_aware(
        warehouse_resp.warehouse_id,
        WarehouseStatus::active(),
        CachePolicy::RequireMinimumVersion(original_version + 1),
        ctx.v1_state.catalog.clone(),
    )
    .await
    .unwrap()
    .unwrap();

    // version should be incremented
    assert_eq!(*warehouse_fresh.version, original_version + 1);
    assert_eq!(
        warehouse_fresh.tabular_delete_profile,
        TabularDeleteProfile::Soft {
            expiration_seconds: chrono::TimeDelta::seconds(7200)
        }
    );
}

/// Change the delete profile as another instance does: the change is recorded, and this
/// instance keeps its cached entry until its poller evicts it.
async fn set_delete_profile_on_another_instance(
    catalog: CatalogState,
    warehouse_id: WarehouseId,
    profile: &TabularDeleteProfile,
) {
    let mut transaction = WriteTransaction::<PostgresBackend>::begin(catalog)
        .await
        .unwrap();
    PostgresBackend::set_warehouse_deletion_profile(warehouse_id, profile, &mut transaction)
        .await
        .unwrap();
    transaction.commit_as_another_instance().await.unwrap();
}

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

    // Populate cache
    let original_warehouse = PostgresBackend::get_warehouse_by_id(
        warehouse_resp.warehouse_id,
        WarehouseStatus::active(),
        ctx.v1_state.catalog.clone(),
    )
    .await
    .unwrap()
    .unwrap();

    let updated_deletion_profile = TabularDeleteProfile::Soft {
        expiration_seconds: chrono::TimeDelta::seconds(7200),
    };
    set_delete_profile_on_another_instance(
        ctx.v1_state.catalog.clone(),
        warehouse_resp.warehouse_id,
        &updated_deletion_profile,
    )
    .await;

    let cached_warehouse = PostgresBackend::get_warehouse_by_id_cache_aware(
        warehouse_resp.warehouse_id,
        WarehouseStatus::active(),
        CachePolicy::Use,
        ctx.v1_state.catalog.clone(),
    )
    .await
    .unwrap()
    .unwrap();
    assert_eq!(cached_warehouse.version, original_warehouse.version);

    let warehouse_fresh = stored_warehouse(
        ctx.v1_state.catalog.clone(),
        warehouse_resp.warehouse_id,
        WarehouseStatus::active(),
    )
    .await;

    assert_eq!(*warehouse_fresh.version, *original_warehouse.version + 1);
    assert_eq!(
        warehouse_fresh.tabular_delete_profile,
        updated_deletion_profile
    );
}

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

    let project_id = std::sync::Arc::new(ProjectId::from(Uuid::nil()));

    let warehouse1 = PostgresBackend::get_warehouse_by_id(
        warehouse_resp.warehouse_id,
        WarehouseStatus::active(),
        ctx.v1_state.catalog.clone(),
    )
    .await
    .unwrap()
    .unwrap();

    assert_eq!(warehouse1.status, WarehouseStatus::Active);

    set_delete_profile_on_another_instance(
        ctx.v1_state.catalog.clone(),
        warehouse_resp.warehouse_id,
        &TabularDeleteProfile::Soft {
            expiration_seconds: chrono::TimeDelta::seconds(7200),
        },
    )
    .await;

    // Get by name - should return STALE cached data
    let warehouse2 = PostgresBackend::get_warehouse_by_name(
        &warehouse_resp.warehouse_name,
        &project_id,
        WarehouseStatus::active(),
        ctx.v1_state.catalog.clone(),
    )
    .await
    .unwrap()
    .unwrap();

    // Should still have old status from cache
    assert_eq!(warehouse2.warehouse_id, warehouse_resp.warehouse_id);
    assert_eq!(
        warehouse2.tabular_delete_profile,
        TabularDeleteProfile::Hard {}
    );
}

#[lakekeeper_storage_postgres::db_test]
async fn test_version_not_updated_if_nothing_changed(pool: PgPool) {
    let storage_profile = memory_io_profile();
    let (ctx, warehouse_resp) = SetupTestCatalog::builder()
        .pool(pool.clone())
        .storage_profile(storage_profile.clone())
        .authorizer(AllowAllAuthorizer::default())
        .number_of_warehouses(1)
        .build()
        .setup()
        .await;

    // Get initial warehouse
    let warehouse_before = PostgresBackend::get_warehouse_by_id(
        warehouse_resp.warehouse_id,
        WarehouseStatus::active(),
        ctx.v1_state.catalog.clone(),
    )
    .await
    .unwrap()
    .unwrap();

    let original_version = *warehouse_before.version;

    // Update storage profile with the same values
    let mut transaction = WriteTransaction::<PostgresBackend>::begin(ctx.v1_state.catalog.clone())
        .await
        .unwrap();
    let updated_warehouse = PostgresBackend::update_storage_profile(
        warehouse_resp.warehouse_id,
        warehouse_before.version,
        storage_profile.clone(),
        None,
        &mut transaction,
    )
    .await
    .unwrap();
    transaction.commit().await.unwrap();

    // Version should remain unchanged
    assert_eq!(*updated_warehouse.warehouse.version, original_version);

    // Verify from cache
    let warehouse_after = stored_warehouse(
        ctx.v1_state.catalog.clone(),
        warehouse_resp.warehouse_id,
        WarehouseStatus::active(),
    )
    .await;

    assert_eq!(*warehouse_after.version, original_version);
}

// ==================== Cache Invalidation Tests using ApiServer ====================
/// Test cache invalidation when renaming warehouse via `ApiServer`
#[lakekeeper_storage_postgres::db_test]
async fn test_cache_invalidation_on_api_rename(pool: PgPool) {
    let storage_profile = memory_io_profile();
    let (ctx, warehouse_resp) = SetupTestCatalog::builder()
        .pool(pool.clone())
        .storage_profile(storage_profile.clone())
        .authorizer(AllowAllAuthorizer::default())
        .number_of_warehouses(1)
        .build()
        .setup()
        .await;

    // Populate cache
    let warehouse_before = PostgresBackend::get_warehouse_by_id(
        warehouse_resp.warehouse_id,
        WarehouseStatus::active(),
        ctx.v1_state.catalog.clone(),
    )
    .await
    .unwrap()
    .unwrap();

    let old_name = warehouse_before.name.clone();

    // Verify cache is populated
    assert!(
        WAREHOUSE_CACHE
            .get(&warehouse_resp.warehouse_id)
            .await
            .is_some()
    );

    // Rename via ApiServer (this triggers hooks)
    let new_name = format!("renamed-{}", Uuid::now_v7());
    ApiServer::rename_warehouse(
        warehouse_resp.warehouse_id,
        RenameWarehouseRequest {
            new_name: new_name.clone(),
        },
        ctx.clone(),
        random_request_metadata(),
    )
    .await
    .unwrap();

    // Give the async event handler time to run
    tokio::time::sleep(std::time::Duration::from_millis(50)).await;

    // Get from cache - should have updated name
    let warehouse_after = PostgresBackend::get_warehouse_by_id(
        warehouse_resp.warehouse_id,
        WarehouseStatus::active(),
        ctx.v1_state.catalog.clone(),
    )
    .await
    .unwrap()
    .unwrap();

    assert_eq!(warehouse_after.name, new_name);
    assert_ne!(warehouse_after.name, old_name);
}

/// Test cache invalidation when updating warehouse storage via `ApiServer`
#[lakekeeper_storage_postgres::db_test]
async fn test_cache_invalidation_on_api_update_storage(pool: PgPool) {
    let storage_profile = memory_io_profile();
    let (ctx, warehouse_resp) = SetupTestCatalog::builder()
        .pool(pool.clone())
        .storage_profile(storage_profile.clone())
        .authorizer(AllowAllAuthorizer::default())
        .number_of_warehouses(1)
        .build()
        .setup()
        .await;

    // Populate cache
    let warehouse_before = PostgresBackend::get_warehouse_by_id(
        warehouse_resp.warehouse_id,
        WarehouseStatus::active(),
        ctx.v1_state.catalog.clone(),
    )
    .await
    .unwrap()
    .unwrap();

    assert_eq!(warehouse_before.storage_secret_id, None);

    // Update storage via ApiServer
    let updated_storage_profile = memory_io_profile();
    ApiServer::update_storage(
        warehouse_resp.warehouse_id,
        UpdateWarehouseStorageRequest {
            storage_profile: updated_storage_profile.clone(),
            storage_credential: None,
        },
        ctx.clone(),
        random_request_metadata(),
    )
    .await
    .unwrap();

    // Give the async event handler time to run
    tokio::time::sleep(std::time::Duration::from_millis(50)).await;

    // Get from cache - should have fresh data with updated_at timestamp changed
    let warehouse_after = PostgresBackend::get_warehouse_by_id(
        warehouse_resp.warehouse_id,
        WarehouseStatus::active(),
        ctx.v1_state.catalog.clone(),
    )
    .await
    .unwrap()
    .unwrap();

    // updated_at should be newer after the update
    assert_eq!(warehouse_after.storage_profile, updated_storage_profile);
}

/// Test cache invalidation when updating delete profile via `ApiServer`
#[lakekeeper_storage_postgres::db_test]
async fn test_cache_invalidation_on_api_update_delete_profile(pool: PgPool) {
    let storage_profile = memory_io_profile();
    let (ctx, warehouse_resp) = SetupTestCatalog::builder()
        .pool(pool.clone())
        .storage_profile(storage_profile.clone())
        .authorizer(AllowAllAuthorizer::default())
        .delete_profile(TabularDeleteProfile::Hard {})
        .number_of_warehouses(1)
        .build()
        .setup()
        .await;

    // Populate cache
    let warehouse_before = PostgresBackend::get_warehouse_by_id(
        warehouse_resp.warehouse_id,
        WarehouseStatus::active(),
        ctx.v1_state.catalog.clone(),
    )
    .await
    .unwrap()
    .unwrap();

    assert!(matches!(
        warehouse_before.tabular_delete_profile,
        TabularDeleteProfile::Hard {}
    ));

    // Update delete profile via ApiServer
    let new_profile = TabularDeleteProfile::Soft {
        expiration_seconds: chrono::TimeDelta::seconds(7200),
    };
    ApiServer::update_warehouse_delete_profile(
        warehouse_resp.warehouse_id,
        UpdateWarehouseDeleteProfileRequest {
            delete_profile: new_profile,
        },
        ctx.clone(),
        random_request_metadata(),
    )
    .await
    .unwrap();

    // Give the async event handler time to run
    tokio::time::sleep(std::time::Duration::from_millis(50)).await;

    // Get from cache - should have updated profile
    let warehouse_after = PostgresBackend::get_warehouse_by_id(
        warehouse_resp.warehouse_id,
        WarehouseStatus::active(),
        ctx.v1_state.catalog,
    )
    .await
    .unwrap()
    .unwrap();

    assert!(matches!(
        warehouse_after.tabular_delete_profile,
        TabularDeleteProfile::Soft { .. }
    ));
}

/// Test that the per-warehouse format version policy can be set via the API and
/// is persisted and reflected in the cache.
#[lakekeeper_storage_postgres::db_test]
async fn test_update_format_version_policy(pool: PgPool) {
    use iceberg::spec::FormatVersion;

    let storage_profile = memory_io_profile();
    let (ctx, warehouse_resp) = SetupTestCatalog::builder()
        .pool(pool.clone())
        .storage_profile(storage_profile.clone())
        .authorizer(AllowAllAuthorizer::default())
        .number_of_warehouses(1)
        .build()
        .setup()
        .await;

    // New warehouses default to all format versions allowed.
    let before = PostgresBackend::get_warehouse_by_id(
        warehouse_resp.warehouse_id,
        WarehouseStatus::active(),
        ctx.v1_state.catalog.clone(),
    )
    .await
    .unwrap()
    .unwrap();
    assert_eq!(
        before.allowed_format_versions.as_slice(),
        &[FormatVersion::V1, FormatVersion::V2, FormatVersion::V3]
    );
    assert_eq!(before.default_format_version, None);

    // Restrict to v2/v3 with a v3 default.
    let response = ApiServer::update_warehouse_format_version_policy(
        warehouse_resp.warehouse_id,
        UpdateWarehouseFormatVersionPolicyRequest {
            allowed_format_versions: vec![FormatVersion::V3, FormatVersion::V2],
            default_format_version: Some(FormatVersion::V3),
        },
        ctx.clone(),
        random_request_metadata(),
    )
    .await
    .unwrap();
    assert_eq!(
        response.allowed_format_versions,
        vec![FormatVersion::V2, FormatVersion::V3]
    );
    assert_eq!(response.default_format_version, Some(FormatVersion::V3));

    // No sleep: the policy write invalidates this replica's cache before it
    // returns, so the next read cannot observe the pre-update policy.
    let after = PostgresBackend::get_warehouse_by_id(
        warehouse_resp.warehouse_id,
        WarehouseStatus::active(),
        ctx.v1_state.catalog,
    )
    .await
    .unwrap()
    .unwrap();
    assert_eq!(
        after.allowed_format_versions.as_slice(),
        &[FormatVersion::V2, FormatVersion::V3]
    );
    assert_eq!(after.default_format_version, Some(FormatVersion::V3));
}

/// Test that a default version outside the allowed set is rejected.
#[lakekeeper_storage_postgres::db_test]
async fn test_update_format_version_policy_invalid_default(pool: PgPool) {
    use iceberg::spec::FormatVersion;

    let storage_profile = memory_io_profile();
    let (ctx, warehouse_resp) = SetupTestCatalog::builder()
        .pool(pool.clone())
        .storage_profile(storage_profile.clone())
        .authorizer(AllowAllAuthorizer::default())
        .number_of_warehouses(1)
        .build()
        .setup()
        .await;

    let result = ApiServer::update_warehouse_format_version_policy(
        warehouse_resp.warehouse_id,
        UpdateWarehouseFormatVersionPolicyRequest {
            allowed_format_versions: vec![FormatVersion::V2],
            default_format_version: Some(FormatVersion::V3),
        },
        ctx.clone(),
        random_request_metadata(),
    )
    .await;

    let err = result.unwrap_err();
    assert_eq!(err.error.r#type, "DefaultFormatVersionNotAllowed");
}

/// End-to-end of the managed-by lock through the management handlers (not just
/// the storage layer): only an instance admin may set/clear the marker, a
/// managed warehouse's spec is locked even when the resource authorizer allows
/// the action (AllowAll here), and clearing the marker restores mutability.
#[lakekeeper_storage_postgres::db_test]
async fn test_managed_by_locks_spec_via_handlers(pool: PgPool) {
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

    let non_admin = RequestMetadata::new_unauthenticated();
    let admin = RequestMetadata::test_instance_admin(UserId::new_unchecked("oidc", "admin"));

    // A non-instance-admin cannot set the marker (403, even with AllowAll authz).
    let err = ApiServer::set_warehouse_managed_by(
        warehouse_id,
        SetWarehouseManagedByRequest {
            managed_by: ManagedBy::InstanceAdmin,
        },
        ctx.clone(),
        non_admin.clone(),
    )
    .await
    .unwrap_err();
    assert_eq!(err.error.code, 403);
    assert_eq!(err.error.r#type, "InstanceAdminRequired");

    // An instance admin can mark it managed.
    let resp = ApiServer::set_warehouse_managed_by(
        warehouse_id,
        SetWarehouseManagedByRequest {
            managed_by: ManagedBy::InstanceAdmin,
        },
        ctx.clone(),
        admin.clone(),
    )
    .await
    .unwrap();
    assert_eq!(resp.managed_by, ManagedBy::InstanceAdmin);

    // Spec mutation by a non-admin is now locked, despite AllowAll passing authz.
    let err =
        ApiServer::set_warehouse_protection(warehouse_id, true, ctx.clone(), non_admin.clone())
            .await
            .unwrap_err();
    assert_eq!(err.error.code, 403);
    assert_eq!(err.error.r#type, "WarehouseManaged");

    // The same mutation succeeds for an instance admin (bypass).
    let updated =
        ApiServer::set_warehouse_protection(warehouse_id, true, ctx.clone(), admin.clone())
            .await
            .unwrap();
    assert!(updated.protected);

    // Clearing the marker is the recovery path — always allowed for an admin.
    let resp = ApiServer::set_warehouse_managed_by(
        warehouse_id,
        SetWarehouseManagedByRequest {
            managed_by: ManagedBy::SelfManaged,
        },
        ctx.clone(),
        admin.clone(),
    )
    .await
    .unwrap();
    assert_eq!(resp.managed_by, ManagedBy::SelfManaged);
    tokio::time::sleep(std::time::Duration::from_millis(50)).await;

    // With the marker cleared, the non-admin can mutate the spec again.
    let updated =
        ApiServer::set_warehouse_protection(warehouse_id, false, ctx.clone(), non_admin.clone())
            .await
            .unwrap();
    assert!(!updated.protected);
}

/// A warehouse may only be *born* managed if the caller is an instance admin;
/// a non-admin creating a managed warehouse is rejected before it exists.
#[lakekeeper_storage_postgres::db_test]
async fn test_create_managed_warehouse_requires_instance_admin(pool: PgPool) {
    let storage_profile = memory_io_profile();
    let (ctx, _) = SetupTestCatalog::builder()
        .pool(pool.clone())
        .storage_profile(storage_profile.clone())
        .authorizer(AllowAllAuthorizer::default())
        .number_of_warehouses(1)
        .build()
        .setup()
        .await;

    let project_id = ProjectId::from(Uuid::nil());
    let managed_request = |name: &str| {
        CreateWarehouseRequest::builder()
            .warehouse_name(name.to_string())
            .project_id(project_id.clone())
            .storage_profile(storage_profile.clone())
            .delete_profile(TabularDeleteProfile::Hard {})
            .managed_by(ManagedBy::InstanceAdmin)
            .build()
    };

    // Non-admin: rejected, warehouse never created.
    let err = ApiServer::create_warehouse(
        managed_request(&format!("managed-{}", Uuid::now_v7())),
        ctx.clone(),
        RequestMetadata::new_unauthenticated(),
    )
    .await
    .unwrap_err();
    assert_eq!(err.error.code, 403);
    assert_eq!(err.error.r#type, "WarehouseManaged");

    // Instance admin: created managed.
    let name = format!("managed-{}", Uuid::now_v7());
    let created = ApiServer::create_warehouse(
        managed_request(&name),
        ctx.clone(),
        RequestMetadata::test_instance_admin(UserId::new_unchecked("oidc", "admin")),
    )
    .await
    .unwrap();

    let warehouse = PostgresBackend::get_warehouse_by_id(
        created.warehouse_id(),
        WarehouseStatus::active(),
        ctx.v1_state.catalog.clone(),
    )
    .await
    .unwrap()
    .unwrap();
    assert_eq!(warehouse.managed_by, ManagedBy::InstanceAdmin);
}

/// Every spec-mutating management endpoint enforces the managed-by lock. Drives
/// all eight against a managed warehouse as a non-admin (whom AllowAll would
/// otherwise authorize) and asserts each is rejected with `WarehouseManaged`.
/// Guards against a new mutation endpoint silently skipping the lock — the
/// `is_spec_mutation` classification and the per-handler guard call must not
/// drift apart.
#[lakekeeper_storage_postgres::db_test]
async fn test_all_spec_mutations_blocked_on_managed_warehouse(pool: PgPool) {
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
    let non_admin = RequestMetadata::new_unauthenticated();

    // Mark the warehouse managed (as instance admin).
    ApiServer::set_warehouse_managed_by(
        warehouse_id,
        SetWarehouseManagedByRequest {
            managed_by: ManagedBy::InstanceAdmin,
        },
        ctx.clone(),
        RequestMetadata::test_instance_admin(UserId::new_unchecked("oidc", "admin")),
    )
    .await
    .unwrap();
    tokio::time::sleep(std::time::Duration::from_millis(50)).await;

    // The guard reads `managed_by` FOR UPDATE in-txn, so the lock fires even
    // though AllowAll passes the resource-authz check first.
    macro_rules! assert_locked {
        ($label:expr, $call:expr) => {{
            let err = $call
                .await
                .err()
                .expect(concat!($label, " must be blocked on a managed warehouse"));
            assert_eq!(err.error.code, 403, "{}: expected 403", $label);
            assert_eq!(
                err.error.r#type, "WarehouseManaged",
                "{}: expected WarehouseManaged",
                $label
            );
        }};
    }

    assert_locked!(
        "delete_warehouse",
        ApiServer::delete_warehouse(
            warehouse_id,
            DeleteWarehouseQuery::builder().build(),
            ctx.clone(),
            non_admin.clone(),
        )
    );
    assert_locked!(
        "set_warehouse_protection",
        ApiServer::set_warehouse_protection(warehouse_id, true, ctx.clone(), non_admin.clone())
    );
    assert_locked!(
        "rename_warehouse",
        ApiServer::rename_warehouse(
            warehouse_id,
            RenameWarehouseRequest {
                new_name: "renamed".to_string(),
            },
            ctx.clone(),
            non_admin.clone(),
        )
    );
    assert_locked!(
        "deactivate_warehouse",
        ApiServer::deactivate_warehouse(warehouse_id, ctx.clone(), non_admin.clone())
    );
    assert_locked!(
        "activate_warehouse",
        ApiServer::activate_warehouse(warehouse_id, ctx.clone(), non_admin.clone())
    );
    assert_locked!(
        "update_storage",
        ApiServer::update_storage(
            warehouse_id,
            UpdateWarehouseStorageRequest {
                storage_profile: storage_profile.clone(),
                storage_credential: None,
            },
            ctx.clone(),
            non_admin.clone(),
        )
    );
    assert_locked!(
        "update_storage_settings",
        ApiServer::update_storage_settings(
            warehouse_id,
            StorageSettingsPatch::from_json(serde_json::json!({"type": "memory"})).unwrap(),
            ctx.clone(),
            non_admin.clone(),
        )
    );
    assert_locked!(
        "update_storage_credential",
        ApiServer::update_storage_credential(
            warehouse_id,
            UpdateWarehouseCredentialRequest {
                new_storage_credential: None,
            },
            ctx.clone(),
            non_admin.clone(),
        )
    );
}

/// Deleting a managed warehouse that still has a namespace reports the managed-by lock, not
/// that the warehouse is not empty.
#[lakekeeper_storage_postgres::db_test]
async fn test_non_empty_managed_warehouse_delete_reports_the_lock(pool: PgPool) {
    let (ctx, warehouse_resp) = SetupTestCatalog::builder()
        .pool(pool.clone())
        .storage_profile(memory_io_profile())
        .authorizer(AllowAllAuthorizer::default())
        .number_of_warehouses(1)
        .build()
        .setup()
        .await;
    let warehouse_id = warehouse_resp.warehouse_id;
    create_ns(ctx.clone(), warehouse_id.to_string(), "ns".to_string()).await;
    ApiServer::set_warehouse_managed_by(
        warehouse_id,
        SetWarehouseManagedByRequest {
            managed_by: ManagedBy::InstanceAdmin,
        },
        ctx.clone(),
        RequestMetadata::test_instance_admin(UserId::new_unchecked("oidc", "admin")),
    )
    .await
    .unwrap();

    let err = ApiServer::delete_warehouse(
        warehouse_id,
        DeleteWarehouseQuery::builder().build(),
        ctx.clone(),
        RequestMetadata::new_unauthenticated(),
    )
    .await
    .unwrap_err();
    assert_eq!(err.error.code, 403);
    assert_eq!(err.error.r#type, "WarehouseManaged");
}

/// The owners of a managed warehouse keep its soft-deletion settings and its
/// format-version policy: a non-admin whom the authorizer allows changes both.
#[lakekeeper_storage_postgres::db_test]
async fn test_owners_change_soft_deletion_and_format_versions_on_managed_warehouse(pool: PgPool) {
    use iceberg::spec::FormatVersion;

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
    let non_admin = RequestMetadata::new_unauthenticated();

    ApiServer::set_warehouse_managed_by(
        warehouse_id,
        SetWarehouseManagedByRequest {
            managed_by: ManagedBy::InstanceAdmin,
        },
        ctx.clone(),
        RequestMetadata::test_instance_admin(UserId::new_unchecked("oidc", "admin")),
    )
    .await
    .unwrap();

    let soft = TabularDeleteProfile::Soft {
        expiration_seconds: chrono::Duration::seconds(3600),
    };
    let updated = ApiServer::update_warehouse_delete_profile(
        warehouse_id,
        UpdateWarehouseDeleteProfileRequest {
            delete_profile: soft,
        },
        ctx.clone(),
        non_admin.clone(),
    )
    .await
    .unwrap();
    assert_eq!(updated.managed_by, ManagedBy::InstanceAdmin);
    assert_eq!(updated.delete_profile, soft);

    let updated = ApiServer::update_warehouse_format_version_policy(
        warehouse_id,
        UpdateWarehouseFormatVersionPolicyRequest {
            allowed_format_versions: vec![FormatVersion::V2],
            default_format_version: Some(FormatVersion::V2),
        },
        ctx.clone(),
        non_admin.clone(),
    )
    .await
    .unwrap();
    assert_eq!(updated.managed_by, ManagedBy::InstanceAdmin);
    assert_eq!(updated.allowed_format_versions, vec![FormatVersion::V2]);
    assert_eq!(updated.default_format_version, Some(FormatVersion::V2));
}

/// A caller-supplied `warehouse-id` is honoured verbatim, and an omitted one is
/// assigned by the server as a UUIDv7.
#[lakekeeper_storage_postgres::db_test]
async fn test_create_warehouse_with_requested_id(pool: PgPool) {
    let storage_profile = memory_io_profile();
    let (ctx, _) = SetupTestCatalog::builder()
        .pool(pool.clone())
        .storage_profile(storage_profile.clone())
        .authorizer(AllowAllAuthorizer::default())
        .number_of_warehouses(1)
        .build()
        .setup()
        .await;

    let project_id = ProjectId::from(Uuid::nil());
    // Deliberately a v4: a caller mirroring ids from an external system must not
    // be forced onto v7, however much v7 is the recommendation.
    let requested = WarehouseId::from(Uuid::new_v4());
    let created = ApiServer::create_warehouse(
        CreateWarehouseRequest::builder()
            .warehouse_name(format!("requested-{}", Uuid::now_v7()))
            .warehouse_id(requested)
            .project_id(project_id.clone())
            .storage_profile(storage_profile.clone())
            .delete_profile(TabularDeleteProfile::Hard {})
            .build(),
        ctx.clone(),
        random_request_metadata(),
    )
    .await
    .unwrap();
    assert_eq!(created.warehouse_id(), requested);

    // Readable back under the requested id, so the id in the response is the id
    // the catalog actually stored.
    let fetched = PostgresBackend::get_warehouse_by_id(
        requested,
        WarehouseStatus::active(),
        ctx.v1_state.catalog.clone(),
    )
    .await
    .unwrap()
    .unwrap();
    assert_eq!(fetched.warehouse_id, requested);

    // Omitting the field still yields a server-assigned id, and it is a v7.
    let generated = ApiServer::create_warehouse(
        CreateWarehouseRequest::builder()
            .warehouse_name(format!("generated-{}", Uuid::now_v7()))
            .project_id(project_id)
            .storage_profile(storage_profile)
            .delete_profile(TabularDeleteProfile::Hard {})
            .build(),
        ctx.clone(),
        random_request_metadata(),
    )
    .await
    .unwrap();
    assert_eq!(
        generated.warehouse_id().get_version_num(),
        7,
        "server-assigned warehouse ids must be UUIDv7"
    );
}

/// A requested id already in use is a 409, and the error discloses nothing about
/// the warehouse holding it.
#[lakekeeper_storage_postgres::db_test]
async fn test_create_warehouse_requested_id_conflict(pool: PgPool) {
    let storage_profile = memory_io_profile();
    let (ctx, _) = SetupTestCatalog::builder()
        .pool(pool.clone())
        .storage_profile(storage_profile.clone())
        .authorizer(AllowAllAuthorizer::default())
        .number_of_warehouses(1)
        .build()
        .setup()
        .await;

    let project_id = ProjectId::from(Uuid::nil());
    let taken = WarehouseId::new_random();
    let first_name = format!("first-{}", Uuid::now_v7());
    ApiServer::create_warehouse(
        CreateWarehouseRequest::builder()
            .warehouse_name(first_name.clone())
            .warehouse_id(taken)
            .project_id(project_id.clone())
            .storage_profile(storage_profile.clone())
            .delete_profile(TabularDeleteProfile::Hard {})
            .build(),
        ctx.clone(),
        random_request_metadata(),
    )
    .await
    .unwrap();

    let err = ApiServer::create_warehouse(
        CreateWarehouseRequest::builder()
            .warehouse_name(format!("second-{}", Uuid::now_v7()))
            .warehouse_id(taken)
            .project_id(project_id)
            .storage_profile(memory_io_profile())
            .delete_profile(TabularDeleteProfile::Hard {})
            .build(),
        ctx.clone(),
        random_request_metadata(),
    )
    .await
    .unwrap_err();

    assert_eq!(err.error.code, 409);
    assert_eq!(err.error.r#type, "WarehouseIdAlreadyExists");
    // Warehouse ids are unique instance-wide, so the conflict may be with a
    // warehouse in a project the caller cannot see. Nothing about the holder may
    // leak — otherwise a requested id becomes an existence oracle.
    let rendered = format!("{:?}", err.error);
    assert!(
        !rendered.contains(&first_name),
        "conflict error leaked the holding warehouse's name: {rendered}"
    );
}

/// The uniqueness of warehouse ids is instance-wide, not per project: an id held
/// in another project is still refused.
#[lakekeeper_storage_postgres::db_test]
async fn test_create_warehouse_requested_id_conflict_across_projects(pool: PgPool) {
    let storage_profile = memory_io_profile();
    let (ctx, _) = SetupTestCatalog::builder()
        .pool(pool.clone())
        .storage_profile(storage_profile.clone())
        .authorizer(AllowAllAuthorizer::default())
        .number_of_warehouses(1)
        .build()
        .setup()
        .await;

    let taken = WarehouseId::new_random();
    ApiServer::create_warehouse(
        CreateWarehouseRequest::builder()
            .warehouse_name(format!("in-default-project-{}", Uuid::now_v7()))
            .warehouse_id(taken)
            .project_id(ProjectId::from(Uuid::nil()))
            .storage_profile(storage_profile.clone())
            .delete_profile(TabularDeleteProfile::Hard {})
            .build(),
        ctx.clone(),
        random_request_metadata(),
    )
    .await
    .unwrap();

    let other_project = ProjectId::from(Uuid::now_v7());
    let mut transaction =
        <PostgresBackend as CatalogStore>::Transaction::begin_write(ctx.v1_state.catalog.clone())
            .await
            .unwrap();
    PostgresBackend::create_project(
        &other_project,
        format!("other-{}", Uuid::now_v7()),
        transaction.transaction(),
    )
    .await
    .unwrap();
    transaction.commit().await.unwrap();

    let err = ApiServer::create_warehouse(
        CreateWarehouseRequest::builder()
            .warehouse_name(format!("in-other-project-{}", Uuid::now_v7()))
            .warehouse_id(taken)
            .project_id(other_project)
            .storage_profile(memory_io_profile())
            .delete_profile(TabularDeleteProfile::Hard {})
            .build(),
        ctx.clone(),
        random_request_metadata(),
    )
    .await
    .unwrap_err();

    assert_eq!(err.error.code, 409);
    assert_eq!(err.error.r#type, "WarehouseIdAlreadyExists");
}

/// An id becomes available again once the warehouse holding it is gone, so a
/// warehouse can be recreated under its original id after a delete.
///
/// This pins the behaviour, it does not endorse the practice — the docs advise
/// against reuse. Caches and permission records key on the warehouse id alone,
/// and a recreated warehouse restarts at `version` 0, so a replica that still
/// holds the predecessor can briefly resolve the id to it. `create_warehouse`
/// invalidates locally, which covers the single-replica case this test exercises;
/// across replicas the stale entry lives until its TTL.
#[lakekeeper_storage_postgres::db_test]
async fn test_create_warehouse_reuses_id_after_delete(pool: PgPool) {
    let storage_profile = memory_io_profile();
    let (ctx, _) = SetupTestCatalog::builder()
        .pool(pool.clone())
        .storage_profile(storage_profile.clone())
        .authorizer(AllowAllAuthorizer::default())
        .number_of_warehouses(1)
        .build()
        .setup()
        .await;

    let project_id = ProjectId::from(Uuid::nil());
    let warehouse_id = WarehouseId::new_random();
    let request = |name: String, profile| {
        CreateWarehouseRequest::builder()
            .warehouse_name(name)
            .warehouse_id(warehouse_id)
            .project_id(project_id.clone())
            .storage_profile(profile)
            .delete_profile(TabularDeleteProfile::Hard {})
            .build()
    };

    ApiServer::create_warehouse(
        request(format!("recycled-{}", Uuid::now_v7()), storage_profile),
        ctx.clone(),
        random_request_metadata(),
    )
    .await
    .unwrap();

    ApiServer::delete_warehouse(
        warehouse_id,
        DeleteWarehouseQuery { force: false },
        ctx.clone(),
        random_request_metadata(),
    )
    .await
    .unwrap();

    let recreated = ApiServer::create_warehouse(
        request(format!("recycled-{}", Uuid::now_v7()), memory_io_profile()),
        ctx.clone(),
        random_request_metadata(),
    )
    .await
    .unwrap();
    assert_eq!(recreated.warehouse_id(), warehouse_id);
}

/// Two concurrent creates racing for the same requested id: exactly one wins and
/// the loser gets the conflict, rather than both appearing to succeed.
#[lakekeeper_storage_postgres::db_test]
async fn test_create_warehouse_concurrent_requested_id(pool: PgPool) {
    let storage_profile = memory_io_profile();
    let (ctx, _) = SetupTestCatalog::builder()
        .pool(pool.clone())
        .storage_profile(storage_profile.clone())
        .authorizer(AllowAllAuthorizer::default())
        .number_of_warehouses(1)
        .build()
        .setup()
        .await;

    let project_id = ProjectId::from(Uuid::nil());
    let contested = WarehouseId::new_random();
    let request = |name: String| {
        CreateWarehouseRequest::builder()
            .warehouse_name(name)
            .warehouse_id(contested)
            .project_id(project_id.clone())
            .storage_profile(memory_io_profile())
            .delete_profile(TabularDeleteProfile::Hard {})
            .build()
    };

    let (a, b) = tokio::join!(
        ApiServer::create_warehouse(
            request(format!("race-a-{}", Uuid::now_v7())),
            ctx.clone(),
            random_request_metadata(),
        ),
        ApiServer::create_warehouse(
            request(format!("race-b-{}", Uuid::now_v7())),
            ctx.clone(),
            random_request_metadata(),
        )
    );

    let (winner, loser) = match (a, b) {
        (Ok(ok), Err(err)) | (Err(err), Ok(ok)) => (ok, err),
        (Ok(_), Ok(_)) => panic!("both creates claimed the same warehouse id"),
        (Err(a), Err(b)) => panic!("neither create succeeded: {a:?} / {b:?}"),
    };
    assert_eq!(winner.warehouse_id(), contested);
    assert_eq!(loser.error.code, 409);
}

/// Deleting a warehouse deletes the storage credential it owned.
///
/// The warehouse row is the only thing that records which secret belonged to it,
/// so a credential left behind here is unreachable through the API and retained
/// indefinitely. Best-effort by design: the delete happens after the commit, so
/// a failure leaves the credential orphaned rather than failing a delete that
/// already succeeded.
#[lakekeeper_storage_postgres::db_test]
async fn test_delete_warehouse_deletes_its_storage_secret(pool: PgPool) {
    use lakekeeper::service::SecretStore as _;

    let storage_profile = memory_io_profile();
    let (ctx, _) = SetupTestCatalog::builder()
        .pool(pool.clone())
        .storage_profile(storage_profile.clone())
        .authorizer(AllowAllAuthorizer::default())
        .number_of_warehouses(1)
        .build()
        .setup()
        .await;

    let secret_id = create_s3_test_secret(&ctx.v1_state.secrets).await;
    // Pin the premise: the assertion after the delete is only meaningful if the
    // secret was resolvable to begin with.
    ctx.v1_state
        .secrets
        .require_storage_secret_by_id(secret_id)
        .await
        .unwrap();

    let project_id = ProjectId::from(Uuid::nil());
    let mut transaction = WriteTransaction::<PostgresBackend>::begin(ctx.v1_state.catalog.clone())
        .await
        .unwrap();
    let warehouse = PostgresBackend::create_warehouse(
        &project_id,
        CatalogCreateWarehouseRequest::builder()
            .warehouse_name(format!("secret-owner-{}", Uuid::now_v7()))
            .storage_profile(storage_profile)
            .storage_secret_id(Some(secret_id))
            .delete_profile(TabularDeleteProfile::Hard {})
            .build(),
        &mut transaction,
    )
    .await
    .unwrap();
    transaction.commit().await.unwrap();

    ApiServer::delete_warehouse(
        warehouse.warehouse_id,
        DeleteWarehouseQuery { force: false },
        ctx.clone(),
        random_request_metadata(),
    )
    .await
    .unwrap();

    let err = ctx
        .v1_state
        .secrets
        .require_storage_secret_by_id(secret_id)
        .await
        .unwrap_err();
    assert_eq!(err.error.code, 404, "{:?}", err.error);
    assert_eq!(err.error.r#type, "SecretNotFound");
}

/// A create that fails after storing the credential does not leave it behind.
///
/// The secret is written outside the warehouse transaction, so the rollback that
/// follows a conflict cannot remove it — the create path has to. Uses a requested
/// id that is already taken, the cheapest failure that happens *after* the
/// credential is stored.
#[lakekeeper_storage_postgres::db_test]
async fn test_create_warehouse_conflict_deletes_the_new_secret(pool: PgPool) {
    use lakekeeper::service::SecretStore as _;

    let storage_profile = memory_io_profile();
    let (ctx, _) = SetupTestCatalog::builder()
        .pool(pool.clone())
        .storage_profile(storage_profile.clone())
        .authorizer(AllowAllAuthorizer::default())
        .number_of_warehouses(1)
        .build()
        .setup()
        .await;

    let credential = s3_test_credential();
    let warehouse_id = WarehouseId::new_random();

    // First create takes the id and stores its own credential.
    let first = ApiServer::create_warehouse(
        CreateWarehouseRequest::builder()
            .warehouse_name(format!("holder-{}", Uuid::now_v7()))
            .warehouse_id(warehouse_id)
            .storage_profile(storage_profile.clone())
            .storage_credential(credential.clone())
            .delete_profile(TabularDeleteProfile::Hard {})
            .build(),
        ctx.clone(),
        random_request_metadata(),
    )
    .await
    .unwrap();
    let first_secret = PostgresBackend::get_warehouse_by_id(
        first.warehouse_id(),
        WarehouseStatus::active(),
        ctx.v1_state.catalog.clone(),
    )
    .await
    .unwrap()
    .unwrap()
    .storage_secret_id
    .expect("the first warehouse stored a credential");

    // Second create collides on the id, after storing a credential of its own.
    let err = ApiServer::create_warehouse(
        CreateWarehouseRequest::builder()
            .warehouse_name(format!("loser-{}", Uuid::now_v7()))
            .warehouse_id(warehouse_id)
            .storage_profile(storage_profile)
            .storage_credential(credential)
            .delete_profile(TabularDeleteProfile::Hard {})
            .build(),
        ctx.clone(),
        random_request_metadata(),
    )
    .await
    .unwrap_err();
    assert_eq!(
        err.error.r#type, "WarehouseIdAlreadyExists",
        "{:?}",
        err.error
    );

    // The surviving warehouse keeps its credential; the failed create left none.
    ctx.v1_state
        .secrets
        .require_storage_secret_by_id(first_secret)
        .await
        .expect("the existing warehouse's credential must be untouched");
    let stored = sqlx::query_scalar!(r#"SELECT count(*) as "n!" FROM secret"#)
        .fetch_one(&pool)
        .await
        .unwrap();
    assert_eq!(
        stored, 1,
        "expected only the surviving warehouse's credential to remain"
    );
}
