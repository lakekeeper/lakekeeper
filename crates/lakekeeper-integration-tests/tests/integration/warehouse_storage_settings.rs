//! Changes to the storage settings of a warehouse through the management handler.

use lakekeeper::{
    ProjectId, WarehouseId,
    api::{
        ApiContext,
        management::v1::{
            ApiServer,
            warehouse::{Service, TabularDeleteProfile, UpdateWarehouseStorageRequest},
        },
    },
    service::{
        CatalogCreateWarehouseRequest, CatalogWarehouseOps, State, WarehouseStatus,
        WriteTransaction,
        authz::AllowAllAuthorizer,
        storage::{
            MemoryStorageSettings, S3Flavor, S3Profile, S3StorageSettings, StorageProfile,
            StorageSettings, storage_layout::StorageLayout,
        },
        warehouse_cache::WAREHOUSE_CACHE,
    },
};
use lakekeeper_integration_tests::{
    SetupTestCatalog, create_s3_test_secret, memory_io_profile, random_request_metadata,
    s3_test_credential, stored_warehouse,
};
use lakekeeper_storage_postgres::{PostgresBackend, SecretsState};
use sqlx::PgPool;
use uuid::Uuid;

type Context = ApiContext<State<AllowAllAuthorizer, PostgresBackend, SecretsState>>;

/// A catalog with one memory warehouse without a storage layout.
async fn memory_warehouse(pool: PgPool) -> (Context, WarehouseId) {
    let (ctx, warehouse) = SetupTestCatalog::builder()
        .pool(pool)
        .storage_profile(memory_io_profile())
        .authorizer(AllowAllAuthorizer::default())
        .number_of_warehouses(1)
        .build()
        .setup()
        .await;
    (ctx, warehouse.warehouse_id)
}

fn layout() -> StorageLayout {
    StorageLayout::try_new_flat("{uuid}".to_string()).unwrap()
}

/// Memory settings that set the storage layout to [`layout`].
fn set_layout() -> StorageSettings {
    StorageSettings::Memory(MemoryStorageSettings {
        storage_layout: Some(Some(layout())),
    })
}

/// `profile` with its storage layout replaced.
fn with_layout(profile: &StorageProfile, layout: Option<StorageLayout>) -> StorageProfile {
    let StorageProfile::Memory(mut memory) = profile.clone() else {
        panic!("expected a memory profile, got {profile:?}");
    };
    memory.storage_layout = layout;
    memory.into()
}

#[lakekeeper_storage_postgres::db_test]
async fn test_settings_change_storage_layout(pool: PgPool) {
    let (ctx, warehouse_id) = memory_warehouse(pool).await;
    let before = stored_warehouse(
        ctx.v1_state.catalog.clone(),
        warehouse_id,
        WarehouseStatus::active(),
    )
    .await;
    let expected = with_layout(&before.storage_profile, Some(layout()));
    assert_ne!(before.storage_profile, expected);

    let response = ApiServer::update_storage_settings(
        warehouse_id,
        set_layout(),
        ctx.clone(),
        random_request_metadata(),
    )
    .await
    .unwrap();
    assert_eq!(response.storage_profile, expected);

    let fetched = ApiServer::get_warehouse(warehouse_id, ctx.clone(), random_request_metadata())
        .await
        .unwrap();
    assert_eq!(fetched.storage_profile, expected);

    let after = stored_warehouse(
        ctx.v1_state.catalog.clone(),
        warehouse_id,
        WarehouseStatus::active(),
    )
    .await;
    assert_eq!(*after.version, *before.version + 1);
}

#[lakekeeper_storage_postgres::db_test]
async fn test_settings_null_clears_storage_layout(pool: PgPool) {
    let (ctx, warehouse_id) = memory_warehouse(pool).await;
    let before = stored_warehouse(
        ctx.v1_state.catalog.clone(),
        warehouse_id,
        WarehouseStatus::active(),
    )
    .await;
    let set = ApiServer::update_storage_settings(
        warehouse_id,
        set_layout(),
        ctx.clone(),
        random_request_metadata(),
    )
    .await
    .unwrap();
    assert_eq!(
        set.storage_profile,
        with_layout(&before.storage_profile, Some(layout()))
    );

    let request: StorageSettings =
        serde_json::from_value(serde_json::json!({"type": "memory", "storage-layout": null}))
            .unwrap();
    let response = ApiServer::update_storage_settings(
        warehouse_id,
        request,
        ctx.clone(),
        random_request_metadata(),
    )
    .await
    .unwrap();
    let expected = with_layout(&before.storage_profile, None);
    assert_eq!(response.storage_profile, expected);

    let fetched = ApiServer::get_warehouse(warehouse_id, ctx.clone(), random_request_metadata())
        .await
        .unwrap();
    assert_eq!(fetched.storage_profile, expected);
}

#[lakekeeper_storage_postgres::db_test]
async fn test_settings_with_only_type_changes_nothing(pool: PgPool) {
    let (ctx, warehouse_id) = memory_warehouse(pool).await;
    ApiServer::update_storage_settings(
        warehouse_id,
        set_layout(),
        ctx.clone(),
        random_request_metadata(),
    )
    .await
    .unwrap();
    let before = stored_warehouse(
        ctx.v1_state.catalog.clone(),
        warehouse_id,
        WarehouseStatus::active(),
    )
    .await;

    let request: StorageSettings =
        serde_json::from_value(serde_json::json!({"type": "memory"})).unwrap();
    let response = ApiServer::update_storage_settings(
        warehouse_id,
        request,
        ctx.clone(),
        random_request_metadata(),
    )
    .await
    .unwrap();
    assert_eq!(response.storage_profile, before.storage_profile);

    let after = stored_warehouse(
        ctx.v1_state.catalog.clone(),
        warehouse_id,
        WarehouseStatus::active(),
    )
    .await;
    assert_eq!(after.storage_profile, before.storage_profile);
    assert_eq!(*after.version, *before.version);
}

#[lakekeeper_storage_postgres::db_test]
async fn test_settings_refuse_other_storage_type(pool: PgPool) {
    let (ctx, warehouse_id) = memory_warehouse(pool).await;
    let before = stored_warehouse(
        ctx.v1_state.catalog.clone(),
        warehouse_id,
        WarehouseStatus::active(),
    )
    .await;

    let err = ApiServer::update_storage_settings(
        warehouse_id,
        StorageSettings::S3(S3StorageSettings {
            sts_enabled: Some(true),
            ..Default::default()
        }),
        ctx.clone(),
        random_request_metadata(),
    )
    .await
    .unwrap_err();
    assert_eq!(err.error.code, 400);
    assert_eq!(err.error.r#type, "UpdateError");
    assert_eq!(
        err.error.message,
        "Incompatible profiles: memory cannot be updated with s3"
    );

    let after = stored_warehouse(
        ctx.v1_state.catalog.clone(),
        warehouse_id,
        WarehouseStatus::active(),
    )
    .await;
    assert_eq!(after.storage_profile, before.storage_profile);
    assert_eq!(*after.version, *before.version);
}

#[lakekeeper_storage_postgres::db_test]
async fn test_settings_refused_on_deactivated_warehouse(pool: PgPool) {
    let (ctx, warehouse_id) = memory_warehouse(pool).await;
    ApiServer::deactivate_warehouse(warehouse_id, ctx.clone(), random_request_metadata())
        .await
        .unwrap();
    let before = stored_warehouse(
        ctx.v1_state.catalog.clone(),
        warehouse_id,
        WarehouseStatus::active_and_inactive(),
    )
    .await;

    let storage_err = ApiServer::update_storage(
        warehouse_id,
        UpdateWarehouseStorageRequest {
            storage_profile: memory_io_profile(),
            storage_credential: None,
        },
        ctx.clone(),
        random_request_metadata(),
    )
    .await
    .unwrap_err();
    let settings_err = ApiServer::update_storage_settings(
        warehouse_id,
        set_layout(),
        ctx.clone(),
        random_request_metadata(),
    )
    .await
    .unwrap_err();

    assert_eq!(settings_err.error.code, 404);
    assert_eq!(settings_err.error.r#type, "NoSuchWarehouseException");
    assert_eq!(settings_err.error.code, storage_err.error.code);
    assert_eq!(settings_err.error.r#type, storage_err.error.r#type);
    assert_eq!(settings_err.error.message, storage_err.error.message);

    let after = stored_warehouse(
        ctx.v1_state.catalog.clone(),
        warehouse_id,
        WarehouseStatus::active_and_inactive(),
    )
    .await;
    assert_eq!(after.status, WarehouseStatus::Inactive);
    assert_eq!(after.storage_profile, before.storage_profile);
    assert_eq!(*after.version, *before.version);
}

#[lakekeeper_storage_postgres::db_test]
async fn test_settings_update_the_warehouse_cache(pool: PgPool) {
    let (ctx, warehouse_id) = memory_warehouse(pool).await;

    // Fill the cache.
    let before = PostgresBackend::get_warehouse_by_id(
        warehouse_id,
        WarehouseStatus::active(),
        ctx.v1_state.catalog.clone(),
    )
    .await
    .unwrap()
    .unwrap();
    assert!(WAREHOUSE_CACHE.get(&warehouse_id).await.is_some());

    ApiServer::update_storage_settings(
        warehouse_id,
        set_layout(),
        ctx.clone(),
        random_request_metadata(),
    )
    .await
    .unwrap();

    // No sleep: the commit evicts this instance's cache entry before the call returns.
    let after = PostgresBackend::get_warehouse_by_id(
        warehouse_id,
        WarehouseStatus::active(),
        ctx.v1_state.catalog.clone(),
    )
    .await
    .unwrap()
    .unwrap();
    assert_eq!(
        after.storage_profile,
        with_layout(&before.storage_profile, Some(layout()))
    );
}

/// A settings change tests storage access with the stored credential. If the test fails,
/// nothing is saved.
#[lakekeeper_storage_postgres::db_test]
async fn test_settings_change_tests_storage_access(pool: PgPool) {
    let (ctx, _) = memory_warehouse(pool).await;
    let secret_id = create_s3_test_secret(&ctx.v1_state.secrets).await;

    // Nothing listens on this endpoint. The warehouse is inserted straight into the
    // catalog, because creating it through the API would test storage access too.
    let mut profile: StorageProfile = S3Profile::builder()
        .bucket("unreachable-bucket".to_string())
        .key_prefix("settings".to_string())
        .region("local".to_string())
        .endpoint("http://127.0.0.1:1".parse().unwrap())
        .path_style_access(true)
        .sts_enabled(false)
        .flavor(S3Flavor::S3Compat)
        .build()
        .into();
    profile.normalize(Some(&s3_test_credential())).unwrap();
    let mut transaction = WriteTransaction::<PostgresBackend>::begin(ctx.v1_state.catalog.clone())
        .await
        .unwrap();
    let warehouse_id = PostgresBackend::create_warehouse(
        &ProjectId::from(Uuid::nil()),
        CatalogCreateWarehouseRequest::builder()
            .warehouse_name("unreachable".to_string())
            .storage_profile(profile)
            .storage_secret_id(Some(secret_id))
            .delete_profile(TabularDeleteProfile::Hard {})
            .build(),
        &mut transaction,
    )
    .await
    .unwrap()
    .warehouse_id;
    transaction.commit().await.unwrap();
    let before = stored_warehouse(
        ctx.v1_state.catalog.clone(),
        warehouse_id,
        WarehouseStatus::active(),
    )
    .await;

    let err = ApiServer::update_storage_settings(
        warehouse_id,
        StorageSettings::S3(S3StorageSettings {
            sts_token_validity_seconds: Some(900),
            ..Default::default()
        }),
        ctx.clone(),
        random_request_metadata(),
    )
    .await
    .unwrap_err();
    assert_eq!(err.error.code, 400);
    assert_eq!(err.error.r#type, "ServiceUnavailable");
    // The probe writes below a directory with a random name.
    let (head, rest) = err
        .error
        .message
        .split_once("s3://unreachable-bucket/settings/")
        .unwrap();
    let (probe_directory, tail) = rest.split_once('/').unwrap();
    Uuid::parse_str(probe_directory).unwrap();
    assert_eq!(
        head,
        "Storage validation failed [lakekeeper-read-write]: IO error at `"
    );
    assert_eq!(
        tail,
        "metadata/test`: Unknown S3 error during write: unhandled error. Lakekeeper got no \
         response from the storage. The storage profile points to `127.0.0.1`. Check that these \
         hosts resolve and that no firewall or egress rule of this server blocks them."
    );

    let after = stored_warehouse(
        ctx.v1_state.catalog.clone(),
        warehouse_id,
        WarehouseStatus::active(),
    )
    .await;
    assert_eq!(after.storage_profile, before.storage_profile);
    assert_eq!(after.storage_secret_id, Some(secret_id));
    assert_eq!(after.version, before.version);
}

/// Run against the S3-compatible store configured through `LAKEKEEPER_TEST__S3_*`. The
/// default nextest profile filters this module out by its name.
mod s3_compat_integration_tests {
    use lakekeeper::service::storage::{S3CredentialType, StorageCredentialType};
    use lakekeeper_integration_tests::{s3_compatible_profile, setup_simple};

    use super::*;

    /// A settings change tests storage access with the stored credential and keeps it.
    #[lakekeeper_storage_postgres::db_test]
    async fn test_settings_change_keeps_the_stored_credential(pool: PgPool) {
        let (profile, credential) = s3_compatible_profile();
        let (ctx, warehouse) = setup_simple(
            pool,
            profile,
            Some(credential),
            AllowAllAuthorizer::default(),
            TabularDeleteProfile::Hard {},
            None,
        )
        .await;
        let warehouse_id = warehouse.warehouse_id;
        let secret_id = stored_warehouse(
            ctx.v1_state.catalog.clone(),
            warehouse_id,
            WarehouseStatus::active(),
        )
        .await
        .storage_secret_id
        .expect("the warehouse was created with a credential");

        let response = ApiServer::update_storage_settings(
            warehouse_id,
            StorageSettings::S3(S3StorageSettings {
                sts_token_validity_seconds: Some(900),
                ..Default::default()
            }),
            ctx.clone(),
            random_request_metadata(),
        )
        .await
        .unwrap();
        assert_eq!(
            response.storage_credential_type,
            Some(StorageCredentialType::S3(S3CredentialType::AccessKey))
        );

        let after = stored_warehouse(
            ctx.v1_state.catalog.clone(),
            warehouse_id,
            WarehouseStatus::active(),
        )
        .await;
        assert_eq!(after.storage_secret_id, Some(secret_id));
        let StorageProfile::S3(s3) = &after.storage_profile else {
            panic!("expected an S3 profile, got {:?}", after.storage_profile);
        };
        assert_eq!(s3.sts_token_validity_seconds, 900);
    }
}
