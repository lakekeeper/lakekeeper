//! Dry-run validation of warehouse configurations.
//!
//! The contract under test: validation reports the outcome of *every* check it
//! considered, never stops at the first failure, and never mutates anything.

use lakekeeper::{
    ProjectId, WarehouseId,
    api::management::v1::{
        ApiServer,
        warehouse::{
            CreateWarehouseRequest, Service, TabularDeleteProfile,
            UpdateWarehouseCredentialRequest, UpdateWarehouseStorageRequest,
            ValidateWarehouseResponse, ValidationCheckName, ValidationCheckStatus,
        },
    },
    service::{
        CatalogCreateWarehouseRequest, CatalogWarehouseOps, WarehouseStatus, WriteTransaction,
        authz::{AllowAllAuthorizer, CatalogWarehouseAction, tests::HidingAuthorizer},
        storage::{
            MemoryProfile, S3Connection, S3Flavor, S3Profile, S3StorageSettings, StorageProfile,
            StorageSettingsPatch,
        },
    },
};
use lakekeeper_integration_tests::{SetupTestCatalog, memory_io_profile, random_request_metadata};
use lakekeeper_storage_postgres::{PostgresBackend, SecretsState};
use sqlx::PgPool;
use strum::IntoEnumIterator as _;
use uuid::Uuid;

/// Every check the report can contain.
///
/// Derived from the enum rather than hand-listed, so a newly added check that no
/// endpoint emits fails the exhaustiveness assertion instead of going unnoticed.
fn all_checks() -> Vec<ValidationCheckName> {
    ValidationCheckName::iter().collect()
}

fn status_of(
    response: &ValidateWarehouseResponse,
    name: ValidationCheckName,
) -> ValidationCheckStatus {
    response
        .checks
        .iter()
        .find(|c| c.name == name)
        .unwrap_or_else(|| panic!("report is missing check {name}: {:?}", response.checks))
        .status
}

/// Every check must appear exactly once, whatever its outcome — that is what
/// makes the report an account of what was and was not covered.
fn assert_report_is_exhaustive(response: &ValidateWarehouseResponse) {
    let all_checks = all_checks();
    for name in all_checks.iter().copied() {
        let matches = response.checks.iter().filter(|c| c.name == name).count();
        assert_eq!(
            matches, 1,
            "expected exactly one `{name}` check, got {matches}: {:?}",
            response.checks
        );
    }
    assert_eq!(response.checks.len(), all_checks.len());

    // A failed check always explains itself; a skipped one always gives a reason.
    for check in &response.checks {
        match check.status {
            ValidationCheckStatus::Failed => assert!(
                check.error.is_some(),
                "failed check {} carries no error",
                check.name
            ),
            ValidationCheckStatus::Skipped => assert!(
                check.reason.is_some(),
                "skipped check {} carries no reason",
                check.name
            ),
            ValidationCheckStatus::Warning => assert!(
                check.error.is_some(),
                "warning check {} carries no error",
                check.name
            ),
            ValidationCheckStatus::Passed => assert!(check.error.is_none()),
        }
    }
    assert_eq!(
        response.valid,
        !response
            .checks
            .iter()
            .any(|c| c.status == ValidationCheckStatus::Failed)
    );
}

#[lakekeeper_storage_postgres::db_test]
async fn test_validate_warehouse_passes_and_persists_nothing(pool: PgPool) {
    let (ctx, _) = SetupTestCatalog::builder()
        .pool(pool.clone())
        .storage_profile(memory_io_profile())
        .authorizer(AllowAllAuthorizer::default())
        .number_of_warehouses(1)
        .build()
        .setup()
        .await;

    let project_id = ProjectId::from(Uuid::nil());
    let before = PostgresBackend::list_warehouses(
        &project_id,
        Some(WarehouseStatus::active_and_inactive().to_vec()),
        ctx.v1_state.catalog.clone(),
    )
    .await
    .unwrap();
    // Pin the fixture, so the before/after comparison below cannot pass vacuously.
    assert_eq!(before.len(), 1, "fixture creates exactly one warehouse");

    let response = ApiServer::validate_warehouse(
        CreateWarehouseRequest::builder()
            .warehouse_name(format!("validated-{}", Uuid::now_v7()))
            .storage_profile(memory_io_profile())
            .build(),
        ctx.clone(),
        random_request_metadata(),
    )
    .await
    .unwrap();

    assert!(response.valid, "{:?}", response.checks);
    assert_report_is_exhaustive(&response);

    assert_eq!(
        status_of(&response, ValidationCheckName::ProfileWellFormed),
        ValidationCheckStatus::Passed
    );
    assert_eq!(
        status_of(&response, ValidationCheckName::WarehouseNameValid),
        ValidationCheckStatus::Passed
    );
    assert_eq!(
        status_of(&response, ValidationCheckName::LocationExclusive),
        ValidationCheckStatus::Passed
    );
    assert_eq!(
        status_of(&response, ValidationCheckName::LakekeeperReadWrite),
        ValidationCheckStatus::Passed
    );
    assert_eq!(
        status_of(&response, ValidationCheckName::Cleanup),
        ValidationCheckStatus::Passed
    );
    // The in-memory backend vends no credentials, so those probes do not apply.
    assert_eq!(
        status_of(&response, ValidationCheckName::VendedCredentialsReadWrite),
        ValidationCheckStatus::Skipped
    );
    assert_eq!(
        status_of(&response, ValidationCheckName::ProfileCompatible),
        ValidationCheckStatus::Skipped
    );

    let after = PostgresBackend::list_warehouses(
        &project_id,
        Some(WarehouseStatus::active_and_inactive().to_vec()),
        ctx.v1_state.catalog.clone(),
    )
    .await
    .unwrap();
    assert_eq!(
        before.len(),
        after.len(),
        "validation must not create a warehouse"
    );
}

#[lakekeeper_storage_postgres::db_test]
async fn test_validate_warehouse_reports_name_conflict_without_stopping(pool: PgPool) {
    let (ctx, warehouse) = SetupTestCatalog::builder()
        .pool(pool.clone())
        .storage_profile(memory_io_profile())
        .authorizer(AllowAllAuthorizer::default())
        .number_of_warehouses(1)
        .build()
        .setup()
        .await;

    let response = ApiServer::validate_warehouse(
        CreateWarehouseRequest::builder()
            .warehouse_name(warehouse.warehouse_name.clone())
            .storage_profile(memory_io_profile())
            .build(),
        ctx.clone(),
        random_request_metadata(),
    )
    .await
    .unwrap();

    assert!(!response.valid);
    assert_report_is_exhaustive(&response);
    assert_eq!(
        status_of(&response, ValidationCheckName::WarehouseNameValid),
        ValidationCheckStatus::Failed
    );
    // The storage probes must still have run: a name clash is not a reason to
    // leave the caller guessing about their credentials.
    assert_eq!(
        status_of(&response, ValidationCheckName::LakekeeperReadWrite),
        ValidationCheckStatus::Passed
    );
}

#[lakekeeper_storage_postgres::db_test]
async fn test_validate_warehouse_detects_a_duplicate_name_differing_in_case(pool: PgPool) {
    // `warehouse_name` is stored under a case-insensitive collation, so the
    // create would be rejected by the database. A case-sensitive comparison here
    // would report a green tick for a name that cannot be used.
    let (ctx, warehouse) = SetupTestCatalog::builder()
        .pool(pool.clone())
        .storage_profile(memory_io_profile())
        .authorizer(AllowAllAuthorizer::default())
        .number_of_warehouses(1)
        .build()
        .setup()
        .await;

    let shouting = warehouse.warehouse_name.to_uppercase();
    assert_ne!(shouting, warehouse.warehouse_name, "name must have letters");

    let response = ApiServer::validate_warehouse(
        CreateWarehouseRequest::builder()
            .warehouse_name(shouting)
            .storage_profile(memory_io_profile())
            .build(),
        ctx.clone(),
        random_request_metadata(),
    )
    .await
    .unwrap();

    assert!(!response.valid, "{:?}", response.checks);
    assert_report_is_exhaustive(&response);
    assert_eq!(
        status_of(&response, ValidationCheckName::WarehouseNameValid),
        ValidationCheckStatus::Failed
    );
}

#[lakekeeper_storage_postgres::db_test]
async fn test_validate_storage_reports_the_compatibility_check(pool: PgPool) {
    let (ctx, warehouse) = SetupTestCatalog::builder()
        .pool(pool.clone())
        .storage_profile(memory_io_profile())
        .authorizer(AllowAllAuthorizer::default())
        .number_of_warehouses(1)
        .build()
        .setup()
        .await;

    let response = ApiServer::validate_storage_profile(
        warehouse.warehouse_id,
        UpdateWarehouseStorageRequest {
            storage_profile: MemoryProfile::default().into(),
            storage_credential: None,
        },
        ctx.clone(),
        random_request_metadata(),
    )
    .await
    .unwrap();

    assert_report_is_exhaustive(&response);
    assert_eq!(
        status_of(&response, ValidationCheckName::LakekeeperReadWrite),
        ValidationCheckStatus::Passed,
        "the new location is reachable"
    );
    assert_eq!(
        status_of(&response, ValidationCheckName::LocationExclusive),
        ValidationCheckStatus::Skipped
    );
    // The memory profile permits relocation; the rejection of a *moved* location
    // is covered by the unit tests on `profile_compatibility_check`, which can
    // use a profile type that actually forbids it.
    assert_eq!(
        status_of(&response, ValidationCheckName::ProfileCompatible),
        ValidationCheckStatus::Passed
    );
    // Nothing about an update touches these.
    for name in [
        ValidationCheckName::WarehouseNameValid,
        ValidationCheckName::FormatVersionPolicyConsistent,
        ValidationCheckName::ManagedByAllowed,
    ] {
        assert_eq!(status_of(&response, name), ValidationCheckStatus::Skipped);
    }
    // A self-managed warehouse's spec is mutable, so this must be evaluated,
    // not skipped — it is the check that stops a green dry-run on a locked
    // warehouse.
    assert_eq!(
        status_of(&response, ValidationCheckName::SpecMutable),
        ValidationCheckStatus::Passed
    );
}

#[lakekeeper_storage_postgres::db_test]
async fn test_validate_warehouse_reports_an_unusable_profile_without_probing(pool: PgPool) {
    let (ctx, _) = SetupTestCatalog::builder()
        .pool(pool.clone())
        .storage_profile(memory_io_profile())
        .authorizer(AllowAllAuthorizer::default())
        .number_of_warehouses(1)
        .build()
        .setup()
        .await;

    // Bucket names must be at least 3 characters: `normalize` rejects this.
    let bad_profile: StorageProfile = S3Profile::builder()
        .connection(
            S3Connection::builder()
                .bucket("a".to_string())
                .region("us-east-1".to_string())
                .flavor(S3Flavor::Aws)
                .build(),
        )
        .settings(S3StorageSettings::builder().sts_enabled(false).build())
        .build()
        .into();

    let response = ApiServer::validate_warehouse(
        CreateWarehouseRequest::builder()
            .warehouse_name(format!("syntax-{}", Uuid::now_v7()))
            .storage_profile(bad_profile)
            .build(),
        ctx.clone(),
        random_request_metadata(),
    )
    .await
    .unwrap();

    assert!(!response.valid);
    assert_report_is_exhaustive(&response);
    assert_eq!(
        status_of(&response, ValidationCheckName::ProfileWellFormed),
        ValidationCheckStatus::Failed
    );
    // A profile that cannot be normalized cannot be probed, so every storage
    // check is skipped rather than reported as a storage failure.
    for name in [
        ValidationCheckName::LocationExclusive,
        ValidationCheckName::StorageClientInitialized,
        ValidationCheckName::LakekeeperReadWrite,
        ValidationCheckName::Cleanup,
    ] {
        assert_eq!(
            status_of(&response, name),
            ValidationCheckStatus::Skipped,
            "{name}"
        );
    }
    // ...but the name check does not depend on the profile, so it still runs.
    // This is the "never stops at the first failure" contract.
    assert_eq!(
        status_of(&response, ValidationCheckName::WarehouseNameValid),
        ValidationCheckStatus::Passed
    );
}

#[lakekeeper_storage_postgres::db_test]
async fn test_validate_warehouse_reports_a_location_overlap(pool: PgPool) {
    // Memory profiles never overlap, so this needs a real storage type. The
    // neighbour is inserted straight into the catalog because creating it
    // through the API would validate (and fail to reach) its storage.
    let (ctx, _) = SetupTestCatalog::builder()
        .pool(pool.clone())
        .storage_profile(memory_io_profile())
        .authorizer(AllowAllAuthorizer::default())
        .number_of_warehouses(1)
        .build()
        .setup()
        .await;

    let profile: StorageProfile = S3Profile::builder()
        .connection(
            S3Connection::builder()
                .bucket("overlap-bucket".to_string())
                .key_prefix("shared".to_string())
                .region("us-east-1".to_string())
                .endpoint("http://127.0.0.1:1".parse().unwrap())
                .path_style_access(true)
                .flavor(S3Flavor::S3Compat)
                .build(),
        )
        .settings(S3StorageSettings::builder().sts_enabled(false).build())
        .build()
        .into();

    let project_id = ProjectId::from(Uuid::nil());
    let mut transaction = WriteTransaction::<PostgresBackend>::begin(ctx.v1_state.catalog.clone())
        .await
        .unwrap();
    PostgresBackend::create_warehouse(
        &project_id,
        CatalogCreateWarehouseRequest::builder()
            .warehouse_name("neighbour".to_string())
            .storage_profile(profile.clone())
            .delete_profile(TabularDeleteProfile::Hard {})
            .build(),
        &mut transaction,
    )
    .await
    .unwrap();
    transaction.commit().await.unwrap();

    let response = ApiServer::validate_warehouse(
        CreateWarehouseRequest::builder()
            .warehouse_name(format!("overlapping-{}", Uuid::now_v7()))
            .storage_profile(profile)
            .build(),
        ctx.clone(),
        random_request_metadata(),
    )
    .await
    .unwrap();

    assert!(!response.valid);
    assert_report_is_exhaustive(&response);
    assert_eq!(
        status_of(&response, ValidationCheckName::LocationExclusive),
        ValidationCheckStatus::Failed
    );
    // The storage probe also fails (nothing is listening) — both are reported,
    // which is the point of an exhaustive report.
    assert_eq!(
        status_of(&response, ValidationCheckName::LakekeeperReadWrite),
        ValidationCheckStatus::Failed
    );
}

#[lakekeeper_storage_postgres::db_test]
async fn test_validate_storage_access(pool: PgPool) {
    let (ctx, warehouse) = SetupTestCatalog::builder()
        .pool(pool.clone())
        .storage_profile(memory_io_profile())
        .authorizer(AllowAllAuthorizer::default())
        .number_of_warehouses(1)
        .build()
        .setup()
        .await;

    let response = ApiServer::validate_storage_access(
        warehouse.warehouse_id,
        ctx.clone(),
        random_request_metadata(),
    )
    .await
    .unwrap();

    assert!(response.valid, "{:?}", response.checks);
    assert_report_is_exhaustive(&response);
    assert_eq!(
        status_of(&response, ValidationCheckName::LakekeeperReadWrite),
        ValidationCheckStatus::Passed
    );
    assert_eq!(
        status_of(&response, ValidationCheckName::Cleanup),
        ValidationCheckStatus::Passed
    );
    // Nothing about an existing warehouse's stored profile is up for validation.
    for name in [
        ValidationCheckName::ProfileWellFormed,
        ValidationCheckName::ProfileCompatible,
        ValidationCheckName::WarehouseNameValid,
        ValidationCheckName::LocationExclusive,
    ] {
        assert_eq!(status_of(&response, name), ValidationCheckStatus::Skipped);
    }
}

#[lakekeeper_storage_postgres::db_test]
async fn test_validate_storage_credential_leaves_the_stored_credential_alone(pool: PgPool) {
    let (ctx, warehouse) = SetupTestCatalog::builder()
        .pool(pool.clone())
        .storage_profile(memory_io_profile())
        .authorizer(AllowAllAuthorizer::default())
        .number_of_warehouses(1)
        .build()
        .setup()
        .await;

    let before = PostgresBackend::get_warehouse_by_id(
        warehouse.warehouse_id,
        WarehouseStatus::active(),
        ctx.v1_state.catalog.clone(),
    )
    .await
    .unwrap()
    .unwrap();
    // The memory profile needs no credential, so a stored secret appearing after
    // the dry run is unambiguously validation's doing.
    assert!(before.storage_secret_id.is_none());

    let response = ApiServer::validate_storage_credential(
        warehouse.warehouse_id,
        UpdateWarehouseCredentialRequest {
            new_storage_credential: None,
        },
        ctx.clone(),
        random_request_metadata(),
    )
    .await
    .unwrap();

    assert!(response.valid, "{:?}", response.checks);
    assert_report_is_exhaustive(&response);
    assert_eq!(
        status_of(&response, ValidationCheckName::SpecMutable),
        ValidationCheckStatus::Passed
    );

    let after = PostgresBackend::get_warehouse_by_id(
        warehouse.warehouse_id,
        WarehouseStatus::active(),
        ctx.v1_state.catalog.clone(),
    )
    .await
    .unwrap()
    .unwrap();
    assert_eq!(before.storage_secret_id, after.storage_secret_id);
    assert_eq!(before.version, after.version);
}

#[lakekeeper_storage_postgres::db_test]
async fn test_validate_warehouse_denies_a_caller_without_create_permission(pool: PgPool) {
    let authz = HidingAuthorizer::new();
    let (ctx, _warehouse) = SetupTestCatalog::builder()
        .pool(pool.clone())
        .storage_profile(memory_io_profile())
        .authorizer(authz.clone())
        .number_of_warehouses(1)
        .build()
        .setup()
        .await;

    // Prefix match: the action debug-formats with its `name` field, so block the
    // bare variant name rather than a particular name.
    authz.block_action("project:CreateWarehouse");

    let err = ApiServer::validate_warehouse(
        CreateWarehouseRequest::builder()
            .warehouse_name(format!("denied-{}", Uuid::now_v7()))
            .storage_profile(memory_io_profile())
            .build(),
        ctx.clone(),
        random_request_metadata(),
    )
    .await
    .expect_err("validate must not probe storage without create permission");
    assert_eq!(err.error.code, 403);
}

/// Refused with the forbidden error that names `action`.
#[track_caller]
fn assert_refused<T: std::fmt::Debug>(
    label: &str,
    result: lakekeeper::api::Result<T>,
    action: &str,
    warehouse_id: WarehouseId,
) {
    let err = result.expect_err(label);
    assert_eq!(err.error.code, 403, "{label}");
    assert_eq!(err.error.r#type, "WarehouseActionForbidden", "{label}");
    assert_eq!(
        err.error.message,
        format!("Warehouse action `{action}` forbidden on warehouse `{warehouse_id}`"),
        "{label}"
    );
}

/// Calls each storage endpoint and returns its result in a fixed order: the credential
/// replacement and its dry run, the profile change and its dry run, the settings change,
/// then the check of the current storage.
async fn call_storage_endpoints(
    ctx: &lakekeeper::api::ApiContext<
        lakekeeper::service::State<HidingAuthorizer, PostgresBackend, SecretsState>,
    >,
    warehouse_id: WarehouseId,
) -> StorageEndpointResults {
    StorageEndpointResults {
        credential: ApiServer::update_storage_credential(
            warehouse_id,
            UpdateWarehouseCredentialRequest {
                new_storage_credential: None,
            },
            ctx.clone(),
            random_request_metadata(),
        )
        .await
        .map(drop),
        validate_credential: ApiServer::validate_storage_credential(
            warehouse_id,
            UpdateWarehouseCredentialRequest {
                new_storage_credential: None,
            },
            ctx.clone(),
            random_request_metadata(),
        )
        .await
        .map(drop),
        profile: ApiServer::update_storage(
            warehouse_id,
            UpdateWarehouseStorageRequest {
                storage_profile: memory_io_profile(),
                storage_credential: None,
            },
            ctx.clone(),
            random_request_metadata(),
        )
        .await
        .map(drop),
        validate_profile: ApiServer::validate_storage_profile(
            warehouse_id,
            UpdateWarehouseStorageRequest {
                storage_profile: memory_io_profile(),
                storage_credential: None,
            },
            ctx.clone(),
            random_request_metadata(),
        )
        .await
        .map(drop),
        settings: ApiServer::update_storage_settings(
            warehouse_id,
            StorageSettingsPatch::from_json(serde_json::json!({"type": "memory"})).unwrap(),
            ctx.clone(),
            random_request_metadata(),
        )
        .await
        .map(drop),
        validate_access: ApiServer::validate_storage_access(
            warehouse_id,
            ctx.clone(),
            random_request_metadata(),
        )
        .await
        .map(drop),
    }
}

struct StorageEndpointResults {
    credential: lakekeeper::api::Result<()>,
    validate_credential: lakekeeper::api::Result<()>,
    profile: lakekeeper::api::Result<()>,
    validate_profile: lakekeeper::api::Result<()>,
    settings: lakekeeper::api::Result<()>,
    validate_access: lakekeeper::api::Result<()>,
}

/// A catalog with one memory warehouse, authorized by a [`HidingAuthorizer`].
async fn storage_catalog(
    pool: PgPool,
) -> (
    lakekeeper::api::ApiContext<
        lakekeeper::service::State<HidingAuthorizer, PostgresBackend, SecretsState>,
    >,
    HidingAuthorizer,
    WarehouseId,
) {
    let authz = HidingAuthorizer::new();
    let (ctx, warehouse) = SetupTestCatalog::builder()
        .pool(pool)
        .storage_profile(memory_io_profile())
        .authorizer(authz.clone())
        .number_of_warehouses(1)
        .build()
        .setup()
        .await;
    (ctx, authz, warehouse.warehouse_id)
}

/// Replacing the credential asks `update_storage_credential`. Changing the profile also
/// replaces the credential, so it asks it too. Changing the settings keeps the credential,
/// so it does not ask it. Each dry run asks what its mutation asks; checking the current
/// storage does not ask it.
#[lakekeeper_storage_postgres::db_test]
async fn test_storage_credential_action_is_asked_by_credential_and_profile_changes(pool: PgPool) {
    let (ctx, authz, warehouse_id) = storage_catalog(pool).await;
    authz.block_action(&format!(
        "warehouse:{:?}",
        CatalogWarehouseAction::UpdateStorageCredential
    ));

    let results = call_storage_endpoints(&ctx, warehouse_id).await;
    let refused = "update_storage_credential";
    assert_refused("credential", results.credential, refused, warehouse_id);
    assert_refused(
        "validate credential",
        results.validate_credential,
        refused,
        warehouse_id,
    );
    assert_refused("profile", results.profile, refused, warehouse_id);
    assert_refused(
        "validate profile",
        results.validate_profile,
        refused,
        warehouse_id,
    );
    results
        .settings
        .expect("changing the settings does not ask update_storage_credential");
    results
        .validate_access
        .expect("validate access asks update_storage only");
}

/// Changing the profile, changing the settings and checking the current storage ask
/// `update_storage`; replacing the credential does not.
#[lakekeeper_storage_postgres::db_test]
async fn test_storage_action_is_not_asked_by_credential_changes(pool: PgPool) {
    let (ctx, authz, warehouse_id) = storage_catalog(pool).await;
    // A prefix block of `UpdateStorage` would also match `UpdateStorageCredential`.
    authz.block_action_exact(&format!(
        "warehouse:{:?}",
        CatalogWarehouseAction::UpdateStorage
    ));

    let results = call_storage_endpoints(&ctx, warehouse_id).await;
    let refused = "update_storage";
    results
        .credential
        .expect("replacing the credential asks update_storage_credential only");
    results
        .validate_credential
        .expect("validate credential asks update_storage_credential only");
    assert_refused("profile", results.profile, refused, warehouse_id);
    assert_refused(
        "validate profile",
        results.validate_profile,
        refused,
        warehouse_id,
    );
    assert_refused("settings", results.settings, refused, warehouse_id);
    assert_refused(
        "validate access",
        results.validate_access,
        refused,
        warehouse_id,
    );
}

/// Changing the settings returns the warehouse, so it asks `get_metadata`. The other storage
/// operations do not.
#[lakekeeper_storage_postgres::db_test]
async fn test_metadata_action_is_asked_by_settings_changes_only(pool: PgPool) {
    let (ctx, authz, warehouse_id) = storage_catalog(pool).await;
    authz.block_action_exact(&format!(
        "warehouse:{:?}",
        CatalogWarehouseAction::GetMetadata
    ));

    let results = call_storage_endpoints(&ctx, warehouse_id).await;
    assert_refused("settings", results.settings, "get_metadata", warehouse_id);
    results.credential.expect("credential");
    results.validate_credential.expect("validate credential");
    results.profile.expect("profile");
    results.validate_profile.expect("validate profile");
    results.validate_access.expect("validate access");
}

/// The id-availability check reports what the dry run can actually determine:
/// skipped when no id was requested, failed when the id is held by a warehouse in
/// this project, passed otherwise.
#[lakekeeper_storage_postgres::db_test]
async fn test_validate_warehouse_id_availability(pool: PgPool) {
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
    let existing = PostgresBackend::list_warehouses(
        &project_id,
        Some(WarehouseStatus::active_and_inactive().to_vec()),
        ctx.v1_state.catalog.clone(),
    )
    .await
    .unwrap();
    let taken = existing.first().unwrap().warehouse_id;

    // No id requested: nothing to check, and the report says so rather than
    // silently omitting the check.
    let response = ApiServer::validate_warehouse(
        CreateWarehouseRequest::builder()
            .warehouse_name(format!("no-id-{}", Uuid::now_v7()))
            .storage_profile(memory_io_profile())
            .build(),
        ctx.clone(),
        random_request_metadata(),
    )
    .await
    .unwrap();
    assert_report_is_exhaustive(&response);
    assert_eq!(
        status_of(&response, ValidationCheckName::WarehouseIdAvailable),
        ValidationCheckStatus::Skipped
    );
    assert!(response.valid, "{:?}", response.checks);

    // A free id passes.
    let response = ApiServer::validate_warehouse(
        CreateWarehouseRequest::builder()
            .warehouse_name(format!("free-id-{}", Uuid::now_v7()))
            .warehouse_id(WarehouseId::new_random())
            .storage_profile(memory_io_profile())
            .build(),
        ctx.clone(),
        random_request_metadata(),
    )
    .await
    .unwrap();
    assert_report_is_exhaustive(&response);
    assert_eq!(
        status_of(&response, ValidationCheckName::WarehouseIdAvailable),
        ValidationCheckStatus::Passed
    );
    assert!(response.valid, "{:?}", response.checks);

    // An id held by a warehouse in this project fails, and the whole report is
    // invalid because of it.
    let response = ApiServer::validate_warehouse(
        CreateWarehouseRequest::builder()
            .warehouse_name(format!("taken-id-{}", Uuid::now_v7()))
            .warehouse_id(taken)
            .storage_profile(memory_io_profile())
            .build(),
        ctx.clone(),
        random_request_metadata(),
    )
    .await
    .unwrap();
    assert_report_is_exhaustive(&response);
    assert_eq!(
        status_of(&response, ValidationCheckName::WarehouseIdAvailable),
        ValidationCheckStatus::Failed
    );
    assert!(!response.valid, "{:?}", response.checks);

    // Nothing was created by any of the three dry runs.
    let after = PostgresBackend::list_warehouses(
        &project_id,
        Some(WarehouseStatus::active_and_inactive().to_vec()),
        ctx.v1_state.catalog.clone(),
    )
    .await
    .unwrap();
    assert_eq!(after.len(), existing.len());
}
