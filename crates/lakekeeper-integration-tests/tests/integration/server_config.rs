use std::sync::Arc;

use lakekeeper::{
    CONFIG, ProjectId,
    api::{
        RequestMetadata,
        iceberg::v1::{
            ErrorModel,
            config::{GetConfigQueryParams, Service as _},
        },
        management::v1::{
            ApiServer,
            warehouse::{Service as _, TabularDeleteProfile},
        },
    },
    server::CatalogServer,
    service::{
        WarehouseNameNotFound,
        authz::tests::HidingAuthorizer,
        events::{
            AuthorizationFailureReason, EventListener,
            context::{EntityField, EntityType},
        },
    },
};
use lakekeeper_integration_tests::{
    CapturingAuthzListener, RecordedEntity, memory_io_profile, setup,
};
use sqlx::PgPool;

fn config_query(project: &ProjectId, warehouse_name: &str) -> GetConfigQueryParams {
    GetConfigQueryParams {
        warehouse: Some(format!("{project}/{warehouse_name}")),
    }
}

#[lakekeeper_storage_postgres::db_test]
async fn test_get_config_visible_warehouse(pool: PgPool) {
    let (ctx, warehouse) = setup(
        pool,
        memory_io_profile(),
        None,
        HidingAuthorizer::new(),
        TabularDeleteProfile::Hard {},
        None,
        1,
        None,
    )
    .await;

    let config = CatalogServer::get_config(
        config_query(&warehouse.project_id, &warehouse.warehouse_name),
        ctx,
        RequestMetadata::new_unauthenticated(),
    )
    .await
    .unwrap();
    assert_eq!(
        config.overrides.get("uri"),
        Some(&RequestMetadata::new_unauthenticated().base_uri_catalog())
    );
}

/// The spec defines `idempotency-key-lifetime` as a sibling of
/// `overrides`/`defaults`, and its presence is the *only* signal that the
/// server supports `Idempotency-Key` at all. Advertised inside `overrides`, a
/// conformant client concludes idempotency is unsupported and additionally
/// applies an unrecognized property to its own configuration.
#[lakekeeper_storage_postgres::db_test]
async fn test_get_config_advertises_idempotency_at_the_top_level(pool: PgPool) {
    let (ctx, warehouse) = setup(
        pool,
        memory_io_profile(),
        None,
        HidingAuthorizer::new(),
        TabularDeleteProfile::Hard {},
        None,
        1,
        None,
    )
    .await;

    let config = CatalogServer::get_config(
        config_query(&warehouse.project_id, &warehouse.warehouse_name),
        ctx,
        RequestMetadata::new_unauthenticated(),
    )
    .await
    .unwrap();

    // Idempotency is enabled by default, so the field must be populated. Whether
    // the *value* honours the configuration is covered by unit tests on the
    // mapping itself; what only an end-to-end run can show is where it lands in
    // the JSON a client actually parses.
    assert!(CONFIG.idempotency.enabled, "test presumes the default");
    let json = serde_json::to_value(&config).unwrap();

    assert_eq!(
        json["idempotency-key-lifetime"],
        serde_json::json!(CONFIG.idempotency.lifetime_iso8601())
    );
    for map in ["overrides", "defaults"] {
        assert!(
            json[map].get("idempotency-key-lifetime").is_none(),
            "leaked into {map}: {}",
            json[map]
        );
    }
}

/// A warehouse the caller cannot see must produce the *same* error as a
/// warehouse name that does not exist — otherwise the config endpoint leaks
/// warehouse-name existence (and the resolved UUID) to unauthorized callers.
/// See issue #1780: the project-level `list_warehouses` gate that previously
/// blocked this was removed because it forced an OpenFGA fan-out across every
/// warehouse in the project.
#[lakekeeper_storage_postgres::db_test]
async fn test_get_config_hidden_warehouse_indistinguishable_from_missing(pool: PgPool) {
    let authz = HidingAuthorizer::new();
    let (ctx, warehouse) = setup(
        pool,
        memory_io_profile(),
        None,
        authz.clone(),
        TabularDeleteProfile::Hard {},
        None,
        1,
        None,
    )
    .await;

    // Hide the (existing) warehouse from the authorizer.
    authz.hide(&format!("warehouse:{}", warehouse.warehouse_id));

    // Probe the existing-but-hidden warehouse by its real name.
    let hidden_err = CatalogServer::get_config(
        config_query(&warehouse.project_id, &warehouse.warehouse_name),
        ctx.clone(),
        RequestMetadata::new_unauthenticated(),
    )
    .await
    .expect_err("hidden warehouse must not be readable")
    .error;

    // The response for a hidden warehouse must be byte-identical (modulo the
    // random `error_id`) to the canonical "name does not exist" error for the
    // *same* name — i.e. the response is a pure function of the client-supplied
    // input, never of whether the warehouse actually exists or its UUID.
    let canonical_missing =
        ErrorModel::from(WarehouseNameNotFound::new(warehouse.warehouse_name.clone()));
    assert_eq!(hidden_err.code, 404);
    assert_eq!(hidden_err.r#type, canonical_missing.r#type);
    assert_eq!(hidden_err.message, canonical_missing.message);
    assert_eq!(hidden_err.stack, canonical_missing.stack);
    // The resolved warehouse UUID must never appear in the masked response.
    assert!(
        !hidden_err
            .message
            .contains(&warehouse.warehouse_id.to_string()),
        "masked error leaked the warehouse UUID: {}",
        hidden_err.message
    );

    // Sanity-check the other branch: a name that genuinely does not exist
    // produces the same error shape (type + code), echoing only its own input.
    let missing_err = CatalogServer::get_config(
        config_query(&warehouse.project_id, "does-not-exist"),
        ctx,
        RequestMetadata::new_unauthenticated(),
    )
    .await
    .expect_err("missing warehouse must error")
    .error;
    assert_eq!(missing_err.code, 404);
    assert_eq!(missing_err.r#type, hidden_err.r#type);
}

/// A config request on a warehouse that exists is recorded under the warehouse by its id:
/// allowed, refused for the action, and refused for a warehouse the caller cannot see, which
/// answers like a name that does not exist. Each refusal's record carries the answer.
#[lakekeeper_storage_postgres::db_test]
async fn a_config_request_records_a_found_warehouse_as_today(pool: PgPool) {
    let authz = HidingAuthorizer::new();
    let (ctx, warehouse) = setup(
        pool,
        memory_io_profile(),
        None,
        authz.clone(),
        TabularDeleteProfile::Hard {},
        None,
        1,
        None,
    )
    .await;
    let listener = Arc::new(CapturingAuthzListener::default());
    ctx.v1_state
        .events
        .append(listener.clone() as Arc<dyn EventListener>)
        .await;
    let get_config = || {
        CatalogServer::get_config(
            config_query(&warehouse.project_id, &warehouse.warehouse_name),
            ctx.clone(),
            RequestMetadata::new_unauthenticated(),
        )
    };

    get_config()
        .await
        .expect("an allowed request answers the config");

    authz.block_action("warehouse:GetConfig");
    let forbidden = get_config()
        .await
        .expect_err("a request without get_config is refused")
        .error;
    authz.unblock_action("warehouse:GetConfig");

    authz.hide(&format!("warehouse:{}", warehouse.warehouse_id));
    let hidden = get_config()
        .await
        .expect_err("a hidden warehouse is not readable")
        .error;

    assert_eq!(
        (forbidden.code, forbidden.r#type.as_str()),
        (403, "WarehouseActionForbidden")
    );
    let missing = ErrorModel::from(WarehouseNameNotFound::new(warehouse.warehouse_name.clone()));
    assert_eq!(
        (hidden.code, hidden.r#type.as_str(), hidden.message.as_str()),
        (404, missing.r#type.as_str(), missing.message.as_str())
    );
    assert_eq!(listener.settled_counts(1, 2).await, (1, 2));
    assert_eq!(
        listener.failure_reasons(),
        vec![
            AuthorizationFailureReason::ActionForbidden,
            AuthorizationFailureReason::CannotSeeResource
        ]
    );
    assert_eq!(
        listener.failed_error_messages(),
        vec![forbidden.message, hidden.message]
    );
    let by_id = vec![RecordedEntity {
        entity_type: EntityType::Warehouse,
        fields: vec![(EntityField::WarehouseId, warehouse.warehouse_id.to_string())],
    }];
    assert_eq!(
        listener.recorded_entities(),
        (vec![by_id.clone()], vec![by_id.clone(), by_id])
    );
}

/// A tag read that fails after the warehouse was found is recorded under the warehouse by its
/// id. The authorizer decides on tags, so the request reads them, and the first request puts the
/// warehouse in the cache, so the tag read is the first read that needs the closed pool.
#[lakekeeper_storage_postgres::db_test]
async fn a_failing_tag_read_of_a_found_warehouse_is_recorded_by_its_id(pool: PgPool) {
    let authz = HidingAuthorizer::new();
    let (ctx, warehouse) = setup(
        pool.clone(),
        memory_io_profile(),
        None,
        authz.clone(),
        TabularDeleteProfile::Hard {},
        None,
        1,
        None,
    )
    .await;
    authz.deny_when_tag("deny");
    let listener = Arc::new(CapturingAuthzListener::default());
    ctx.v1_state
        .events
        .append(listener.clone() as Arc<dyn EventListener>)
        .await;
    let get_config = || {
        CatalogServer::get_config(
            config_query(&warehouse.project_id, &warehouse.warehouse_name),
            ctx.clone(),
            RequestMetadata::new_unauthenticated(),
        )
    };
    get_config()
        .await
        .expect("an allowed request answers while the pool is open");

    pool.close().await;
    let err = get_config()
        .await
        .expect_err("a failing tag read must not answer the config")
        .error;

    assert_eq!(
        (err.code, err.r#type.as_str()),
        (503, "CatalogBackendError")
    );
    assert_eq!(listener.settled_counts(1, 1).await, (1, 1));
    assert_eq!(
        listener.failure_reasons(),
        vec![AuthorizationFailureReason::InternalCatalogError]
    );
    let by_id = vec![RecordedEntity {
        entity_type: EntityType::Warehouse,
        fields: vec![(EntityField::WarehouseId, warehouse.warehouse_id.to_string())],
    }];
    assert_eq!(
        listener.recorded_entities(),
        (vec![by_id.clone()], vec![by_id])
    );
}

/// A config request for a name no active warehouse has answers like today and is recorded under
/// the warehouse by project and name, with the answer the caller gets.
#[lakekeeper_storage_postgres::db_test]
async fn an_unknown_warehouse_name_is_recorded_by_project_and_name(pool: PgPool) {
    let (ctx, warehouse) = setup(
        pool,
        memory_io_profile(),
        None,
        HidingAuthorizer::new(),
        TabularDeleteProfile::Hard {},
        None,
        1,
        None,
    )
    .await;
    let listener = Arc::new(CapturingAuthzListener::default());
    ctx.v1_state
        .events
        .append(listener.clone() as Arc<dyn EventListener>)
        .await;

    let name = "no-such-warehouse";
    let err = CatalogServer::get_config(
        config_query(&warehouse.project_id, name),
        ctx,
        RequestMetadata::new_unauthenticated(),
    )
    .await
    .expect_err("an unknown name must not answer a config")
    .error;

    let missing = ErrorModel::from(WarehouseNameNotFound::new(name));
    assert_eq!(
        (err.code, err.r#type.as_str(), err.message.as_str()),
        (404, missing.r#type.as_str(), missing.message.as_str())
    );
    assert_eq!(err.stack, missing.stack);
    assert_eq!(listener.settled_counts(0, 1).await, (0, 1));
    assert_eq!(
        listener.failure_reasons(),
        vec![AuthorizationFailureReason::ResourceNotFound]
    );
    assert_eq!(listener.failed_error_messages(), vec![err.message]);
    let by_name = vec![RecordedEntity {
        entity_type: EntityType::Warehouse,
        fields: vec![
            (EntityField::ProjectId, warehouse.project_id.to_string()),
            (EntityField::WarehouseName, name.to_string()),
        ],
    }];
    assert_eq!(listener.recorded_entities(), (vec![], vec![by_name]));
}

/// A read of the name that fails answers like today and is recorded under the warehouse by
/// project and name. The request has no user, so no user write reads the closed pool first, and
/// it names no warehouse, and the name cache holds only names it found, so the read goes to the
/// closed pool.
#[lakekeeper_storage_postgres::db_test]
async fn a_failing_read_of_the_name_is_recorded(pool: PgPool) {
    let (ctx, warehouse) = setup(
        pool.clone(),
        memory_io_profile(),
        None,
        HidingAuthorizer::new(),
        TabularDeleteProfile::Hard {},
        None,
        1,
        None,
    )
    .await;
    let listener = Arc::new(CapturingAuthzListener::default());
    ctx.v1_state
        .events
        .append(listener.clone() as Arc<dyn EventListener>)
        .await;

    pool.close().await;
    let name = "never-asked-for";
    let err = CatalogServer::get_config(
        config_query(&warehouse.project_id, name),
        ctx,
        RequestMetadata::new_unauthenticated(),
    )
    .await
    .expect_err("a failing read of the name must not answer a config")
    .error;

    assert_eq!(
        (err.code, err.r#type.as_str()),
        (503, "CatalogBackendError")
    );
    assert_eq!(listener.settled_counts(0, 1).await, (0, 1));
    assert_eq!(
        listener.failure_reasons(),
        vec![AuthorizationFailureReason::InternalCatalogError]
    );
    let by_name = vec![RecordedEntity {
        entity_type: EntityType::Warehouse,
        fields: vec![
            (EntityField::ProjectId, warehouse.project_id.to_string()),
            (EntityField::WarehouseName, name.to_string()),
        ],
    }];
    assert_eq!(listener.recorded_entities(), (vec![], vec![by_name]));
}

/// A config request for an inactive warehouse answers like a name no warehouse has and is
/// recorded under the warehouse by project and name: only an active warehouse serves its config.
#[lakekeeper_storage_postgres::db_test]
async fn an_inactive_warehouse_answers_and_is_recorded_like_an_unknown_name(pool: PgPool) {
    let (ctx, warehouse) = setup(
        pool,
        memory_io_profile(),
        None,
        HidingAuthorizer::new(),
        TabularDeleteProfile::Hard {},
        None,
        1,
        None,
    )
    .await;
    ApiServer::deactivate_warehouse(
        warehouse.warehouse_id,
        ctx.clone(),
        RequestMetadata::new_unauthenticated(),
    )
    .await
    .expect("deactivating the warehouse");
    let listener = Arc::new(CapturingAuthzListener::default());
    ctx.v1_state
        .events
        .append(listener.clone() as Arc<dyn EventListener>)
        .await;

    let err = CatalogServer::get_config(
        config_query(&warehouse.project_id, &warehouse.warehouse_name),
        ctx,
        RequestMetadata::new_unauthenticated(),
    )
    .await
    .expect_err("an inactive warehouse must not answer a config")
    .error;

    let missing = ErrorModel::from(WarehouseNameNotFound::new(warehouse.warehouse_name.clone()));
    assert_eq!(
        (err.code, err.r#type.as_str(), err.message.as_str()),
        (404, missing.r#type.as_str(), missing.message.as_str())
    );
    assert_eq!(listener.settled_counts(0, 1).await, (0, 1));
    assert_eq!(
        listener.failure_reasons(),
        vec![AuthorizationFailureReason::ResourceNotFound]
    );
    let by_name = vec![RecordedEntity {
        entity_type: EntityType::Warehouse,
        fields: vec![
            (EntityField::ProjectId, warehouse.project_id.to_string()),
            (EntityField::WarehouseName, warehouse.warehouse_name.clone()),
        ],
    }];
    assert_eq!(listener.recorded_entities(), (vec![], vec![by_name]));
}
