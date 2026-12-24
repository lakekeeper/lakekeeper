// Extracted from crates/lakekeeper/src/api/management/v1/tasks.rs (schedule_lifecycle mod).
// VAK-437 split.

use std::sync::{Arc, LazyLock};

use iceberg::spec::{Schema, UnboundPartitionSpec};
use iceberg_ext::catalog::rest::CreateTableRequest;
use lakekeeper::{
    WarehouseId,
    api::{
        ApiContext, RequestMetadata,
        iceberg::{
            types::Prefix,
            v1::{DataAccess, NamespaceParameters, tables::TablesService as _},
        },
        management::v1::{
            ApiServer,
            project::Service as _,
            server::Service as _,
            task_queue::{
                QueueConfig, ScheduleTaskRequest, ScheduleTaskResponse, SetTaskQueueConfigRequest,
            },
            tasks::{ControlTaskAction, ControlTasksRequest, GetTaskDetailsQuery, Service as _},
            warehouse::{Service as _, TabularDeleteProfile},
        },
    },
    server::CatalogServer,
    service::{
        ArcProjectId, CatalogTaskOps, CatalogWarehouseOps as _, State, TableId, WarehouseStatus,
        WriteTransaction,
        authz::{AllowAllAuthorizer, Authorizer, tests::HidingAuthorizer},
        task_configs::TaskQueueConfigFilter,
        tasks::{
            QueueRegistration, QueueScope, TaskConfig, TaskData, TaskEntity, TaskId, TaskQueueName,
            TaskQueueRegistry, UserConfiguration, UserScheduling, WarehouseTaskEntityId,
            tabular_purge_queue, task_log_cleanup_queue,
        },
        warehouse_cache::WAREHOUSE_CACHE,
    },
};
use lakekeeper_integration_tests::{
    create_ns, enqueue_task, memory_io_profile, random_request_metadata, setup_with_registry,
};
use lakekeeper_storage_postgres::{PostgresBackend, SecretsState};
use serde::{Deserialize, Serialize};
use sqlx::PgPool;

static TEST_QUEUE_NAME: LazyLock<TaskQueueName> =
    LazyLock::new(|| "test_schedulable_lifecycle".into());
static REJECTING_QUEUE_NAME: LazyLock<TaskQueueName> =
    LazyLock::new(|| "test_schedulable_rejecting".into());

/// Marker property the rejecting queue's eligibility check looks at.
/// When set to `"reject"` on a table the queue refuses to schedule.
const REJECTION_MARKER_PROPERTY: &str = "schedule-test.reject-me";

/// Empty payload shared by both test queues.
#[derive(Clone, Debug, Default, Serialize, Deserialize)]
struct TestSchedulablePayload {}
impl TaskData for TestSchedulablePayload {}

#[derive(Clone, Debug, Default, Serialize, Deserialize)]
#[cfg_attr(feature = "open-api", derive(lakekeeper::utoipa::ToSchema))]
struct TestSchedulableConfig {}

impl TaskConfig for TestSchedulableConfig {
    fn queue_name() -> &'static TaskQueueName {
        &TEST_QUEUE_NAME
    }
    fn max_time_since_last_heartbeat() -> chrono::Duration {
        chrono::Duration::seconds(60)
    }
}

#[derive(Clone, Debug, Default, Serialize, Deserialize)]
#[cfg_attr(feature = "open-api", derive(lakekeeper::utoipa::ToSchema))]
struct RejectingSchedulableConfig {}

impl TaskConfig for RejectingSchedulableConfig {
    fn queue_name() -> &'static TaskQueueName {
        &REJECTING_QUEUE_NAME
    }
    fn max_time_since_last_heartbeat() -> chrono::Duration {
        chrono::Duration::seconds(60)
    }
    fn check_schedule_eligibility(
        _config: &Self,
        entity_properties: &std::collections::HashMap<String, String>,
        _entity: WarehouseTaskEntityId,
    ) -> Result<(), iceberg_ext::catalog::rest::ErrorModel> {
        if entity_properties
            .get(REJECTION_MARKER_PROPERTY)
            .map(String::as_str)
            == Some("reject")
        {
            return Err(iceberg_ext::catalog::rest::ErrorModel::bad_request(
                format!("rejected by test eligibility fn: {REJECTION_MARKER_PROPERTY}=reject"),
                "RejectedByTestEligibility",
                None,
            ));
        }
        Ok(())
    }
}

/// Registers [`TEST_QUEUE_NAME`], a warehouse queue with user scheduling and configuration
/// enabled.
async fn register_schedulable_test_queue(registry: &TaskQueueRegistry) {
    registry
        .register_queue::<TestSchedulableConfig, TestSchedulablePayload>(QueueRegistration {
            queue_name: &TEST_QUEUE_NAME,
            worker_fn: Arc::new(|_| Box::pin(async {})),
            num_workers: 0,
            scope: QueueScope::Warehouse,
            #[cfg(feature = "open-api")]
            user_scheduling: UserScheduling::Enabled {
                payload_schema: None,
            },
            #[cfg(not(feature = "open-api"))]
            user_scheduling: UserScheduling::Enabled,
            user_configuration: UserConfiguration::Enabled,
        })
        .await;
}

fn build_schema() -> Schema {
    use iceberg::spec::{NestedField, PrimitiveType};
    Schema::builder()
        .with_fields(vec![
            NestedField::required(1, "id", iceberg::spec::Type::Primitive(PrimitiveType::Int))
                .into(),
        ])
        .build()
        .unwrap()
}

#[lakekeeper_storage_postgres::db_test]
async fn schedule_then_409_then_runnow(pool: PgPool) {
    let (ctx, warehouse, registry) = setup_with_registry(
        pool,
        memory_io_profile(),
        None,
        AllowAllAuthorizer::default(),
        TabularDeleteProfile::Hard {},
        None,
        1,
        None,
    )
    .await;

    register_schedulable_test_queue(&registry).await;

    let warehouse_id = warehouse.warehouse_id;
    let ns = create_ns(ctx.clone(), warehouse_id.to_string(), "ns1".to_string()).await;
    let ns_params = NamespaceParameters {
        prefix: Some(Prefix(warehouse_id.to_string())),
        namespace: ns.namespace.clone(),
    };
    let table = CatalogServer::create_table(
        ns_params,
        CreateTableRequest {
            name: "tab-1".to_string(),
            location: None,
            schema: build_schema(),
            partition_spec: Some(UnboundPartitionSpec::builder().build()),
            write_order: None,
            stage_create: Some(false),
            properties: None,
        },
        DataAccess {
            vended_credentials: false,
            remote_signing: false,
        },
        ctx.clone(),
        RequestMetadata::new_unauthenticated(),
    )
    .await
    .unwrap();
    let table_id = table.metadata.uuid();

    let resp: ScheduleTaskResponse = ApiServer::schedule_task(
        warehouse_id,
        &TEST_QUEUE_NAME,
        ScheduleTaskRequest {
            entity: WarehouseTaskEntityId::Table {
                table_id: table_id.into(),
            },
            scheduled_for: None,
            payload: None,
        },
        ctx.clone(),
        RequestMetadata::new_unauthenticated(),
    )
    .await
    .expect("first schedule call should succeed");
    let first_task_id = resp.task_id;

    let err = ApiServer::schedule_task(
        warehouse_id,
        &TEST_QUEUE_NAME,
        ScheduleTaskRequest {
            entity: WarehouseTaskEntityId::Table {
                table_id: table_id.into(),
            },
            scheduled_for: None,
            payload: None,
        },
        ctx.clone(),
        RequestMetadata::new_unauthenticated(),
    )
    .await
    .expect_err("second schedule call must hit the unique index");
    assert_eq!(err.error.code, 409, "expected 409 Conflict, got {err:?}");
    assert_eq!(err.error.r#type, "TaskAlreadyActive");
    let id_str = first_task_id.to_string();
    assert!(
        err.error.message.contains(&id_str),
        "409 body must include the existing task-id ({id_str}); got: {}",
        err.error.message
    );

    ApiServer::control_tasks(
        warehouse_id,
        ControlTasksRequest {
            action: ControlTaskAction::RunNow,
            task_ids: vec![first_task_id],
        },
        ctx,
        RequestMetadata::new_unauthenticated(),
    )
    .await
    .expect("control_tasks RunNow on the existing task should succeed");
}

#[lakekeeper_storage_postgres::db_test]
async fn schedule_eligibility_rejection_surfaces_as_400(pool: PgPool) {
    let (ctx, warehouse, registry) = setup_with_registry(
        pool,
        memory_io_profile(),
        None,
        AllowAllAuthorizer::default(),
        TabularDeleteProfile::Hard {},
        None,
        1,
        None,
    )
    .await;

    registry
        .register_queue::<RejectingSchedulableConfig, TestSchedulablePayload>(QueueRegistration {
            queue_name: &REJECTING_QUEUE_NAME,
            worker_fn: Arc::new(|_| Box::pin(async {})),
            num_workers: 0,
            scope: QueueScope::Warehouse,
            #[cfg(feature = "open-api")]
            user_scheduling: UserScheduling::Enabled {
                payload_schema: None,
            },
            #[cfg(not(feature = "open-api"))]
            user_scheduling: UserScheduling::Enabled,
            user_configuration: UserConfiguration::Enabled,
        })
        .await;

    let warehouse_id = warehouse.warehouse_id;
    let ns = create_ns(ctx.clone(), warehouse_id.to_string(), "ns1".to_string()).await;
    let ns_params = NamespaceParameters {
        prefix: Some(Prefix(warehouse_id.to_string())),
        namespace: ns.namespace.clone(),
    };
    let table = CatalogServer::create_table(
        ns_params,
        CreateTableRequest {
            name: "tab-reject".to_string(),
            location: None,
            schema: build_schema(),
            partition_spec: Some(UnboundPartitionSpec::builder().build()),
            write_order: None,
            stage_create: Some(false),
            properties: Some(std::collections::HashMap::from([(
                REJECTION_MARKER_PROPERTY.to_string(),
                "reject".to_string(),
            )])),
        },
        DataAccess {
            vended_credentials: false,
            remote_signing: false,
        },
        ctx.clone(),
        RequestMetadata::new_unauthenticated(),
    )
    .await
    .expect("create_table should succeed");
    let table_id = table.metadata.uuid();

    let err = ApiServer::schedule_task(
        warehouse_id,
        &REJECTING_QUEUE_NAME,
        ScheduleTaskRequest {
            entity: WarehouseTaskEntityId::Table {
                table_id: table_id.into(),
            },
            scheduled_for: None,
            payload: None,
        },
        ctx,
        RequestMetadata::new_unauthenticated(),
    )
    .await
    .expect_err("eligibility rejection must surface as an error from the endpoint");

    assert_eq!(err.error.code, 400, "expected 400, got {err:?}");
    assert_eq!(
        err.error.r#type, "RejectedByTestEligibility",
        "endpoint must surface the queue's error code verbatim, got {err:?}"
    );
    assert!(
        err.error.message.contains(REJECTION_MARKER_PROPERTY),
        "endpoint must surface the queue's error message verbatim; got: {}",
        err.error.message
    );
}

#[lakekeeper_storage_postgres::db_test]
async fn schedule_unknown_queue_returns_404(pool: PgPool) {
    let (ctx, warehouse, _registry) = setup_with_registry(
        pool,
        memory_io_profile(),
        None,
        AllowAllAuthorizer::default(),
        TabularDeleteProfile::Hard {},
        None,
        1,
        None,
    )
    .await;
    let warehouse_id = warehouse.warehouse_id;
    let ns = create_ns(ctx.clone(), warehouse_id.to_string(), "ns1".to_string()).await;
    let table = CatalogServer::create_table(
        NamespaceParameters {
            prefix: Some(Prefix(warehouse_id.to_string())),
            namespace: ns.namespace.clone(),
        },
        CreateTableRequest {
            name: "t-unknown-queue".to_string(),
            location: None,
            schema: build_schema(),
            partition_spec: Some(UnboundPartitionSpec::builder().build()),
            write_order: None,
            stage_create: Some(false),
            properties: None,
        },
        DataAccess {
            vended_credentials: false,
            remote_signing: false,
        },
        ctx.clone(),
        RequestMetadata::new_unauthenticated(),
    )
    .await
    .expect("create_table should succeed");

    let unknown = TaskQueueName::from("never-registered-queue");
    let err = ApiServer::schedule_task(
        warehouse_id,
        &unknown,
        ScheduleTaskRequest {
            entity: WarehouseTaskEntityId::Table {
                table_id: table.metadata.uuid().into(),
            },
            scheduled_for: None,
            payload: None,
        },
        ctx,
        RequestMetadata::new_unauthenticated(),
    )
    .await
    .expect_err("unknown queue must not return 2xx");
    assert_eq!(err.error.code, 404, "expected 404, got {err:?}");
    assert_eq!(err.error.r#type, "QueueNotFound");
}

#[lakekeeper_storage_postgres::db_test]
async fn schedule_non_user_schedulable_queue_returns_400(pool: PgPool) {
    use lakekeeper::service::tasks::tabular_purge_queue::QUEUE_NAME as PURGE_QUEUE_NAME;

    let (ctx, warehouse, _registry) = setup_with_registry(
        pool,
        memory_io_profile(),
        None,
        AllowAllAuthorizer::default(),
        TabularDeleteProfile::Hard {},
        None,
        1,
        None,
    )
    .await;
    let warehouse_id = warehouse.warehouse_id;
    let ns = create_ns(ctx.clone(), warehouse_id.to_string(), "ns1".to_string()).await;
    let table = CatalogServer::create_table(
        NamespaceParameters {
            prefix: Some(Prefix(warehouse_id.to_string())),
            namespace: ns.namespace.clone(),
        },
        CreateTableRequest {
            name: "t-non-schedulable-queue".to_string(),
            location: None,
            schema: build_schema(),
            partition_spec: Some(UnboundPartitionSpec::builder().build()),
            write_order: None,
            stage_create: Some(false),
            properties: None,
        },
        DataAccess {
            vended_credentials: false,
            remote_signing: false,
        },
        ctx.clone(),
        RequestMetadata::new_unauthenticated(),
    )
    .await
    .expect("create_table should succeed");

    let err = ApiServer::schedule_task(
        warehouse_id,
        &PURGE_QUEUE_NAME,
        ScheduleTaskRequest {
            entity: WarehouseTaskEntityId::Table {
                table_id: table.metadata.uuid().into(),
            },
            scheduled_for: None,
            payload: None,
        },
        ctx,
        RequestMetadata::new_unauthenticated(),
    )
    .await
    .expect_err("non-schedulable queue must not return 2xx");
    assert_eq!(err.error.code, 400, "expected 400, got {err:?}");
    assert_eq!(err.error.r#type, "QueueNotUserSchedulable");
}

static TYPED_PAYLOAD_QUEUE_NAME: LazyLock<TaskQueueName> =
    LazyLock::new(|| "test_schedulable_typed_payload".into());

#[derive(Clone, Debug, Serialize, Deserialize)]
struct RequiredFieldPayload {
    #[allow(dead_code)]
    must_have: String,
}
impl TaskData for RequiredFieldPayload {}

#[derive(Clone, Debug, Default, Serialize, Deserialize)]
#[cfg_attr(feature = "open-api", derive(lakekeeper::utoipa::ToSchema))]
struct TypedPayloadConfig {}

impl TaskConfig for TypedPayloadConfig {
    fn queue_name() -> &'static TaskQueueName {
        &TYPED_PAYLOAD_QUEUE_NAME
    }
    fn max_time_since_last_heartbeat() -> chrono::Duration {
        chrono::Duration::seconds(60)
    }
}

#[lakekeeper_storage_postgres::db_test]
async fn schedule_invalid_payload_returns_400(pool: PgPool) {
    let (ctx, warehouse, registry) = setup_with_registry(
        pool,
        memory_io_profile(),
        None,
        AllowAllAuthorizer::default(),
        TabularDeleteProfile::Hard {},
        None,
        1,
        None,
    )
    .await;

    registry
        .register_queue::<TypedPayloadConfig, RequiredFieldPayload>(QueueRegistration {
            queue_name: &TYPED_PAYLOAD_QUEUE_NAME,
            worker_fn: Arc::new(|_| Box::pin(async {})),
            num_workers: 0,
            scope: QueueScope::Warehouse,
            #[cfg(feature = "open-api")]
            user_scheduling: UserScheduling::Enabled {
                payload_schema: None,
            },
            #[cfg(not(feature = "open-api"))]
            user_scheduling: UserScheduling::Enabled,
            user_configuration: UserConfiguration::Enabled,
        })
        .await;

    let warehouse_id = warehouse.warehouse_id;
    let ns = create_ns(ctx.clone(), warehouse_id.to_string(), "ns1".to_string()).await;
    let table = CatalogServer::create_table(
        NamespaceParameters {
            prefix: Some(Prefix(warehouse_id.to_string())),
            namespace: ns.namespace.clone(),
        },
        CreateTableRequest {
            name: "t-bad-payload".to_string(),
            location: None,
            schema: build_schema(),
            partition_spec: Some(UnboundPartitionSpec::builder().build()),
            write_order: None,
            stage_create: Some(false),
            properties: None,
        },
        DataAccess {
            vended_credentials: false,
            remote_signing: false,
        },
        ctx.clone(),
        RequestMetadata::new_unauthenticated(),
    )
    .await
    .expect("create_table should succeed");

    let err = ApiServer::schedule_task(
        warehouse_id,
        &TYPED_PAYLOAD_QUEUE_NAME,
        ScheduleTaskRequest {
            entity: WarehouseTaskEntityId::Table {
                table_id: table.metadata.uuid().into(),
            },
            scheduled_for: None,
            payload: Some(serde_json::json!({"unexpected": 42})),
        },
        ctx,
        RequestMetadata::new_unauthenticated(),
    )
    .await
    .expect_err("malformed payload must not return 2xx");
    assert_eq!(err.error.code, 400, "expected 400, got {err:?}");
    assert_eq!(err.error.r#type, "InvalidTaskPayload");
}

#[lakekeeper_storage_postgres::db_test]
async fn schedule_missing_table_returns_404(pool: PgPool) {
    let (ctx, warehouse, registry) = setup_with_registry(
        pool,
        memory_io_profile(),
        None,
        AllowAllAuthorizer::default(),
        TabularDeleteProfile::Hard {},
        None,
        1,
        None,
    )
    .await;

    register_schedulable_test_queue(&registry).await;

    let err = ApiServer::schedule_task(
        warehouse.warehouse_id,
        &TEST_QUEUE_NAME,
        ScheduleTaskRequest {
            entity: WarehouseTaskEntityId::Table {
                table_id: TableId::new_random(),
            },
            scheduled_for: None,
            payload: None,
        },
        ctx,
        RequestMetadata::new_unauthenticated(),
    )
    .await
    .expect_err("missing table must not return 2xx");
    assert_eq!(err.error.code, 404, "expected 404, got {err:?}");
    assert_eq!(
        err.error.r#type, "NoSuchTableException",
        "missing-table 404 must carry the iceberg-standard error type, got {err:?}"
    );
}

static STRICT_WAREHOUSE_QUEUE_NAME: LazyLock<TaskQueueName> =
    LazyLock::new(|| "test_config_check_warehouse".into());
static STRICT_PROJECT_QUEUE_NAME: LazyLock<TaskQueueName> =
    LazyLock::new(|| "test_config_check_project".into());

/// Refuses `level: 0`, like [`StrictProjectConfig`].
#[derive(Clone, Debug, Default, Serialize, Deserialize)]
#[cfg_attr(feature = "open-api", derive(lakekeeper::utoipa::ToSchema))]
struct StrictWarehouseConfig {
    level: u32,
}

impl TaskConfig for StrictWarehouseConfig {
    fn queue_name() -> &'static TaskQueueName {
        &STRICT_WAREHOUSE_QUEUE_NAME
    }
    fn max_time_since_last_heartbeat() -> chrono::Duration {
        chrono::Duration::seconds(60)
    }
    fn check_config(config: &Self) -> Result<(), iceberg_ext::catalog::rest::ErrorModel> {
        check_level(config.level)
    }
}

#[derive(Clone, Debug, Default, Serialize, Deserialize)]
#[cfg_attr(feature = "open-api", derive(lakekeeper::utoipa::ToSchema))]
struct StrictProjectConfig {
    level: u32,
}

impl TaskConfig for StrictProjectConfig {
    fn queue_name() -> &'static TaskQueueName {
        &STRICT_PROJECT_QUEUE_NAME
    }
    fn max_time_since_last_heartbeat() -> chrono::Duration {
        chrono::Duration::seconds(60)
    }
    fn check_config(config: &Self) -> Result<(), iceberg_ext::catalog::rest::ErrorModel> {
        check_level(config.level)
    }
}

fn check_level(level: u32) -> Result<(), iceberg_ext::catalog::rest::ErrorModel> {
    if level == 0 {
        return Err(iceberg_ext::catalog::rest::ErrorModel::bad_request(
            "level must be at least 1",
            "TestLevelTooLow",
            None,
        ));
    }
    Ok(())
}

fn set_config_request(level: u32) -> SetTaskQueueConfigRequest {
    SetTaskQueueConfigRequest {
        queue_config: QueueConfig::from_json(serde_json::json!({ "level": level })),
        max_seconds_since_last_heartbeat: None,
    }
}

#[lakekeeper_storage_postgres::db_test]
async fn set_config_refused_by_check_config_is_not_stored(pool: PgPool) {
    let (ctx, warehouse, registry) = setup_with_registry(
        pool,
        memory_io_profile(),
        None,
        AllowAllAuthorizer::default(),
        TabularDeleteProfile::Hard {},
        None,
        1,
        None,
    )
    .await;
    registry
        .register_queue::<StrictWarehouseConfig, TestSchedulablePayload>(QueueRegistration {
            queue_name: &STRICT_WAREHOUSE_QUEUE_NAME,
            worker_fn: Arc::new(|_| Box::pin(async {})),
            num_workers: 0,
            scope: QueueScope::Warehouse,
            user_scheduling: UserScheduling::Disabled,
            user_configuration: UserConfiguration::Enabled,
        })
        .await;
    registry
        .register_queue::<StrictProjectConfig, TestSchedulablePayload>(QueueRegistration {
            queue_name: &STRICT_PROJECT_QUEUE_NAME,
            worker_fn: Arc::new(|_| Box::pin(async {})),
            num_workers: 0,
            scope: QueueScope::Project,
            user_scheduling: UserScheduling::Disabled,
            user_configuration: UserConfiguration::Enabled,
        })
        .await;
    let warehouse_id = warehouse.warehouse_id;

    // Warehouse route: an accepted config is stored; a refused one leaves it in place.
    ApiServer::set_task_queue_config(
        warehouse_id,
        &STRICT_WAREHOUSE_QUEUE_NAME,
        set_config_request(2),
        ctx.clone(),
        RequestMetadata::new_unauthenticated(),
    )
    .await
    .expect("level 2 must be accepted");
    let err = ApiServer::set_task_queue_config(
        warehouse_id,
        &STRICT_WAREHOUSE_QUEUE_NAME,
        set_config_request(0),
        ctx.clone(),
        RequestMetadata::new_unauthenticated(),
    )
    .await
    .expect_err("warehouse route: level 0 must be refused");
    assert_eq!(
        (
            err.error.code,
            err.error.r#type.as_str(),
            err.error.message.as_str()
        ),
        (400, "TestLevelTooLow", "level must be at least 1")
    );
    let stored = ApiServer::get_task_queue_config(
        warehouse_id,
        &STRICT_WAREHOUSE_QUEUE_NAME,
        ctx.clone(),
        RequestMetadata::new_unauthenticated(),
    )
    .await
    .unwrap();
    assert_eq!(stored.queue_config.config, serde_json::json!({"level": 2}));

    // Project route: the same check applies.
    let err = ApiServer::set_project_task_queue_config(
        &STRICT_PROJECT_QUEUE_NAME,
        set_config_request(0),
        ctx.clone(),
        project_metadata(&warehouse.project_id),
    )
    .await
    .expect_err("project route: level 0 must be refused");
    assert_eq!(
        (
            err.error.code,
            err.error.r#type.as_str(),
            err.error.message.as_str()
        ),
        (400, "TestLevelTooLow", "level must be at least 1")
    );
    let stored = ApiServer::get_project_task_queue_config(
        &STRICT_PROJECT_QUEUE_NAME,
        ctx,
        project_metadata(&warehouse.project_id),
    )
    .await
    .unwrap();
    assert_eq!(stored.queue_config.config, serde_json::json!({}));
}

#[lakekeeper_storage_postgres::db_test]
async fn get_config_of_unregistered_queue_returns_404(pool: PgPool) {
    let (ctx, warehouse, _registry) = setup_with_registry(
        pool,
        memory_io_profile(),
        None,
        AllowAllAuthorizer::default(),
        TabularDeleteProfile::Hard {},
        None,
        1,
        None,
    )
    .await;
    let unknown = TaskQueueName::from("never-registered-queue");
    let expected = (
        404,
        "QueueNotFound".to_string(),
        "Queue 'never-registered-queue' not found! Configurable queues: \
         [soft_deletion, table_health, tabular_purge, task_log_cleanup]"
            .to_string(),
    );

    let err = ApiServer::get_task_queue_config(
        warehouse.warehouse_id,
        &unknown,
        ctx.clone(),
        RequestMetadata::new_unauthenticated(),
    )
    .await
    .expect_err("warehouse route: unknown queue must not return 2xx");
    assert_eq!(
        (err.error.code, err.error.r#type, err.error.message),
        expected
    );

    let err = ApiServer::get_project_task_queue_config(
        &unknown,
        ctx,
        project_metadata(&warehouse.project_id),
    )
    .await
    .expect_err("project route: unknown queue must not return 2xx");
    assert_eq!(
        (err.error.code, err.error.r#type, err.error.message),
        expected
    );
}

#[lakekeeper_storage_postgres::db_test]
async fn get_config_of_registered_queue_without_config_returns_empty_config(pool: PgPool) {
    let (ctx, warehouse, _registry) = setup_with_registry(
        pool,
        memory_io_profile(),
        None,
        AllowAllAuthorizer::default(),
        TabularDeleteProfile::Hard {},
        None,
        1,
        None,
    )
    .await;

    // `tabular_expiration` is the name `soft_deletion` had before a rename.
    for queue_name in ["soft_deletion", "tabular_expiration"] {
        let response = ApiServer::get_task_queue_config(
            warehouse.warehouse_id,
            &TaskQueueName::from(queue_name),
            ctx.clone(),
            RequestMetadata::new_unauthenticated(),
        )
        .await
        .unwrap();
        assert_eq!(
            (
                response.queue_config.queue_name.as_str(),
                response.queue_config.config,
                response.max_seconds_since_last_heartbeat
            ),
            ("soft_deletion", serde_json::json!({}), None),
            "{queue_name}"
        );
        assert_eq!(
            response.effective_config,
            Some(serde_json::json!({})),
            "{queue_name}"
        );
    }
}

static FILLED_QUEUE_NAME: LazyLock<TaskQueueName> =
    LazyLock::new(|| "test_effective_config".into());

/// A saved `level` is kept; a missing one reads as 7.
#[derive(Clone, Debug, Default, Serialize, Deserialize)]
#[cfg_attr(feature = "open-api", derive(lakekeeper::utoipa::ToSchema))]
#[serde(default)]
struct FilledWarehouseConfig {
    level: Option<u32>,
}

impl TaskConfig for FilledWarehouseConfig {
    fn queue_name() -> &'static TaskQueueName {
        &FILLED_QUEUE_NAME
    }
    fn max_time_since_last_heartbeat() -> chrono::Duration {
        chrono::Duration::seconds(60)
    }
    fn effective(self) -> Self {
        Self {
            level: Some(self.level.unwrap_or(7)),
        }
    }
}

async fn register_warehouse_queue<C: TaskConfig>(
    registry: &lakekeeper::service::tasks::TaskQueueRegistry,
    queue_name: &'static TaskQueueName,
) {
    registry
        .register_queue::<C, TestSchedulablePayload>(QueueRegistration {
            queue_name,
            worker_fn: Arc::new(|_| Box::pin(async {})),
            num_workers: 0,
            scope: QueueScope::Warehouse,
            user_scheduling: UserScheduling::Disabled,
            user_configuration: UserConfiguration::Enabled,
        })
        .await;
}

#[lakekeeper_storage_postgres::db_test]
async fn get_config_without_saved_config_shows_the_effective_config(pool: PgPool) {
    let (ctx, warehouse, registry) = setup_with_registry(
        pool,
        memory_io_profile(),
        None,
        AllowAllAuthorizer::default(),
        TabularDeleteProfile::Hard {},
        None,
        1,
        None,
    )
    .await;
    register_warehouse_queue::<FilledWarehouseConfig>(&registry, &FILLED_QUEUE_NAME).await;

    let resp = ApiServer::get_task_queue_config(
        warehouse.warehouse_id,
        &FILLED_QUEUE_NAME,
        ctx,
        RequestMetadata::new_unauthenticated(),
    )
    .await
    .unwrap();
    assert_eq!(resp.queue_config.config, serde_json::json!({}));
    assert_eq!(resp.effective_config, Some(serde_json::json!({"level": 7})));
}

#[lakekeeper_storage_postgres::db_test]
async fn get_config_shows_saved_config_and_effective_config(pool: PgPool) {
    let (ctx, warehouse, registry) = setup_with_registry(
        pool,
        memory_io_profile(),
        None,
        AllowAllAuthorizer::default(),
        TabularDeleteProfile::Hard {},
        None,
        1,
        None,
    )
    .await;
    register_warehouse_queue::<FilledWarehouseConfig>(&registry, &FILLED_QUEUE_NAME).await;
    ApiServer::set_task_queue_config(
        warehouse.warehouse_id,
        &FILLED_QUEUE_NAME,
        set_config_request(2),
        ctx.clone(),
        RequestMetadata::new_unauthenticated(),
    )
    .await
    .unwrap();

    let resp = ApiServer::get_task_queue_config(
        warehouse.warehouse_id,
        &FILLED_QUEUE_NAME,
        ctx,
        RequestMetadata::new_unauthenticated(),
    )
    .await
    .unwrap();
    assert_eq!(resp.queue_config.config, serde_json::json!({"level": 2}));
    assert_eq!(resp.effective_config, Some(serde_json::json!({"level": 2})));
}

#[lakekeeper_storage_postgres::db_test]
async fn get_config_leaves_out_the_effective_config_when_the_queue_cannot_read_the_config(
    pool: PgPool,
) {
    let (ctx, warehouse, registry) = setup_with_registry(
        pool,
        memory_io_profile(),
        None,
        AllowAllAuthorizer::default(),
        TabularDeleteProfile::Hard {},
        None,
        1,
        None,
    )
    .await;
    register_warehouse_queue::<StrictWarehouseConfig>(&registry, &STRICT_WAREHOUSE_QUEUE_NAME)
        .await;

    let resp = ApiServer::get_task_queue_config(
        warehouse.warehouse_id,
        &STRICT_WAREHOUSE_QUEUE_NAME,
        ctx,
        RequestMetadata::new_unauthenticated(),
    )
    .await
    .unwrap();
    assert_eq!(resp.queue_config.config, serde_json::json!({}));
    assert_eq!(resp.effective_config, None);
}

/// Scheduling a task for a table answers "not found" to a caller who cannot see the table,
/// and "forbidden" to one who can see it but may not control its tasks.
#[lakekeeper_storage_postgres::db_test]
async fn scheduling_for_a_hidden_table_is_not_found(pool: PgPool) {
    let authz = HidingAuthorizer::new();
    let (ctx, warehouse, registry) = setup_with_registry(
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
    register_schedulable_test_queue(&registry).await;
    let warehouse_id = warehouse.warehouse_id;
    let ns = create_ns(ctx.clone(), warehouse_id.to_string(), "ns1".to_string()).await;
    let table = CatalogServer::create_table(
        NamespaceParameters {
            prefix: Some(Prefix(warehouse_id.to_string())),
            namespace: ns.namespace.clone(),
        },
        CreateTableRequest {
            name: "tab-1".to_string(),
            location: None,
            schema: build_schema(),
            partition_spec: Some(UnboundPartitionSpec::builder().build()),
            write_order: None,
            stage_create: Some(false),
            properties: None,
        },
        DataAccess {
            vended_credentials: false,
            remote_signing: false,
        },
        ctx.clone(),
        random_request_metadata(),
    )
    .await
    .unwrap();
    let table_id = table.metadata.uuid();
    let schedule = || {
        ApiServer::schedule_task(
            warehouse_id,
            &TEST_QUEUE_NAME,
            ScheduleTaskRequest {
                entity: WarehouseTaskEntityId::Table {
                    table_id: table_id.into(),
                },
                scheduled_for: None,
                payload: None,
            },
            ctx.clone(),
            random_request_metadata(),
        )
    };
    authz.block_action("warehouse:ControlAllTasks");
    authz.block_action("table:ControlTasks");

    let err = schedule().await.unwrap_err();
    assert_eq!(err.error.code, 403, "{err:?}");
    assert_eq!(err.error.r#type, "TableActionForbidden");

    authz.hide(&format!("table:{warehouse_id}/{table_id}"));
    let err = schedule().await.unwrap_err();
    assert_eq!(err.error.code, 404, "{err:?}");
    assert_eq!(err.error.r#type, "NoSuchTableException");
}

/// Task details on a table decide on a warehouse at least as new as the table: a cached
/// warehouse that is older than the table needs is loaded again.
#[lakekeeper_storage_postgres::db_test]
async fn task_details_refresh_the_warehouse(pool: PgPool) {
    let authz = HidingAuthorizer::new();
    let (ctx, warehouse, registry) = setup_with_registry(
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
    register_schedulable_test_queue(&registry).await;
    let warehouse_id = warehouse.warehouse_id;
    let ns = create_ns(ctx.clone(), warehouse_id.to_string(), "ns1".to_string()).await;
    let table = CatalogServer::create_table(
        NamespaceParameters {
            prefix: Some(Prefix(warehouse_id.to_string())),
            namespace: ns.namespace.clone(),
        },
        CreateTableRequest {
            name: "tab-1".to_string(),
            location: None,
            schema: build_schema(),
            partition_spec: Some(UnboundPartitionSpec::builder().build()),
            write_order: None,
            stage_create: Some(false),
            properties: None,
        },
        DataAccess {
            vended_credentials: false,
            remote_signing: false,
        },
        ctx.clone(),
        random_request_metadata(),
    )
    .await
    .unwrap();
    let task_id = ApiServer::schedule_task(
        warehouse_id,
        &TEST_QUEUE_NAME,
        ScheduleTaskRequest {
            entity: WarehouseTaskEntityId::Table {
                table_id: table.metadata.uuid().into(),
            },
            scheduled_for: None,
            payload: None,
        },
        ctx.clone(),
        random_request_metadata(),
    )
    .await
    .unwrap()
    .task_id;
    let cached = PostgresBackend::get_warehouse_by_id(
        warehouse_id,
        WarehouseStatus::active(),
        ctx.v1_state.catalog.clone(),
    )
    .await
    .unwrap()
    .unwrap();

    // Another instance renames the warehouse; this instance keeps its cached entry.
    let mut transaction = WriteTransaction::<PostgresBackend>::begin(ctx.v1_state.catalog.clone())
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

    // Without the warehouse-wide permission, the details are decided on the table.
    authz.block_action("warehouse:GetAllTasks");
    ApiServer::get_task_details(
        warehouse_id,
        task_id,
        GetTaskDetailsQuery { num_attempts: None },
        ctx.clone(),
        random_request_metadata(),
    )
    .await
    .unwrap();

    let refreshed = WAREHOUSE_CACHE.get(&warehouse_id).await.unwrap().warehouse;
    assert_eq!(refreshed.version, renamed.version);
    assert_eq!(refreshed.name, "renamed");
}

static UNCONFIGURABLE_WAREHOUSE_QUEUE_NAME: LazyLock<TaskQueueName> =
    LazyLock::new(|| "test_unconfigurable_warehouse".into());
static UNCONFIGURABLE_PROJECT_QUEUE_NAME: LazyLock<TaskQueueName> =
    LazyLock::new(|| "test_unconfigurable_project".into());

#[derive(Clone, Debug, Default, Serialize, Deserialize)]
#[cfg_attr(feature = "open-api", derive(lakekeeper::utoipa::ToSchema))]
struct UnconfigurableWarehouseConfig {}

impl TaskConfig for UnconfigurableWarehouseConfig {
    fn queue_name() -> &'static TaskQueueName {
        &UNCONFIGURABLE_WAREHOUSE_QUEUE_NAME
    }
    fn max_time_since_last_heartbeat() -> chrono::Duration {
        chrono::Duration::seconds(60)
    }
}

#[derive(Clone, Debug, Default, Serialize, Deserialize)]
#[cfg_attr(feature = "open-api", derive(lakekeeper::utoipa::ToSchema))]
struct UnconfigurableProjectConfig {}

impl TaskConfig for UnconfigurableProjectConfig {
    fn queue_name() -> &'static TaskQueueName {
        &UNCONFIGURABLE_PROJECT_QUEUE_NAME
    }
    fn max_time_since_last_heartbeat() -> chrono::Duration {
        chrono::Duration::seconds(60)
    }
}

/// Registers a warehouse and a project queue, both with user scheduling and configuration
/// disabled.
async fn register_unconfigurable_queues(registry: &TaskQueueRegistry) {
    registry
        .register_queue::<UnconfigurableWarehouseConfig, TestSchedulablePayload>(
            QueueRegistration {
                queue_name: &UNCONFIGURABLE_WAREHOUSE_QUEUE_NAME,
                worker_fn: Arc::new(|_| Box::pin(async {})),
                num_workers: 0,
                scope: QueueScope::Warehouse,
                user_scheduling: UserScheduling::Disabled,
                user_configuration: UserConfiguration::Disabled,
            },
        )
        .await;
    registry
        .register_queue::<UnconfigurableProjectConfig, TestSchedulablePayload>(QueueRegistration {
            queue_name: &UNCONFIGURABLE_PROJECT_QUEUE_NAME,
            worker_fn: Arc::new(|_| Box::pin(async {})),
            num_workers: 0,
            scope: QueueScope::Project,
            user_scheduling: UserScheduling::Disabled,
            user_configuration: UserConfiguration::Disabled,
        })
        .await;
}

/// The config routes answer for a queue registered with configuration disabled as for a queue
/// that is not registered: GET with 404, SET with 400. Neither lists the queue among the
/// configurable ones, and SET stores nothing.
#[lakekeeper_storage_postgres::db_test]
async fn config_of_queue_without_user_configuration_is_not_found(pool: PgPool) {
    let (ctx, warehouse, registry) = setup_with_registry(
        pool,
        memory_io_profile(),
        None,
        AllowAllAuthorizer::default(),
        TabularDeleteProfile::Hard {},
        None,
        1,
        None,
    )
    .await;
    register_unconfigurable_queues(&registry).await;
    let warehouse_id = warehouse.warehouse_id;
    let request = || SetTaskQueueConfigRequest {
        queue_config: QueueConfig::from_json(serde_json::json!({})),
        max_seconds_since_last_heartbeat: Some(1),
    };
    let not_found = |code: u16, queue_name: &TaskQueueName| {
        (
            code,
            "QueueNotFound".to_string(),
            format!(
                "Queue '{queue_name}' not found! Configurable queues: \
                 [soft_deletion, table_health, tabular_purge, task_log_cleanup]"
            ),
        )
    };

    // Warehouse routes.
    let queue_name = &*UNCONFIGURABLE_WAREHOUSE_QUEUE_NAME;
    let err = ApiServer::get_task_queue_config(
        warehouse_id,
        queue_name,
        ctx.clone(),
        RequestMetadata::new_unauthenticated(),
    )
    .await
    .expect_err("warehouse route: GET must not return 2xx");
    assert_eq!(
        (err.error.code, err.error.r#type, err.error.message),
        not_found(404, queue_name)
    );
    let err = ApiServer::set_task_queue_config(
        warehouse_id,
        queue_name,
        request(),
        ctx.clone(),
        RequestMetadata::new_unauthenticated(),
    )
    .await
    .expect_err("warehouse route: SET must not return 2xx");
    assert_eq!(
        (err.error.code, err.error.r#type, err.error.message),
        not_found(400, queue_name)
    );
    let stored = PostgresBackend::get_task_queue_config(
        &TaskQueueConfigFilter::WarehouseId { warehouse_id },
        queue_name,
        ctx.v1_state.catalog.clone(),
    )
    .await
    .unwrap();
    assert!(stored.is_none(), "warehouse route stored {stored:?}");

    // Project routes.
    let queue_name = &*UNCONFIGURABLE_PROJECT_QUEUE_NAME;
    let err = ApiServer::get_project_task_queue_config(
        queue_name,
        ctx.clone(),
        project_metadata(&warehouse.project_id),
    )
    .await
    .expect_err("project route: GET must not return 2xx");
    assert_eq!(
        (err.error.code, err.error.r#type, err.error.message),
        not_found(404, queue_name)
    );
    let err = ApiServer::set_project_task_queue_config(
        queue_name,
        request(),
        ctx.clone(),
        project_metadata(&warehouse.project_id),
    )
    .await
    .expect_err("project route: SET must not return 2xx");
    assert_eq!(
        (err.error.code, err.error.r#type, err.error.message),
        not_found(400, queue_name)
    );
    let stored = PostgresBackend::get_task_queue_config(
        &TaskQueueConfigFilter::ProjectId {
            project_id: warehouse.project_id.clone(),
        },
        queue_name,
        ctx.v1_state.catalog.clone(),
    )
    .await
    .unwrap();
    assert!(stored.is_none(), "project route stored {stored:?}");
}

/// A heartbeat timeout below one second is refused on both routes and stores nothing.
#[lakekeeper_storage_postgres::db_test]
async fn heartbeat_timeout_below_one_second_is_rejected(pool: PgPool) {
    let (ctx, warehouse, _registry) = setup_with_registry(
        pool,
        memory_io_profile(),
        None,
        AllowAllAuthorizer::default(),
        TabularDeleteProfile::Hard {},
        None,
        1,
        None,
    )
    .await;
    let warehouse_id = warehouse.warehouse_id;
    let request = |seconds: i64| SetTaskQueueConfigRequest {
        queue_config: QueueConfig::from_json(serde_json::json!({})),
        max_seconds_since_last_heartbeat: Some(seconds),
    };
    let rejected = |seconds: i64| {
        (
            400,
            "InvalidMaxSecondsSinceLastHeartbeat".to_string(),
            format!("`max-seconds-since-last-heartbeat` must be at least 1, got {seconds}"),
        )
    };
    let warehouse_filter = TaskQueueConfigFilter::WarehouseId { warehouse_id };
    let project_filter = TaskQueueConfigFilter::ProjectId {
        project_id: warehouse.project_id.clone(),
    };
    let stored_timeout = |filter: &TaskQueueConfigFilter, queue_name: &TaskQueueName| {
        let (filter, queue_name, catalog) = (
            filter.clone(),
            queue_name.clone(),
            ctx.v1_state.catalog.clone(),
        );
        async move {
            PostgresBackend::get_task_queue_config(&filter, &queue_name, catalog)
                .await
                .unwrap()
                .map(|config| config.max_seconds_since_last_heartbeat)
        }
    };

    // Warehouse route.
    let queue_name = &*tabular_purge_queue::QUEUE_NAME;
    for seconds in [0, -1] {
        let err = ApiServer::set_task_queue_config(
            warehouse_id,
            queue_name,
            request(seconds),
            ctx.clone(),
            RequestMetadata::new_unauthenticated(),
        )
        .await
        .expect_err("warehouse route must refuse the timeout");
        assert_eq!(
            (err.error.code, err.error.r#type, err.error.message),
            rejected(seconds)
        );
    }
    assert_eq!(stored_timeout(&warehouse_filter, queue_name).await, None);
    ApiServer::set_task_queue_config(
        warehouse_id,
        queue_name,
        request(1),
        ctx.clone(),
        RequestMetadata::new_unauthenticated(),
    )
    .await
    .unwrap();
    assert_eq!(
        stored_timeout(&warehouse_filter, queue_name).await,
        Some(Some(1))
    );

    // Project route.
    let queue_name = &*task_log_cleanup_queue::QUEUE_NAME;
    for seconds in [0, -1] {
        let err = ApiServer::set_project_task_queue_config(
            queue_name,
            request(seconds),
            ctx.clone(),
            project_metadata(&warehouse.project_id),
        )
        .await
        .expect_err("project route must refuse the timeout");
        assert_eq!(
            (err.error.code, err.error.r#type, err.error.message),
            rejected(seconds)
        );
    }
    assert_eq!(stored_timeout(&project_filter, queue_name).await, None);
    ApiServer::set_project_task_queue_config(
        queue_name,
        request(1),
        ctx.clone(),
        project_metadata(&warehouse.project_id),
    )
    .await
    .unwrap();
    assert_eq!(
        stored_timeout(&project_filter, queue_name).await,
        Some(Some(1))
    );
}

#[lakekeeper_storage_postgres::db_test]
async fn queue_without_user_configuration_is_listed_in_server_info(pool: PgPool) {
    let (ctx, _warehouse, registry) = setup_with_registry(
        pool,
        memory_io_profile(),
        None,
        AllowAllAuthorizer::default(),
        TabularDeleteProfile::Hard {},
        None,
        1,
        None,
    )
    .await;
    register_unconfigurable_queues(&registry).await;

    let server_info = ApiServer::server_info(ctx, RequestMetadata::new_unauthenticated())
        .await
        .unwrap();
    assert_eq!(
        server_info.queues,
        vec![
            "soft_deletion",
            "table_health",
            "table_health_enumeration",
            "tabular_purge",
            "task_log_cleanup",
            "test_unconfigurable_project",
            "test_unconfigurable_warehouse",
        ]
    );
}

type Ctx<A> = ApiContext<State<A, PostgresBackend, SecretsState>>;

/// Applies `action` to `task_ids` through the warehouse route.
async fn control_tasks<A: Authorizer + Clone>(
    ctx: &Ctx<A>,
    warehouse_id: WarehouseId,
    action: ControlTaskAction,
    task_ids: Vec<TaskId>,
) -> lakekeeper::api::Result<()> {
    ApiServer::control_tasks(
        warehouse_id,
        ControlTasksRequest { action, task_ids },
        ctx.clone(),
        random_request_metadata(),
    )
    .await
}

/// Request metadata that names the project `project_id`.
fn project_metadata(project_id: &ArcProjectId) -> RequestMetadata {
    let mut request_metadata = random_request_metadata();
    request_metadata.with_project_id((**project_id).clone());
    request_metadata
}

/// Applies `action` to `task_ids` through the project route.
async fn control_project_tasks<A: Authorizer + Clone>(
    ctx: &Ctx<A>,
    project_id: &ArcProjectId,
    action: ControlTaskAction,
    task_ids: Vec<TaskId>,
) -> lakekeeper::api::Result<()> {
    ApiServer::control_project_tasks(
        ControlTasksRequest { action, task_ids },
        ctx.clone(),
        project_metadata(project_id),
    )
    .await
}

/// When the task `task_id` of the warehouse is due.
async fn scheduled_for(
    ctx: &Ctx<AllowAllAuthorizer>,
    warehouse_id: WarehouseId,
    task_id: TaskId,
) -> chrono::DateTime<chrono::Utc> {
    ApiServer::get_task_details(
        warehouse_id,
        task_id,
        GetTaskDetailsQuery { num_attempts: None },
        ctx.clone(),
        random_request_metadata(),
    )
    .await
    .unwrap()
    .task
    .scheduled_for
}

/// When the task `task_id` of the project is due.
async fn project_task_scheduled_for(
    ctx: &Ctx<AllowAllAuthorizer>,
    project_id: &ArcProjectId,
    task_id: TaskId,
) -> chrono::DateTime<chrono::Utc> {
    ApiServer::get_project_task_details(
        task_id,
        GetTaskDetailsQuery { num_attempts: None },
        ctx.clone(),
        project_metadata(project_id),
    )
    .await
    .unwrap()
    .task
    .scheduled_for
}

static NOT_USER_SCHEDULABLE_QUEUE_NAME: LazyLock<TaskQueueName> =
    LazyLock::new(|| "test_not_user_schedulable".into());
static NOT_USER_SCHEDULABLE_QUEUE_LEGACY_NAME: LazyLock<TaskQueueName> =
    LazyLock::new(|| "test_not_user_schedulable_legacy".into());

/// A queue that also answers to a legacy name. The tests register it with
/// [`register_warehouse_queue`]: user scheduling disabled, configuration enabled.
#[derive(Clone, Debug, Default, Serialize, Deserialize)]
#[cfg_attr(feature = "open-api", derive(lakekeeper::utoipa::ToSchema))]
struct NotUserSchedulableConfig {}

impl TaskConfig for NotUserSchedulableConfig {
    fn queue_name() -> &'static TaskQueueName {
        &NOT_USER_SCHEDULABLE_QUEUE_NAME
    }
    fn max_time_since_last_heartbeat() -> chrono::Duration {
        chrono::Duration::seconds(60)
    }
    fn legacy_queue_names() -> Vec<&'static TaskQueueName> {
        vec![&NOT_USER_SCHEDULABLE_QUEUE_LEGACY_NAME]
    }
}

/// A `run-at` that moves a task of a queue without user scheduling to a later time is refused,
/// and no task of the request moves. Such a task moves to an earlier time, also one in the
/// future. A task of a queue with user scheduling moves to a later time.
#[lakekeeper_storage_postgres::db_test]
async fn run_at_later_than_due_is_refused_for_queue_without_user_scheduling(pool: PgPool) {
    use chrono::SubsecRound as _;

    let (ctx, warehouse, registry) = setup_with_registry(
        pool,
        memory_io_profile(),
        None,
        AllowAllAuthorizer::default(),
        TabularDeleteProfile::Hard {},
        None,
        1,
        None,
    )
    .await;
    register_schedulable_test_queue(&registry).await;
    register_warehouse_queue::<NotUserSchedulableConfig>(
        &registry,
        &NOT_USER_SCHEDULABLE_QUEUE_NAME,
    )
    .await;
    let warehouse_id = warehouse.warehouse_id;
    let entity = TaskEntity::Warehouse { warehouse_id };
    let due = (chrono::Utc::now() + chrono::Duration::days(2)).trunc_subsecs(0);
    let user_schedulable = enqueue_task(
        ctx.clone(),
        &TEST_QUEUE_NAME,
        &warehouse.project_id,
        entity.clone(),
        Some(due),
    )
    .await;
    let not_user_schedulable = enqueue_task(
        ctx.clone(),
        &NOT_USER_SCHEDULABLE_QUEUE_NAME,
        &warehouse.project_id,
        entity,
        Some(due),
    )
    .await;

    let later = due + chrono::Duration::days(1);
    let err = control_tasks(
        &ctx,
        warehouse_id,
        ControlTaskAction::RunAt {
            scheduled_for: later,
        },
        vec![user_schedulable, not_user_schedulable],
    )
    .await
    .expect_err("run-at later than due on a task of a queue without user scheduling");
    assert_eq!(
        (err.error.code, err.error.r#type, err.error.message),
        (
            400,
            "TaskCannotBeMovedLater".to_string(),
            format!(
                "Task '{not_user_schedulable}' of queue 'test_not_user_schedulable' is scheduled \
                 for {due}. A task of this queue cannot be moved to a later time in the future."
            )
        )
    );
    assert_eq!(
        scheduled_for(&ctx, warehouse_id, user_schedulable).await,
        due
    );
    assert_eq!(
        scheduled_for(&ctx, warehouse_id, not_user_schedulable).await,
        due
    );

    control_tasks(
        &ctx,
        warehouse_id,
        ControlTaskAction::RunAt {
            scheduled_for: later,
        },
        vec![user_schedulable],
    )
    .await
    .unwrap();
    assert_eq!(
        scheduled_for(&ctx, warehouse_id, user_schedulable).await,
        later
    );

    let earlier = (chrono::Utc::now() + chrono::Duration::hours(1)).trunc_subsecs(0);
    control_tasks(
        &ctx,
        warehouse_id,
        ControlTaskAction::RunAt {
            scheduled_for: earlier,
        },
        vec![not_user_schedulable],
    )
    .await
    .unwrap();
    assert_eq!(
        scheduled_for(&ctx, warehouse_id, not_user_schedulable).await,
        earlier
    );
}

/// A `run-at` with nanoseconds, which the database does not keep, can be repeated for a task of a
/// queue without user scheduling.
#[lakekeeper_storage_postgres::db_test]
async fn repeated_run_at_with_nanoseconds_is_accepted_for_queue_without_user_scheduling(
    pool: PgPool,
) {
    use chrono::SubsecRound as _;

    let (ctx, warehouse, registry) = setup_with_registry(
        pool,
        memory_io_profile(),
        None,
        AllowAllAuthorizer::default(),
        TabularDeleteProfile::Hard {},
        None,
        1,
        None,
    )
    .await;
    register_warehouse_queue::<NotUserSchedulableConfig>(
        &registry,
        &NOT_USER_SCHEDULABLE_QUEUE_NAME,
    )
    .await;
    let warehouse_id = warehouse.warehouse_id;
    let due = (chrono::Utc::now() + chrono::Duration::days(2)).trunc_subsecs(0);
    let task_id = enqueue_task(
        ctx.clone(),
        &NOT_USER_SCHEDULABLE_QUEUE_NAME,
        &warehouse.project_id,
        TaskEntity::Warehouse { warehouse_id },
        Some(due),
    )
    .await;

    let earlier = (chrono::Utc::now() + chrono::Duration::hours(1)).trunc_subsecs(0)
        + chrono::Duration::nanoseconds(123_456_789);
    for _ in 0..2 {
        control_tasks(
            &ctx,
            warehouse_id,
            ControlTaskAction::RunAt {
                scheduled_for: earlier,
            },
            vec![task_id],
        )
        .await
        .unwrap();
    }
    assert_eq!(
        scheduled_for(&ctx, warehouse_id, task_id).await,
        earlier.trunc_subsecs(6)
    );
}

/// An overdue task of a queue without user scheduling moves to a later time that is still in
/// the past.
#[lakekeeper_storage_postgres::db_test]
async fn run_at_later_in_the_past_moves_overdue_task_of_queue_without_user_scheduling(
    pool: PgPool,
) {
    use chrono::SubsecRound as _;

    let (ctx, warehouse, registry) = setup_with_registry(
        pool,
        memory_io_profile(),
        None,
        AllowAllAuthorizer::default(),
        TabularDeleteProfile::Hard {},
        None,
        1,
        None,
    )
    .await;
    register_warehouse_queue::<NotUserSchedulableConfig>(
        &registry,
        &NOT_USER_SCHEDULABLE_QUEUE_NAME,
    )
    .await;
    let warehouse_id = warehouse.warehouse_id;
    let due = (chrono::Utc::now() - chrono::Duration::hours(2)).trunc_subsecs(0);
    let task_id = enqueue_task(
        ctx.clone(),
        &NOT_USER_SCHEDULABLE_QUEUE_NAME,
        &warehouse.project_id,
        TaskEntity::Warehouse { warehouse_id },
        Some(due),
    )
    .await;

    let later_in_the_past = due + chrono::Duration::hours(1);
    control_tasks(
        &ctx,
        warehouse_id,
        ControlTaskAction::RunAt {
            scheduled_for: later_in_the_past,
        },
        vec![task_id],
    )
    .await
    .unwrap();
    assert_eq!(
        scheduled_for(&ctx, warehouse_id, task_id).await,
        later_in_the_past
    );
}

/// A `run-at` that moves a task of a queue with user scheduling to a later time more than 365 days
/// in the future is refused, and the task does not move.
#[lakekeeper_storage_postgres::db_test]
async fn run_at_later_beyond_the_schedule_horizon_is_refused_for_queue_with_user_scheduling(
    pool: PgPool,
) {
    use chrono::SubsecRound as _;

    let (ctx, warehouse, registry) = setup_with_registry(
        pool,
        memory_io_profile(),
        None,
        AllowAllAuthorizer::default(),
        TabularDeleteProfile::Hard {},
        None,
        1,
        None,
    )
    .await;
    register_schedulable_test_queue(&registry).await;
    let warehouse_id = warehouse.warehouse_id;
    let due = (chrono::Utc::now() + chrono::Duration::days(2)).trunc_subsecs(0);
    let task_id = enqueue_task(
        ctx.clone(),
        &TEST_QUEUE_NAME,
        &warehouse.project_id,
        TaskEntity::Warehouse { warehouse_id },
        Some(due),
    )
    .await;

    let too_late = (chrono::Utc::now() + chrono::Duration::days(366)).trunc_subsecs(0);
    let err = control_tasks(
        &ctx,
        warehouse_id,
        ControlTaskAction::RunAt {
            scheduled_for: too_late,
        },
        vec![task_id],
    )
    .await
    .expect_err("run-at more than 365 days in the future");
    assert_eq!(
        (err.error.code, err.error.r#type, err.error.message),
        (
            400,
            "ScheduledForTooFarInFuture".to_string(),
            format!(
                "Task '{task_id}' of queue 'test_schedulable_lifecycle' is scheduled for {due}. It \
                 cannot be moved to a later time more than 365 days in the future (got \
                 {too_late})."
            )
        )
    );
    assert_eq!(scheduled_for(&ctx, warehouse_id, task_id).await, due);
}

/// A `run-at` moves tasks to an earlier time more than 365 days in the future, on queues with and
/// without user scheduling.
#[lakekeeper_storage_postgres::db_test]
async fn run_at_earlier_beyond_the_schedule_horizon_moves_tasks(pool: PgPool) {
    use chrono::SubsecRound as _;

    let (ctx, warehouse, registry) = setup_with_registry(
        pool,
        memory_io_profile(),
        None,
        AllowAllAuthorizer::default(),
        TabularDeleteProfile::Hard {},
        None,
        1,
        None,
    )
    .await;
    register_schedulable_test_queue(&registry).await;
    register_warehouse_queue::<NotUserSchedulableConfig>(
        &registry,
        &NOT_USER_SCHEDULABLE_QUEUE_NAME,
    )
    .await;
    let warehouse_id = warehouse.warehouse_id;
    let entity = TaskEntity::Warehouse { warehouse_id };
    let due = (chrono::Utc::now() + chrono::Duration::days(730)).trunc_subsecs(0);
    let user_schedulable = enqueue_task(
        ctx.clone(),
        &TEST_QUEUE_NAME,
        &warehouse.project_id,
        entity.clone(),
        Some(due),
    )
    .await;
    let not_user_schedulable = enqueue_task(
        ctx.clone(),
        &NOT_USER_SCHEDULABLE_QUEUE_NAME,
        &warehouse.project_id,
        entity,
        Some(due),
    )
    .await;

    let earlier = due - chrono::Duration::days(230);
    control_tasks(
        &ctx,
        warehouse_id,
        ControlTaskAction::RunAt {
            scheduled_for: earlier,
        },
        vec![user_schedulable, not_user_schedulable],
    )
    .await
    .unwrap();
    assert_eq!(
        scheduled_for(&ctx, warehouse_id, user_schedulable).await,
        earlier
    );
    assert_eq!(
        scheduled_for(&ctx, warehouse_id, not_user_schedulable).await,
        earlier
    );
}

/// A task stored under the legacy name of a queue without user scheduling cannot be moved to a
/// later time in the future. The error names the queue by its current name.
#[lakekeeper_storage_postgres::db_test]
async fn run_at_later_than_due_is_refused_for_task_under_legacy_queue_name(pool: PgPool) {
    use chrono::SubsecRound as _;

    let (ctx, warehouse, registry) = setup_with_registry(
        pool,
        memory_io_profile(),
        None,
        AllowAllAuthorizer::default(),
        TabularDeleteProfile::Hard {},
        None,
        1,
        None,
    )
    .await;
    register_warehouse_queue::<NotUserSchedulableConfig>(
        &registry,
        &NOT_USER_SCHEDULABLE_QUEUE_NAME,
    )
    .await;
    let warehouse_id = warehouse.warehouse_id;
    let due = (chrono::Utc::now() + chrono::Duration::days(2)).trunc_subsecs(0);
    let task_id = enqueue_task(
        ctx.clone(),
        &NOT_USER_SCHEDULABLE_QUEUE_LEGACY_NAME,
        &warehouse.project_id,
        TaskEntity::Warehouse { warehouse_id },
        Some(due),
    )
    .await;

    let err = control_tasks(
        &ctx,
        warehouse_id,
        ControlTaskAction::RunAt {
            scheduled_for: due + chrono::Duration::hours(1),
        },
        vec![task_id],
    )
    .await
    .expect_err("run-at later than due on a task under a legacy queue name");
    assert_eq!(
        (err.error.code, err.error.r#type, err.error.message),
        (
            400,
            "TaskCannotBeMovedLater".to_string(),
            format!(
                "Task '{task_id}' of queue 'test_not_user_schedulable' is scheduled for {due}. A \
                 task of this queue cannot be moved to a later time in the future."
            )
        )
    );
    assert_eq!(scheduled_for(&ctx, warehouse_id, task_id).await, due);
}

static UNREGISTERED_QUEUE_NAME: LazyLock<TaskQueueName> =
    LazyLock::new(|| "test_unregistered".into());

/// A task of a queue this server does not register cannot be moved to a later time in the
/// future, and does not move. It moves to an earlier time.
#[lakekeeper_storage_postgres::db_test]
async fn run_at_later_than_due_is_refused_for_task_of_unregistered_queue(pool: PgPool) {
    use chrono::SubsecRound as _;

    let (ctx, warehouse, _registry) = setup_with_registry(
        pool,
        memory_io_profile(),
        None,
        AllowAllAuthorizer::default(),
        TabularDeleteProfile::Hard {},
        None,
        1,
        None,
    )
    .await;
    let warehouse_id = warehouse.warehouse_id;
    let due = (chrono::Utc::now() + chrono::Duration::days(2)).trunc_subsecs(0);
    let task_id = enqueue_task(
        ctx.clone(),
        &UNREGISTERED_QUEUE_NAME,
        &warehouse.project_id,
        TaskEntity::Warehouse { warehouse_id },
        Some(due),
    )
    .await;

    let err = control_tasks(
        &ctx,
        warehouse_id,
        ControlTaskAction::RunAt {
            scheduled_for: due + chrono::Duration::days(1),
        },
        vec![task_id],
    )
    .await
    .expect_err("run-at later than due on a task of an unregistered queue");
    assert_eq!(
        (err.error.code, err.error.r#type, err.error.message),
        (
            400,
            "TaskCannotBeMovedLater".to_string(),
            format!(
                "Task '{task_id}' of queue 'test_unregistered' is scheduled for {due}. This server \
                 does not know the queue, so the task cannot be moved to a later time in the \
                 future."
            )
        )
    );
    assert_eq!(scheduled_for(&ctx, warehouse_id, task_id).await, due);

    let earlier = (chrono::Utc::now() + chrono::Duration::hours(1)).trunc_subsecs(0);
    control_tasks(
        &ctx,
        warehouse_id,
        ControlTaskAction::RunAt {
            scheduled_for: earlier,
        },
        vec![task_id],
    )
    .await
    .unwrap();
    assert_eq!(scheduled_for(&ctx, warehouse_id, task_id).await, earlier);
}

/// Authorization runs first: on either route, a caller who may not control a task gets the
/// authorization error for a `run-at` in the future, also when the task's queue has user
/// scheduling disabled. `TaskCannotBeMovedLater` would tell that caller when the task is due.
#[lakekeeper_storage_postgres::db_test]
async fn run_at_without_permission_is_forbidden_for_queue_without_user_scheduling(pool: PgPool) {
    let authz = HidingAuthorizer::new();
    let (ctx, warehouse, registry) = setup_with_registry(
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
    register_warehouse_queue::<NotUserSchedulableConfig>(
        &registry,
        &NOT_USER_SCHEDULABLE_QUEUE_NAME,
    )
    .await;
    register_unconfigurable_queues(&registry).await;
    let warehouse_id = warehouse.warehouse_id;
    let project_id = &warehouse.project_id;
    let warehouse_task = enqueue_task(
        ctx.clone(),
        &NOT_USER_SCHEDULABLE_QUEUE_NAME,
        project_id,
        TaskEntity::Warehouse { warehouse_id },
        None,
    )
    .await;
    let project_task = enqueue_task(
        ctx.clone(),
        &UNCONFIGURABLE_PROJECT_QUEUE_NAME,
        project_id,
        TaskEntity::Project,
        None,
    )
    .await;
    authz.block_action("warehouse:ControlAllTasks");
    authz.block_action("project:ControlProjectTasks");
    let later = chrono::Utc::now() + chrono::Duration::hours(1);
    let run_later = || ControlTaskAction::RunAt {
        scheduled_for: later,
    };

    let err = control_tasks(&ctx, warehouse_id, run_later(), vec![warehouse_task])
        .await
        .expect_err("warehouse route: run-at without permission");
    assert_eq!(
        (err.error.code, err.error.r#type, err.error.message),
        (
            403,
            "WarehouseActionForbidden".to_string(),
            format!("Warehouse action `control_all_tasks` forbidden on warehouse `{warehouse_id}`")
        )
    );
    let err = control_project_tasks(&ctx, project_id, run_later(), vec![project_task])
        .await
        .expect_err("project route: run-at without permission");
    assert_eq!(
        (err.error.code, err.error.r#type, err.error.message),
        (
            403,
            "ProjectActionForbidden".to_string(),
            format!("Project action `control_project_tasks` forbidden on project `{project_id}`")
        )
    );
}

/// The project route refuses a `run-at` that moves a task of a project queue without user
/// scheduling to a later time, and the task does not move. An earlier time moves it.
#[lakekeeper_storage_postgres::db_test]
async fn project_run_at_later_than_due_is_refused_for_queue_without_user_scheduling(pool: PgPool) {
    use chrono::SubsecRound as _;

    let (ctx, warehouse, registry) = setup_with_registry(
        pool,
        memory_io_profile(),
        None,
        AllowAllAuthorizer::default(),
        TabularDeleteProfile::Hard {},
        None,
        1,
        None,
    )
    .await;
    register_unconfigurable_queues(&registry).await;
    let project_id = &warehouse.project_id;
    let due = (chrono::Utc::now() + chrono::Duration::days(2)).trunc_subsecs(0);
    let task_id = enqueue_task(
        ctx.clone(),
        &UNCONFIGURABLE_PROJECT_QUEUE_NAME,
        project_id,
        TaskEntity::Project,
        Some(due),
    )
    .await;

    let err = control_project_tasks(
        &ctx,
        project_id,
        ControlTaskAction::RunAt {
            scheduled_for: due + chrono::Duration::days(1),
        },
        vec![task_id],
    )
    .await
    .expect_err("run-at later than due on a task of a queue without user scheduling");
    assert_eq!(
        (err.error.code, err.error.r#type, err.error.message),
        (
            400,
            "TaskCannotBeMovedLater".to_string(),
            format!(
                "Task '{task_id}' of queue 'test_unconfigurable_project' is scheduled for {due}. A \
                 task of this queue cannot be moved to a later time in the future."
            )
        )
    );
    assert_eq!(
        project_task_scheduled_for(&ctx, project_id, task_id).await,
        due
    );

    let earlier = (chrono::Utc::now() + chrono::Duration::hours(1)).trunc_subsecs(0);
    control_project_tasks(
        &ctx,
        project_id,
        ControlTaskAction::RunAt {
            scheduled_for: earlier,
        },
        vec![task_id],
    )
    .await
    .unwrap();
    assert_eq!(
        project_task_scheduled_for(&ctx, project_id, task_id).await,
        earlier
    );
}

/// On the project route, a `run-at` that moves a task of a queue without user scheduling to a later
/// time more than 365 days in the future fails with `TaskCannotBeMovedLater`, which takes
/// precedence over the 365-day limit, and the task does not move.
#[lakekeeper_storage_postgres::db_test]
async fn project_run_at_later_beyond_the_schedule_horizon_is_refused_for_queue_without_user_scheduling(
    pool: PgPool,
) {
    use chrono::SubsecRound as _;

    let (ctx, warehouse, registry) = setup_with_registry(
        pool,
        memory_io_profile(),
        None,
        AllowAllAuthorizer::default(),
        TabularDeleteProfile::Hard {},
        None,
        1,
        None,
    )
    .await;
    register_unconfigurable_queues(&registry).await;
    let project_id = &warehouse.project_id;
    let due = (chrono::Utc::now() + chrono::Duration::days(2)).trunc_subsecs(0);
    let task_id = enqueue_task(
        ctx.clone(),
        &UNCONFIGURABLE_PROJECT_QUEUE_NAME,
        project_id,
        TaskEntity::Project,
        Some(due),
    )
    .await;

    let too_late = (chrono::Utc::now() + chrono::Duration::days(366)).trunc_subsecs(0);
    let err = control_project_tasks(
        &ctx,
        project_id,
        ControlTaskAction::RunAt {
            scheduled_for: too_late,
        },
        vec![task_id],
    )
    .await
    .expect_err("run-at more than 365 days in the future");
    assert_eq!(
        (err.error.code, err.error.r#type, err.error.message),
        (
            400,
            "TaskCannotBeMovedLater".to_string(),
            format!(
                "Task '{task_id}' of queue 'test_unconfigurable_project' is scheduled for {due}. \
                 A task of this queue cannot be moved to a later time in the future."
            )
        )
    );
    assert_eq!(
        project_task_scheduled_for(&ctx, project_id, task_id).await,
        due
    );
}
