//! A table commit schedules a table health measurement in the commit's transaction, due at the
//! table's next run time. A commit that lands while a measurement runs leads to another
//! measurement. A measurement stores its result in the same transaction that records the task's
//! success.

use std::{
    collections::HashMap,
    sync::{Arc, LazyLock},
    time::Duration,
};

use chrono::{DateTime, SubsecRound as _, Utc};
use iceberg::{
    TableIdent, TableUpdate,
    io::FileIO,
    spec::{
        ManifestListWriter, Operation, Snapshot, SnapshotReference, SnapshotRetention, Summary,
    },
};
use iceberg_ext::catalog::rest::{
    CommitTableRequest, CommitTransactionRequest, RegisterTableRequest,
};
use lakekeeper::{
    api::{
        ApiContext, RequestMetadata,
        iceberg::{
            types::{DropParams, Prefix},
            v1::{DataAccess, NamespaceParameters, TableParameters, tables::TablesService as _},
        },
        management::v1::{
            ApiServer,
            task_queue::{QueueConfig, ScheduleTaskRequest, SetTaskQueueConfigRequest},
            tasks::{ListTasksRequest, Service as _, WarehouseTaskEntityFilter},
            warehouse::{Service as _, TabularDeleteProfile},
        },
    },
    server::CatalogServer,
    service::{
        ArcProjectId, CatalogStore, CatalogTaskOps as _, GenericTableId, NamedEntity as _, State,
        TableId, Transaction, ViewId, WarehouseId,
        authz::AllowAllAuthorizer,
        table_health::{MEASUREMENT_VERSION, PROPERTY_HEALTH_ENABLED},
        tasks::{
            QueueRegistration, QueueScope, ScheduleTaskMetadata, TaskConfig, TaskData, TaskEntity,
            TaskQueueName, TaskQueueRegistry, UserConfiguration, UserScheduling,
            WarehouseTaskEntityId,
            table_health_enumeration_queue::{
                self, EnumeratePass, EnumeratePayload, EnumerationTask, schedule_enumeration,
            },
            table_health_queue::{
                HealthQueuePayload, HealthRunReason, QUEUE_NAME, TableHealthTask,
                warehouse_health_targets,
            },
        },
    },
};
use lakekeeper_integration_tests::{
    create_generic_table, create_ns, create_table_request, create_view, eventually,
    memory_file_length, memory_io_profile, setup_simple, spawn_build_in_queues,
};
use lakekeeper_io::LakekeeperStorage as _;
use lakekeeper_maintenance_rules::{
    expire_snapshots::ExpireSnapshotsSettings,
    targets::{TableHealthTargetOverrides, TableHealthTargets},
};
use lakekeeper_storage_postgres::{CatalogState, PostgresBackend, SecretsState};
use serde::{Deserialize, Serialize};
use sqlx::PgPool;
use uuid::Uuid;

type Ctx = ApiContext<State<AllowAllAuthorizer, PostgresBackend, SecretsState>>;

struct Setup {
    pool: PgPool,
    ctx: Ctx,
    ns_params: NamespaceParameters,
    project_id: ArcProjectId,
    warehouse_id: WarehouseId,
}

async fn setup(pool: PgPool) -> Setup {
    let (ctx, warehouse) = setup_simple(
        pool.clone(),
        memory_io_profile(),
        None,
        AllowAllAuthorizer::default(),
        TabularDeleteProfile::Hard {},
        None,
    )
    .await;
    let prefix = warehouse.warehouse_id.to_string();
    let namespace = create_ns(ctx.clone(), prefix.clone(), "ns".to_string())
        .await
        .namespace;
    Setup {
        pool,
        ctx,
        ns_params: NamespaceParameters {
            prefix: Some(Prefix(prefix)),
            namespace,
        },
        project_id: warehouse.project_id,
        warehouse_id: warehouse.warehouse_id,
    }
}

async fn create_table(setup: &Setup, name: &str) -> TableId {
    create_table_with_properties(setup, name, &[]).await
}

/// Create a table. The measurement its creation schedules is deleted, so a test starts without
/// tasks.
async fn create_table_with_properties(
    setup: &Setup,
    name: &str,
    properties: &[(&str, &str)],
) -> TableId {
    let table_id = create_table_keeping_tasks(setup, name, properties, false).await;
    sqlx::query("DELETE FROM task WHERE queue_name = 'table_health' AND entity_id = $1")
        .bind(*table_id)
        .execute(&setup.pool)
        .await
        .unwrap();
    table_id
}

async fn create_table_keeping_tasks(
    setup: &Setup,
    name: &str,
    properties: &[(&str, &str)],
    staged: bool,
) -> TableId {
    let mut request = create_table_request(Some(name.to_string()), Some(staged));
    request.properties = Some(
        properties
            .iter()
            .map(|(key, value)| ((*key).to_string(), (*value).to_string()))
            .collect(),
    );
    let table = CatalogServer::create_table(
        setup.ns_params.clone(),
        request,
        DataAccess::not_specified(),
        setup.ctx.clone(),
        RequestMetadata::new_unauthenticated(),
    )
    .await
    .unwrap();
    TableId::from(table.metadata.uuid())
}

/// Set a property on each named table, in one `commitTransaction`.
async fn commit(setup: &Setup, names: &[&str]) {
    CatalogServer::commit_transaction(
        setup.ns_params.prefix.clone(),
        CommitTransactionRequest {
            table_changes: names
                .iter()
                .map(|name| CommitTableRequest {
                    identifier: Some(TableIdent::new(
                        setup.ns_params.namespace.clone(),
                        (*name).to_string(),
                    )),
                    requirements: vec![],
                    updates: vec![TableUpdate::SetProperties {
                        updates: HashMap::from([("key".to_string(), Uuid::now_v7().to_string())]),
                    }],
                })
                .collect(),
        },
        setup.ctx.clone(),
        RequestMetadata::new_unauthenticated(),
    )
    .await
    .unwrap();
}

#[derive(Debug, PartialEq)]
struct HealthTask {
    task_id: Uuid,
    entity_id: Uuid,
    scheduled_for: DateTime<Utc>,
    payload: serde_json::Value,
}

/// The active `table_health` tasks on tables, by table id.
async fn health_tasks(pool: &PgPool) -> Vec<HealthTask> {
    sqlx::query_as::<_, (Uuid, Uuid, DateTime<Utc>, serde_json::Value)>(
        "SELECT task_id, entity_id, scheduled_for, task_data FROM task \
         WHERE queue_name = 'table_health' AND entity_type = 'table' ORDER BY entity_id",
    )
    .fetch_all(pool)
    .await
    .unwrap()
    .into_iter()
    .map(|(task_id, entity_id, scheduled_for, payload)| HealthTask {
        task_id,
        entity_id,
        scheduled_for,
        payload,
    })
    .collect()
}

/// Final status of a task, once it has one.
async fn final_status(pool: &PgPool, task_id: Uuid) -> Option<String> {
    sqlx::query_scalar::<_, String>("SELECT status::text FROM task_log WHERE task_id = $1")
        .bind(task_id)
        .fetch_optional(pool)
        .await
        .unwrap()
}

async fn wait_for_final_status(pool: &PgPool, task_id: Uuid) -> String {
    for _ in 0..300 {
        if let Some(status) = final_status(pool, task_id).await {
            return status;
        }
        tokio::time::sleep(Duration::from_millis(100)).await;
    }
    panic!("task {task_id} did not finish");
}

#[derive(Debug, PartialEq)]
struct HealthRow {
    measurement_version: i32,
    status: String,
    next_not_before: DateTime<Utc>,
    /// Live data, delete and metadata bytes.
    sizes: Option<(i64, i64, i64)>,
    result: serde_json::Value,
}

/// The stored health of a table.
async fn health_row(pool: &PgPool, table_id: TableId) -> Option<HealthRow> {
    sqlx::query_as::<
        _,
        (
            i32,
            String,
            DateTime<Utc>,
            Option<i64>,
            Option<i64>,
            Option<i64>,
            serde_json::Value,
        ),
    >(
        "SELECT measurement_version, status::text, next_not_before, live_data_bytes, \
         live_delete_bytes, live_metadata_bytes, result \
         FROM health_iceberg_table WHERE table_id = $1",
    )
    .bind(*table_id)
    .fetch_optional(pool)
    .await
    .unwrap()
    .map(
        |(measurement_version, status, next_not_before, data, delete, metadata, result)| {
            HealthRow {
                measurement_version,
                status,
                next_not_before,
                sizes: data
                    .zip(delete)
                    .zip(metadata)
                    .map(|((data, delete), metadata)| (data, delete, metadata)),
                result,
            }
        },
    )
}

/// Execution details of a finished task.
async fn execution_details(pool: &PgPool, task_id: Uuid) -> serde_json::Value {
    sqlx::query_scalar::<_, serde_json::Value>(
        "SELECT execution_details FROM task_log WHERE task_id = $1",
    )
    .bind(task_id)
    .fetch_one(pool)
    .await
    .unwrap()
}

async fn metadata_location(pool: &PgPool, table_id: TableId) -> String {
    sqlx::query_scalar::<_, String>("SELECT metadata_location FROM tabular WHERE tabular_id = $1")
        .bind(*table_id)
        .fetch_one(pool)
        .await
        .unwrap()
}

/// Wait until a database session waits for a row lock.
async fn wait_for_lock_waiter(pool: &PgPool) {
    for _ in 0..300 {
        let waiting = sqlx::query_scalar::<_, i64>(
            "SELECT count(*) FROM pg_stat_activity \
             WHERE wait_event_type = 'Lock' AND datname = current_database()",
        )
        .fetch_one(pool)
        .await
        .unwrap();
        if waiting > 0 {
            return;
        }
        tokio::time::sleep(Duration::from_millis(100)).await;
    }
    panic!("no session waited for a lock");
}

/// Schedule a measurement of the table that is due now.
async fn schedule_measurement_now(setup: &Setup, table_id: TableId, name: &str) -> Uuid {
    let mut transaction = <PostgresBackend as CatalogStore>::Transaction::begin_write(
        setup.ctx.v1_state.catalog.clone(),
    )
    .await
    .unwrap();
    let outcome = TableHealthTask::schedule_task::<PostgresBackend>(
        ScheduleTaskMetadata {
            project_id: setup.project_id.clone(),
            parent_task_id: None,
            scheduled_for: None,
            entity: TaskEntity::EntityInWarehouse {
                warehouse_id: setup.warehouse_id,
                entity_id: WarehouseTaskEntityId::Table { table_id },
                entity_name: TableIdent::new(setup.ns_params.namespace.clone(), name.to_string())
                    .into_name_parts(),
            },
            resource_demand: None,
        },
        HealthQueuePayload::new(HealthRunReason::Manual),
        transaction.transaction(),
    )
    .await
    .unwrap();
    transaction.commit().await.unwrap();
    *outcome.inserted().unwrap()
}

/// Schedule a measurement of the entity through the manual schedule route.
async fn schedule_manually(
    setup: &Setup,
    entity: WarehouseTaskEntityId,
    payload: Option<serde_json::Value>,
) -> lakekeeper::api::Result<Uuid> {
    let response = ApiServer::schedule_task(
        setup.warehouse_id,
        &QUEUE_NAME,
        ScheduleTaskRequest {
            entity,
            scheduled_for: None,
            payload,
        },
        setup.ctx.clone(),
        RequestMetadata::new_unauthenticated(),
    )
    .await?;
    Ok(*response.task_id)
}

fn table(table_id: TableId) -> WarehouseTaskEntityId {
    WarehouseTaskEntityId::Table { table_id }
}

/// The manual schedule route accepts only `{}` or no payload, and stores both as `{}`.
#[lakekeeper_storage_postgres::db_test]
async fn test_manual_schedule_accepts_only_an_empty_payload(pool: PgPool) {
    let setup = setup(pool.clone()).await;
    let table_1 = create_table(&setup, "t1").await;
    let table_2 = create_table(&setup, "t2").await;

    for payload in [
        serde_json::json!({ "reason": "manual" }),
        serde_json::json!({ "reason": "enumeration" }),
        serde_json::json!({ "unexpected": 42 }),
        serde_json::json!([]),
    ] {
        let err = schedule_manually(&setup, table(table_1), Some(payload.clone()))
            .await
            .unwrap_err();
        assert_eq!(
            (err.error.code, err.error.r#type.as_str()),
            (400, "InvalidTaskPayload"),
            "{payload}"
        );
    }
    assert_eq!(health_tasks(&pool).await, vec![]);

    let task_1 = schedule_manually(&setup, table(table_1), Some(serde_json::json!({})))
        .await
        .unwrap();
    let task_2 = schedule_manually(&setup, table(table_2), None)
        .await
        .unwrap();
    let mut expected = vec![(task_1, *table_1), (task_2, *table_2)];
    expected.sort_by_key(|(_, table_id)| *table_id);
    let tasks = health_tasks(&pool).await;
    assert_eq!(
        tasks
            .iter()
            .map(|task| (task.task_id, task.entity_id, task.payload.clone()))
            .collect::<Vec<_>>(),
        expected
            .into_iter()
            .map(|(task_id, table_id)| (task_id, table_id, serde_json::json!({})))
            .collect::<Vec<_>>()
    );
}

/// The manual schedule route refuses a view and a generic table.
#[lakekeeper_storage_postgres::db_test]
async fn test_manual_schedule_refuses_views_and_generic_tables(pool: PgPool) {
    let setup = setup(pool.clone()).await;
    let prefix = setup.warehouse_id.to_string();
    let view = create_view(setup.ctx.clone(), &prefix, "ns", "v", None)
        .await
        .unwrap();
    create_generic_table(setup.ctx.clone(), prefix, "ns", "gt")
        .await
        .unwrap();
    let generic_table_id =
        sqlx::query_scalar::<_, Uuid>("SELECT tabular_id FROM tabular WHERE name = 'gt'")
            .fetch_one(&pool)
            .await
            .unwrap();

    for entity in [
        WarehouseTaskEntityId::View {
            view_id: ViewId::from(view.metadata.uuid()),
        },
        WarehouseTaskEntityId::GenericTable {
            generic_table_id: GenericTableId::from(generic_table_id),
        },
    ] {
        let err = schedule_manually(&setup, entity, None).await.unwrap_err();
        assert_eq!(
            (err.error.code, err.error.r#type.as_str()),
            (400, "EntityTypeUnsupported"),
            "{entity:?}"
        );
    }
    assert_eq!(health_tasks(&pool).await, vec![]);
}

/// Store the warehouse's `table_health` queue config through the config route.
async fn set_health_config(setup: &Setup, config: serde_json::Value) {
    ApiServer::set_task_queue_config(
        setup.warehouse_id,
        &QUEUE_NAME,
        SetTaskQueueConfigRequest {
            queue_config: QueueConfig::from_json(config),
            max_seconds_since_last_heartbeat: None,
        },
        setup.ctx.clone(),
        RequestMetadata::new_unauthenticated(),
    )
    .await
    .unwrap();
}

/// A new warehouse measures its tables. A manual schedule is refused where health is off: the
/// table property wins over the warehouse switch.
#[lakekeeper_storage_postgres::db_test]
async fn test_manual_schedule_follows_the_switches(pool: PgPool) {
    let setup = setup(pool.clone()).await;
    let config = sqlx::query_scalar::<_, serde_json::Value>(
        "SELECT config FROM task_config WHERE queue_name = 'table_health' AND warehouse_id = $1",
    )
    .bind(*setup.warehouse_id)
    .fetch_one(&pool)
    .await
    .unwrap();
    assert_eq!(config, serde_json::json!({ "enable-table-health": true }));

    let off = create_table_with_properties(&setup, "off", &[(PROPERTY_HEALTH_ENABLED, "no")]).await;
    let on = create_table_with_properties(&setup, "on", &[(PROPERTY_HEALTH_ENABLED, "TRUE")]).await;
    let unset = create_table(&setup, "unset").await;
    let err = schedule_manually(&setup, table(off), None)
        .await
        .unwrap_err();
    assert_eq!(
        (err.error.code, err.error.r#type.as_str()),
        (400, "TableHealthDisabledOnTable")
    );

    set_health_config(&setup, serde_json::json!({})).await;
    let err = schedule_manually(&setup, table(unset), None)
        .await
        .unwrap_err();
    assert_eq!(
        (err.error.code, err.error.r#type.as_str()),
        (400, "QueueDisabledForWarehouse")
    );
    let task_id = schedule_manually(&setup, table(on), None).await.unwrap();
    assert_eq!(
        health_tasks(&pool)
            .await
            .iter()
            .map(|task| (task.task_id, task.entity_id))
            .collect::<Vec<_>>(),
        vec![(task_id, *on)]
    );
}

/// A commit schedules a measurement of each table, due at once for a table never measured.
#[lakekeeper_storage_postgres::db_test]
async fn test_commit_schedules_one_measurement_per_table(pool: PgPool) {
    let setup = setup(pool.clone()).await;
    let table_1 = create_table(&setup, "t1").await;
    let table_2 = create_table(&setup, "t2").await;
    assert_eq!(health_tasks(&pool).await, vec![]);

    let before = Utc::now();
    commit(&setup, &["t1", "t2"]).await;
    let after = Utc::now();

    let tasks = health_tasks(&pool).await;
    let mut table_ids = vec![*table_1, *table_2];
    table_ids.sort();
    assert_eq!(
        tasks.iter().map(|t| t.entity_id).collect::<Vec<_>>(),
        table_ids
    );
    for task in &tasks {
        assert!(task.scheduled_for >= before);
        assert!(task.scheduled_for <= after);
        assert_eq!(task.payload, serde_json::json!({ "reason": "commit" }));
    }

    // A second commit keeps the waiting task and its time.
    commit(&setup, &["t1"]).await;
    assert_eq!(health_tasks(&pool).await, tasks);
}

/// Creating or registering a table schedules a measurement due at once. A staged table waits for
/// its first commit, and a table whose property is false is not measured.
#[lakekeeper_storage_postgres::db_test]
async fn test_new_tables_are_measured_at_once(pool: PgPool) {
    let setup = setup(pool.clone()).await;
    let before = Utc::now();
    let created = create_table_keeping_tasks(&setup, "created", &[], false).await;
    create_table_keeping_tasks(&setup, "staged", &[], true).await;
    create_table_keeping_tasks(&setup, "off", &[(PROPERTY_HEALTH_ENABLED, "false")], false).await;
    let after = Utc::now();
    let tasks = health_tasks(&pool).await;
    assert_eq!(
        tasks
            .iter()
            .map(|task| (task.entity_id, task.payload.clone()))
            .collect::<Vec<_>>(),
        vec![(*created, serde_json::json!({ "reason": "commit" }))]
    );
    assert!(tasks[0].scheduled_for >= before);
    assert!(tasks[0].scheduled_for <= after);

    // Register the created table's metadata file again, as a new table.
    let location = metadata_location(&pool, created).await;
    CatalogServer::drop_table(
        TableParameters {
            prefix: setup.ns_params.prefix.clone(),
            table: TableIdent::new(setup.ns_params.namespace.clone(), "created".to_string()),
        },
        DropParams::builder()
            .purge_requested(false)
            .force(false)
            .build(),
        setup.ctx.clone(),
        RequestMetadata::new_unauthenticated(),
    )
    .await
    .unwrap();
    sqlx::query("DELETE FROM task WHERE queue_name = 'table_health'")
        .execute(&pool)
        .await
        .unwrap();
    let before = Utc::now();
    CatalogServer::register_table(
        setup.ns_params.clone(),
        RegisterTableRequest::builder()
            .name("registered".to_string())
            .metadata_location(location)
            .build(),
        DataAccess::not_specified(),
        setup.ctx.clone(),
        RequestMetadata::new_unauthenticated(),
    )
    .await
    .unwrap();
    let after = Utc::now();
    let tasks = health_tasks(&pool).await;
    assert_eq!(
        tasks
            .iter()
            .map(|task| (task.entity_id, task.payload.clone()))
            .collect::<Vec<_>>(),
        vec![(*created, serde_json::json!({ "reason": "commit" }))]
    );
    assert!(tasks[0].scheduled_for >= before);
    assert!(tasks[0].scheduled_for <= after);
}

/// Registering a table with overwrite replaces it under the same id. The replaced table's waiting
/// measurement is cancelled, and the new table's measurement is the one the table's task list
/// shows.
#[lakekeeper_storage_postgres::db_test]
async fn test_register_with_overwrite_replaces_the_waiting_measurement(pool: PgPool) {
    let setup = setup(pool.clone()).await;
    let table_id = create_table_keeping_tasks(&setup, "replaced", &[], false).await;
    let [replaced] = health_tasks(&pool).await.try_into().unwrap();
    assert_eq!(replaced.entity_id, *table_id);

    CatalogServer::register_table(
        setup.ns_params.clone(),
        RegisterTableRequest::builder()
            .name("replaced".to_string())
            .metadata_location(metadata_location(&pool, table_id).await)
            .overwrite(true)
            .build(),
        DataAccess::not_specified(),
        setup.ctx.clone(),
        RequestMetadata::new_unauthenticated(),
    )
    .await
    .unwrap();

    assert_eq!(
        final_status(&pool, replaced.task_id).await.as_deref(),
        Some("cancelled")
    );
    let [waiting] = health_tasks(&pool).await.try_into().unwrap();
    assert_eq!(
        (waiting.entity_id, waiting.payload),
        (*table_id, serde_json::json!({ "reason": "commit" }))
    );
    let listed = ApiServer::list_tasks(
        setup.warehouse_id,
        ListTasksRequest::builder()
            .queue_name(Some(vec![QUEUE_NAME.clone()]))
            .entities(Some(vec![WarehouseTaskEntityFilter::Table { table_id }]))
            .build(),
        setup.ctx.clone(),
        RequestMetadata::new_unauthenticated(),
    )
    .await
    .unwrap();
    assert_eq!(
        listed
            .tasks
            .iter()
            .map(|task| *task.task_id)
            .collect::<Vec<_>>(),
        vec![waiting.task_id]
    );
}

/// Apply `updates` to the named table in one commit.
async fn commit_updates(setup: &Setup, name: &str, updates: Vec<TableUpdate>) {
    CatalogServer::commit_transaction(
        setup.ns_params.prefix.clone(),
        CommitTransactionRequest {
            table_changes: vec![CommitTableRequest {
                identifier: Some(TableIdent::new(
                    setup.ns_params.namespace.clone(),
                    name.to_string(),
                )),
                requirements: vec![],
                updates,
            }],
        },
        setup.ctx.clone(),
        RequestMetadata::new_unauthenticated(),
    )
    .await
    .unwrap();
}

/// Add a `replace` snapshot to a table without snapshots, as a compaction does.
async fn replace_files(setup: &Setup, pool: &PgPool, name: &str, table_id: TableId) {
    let location = metadata_location(pool, table_id).await;
    let (metadata_dir, _) = location.rsplit_once('/').unwrap();
    let snapshot = Snapshot::builder()
        .with_snapshot_id(1)
        .with_parent_snapshot_id(None)
        .with_timestamp_ms(Utc::now().timestamp_millis())
        .with_sequence_number(1)
        .with_schema_id(0)
        .with_manifest_list(format!("{metadata_dir}/snap-1.avro"))
        .with_summary(Summary {
            operation: Operation::Replace,
            additional_properties: HashMap::new(),
        })
        .build();
    commit_updates(setup, name, vec![TableUpdate::AddSnapshot { snapshot }]).await;
}

/// Store a measured result of the table whose next run is not before `next_not_before`.
async fn insert_health_row(
    pool: &PgPool,
    setup: &Setup,
    table_id: TableId,
    next_not_before: DateTime<Utc>,
) {
    sqlx::query(
        "INSERT INTO health_iceberg_table (warehouse_id, table_id, measurement_version, status, \
         measured_at, next_not_before, result, live_data_bytes, live_delete_bytes, \
         live_metadata_bytes) \
         VALUES ($1, $2, $4, 'measured', now(), $3, '{}', 0, 0, 1)",
    )
    .bind(*setup.warehouse_id)
    .bind(*table_id)
    .bind(next_not_before)
    .bind(MEASUREMENT_VERSION)
    .execute(pool)
    .await
    .unwrap();
}

/// A commit is due at the table's next run time. A commit that replaces files is due within an
/// hour and moves a waiting measurement earlier, a waiting retry included; another commit moves
/// neither.
#[lakekeeper_storage_postgres::db_test]
async fn test_commit_waits_for_the_next_run_time(pool: PgPool) {
    let setup = setup(pool.clone()).await;
    let waiting = create_table(&setup, "waiting").await;
    let replaced = create_table(&setup, "replaced").await;
    let not_before = (Utc::now() + chrono::TimeDelta::hours(5)).trunc_subsecs(6);
    insert_health_row(&pool, &setup, waiting, not_before).await;
    insert_health_row(&pool, &setup, replaced, not_before).await;

    commit(&setup, &["waiting"]).await;
    let tasks = health_tasks(&pool).await;
    assert_eq!(
        tasks
            .iter()
            .map(|task| (task.entity_id, task.scheduled_for, task.payload.clone()))
            .collect::<Vec<_>>(),
        vec![(
            *waiting,
            not_before,
            serde_json::json!({ "reason": "commit" })
        )]
    );

    // A waiting retry of a failed run.
    sqlx::query("UPDATE task SET attempt = 1, scheduled_for = $2 WHERE task_id = $1")
        .bind(tasks[0].task_id)
        .bind(not_before + chrono::TimeDelta::hours(1))
        .execute(&pool)
        .await
        .unwrap();
    let retry = health_tasks(&pool).await;
    commit(&setup, &["waiting"]).await;
    assert_eq!(health_tasks(&pool).await, retry);

    let before = Utc::now();
    replace_files(&setup, &pool, "waiting", waiting).await;
    replace_files(&setup, &pool, "replaced", replaced).await;
    let after = Utc::now();
    let tasks = health_tasks(&pool).await;
    let mut expected = vec![
        (
            *waiting,
            retry[0].task_id,
            serde_json::json!({ "reason": "commit" }),
        ),
        (
            *replaced,
            tasks
                .iter()
                .find(|task| task.entity_id == *replaced)
                .unwrap()
                .task_id,
            serde_json::json!({ "reason": "maintenance" }),
        ),
    ];
    expected.sort_by_key(|(table_id, _, _)| *table_id);
    assert_eq!(
        tasks
            .iter()
            .map(|task| (task.entity_id, task.task_id, task.payload.clone()))
            .collect::<Vec<_>>(),
        expected
    );
    for task in &tasks {
        assert!(task.scheduled_for >= before + chrono::TimeDelta::hours(1));
        assert!(task.scheduled_for <= after + chrono::TimeDelta::hours(1));
    }
}

/// A table property false deletes the stored result and schedules nothing. A warehouse that is
/// off schedules only the tables with the property true.
#[lakekeeper_storage_postgres::db_test]
async fn test_commit_follows_the_switches(pool: PgPool) {
    let setup = setup(pool.clone()).await;
    let off = create_table(&setup, "off").await;
    insert_health_row(&pool, &setup, off, Utc::now()).await;
    commit_updates(
        &setup,
        "off",
        vec![TableUpdate::SetProperties {
            updates: HashMap::from([(PROPERTY_HEALTH_ENABLED.to_string(), "false".to_string())]),
        }],
    )
    .await;
    assert_eq!(health_row(&pool, off).await, None);
    assert_eq!(health_tasks(&pool).await, vec![]);

    set_health_config(&setup, serde_json::json!({})).await;
    create_table(&setup, "unset").await;
    let on = create_table_with_properties(&setup, "on", &[(PROPERTY_HEALTH_ENABLED, "true")]).await;
    commit(&setup, &["unset", "on"]).await;
    assert_eq!(
        health_tasks(&pool)
            .await
            .iter()
            .map(|task| task.entity_id)
            .collect::<Vec<_>>(),
        vec![*on]
    );
}

#[lakekeeper_storage_postgres::db_test]
async fn test_finish_without_commit_schedules_nothing(pool: PgPool) {
    let setup = setup(pool.clone()).await;
    let table_id = create_table(&setup, "t").await;
    let task_id = schedule_measurement_now(&setup, table_id, "t").await;

    let cancellation_token = lakekeeper::CancellationToken::new();
    let _queues = spawn_build_in_queues(
        &setup.ctx,
        Some(Duration::from_millis(100)),
        cancellation_token.clone(),
    )
    .await;

    assert_eq!(wait_for_final_status(&pool, task_id).await, "success");
    assert_eq!(health_tasks(&pool).await, vec![]);

    // The table has no snapshot, so only metadata.json counts.
    let row = health_row(&pool, table_id).await.unwrap();
    assert_eq!(
        (row.measurement_version, row.status.as_str()),
        (MEASUREMENT_VERSION, "measured")
    );
    let location = metadata_location(&pool, table_id).await;
    assert_eq!(row.sizes, Some((0, 0, memory_file_length(&location).await)));
    assert_eq!(row.result["metadata-location"], serde_json::json!(location));
    let details = execution_details(&pool, task_id).await;
    assert_eq!(
        (&details["measurement-version"], &details["manifests-read"]),
        (
            &serde_json::json!(MEASUREMENT_VERSION),
            &serde_json::json!(0)
        )
    );
    cancellation_token.cancel();
}

/// A run of a table where health is off ends without a scan and keeps the stored result, for the
/// warehouse switch and for the table property.
#[lakekeeper_storage_postgres::db_test]
async fn test_run_where_health_is_off_skips_the_scan(pool: PgPool) {
    let setup = setup(pool.clone()).await;
    let warehouse_off = create_table(&setup, "warehouse_off").await;
    let table_off = create_table(&setup, "table_off").await;
    let not_before = Utc::now().trunc_subsecs(6);
    insert_health_row(&pool, &setup, warehouse_off, not_before).await;
    insert_health_row(&pool, &setup, table_off, not_before).await;
    // Stands in for a property set without a commit, which would delete the stored result.
    sqlx::query(
        "INSERT INTO table_properties (warehouse_id, table_id, key, value) \
         VALUES ($1, $2, $3, 'false')",
    )
    .bind(*setup.warehouse_id)
    .bind(*table_off)
    .bind(PROPERTY_HEALTH_ENABLED)
    .execute(&pool)
    .await
    .unwrap();
    let warehouse_off_task = schedule_measurement_now(&setup, warehouse_off, "warehouse_off").await;
    let table_off_task = schedule_measurement_now(&setup, table_off, "table_off").await;
    // Turning the switch off keeps the waiting measurements.
    set_health_config(&setup, serde_json::json!({})).await;
    let mut waiting = health_tasks(&pool)
        .await
        .iter()
        .map(|task| task.task_id)
        .collect::<Vec<_>>();
    waiting.sort();
    let mut expected = vec![warehouse_off_task, table_off_task];
    expected.sort();
    assert_eq!(waiting, expected);

    let cancellation_token = lakekeeper::CancellationToken::new();
    let _queues = spawn_build_in_queues(
        &setup.ctx,
        Some(Duration::from_millis(100)),
        cancellation_token.clone(),
    )
    .await;
    for (table_id, task_id) in [
        (warehouse_off, warehouse_off_task),
        (table_off, table_off_task),
    ] {
        assert_eq!(wait_for_final_status(&pool, task_id).await, "success");
        assert_eq!(
            task_message(&pool, task_id).await.as_deref(),
            Some("Table health is off for the table.")
        );
        assert_eq!(
            health_row(&pool, table_id)
                .await
                .map(|row| (row.next_not_before, row.result)),
            Some((not_before, serde_json::json!({})))
        );
    }
    assert_eq!(health_tasks(&pool).await, vec![]);
    cancellation_token.cancel();
}

#[lakekeeper_storage_postgres::db_test]
async fn test_commit_during_measurement_schedules_follow_up(pool: PgPool) {
    let setup = setup(pool.clone()).await;
    let table_id = create_table(&setup, "t").await;
    let task_id = schedule_measurement_now(&setup, table_id, "t").await;

    // Stands in for a commit that runs while the table is measured: it locks the table row
    // like a commit and changes the metadata location.
    let mut commit_transaction = pool.begin().await.unwrap();
    sqlx::query(
        "UPDATE tabular SET metadata_location = metadata_location || '.next' \
         WHERE tabular_id = $1",
    )
    .bind(*table_id)
    .execute(&mut *commit_transaction)
    .await
    .unwrap();

    let cancellation_token = lakekeeper::CancellationToken::new();
    let _queues = spawn_build_in_queues(
        &setup.ctx,
        Some(Duration::from_millis(100)),
        cancellation_token.clone(),
    )
    .await;

    // The measurement reads the committed location, then its finish waits for the row lock.
    wait_for_lock_waiter(&pool).await;
    assert_eq!(final_status(&pool, task_id).await, None);
    let before = Utc::now();
    commit_transaction.commit().await.unwrap();

    assert_eq!(wait_for_final_status(&pool, task_id).await, "success");
    let tasks = health_tasks(&pool).await;
    assert_eq!(tasks.len(), 1);
    assert_eq!(tasks[0].entity_id, *table_id);
    assert!(tasks[0].scheduled_for >= before + chrono::TimeDelta::hours(1));
    assert_eq!(tasks[0].payload, serde_json::json!({ "reason": "commit" }));
    // The stored result is of the location before the commit, and its next run is the follow-up.
    let row = health_row(&pool, table_id).await.unwrap();
    assert_eq!(row.next_not_before, tasks[0].scheduled_for);
    assert_ne!(
        row.result["metadata-location"],
        serde_json::json!(metadata_location(&pool, table_id).await)
    );
    cancellation_token.cancel();
}

/// A commit that removes a measured snapshot during the measurement is maintenance: the
/// follow-up is due an hour after the table's last update, earlier than the run's own next time.
#[lakekeeper_storage_postgres::db_test]
async fn test_maintenance_during_measurement_keeps_the_hour(pool: PgPool) {
    let setup = setup(pool.clone()).await;
    let table_id = create_table(&setup, "t").await;
    replace_files(&setup, &pool, "t", table_id).await;
    sqlx::query("DELETE FROM task WHERE queue_name = 'table_health'")
        .execute(&pool)
        .await
        .unwrap();
    let task_id = schedule_measurement_now(&setup, table_id, "t").await;

    // Stands in for a commit that expires the snapshot while the table is measured.
    // Before the finish, whose own next time is an hour after it.
    let updated_at = Utc::now().trunc_subsecs(3);
    let mut commit_transaction = pool.begin().await.unwrap();
    sqlx::query(
        "UPDATE tabular SET metadata_location = metadata_location || '.next' \
         WHERE tabular_id = $1",
    )
    .bind(*table_id)
    .execute(&mut *commit_transaction)
    .await
    .unwrap();
    sqlx::query("DELETE FROM table_snapshot WHERE table_id = $1")
        .bind(*table_id)
        .execute(&mut *commit_transaction)
        .await
        .unwrap();
    sqlx::query(r#"UPDATE "table" SET last_updated_ms = $2 WHERE table_id = $1"#)
        .bind(*table_id)
        .bind(updated_at.timestamp_millis())
        .execute(&mut *commit_transaction)
        .await
        .unwrap();

    let cancellation_token = lakekeeper::CancellationToken::new();
    let _queues = spawn_build_in_queues(
        &setup.ctx,
        Some(Duration::from_millis(100)),
        cancellation_token.clone(),
    )
    .await;
    wait_for_lock_waiter(&pool).await;
    commit_transaction.commit().await.unwrap();

    assert_eq!(wait_for_final_status(&pool, task_id).await, "success");
    let tasks = health_tasks(&pool).await;
    assert_eq!(
        tasks
            .iter()
            .map(|task| (task.entity_id, task.scheduled_for, task.payload.clone()))
            .collect::<Vec<_>>(),
        vec![(
            *table_id,
            updated_at + chrono::TimeDelta::hours(1),
            serde_json::json!({ "reason": "maintenance" })
        )]
    );
    cancellation_token.cancel();
}

#[lakekeeper_storage_postgres::db_test]
async fn test_table_deleted_during_measurement_schedules_nothing(pool: PgPool) {
    let setup = setup(pool.clone()).await;
    let table_id = create_table(&setup, "t").await;
    let task_id = schedule_measurement_now(&setup, table_id, "t").await;

    let mut drop_transaction = pool.begin().await.unwrap();
    sqlx::query("DELETE FROM tabular WHERE tabular_id = $1")
        .bind(*table_id)
        .execute(&mut *drop_transaction)
        .await
        .unwrap();

    let cancellation_token = lakekeeper::CancellationToken::new();
    let _queues = spawn_build_in_queues(
        &setup.ctx,
        Some(Duration::from_millis(100)),
        cancellation_token.clone(),
    )
    .await;

    wait_for_lock_waiter(&pool).await;
    drop_transaction.commit().await.unwrap();

    assert_eq!(wait_for_final_status(&pool, task_id).await, "success");
    assert_eq!(health_tasks(&pool).await, vec![]);
    assert_eq!(health_row(&pool, table_id).await, None);
    cancellation_token.cancel();
}

/// Point the table at a metadata.json that does not exist. Returns the new location.
async fn point_at_missing_metadata(pool: &PgPool, table_id: TableId) -> String {
    sqlx::query_scalar::<_, String>(
        "UPDATE tabular SET metadata_location = metadata_location || '.missing' \
         WHERE tabular_id = $1 RETURNING metadata_location",
    )
    .bind(*table_id)
    .fetch_one(pool)
    .await
    .unwrap()
}

async fn task_message(pool: &PgPool, task_id: Uuid) -> Option<String> {
    sqlx::query_scalar::<_, Option<String>>("SELECT message FROM task_log WHERE task_id = $1")
        .bind(task_id)
        .fetch_one(pool)
        .await
        .unwrap()
}

#[lakekeeper_storage_postgres::db_test]
async fn test_missing_metadata_is_stored_as_not_measurable(pool: PgPool) {
    let setup = setup(pool.clone()).await;
    let table_id = create_table(&setup, "t").await;
    let missing = point_at_missing_metadata(&pool, table_id).await;
    let task_id = schedule_measurement_now(&setup, table_id, "t").await;

    let cancellation_token = lakekeeper::CancellationToken::new();
    let _queues = spawn_build_in_queues(
        &setup.ctx,
        Some(Duration::from_millis(100)),
        cancellation_token.clone(),
    )
    .await;

    assert_eq!(wait_for_final_status(&pool, task_id).await, "success");
    assert_eq!(health_tasks(&pool).await, vec![]);
    let row = health_row(&pool, table_id).await.unwrap();
    assert_eq!((row.status.as_str(), row.sizes), ("not-measurable", None));
    assert_eq!(
        row.result["not-measurable"],
        serde_json::json!({ "reason": "metadata-missing", "path": missing })
    );
    cancellation_token.cancel();
}

#[lakekeeper_storage_postgres::db_test]
async fn test_missing_metadata_after_a_commit_is_not_stored(pool: PgPool) {
    let setup = setup(pool.clone()).await;
    let table_id = create_table(&setup, "t").await;
    point_at_missing_metadata(&pool, table_id).await;
    let task_id = schedule_measurement_now(&setup, table_id, "t").await;

    // Stands in for a commit that runs while the table is measured, see
    // `test_commit_during_measurement_schedules_follow_up`.
    let mut commit_transaction = pool.begin().await.unwrap();
    sqlx::query(
        "UPDATE tabular SET metadata_location = metadata_location || '.next' \
         WHERE tabular_id = $1",
    )
    .bind(*table_id)
    .execute(&mut *commit_transaction)
    .await
    .unwrap();

    let cancellation_token = lakekeeper::CancellationToken::new();
    let _queues = spawn_build_in_queues(
        &setup.ctx,
        Some(Duration::from_millis(100)),
        cancellation_token.clone(),
    )
    .await;

    wait_for_lock_waiter(&pool).await;
    commit_transaction.commit().await.unwrap();

    assert_eq!(wait_for_final_status(&pool, task_id).await, "success");
    assert_eq!(
        task_message(&pool, task_id).await.as_deref(),
        Some("Not stored: a file was missing and a commit changed the table during the run.")
    );
    assert_eq!(health_row(&pool, table_id).await, None);
    let tasks = health_tasks(&pool).await;
    assert_eq!(tasks.len(), 1);
    assert_eq!(tasks[0].payload, serde_json::json!({ "reason": "commit" }));
    cancellation_token.cancel();
}

/// The active `table_health_enumeration` tasks: id, due time and payload.
async fn enumeration_tasks(pool: &PgPool) -> Vec<(Uuid, DateTime<Utc>, serde_json::Value)> {
    sqlx::query_as::<_, (Uuid, DateTime<Utc>, serde_json::Value)>(
        "SELECT task_id, scheduled_for, task_data FROM task \
         WHERE queue_name = 'table_health_enumeration'",
    )
    .fetch_all(pool)
    .await
    .unwrap()
}

/// The measurement version the warehouse's tables were enumerated for.
async fn queued_version(pool: &PgPool, warehouse_id: WarehouseId) -> Option<i32> {
    sqlx::query_scalar::<_, i32>(
        "SELECT queued_version FROM health_warehouse WHERE warehouse_id = $1",
    )
    .bind(*warehouse_id)
    .fetch_optional(pool)
    .await
    .unwrap()
}

/// Run the warehouse's waiting enumeration and wait until it succeeds.
async fn run_enumeration(setup: &Setup, task_id: Uuid) {
    let cancellation_token = lakekeeper::CancellationToken::new();
    let _queues = spawn_build_in_queues(
        &setup.ctx,
        Some(Duration::from_millis(100)),
        cancellation_token.clone(),
    )
    .await;
    assert_eq!(wait_for_final_status(&setup.pool, task_id).await, "success");
    cancellation_token.cancel();
}

/// The first pass of an enumeration measures the tables without a result of the current
/// measurement version, spread over an hour. It schedules the final pass a day later and records
/// the version.
#[lakekeeper_storage_postgres::db_test]
async fn test_enumeration_schedules_the_tables_to_measure(pool: PgPool) {
    let setup = setup(pool.clone()).await;
    let new = create_table(&setup, "new").await;
    let old = create_table(&setup, "old").await;
    let current = create_table(&setup, "current").await;
    create_table_with_properties(&setup, "off", &[(PROPERTY_HEALTH_ENABLED, "false")]).await;
    create_table_keeping_tasks(&setup, "staged", &[], true).await;
    let not_before = Utc::now() + chrono::TimeDelta::hours(5);
    insert_health_row(&pool, &setup, old, not_before).await;
    insert_health_row(&pool, &setup, current, not_before).await;
    sqlx::query("UPDATE health_iceberg_table SET measurement_version = 0 WHERE table_id = $1")
        .bind(*old)
        .execute(&pool)
        .await
        .unwrap();
    assert_eq!(health_tasks(&pool).await, vec![]);

    let mut transaction = <PostgresBackend as CatalogStore>::Transaction::begin_write(
        setup.ctx.v1_state.catalog.clone(),
    )
    .await
    .unwrap();
    schedule_enumeration::<PostgresBackend>(
        setup.project_id.clone(),
        setup.warehouse_id,
        None,
        transaction.transaction(),
    )
    .await
    .unwrap();
    transaction.commit().await.unwrap();
    let [(first, _, payload)] = enumeration_tasks(&pool).await.try_into().unwrap();
    assert_eq!(
        payload,
        serde_json::json!({ "version": MEASUREMENT_VERSION, "pass": "first" })
    );

    let before = Utc::now();
    run_enumeration(&setup, first).await;
    let after = Utc::now();
    let tasks = health_tasks(&pool).await;
    let mut expected = vec![*new, *old];
    expected.sort();
    assert_eq!(
        tasks.iter().map(|task| task.entity_id).collect::<Vec<_>>(),
        expected
    );
    for task in &tasks {
        assert_eq!(task.payload, serde_json::json!({ "reason": "enumeration" }));
        assert!(task.scheduled_for >= before);
        assert!(task.scheduled_for <= after + chrono::TimeDelta::hours(1));
    }
    let [(_, final_due, payload)] = enumeration_tasks(&pool).await.try_into().unwrap();
    assert_eq!(
        payload,
        serde_json::json!({ "version": MEASUREMENT_VERSION, "pass": "final" })
    );
    assert!(final_due >= before + chrono::TimeDelta::hours(24));
    assert!(final_due <= after + chrono::TimeDelta::hours(24));
    assert_eq!(
        queued_version(&pool, setup.warehouse_id).await,
        Some(MEASUREMENT_VERSION)
    );
}

/// Where the warehouse is off, an enumeration measures only the tables whose property is true. The
/// final pass schedules no further pass and records no version.
#[lakekeeper_storage_postgres::db_test]
async fn test_final_enumeration_follows_the_switches(pool: PgPool) {
    let setup = setup(pool.clone()).await;
    set_health_config(&setup, serde_json::json!({})).await;
    create_table(&setup, "unset").await;
    let on = create_table_with_properties(&setup, "on", &[(PROPERTY_HEALTH_ENABLED, "on")]).await;

    let mut transaction = <PostgresBackend as CatalogStore>::Transaction::begin_write(
        setup.ctx.v1_state.catalog.clone(),
    )
    .await
    .unwrap();
    let task_id = *EnumerationTask::schedule_task::<PostgresBackend>(
        ScheduleTaskMetadata {
            project_id: setup.project_id.clone(),
            parent_task_id: None,
            scheduled_for: None,
            entity: TaskEntity::Warehouse {
                warehouse_id: setup.warehouse_id,
            },
            resource_demand: None,
        },
        EnumeratePayload {
            version: MEASUREMENT_VERSION,
            pass: EnumeratePass::Final,
        },
        transaction.transaction(),
    )
    .await
    .unwrap()
    .inserted()
    .unwrap();
    transaction.commit().await.unwrap();

    run_enumeration(&setup, task_id).await;
    assert_eq!(
        health_tasks(&pool)
            .await
            .iter()
            .map(|task| task.entity_id)
            .collect::<Vec<_>>(),
        vec![*on]
    );
    assert_eq!(enumeration_tasks(&pool).await, vec![]);
    assert_eq!(queued_version(&pool, setup.warehouse_id).await, None);
}

/// Turning the warehouse switch on schedules the first pass of an enumeration, due at once.
#[lakekeeper_storage_postgres::db_test]
async fn test_turning_health_on_enumerates_the_warehouse(pool: PgPool) {
    let setup = setup(pool.clone()).await;
    set_health_config(&setup, serde_json::json!({})).await;
    assert_eq!(enumeration_tasks(&pool).await, vec![]);

    let before = Utc::now();
    set_health_config(&setup, serde_json::json!({ "enable-table-health": true })).await;
    let after = Utc::now();
    let [(_, due, payload)] = enumeration_tasks(&pool).await.try_into().unwrap();
    assert_eq!(
        payload,
        serde_json::json!({ "version": MEASUREMENT_VERSION, "pass": "first" })
    );
    assert!(due >= before);
    assert!(due <= after);
}

/// A worker process schedules an enumeration an hour after its start of each warehouse where
/// health is on and whose tables were not enumerated for the current measurement version.
#[lakekeeper_storage_postgres::db_test]
async fn test_server_start_enumerates_warehouses(pool: PgPool) {
    let (ctx, warehouse) = lakekeeper_integration_tests::setup(
        pool.clone(),
        memory_io_profile(),
        None,
        AllowAllAuthorizer::default(),
        TabularDeleteProfile::Hard {},
        None,
        3,
        None,
    )
    .await;
    let (_, enumerated, _) = warehouse.additional_warehouses[0].clone();
    let (_, off, _) = warehouse.additional_warehouses[1].clone();
    sqlx::query(
        "INSERT INTO health_warehouse (warehouse_id, queued_version, queued_at) \
         VALUES ($1, $2, now())",
    )
    .bind(*enumerated)
    .bind(MEASUREMENT_VERSION)
    .execute(&pool)
    .await
    .unwrap();
    sqlx::query("UPDATE task_config SET config = '{}' WHERE warehouse_id = $1")
        .bind(*off)
        .execute(&pool)
        .await
        .unwrap();

    let before = Utc::now();
    let cancellation_token = lakekeeper::CancellationToken::new();
    let _queues = spawn_build_in_queues(
        &ctx,
        Some(Duration::from_millis(100)),
        cancellation_token.clone(),
    )
    .await;
    eventually("an enumeration is scheduled", || async {
        !enumeration_tasks(&pool).await.is_empty()
    })
    .await;
    let after = Utc::now();
    cancellation_token.cancel();
    let tasks = sqlx::query_as::<_, (Uuid, DateTime<Utc>, serde_json::Value)>(
        "SELECT warehouse_id, scheduled_for, task_data FROM task \
         WHERE queue_name = 'table_health_enumeration'",
    )
    .fetch_all(&pool)
    .await
    .unwrap();
    let [(warehouse_id, due, payload)] = tasks.try_into().unwrap();
    assert_eq!(warehouse_id, *warehouse.warehouse_id);
    assert_eq!(
        payload,
        serde_json::json!({ "version": MEASUREMENT_VERSION, "pass": "first" })
    );
    assert!(due >= before + chrono::TimeDelta::hours(1));
    assert!(due <= after + chrono::TimeDelta::hours(1));
}

/// A server start replaces a waiting enumeration for an older measurement version, and keeps one
/// for the current version.
#[lakekeeper_storage_postgres::db_test]
async fn test_server_start_replaces_an_older_waiting_enumeration(pool: PgPool) {
    let (ctx, warehouse) = lakekeeper_integration_tests::setup(
        pool.clone(),
        memory_io_profile(),
        None,
        AllowAllAuthorizer::default(),
        TabularDeleteProfile::Hard {},
        None,
        2,
        None,
    )
    .await;
    let (_, current_id, _) = warehouse.additional_warehouses[0].clone();
    let waiting_until = Utc::now().trunc_subsecs(6) + chrono::TimeDelta::hours(20);
    let mut transaction =
        <PostgresBackend as CatalogStore>::Transaction::begin_write(ctx.v1_state.catalog.clone())
            .await
            .unwrap();
    let mut waiting = vec![];
    for (warehouse_id, version) in [
        (warehouse.warehouse_id, MEASUREMENT_VERSION - 1),
        (current_id, MEASUREMENT_VERSION),
    ] {
        let task_id = EnumerationTask::schedule_task::<PostgresBackend>(
            ScheduleTaskMetadata {
                project_id: warehouse.project_id.clone(),
                parent_task_id: None,
                scheduled_for: Some(waiting_until),
                entity: TaskEntity::Warehouse { warehouse_id },
                resource_demand: None,
            },
            EnumeratePayload {
                version,
                pass: EnumeratePass::Final,
            },
            transaction.transaction(),
        )
        .await
        .unwrap()
        .inserted()
        .unwrap();
        waiting.push(*task_id);
    }
    transaction.commit().await.unwrap();
    let [older, current] = waiting.try_into().unwrap();

    let before = Utc::now();
    let cancellation_token = lakekeeper::CancellationToken::new();
    let _queues = spawn_build_in_queues(
        &ctx,
        Some(Duration::from_millis(100)),
        cancellation_token.clone(),
    )
    .await;
    eventually("the older enumeration is cancelled", || async {
        final_status(&pool, older).await.as_deref() == Some("cancelled")
    })
    .await;
    let after = Utc::now();
    cancellation_token.cancel();

    let (kept, replaced): (Vec<_>, Vec<_>) = enumeration_tasks(&pool)
        .await
        .into_iter()
        .partition(|(task_id, _, _)| *task_id == current);
    assert_eq!(
        kept,
        vec![(
            current,
            waiting_until,
            serde_json::json!({ "version": MEASUREMENT_VERSION, "pass": "final" })
        )]
    );
    let [(_, due, payload)] = replaced.try_into().unwrap();
    assert_eq!(
        payload,
        serde_json::json!({ "version": MEASUREMENT_VERSION, "pass": "first" })
    );
    assert!(due >= before + chrono::TimeDelta::hours(1));
    assert!(due <= after + chrono::TimeDelta::hours(1));
}

/// Users can't schedule an enumeration through the manual schedule route.
#[lakekeeper_storage_postgres::db_test]
async fn test_manual_schedule_refuses_enumeration(pool: PgPool) {
    let setup = setup(pool.clone()).await;
    let table_id = create_table(&setup, "t").await;
    let err = ApiServer::schedule_task(
        setup.warehouse_id,
        &table_health_enumeration_queue::QUEUE_NAME,
        ScheduleTaskRequest {
            entity: WarehouseTaskEntityId::Table { table_id },
            scheduled_for: None,
            payload: Some(serde_json::json!({ "version": 1, "pass": "first" })),
        },
        setup.ctx.clone(),
        RequestMetadata::new_unauthenticated(),
    )
    .await
    .unwrap_err();
    assert_eq!(
        (err.error.code, err.error.r#type.as_str()),
        (400, "QueueNotUserSchedulable")
    );
    assert_eq!(enumeration_tasks(&pool).await, vec![]);
}

static TARGETS_QUEUE_A: LazyLock<TaskQueueName> = LazyLock::new(|| "test_targets_a".into());
static TARGETS_QUEUE_B: LazyLock<TaskQueueName> = LazyLock::new(|| "test_targets_b".into());

/// The config of a queue that sets table health targets, as the maintenance queues do.
#[derive(Clone, Debug, Default, Serialize, Deserialize)]
#[cfg_attr(feature = "open-api", derive(lakekeeper::utoipa::ToSchema))]
#[serde(rename_all = "kebab-case")]
struct TargetsConfig {
    file_size_bytes: Option<u64>,
    max_snapshot_age_ms: Option<i64>,
    min_snapshots_to_expire: Option<u32>,
}

impl TaskConfig for TargetsConfig {
    fn queue_name() -> &'static TaskQueueName {
        &TARGETS_QUEUE_A
    }
    fn max_time_since_last_heartbeat() -> chrono::Duration {
        chrono::Duration::seconds(60)
    }
    fn table_health_targets(&self) -> TableHealthTargetOverrides {
        TableHealthTargetOverrides {
            file_size_bytes: self.file_size_bytes,
            max_snapshot_age_ms: self.max_snapshot_age_ms,
            min_snapshots_to_expire: self.min_snapshots_to_expire,
            ..TableHealthTargetOverrides::default()
        }
    }
}

#[derive(Clone, Debug, Default, Serialize, Deserialize)]
struct TargetsPayload {}
impl TaskData for TargetsPayload {}

/// The built-in queues, which declare no targets, and then two queues that do.
async fn registry_with_targets(setup: &Setup) -> TaskQueueRegistry {
    let registry = TaskQueueRegistry::new();
    registry
        .register_built_in_queues::<PostgresBackend, _, _>(
            setup.ctx.v1_state.catalog.clone(),
            setup.ctx.v1_state.secrets.clone(),
            setup.ctx.v1_state.authz.clone(),
            Duration::from_millis(100),
        )
        .await;
    for queue_name in [&*TARGETS_QUEUE_B, &*TARGETS_QUEUE_A] {
        registry
            .register_queue::<TargetsConfig, TargetsPayload>(QueueRegistration {
                queue_name,
                worker_fn: Arc::new(|_| Box::pin(async {})),
                num_workers: 0,
                scope: QueueScope::Warehouse,
                user_scheduling: UserScheduling::Disabled,
                user_configuration: UserConfiguration::Enabled,
            })
            .await;
    }
    registry
}

/// Store the queue's config for the warehouse without checking it.
async fn save_config(setup: &Setup, queue_name: &TaskQueueName, config: serde_json::Value) {
    let mut transaction = <PostgresBackend as CatalogStore>::Transaction::begin_write(
        setup.ctx.v1_state.catalog.clone(),
    )
    .await
    .unwrap();
    PostgresBackend::set_task_queue_config(
        setup.project_id.clone(),
        Some(setup.warehouse_id),
        queue_name,
        &SetTaskQueueConfigRequest {
            queue_config: QueueConfig::from_json(config),
            max_seconds_since_last_heartbeat: None,
        },
        transaction.transaction(),
    )
    .await
    .unwrap();
    transaction.commit().await.unwrap();
}

async fn targets(setup: &Setup, registry: &TaskQueueRegistry) -> TableHealthTargets {
    warehouse_health_targets::<PostgresBackend>(
        &registry.registered_task_queues(),
        setup.warehouse_id,
        setup.ctx.v1_state.catalog.clone(),
    )
    .await
    .unwrap()
}

/// The defaults apply without a saved config. Each saved config sets the targets it declares.
#[lakekeeper_storage_postgres::db_test]
async fn test_warehouse_health_targets_come_from_the_saved_queue_configs(pool: PgPool) {
    let setup = setup(pool).await;
    let registry = registry_with_targets(&setup).await;
    assert_eq!(
        targets(&setup, &registry).await,
        TableHealthTargets::default()
    );

    save_config(
        &setup,
        &TARGETS_QUEUE_B,
        serde_json::json!({"file-size-bytes": 1000, "min-snapshots-to-expire": 7}),
    )
    .await;
    assert_eq!(
        targets(&setup, &registry).await,
        TableHealthTargets {
            file_size_bytes: 1000,
            min_snapshots_to_expire: 7,
            ..TableHealthTargets::default()
        }
    );

    save_config(
        &setup,
        &TARGETS_QUEUE_A,
        serde_json::json!({"max-snapshot-age-ms": 3000}),
    )
    .await;
    assert_eq!(
        targets(&setup, &registry).await,
        TableHealthTargets {
            file_size_bytes: 1000,
            retention: ExpireSnapshotsSettings {
                default_max_snapshot_age_ms: 3000,
                ..ExpireSnapshotsSettings::default()
            },
            min_snapshots_to_expire: 7,
            ..TableHealthTargets::default()
        }
    );
}

/// A process that does not register a queue reads the targets of its saved config after
/// `register_table_health_targets`, also through a `RegisteredTaskQueues` taken before the call.
#[lakekeeper_storage_postgres::db_test]
async fn test_warehouse_health_targets_of_a_queue_that_is_not_registered(pool: PgPool) {
    let setup = setup(pool).await;
    save_config(
        &setup,
        &TARGETS_QUEUE_A,
        serde_json::json!({"file-size-bytes": 1000}),
    )
    .await;
    let registry = TaskQueueRegistry::new();
    let queues = registry.registered_task_queues();
    let read_targets = async || {
        warehouse_health_targets::<PostgresBackend>(
            &queues,
            setup.warehouse_id,
            setup.ctx.v1_state.catalog.clone(),
        )
        .await
        .unwrap()
    };
    assert_eq!(read_targets().await, TableHealthTargets::default());

    registry
        .register_table_health_targets::<TargetsConfig>()
        .await;

    assert_eq!(
        read_targets().await,
        TableHealthTargets {
            file_size_bytes: 1000,
            ..TableHealthTargets::default()
        }
    );
    assert_eq!(queues.queue_names().await, Vec::<&TaskQueueName>::new());
}

/// The defaults don't stand in for a saved config that its queue cannot parse.
#[lakekeeper_storage_postgres::db_test]
async fn test_warehouse_health_targets_fail_on_a_config_that_cannot_be_parsed(pool: PgPool) {
    let setup = setup(pool).await;
    let registry = registry_with_targets(&setup).await;
    save_config(
        &setup,
        &TARGETS_QUEUE_A,
        serde_json::json!({"file-size-bytes": "large"}),
    )
    .await;

    let err = warehouse_health_targets::<PostgresBackend>(
        &registry.registered_task_queues(),
        setup.warehouse_id,
        setup.ctx.v1_state.catalog.clone(),
    )
    .await
    .unwrap_err();

    assert_eq!(
        (err.error.code, err.error.r#type.as_str()),
        (500, "TaskConfigDeserializeError")
    );
}

/// The defaults don't stand in for a config that cannot be read from the database.
#[lakekeeper_storage_postgres::db_test]
async fn test_warehouse_health_targets_fail_on_a_database_error(pool: PgPool) {
    let setup = setup(pool.clone()).await;
    let registry = registry_with_targets(&setup).await;
    let closed = sqlx::postgres::PgPoolOptions::new()
        .connect_lazy_with(pool.connect_options().as_ref().clone());
    closed.close().await;

    let result = warehouse_health_targets::<PostgresBackend>(
        &registry.registered_task_queues(),
        setup.warehouse_id,
        CatalogState::from_pools(closed.clone(), closed),
    )
    .await;

    assert!(result.is_err());
}

/// A measurement judges the table by the targets of the warehouse, also those of a queue that was
/// registered after the health queue. The stored finding names them.
#[lakekeeper_storage_postgres::db_test]
async fn test_measurement_uses_the_warehouse_targets(pool: PgPool) {
    let setup = setup(pool.clone()).await;
    let table_id = create_table(&setup, "t").await;
    let location = metadata_location(&pool, table_id).await;
    let (metadata_dir, _) = location.rsplit_once('/').unwrap();
    let list_path = format!("{metadata_dir}/snap.avro");
    let file_io = FileIO::new_with_memory();
    let list = file_io.new_output("memory://list.avro").unwrap();
    ManifestListWriter::v2(list.writer().await.unwrap(), 2, Some(1), 2)
        .close()
        .await
        .unwrap();
    let bytes = list.to_input_file().read().await.unwrap();
    memory_io_profile()
        .file_io(None)
        .await
        .unwrap()
        .write(&list_path, bytes)
        .await
        .unwrap();
    let now = Utc::now().timestamp_millis();
    // The totals of the empty manifest list, so that the summary is no finding.
    let totals: HashMap<_, _> = [
        "total-data-files",
        "total-delete-files",
        "total-records",
        "total-files-size",
        "total-position-deletes",
        "total-equality-deletes",
    ]
    .into_iter()
    .map(|key| (key.to_string(), "0".to_string()))
    .collect();
    let snapshot = |id: i64, parent| TableUpdate::AddSnapshot {
        snapshot: Snapshot::builder()
            .with_snapshot_id(id)
            .with_parent_snapshot_id(parent)
            .with_timestamp_ms(now)
            .with_sequence_number(id)
            .with_schema_id(0)
            .with_manifest_list(list_path.clone())
            .with_summary(Summary {
                operation: Operation::Append,
                additional_properties: totals.clone(),
            })
            .build(),
    };
    save_config(
        &setup,
        &TARGETS_QUEUE_A,
        serde_json::json!({"max-snapshot-age-ms": 0, "min-snapshots-to-expire": 1}),
    )
    .await;
    commit_updates(
        &setup,
        "t",
        vec![
            snapshot(1, None),
            snapshot(2, Some(1)),
            TableUpdate::SetSnapshotRef {
                ref_name: "main".to_string(),
                reference: SnapshotReference::new(
                    2,
                    SnapshotRetention::Branch {
                        min_snapshots_to_keep: None,
                        max_snapshot_age_ms: None,
                        max_ref_age_ms: None,
                    },
                ),
            },
        ],
    )
    .await;
    let [task] = health_tasks(&pool).await.try_into().unwrap();

    let cancellation_token = lakekeeper::CancellationToken::new();
    let runner = registry_with_targets(&setup)
        .await
        .task_queues_runner(cancellation_token.clone())
        .await;
    let _queues = tokio::spawn(runner.run_queue_workers(true));

    assert_eq!(wait_for_final_status(&pool, task.task_id).await, "success");
    cancellation_token.cancel();
    let row = health_row(&pool, table_id).await.unwrap();
    assert_eq!(
        row.result["findings"],
        serde_json::json!([{
            "kind": "snapshots-past-retention",
            "severity": "warning",
            "evidence": {
                "count": 1,
                "examples": [{"snapshot-id": 1, "timestamp-ms": now}],
                "ref-count": 0,
                "ref-examples": [],
            },
            "thresholds": {
                "max-snapshot-age-ms": 0,
                "max-ref-age-ms": i64::MAX,
                "min-snapshots-to-keep": 1,
                "warning-count": 1,
            },
        }])
    );
}
