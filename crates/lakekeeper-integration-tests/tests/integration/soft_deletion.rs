use std::{collections::HashMap, sync::LazyLock};

use futures::future::join_all;
use iceberg::{NamespaceIdent, TableIdent};
use iceberg_ext::catalog::rest::{CreateNamespaceRequest, RegisterTableRequest};
use lakekeeper::{
    WarehouseId,
    api::{
        data::v1::generic_tables::{GenericTableParameters, GenericTableService as _},
        iceberg::{
            types::Prefix,
            v1::{
                DataAccess, DropParams, ListTablesQuery, LoadTableResultOrNotModified,
                NamespaceParameters, TableParameters, ViewParameters,
                namespace::NamespaceService,
                tables::{LoadTableRequest, TablesService},
                views::ViewService,
            },
        },
        management::v1::{
            ApiServer,
            tasks::{
                ControlTaskAction, ControlTasksRequest, GetTaskDetailsQuery, ListTasksRequest,
                Service as _, TaskStatus, WarehouseTaskEntityFilter,
            },
            warehouse::{
                ListDeletedTabularsQuery, Service, TabularDeleteProfile, UndropTabularsRequest,
            },
        },
    },
    server::{CatalogServer, NAMESPACE_ID_PROPERTY},
    service::{
        ArcProjectId, CatalogStore, CatalogTaskOps as _, GenericTableId, NamespaceId, State,
        TableId, TabularId, Transaction as _, UserId, ViewId,
        authz::{AllowAllAuthorizer, tests::HidingAuthorizer},
        events::{
            AuthorizationFailureReason, EventListener, context::EntityType,
            tabular::UndropTabularEvent,
        },
        tasks::{
            ScheduleTaskMetadata, TaskEntity, TaskId, TaskInput, TaskQueueName,
            WarehouseTaskEntityId,
            tabular_expiration_queue::{
                QUEUE_NAME as EXPIRATION_QUEUE_NAME, TabularExpirationTask,
            },
            tabular_purge_queue::{
                QUEUE_NAME as PURGE_QUEUE_NAME, TabularPurgePayload, TabularPurgeTask,
            },
        },
    },
};
use lakekeeper_integration_tests::{
    CapturingAuthzListener, create_generic_table, create_ns, create_table, create_view,
    random_request_metadata,
};
use lakekeeper_storage_postgres::{PostgresBackend, SecretsState};
use sqlx::PgPool;
use uuid::Uuid;

#[lakekeeper_storage_postgres::db_test]
async fn test_soft_deletion(pool: PgPool) {
    let storage_profile = lakekeeper_integration_tests::memory_io_profile();
    let authorizer = AllowAllAuthorizer::default();

    let (api_context, warehouse) = lakekeeper_integration_tests::setup(
        pool.clone(),
        storage_profile.clone(),
        None,
        authorizer,
        TabularDeleteProfile::Soft {
            expiration_seconds: chrono::Duration::seconds(300),
        },
        None,
        1,
        None,
    )
    .await;

    // Create namespace
    let ns_ident = NamespaceIdent::new(format!("test_namespace_{}", Uuid::now_v7()));
    let prefix = Some(Prefix(warehouse.warehouse_id.to_string()));
    let create_ns_response = CatalogServer::create_namespace(
        prefix.clone(),
        CreateNamespaceRequest {
            namespace: ns_ident.clone(),
            properties: None,
        },
        api_context.clone(),
        random_request_metadata(),
    )
    .await
    .unwrap();
    let ns_id = NamespaceId::from(
        uuid::Uuid::parse_str(
            create_ns_response
                .properties
                .unwrap()
                .get(NAMESPACE_ID_PROPERTY)
                .unwrap(),
        )
        .unwrap(),
    );

    // Create tables in parallel
    let create_futs = (0..20).map(|i| {
        let api_context = api_context.clone();
        let warehouse_id = warehouse.warehouse_id.to_string();
        let ns_name = ns_ident.to_string();
        let table_name = format!("table_{i}");
        tokio::spawn(async move {
            (
                table_name.clone(),
                lakekeeper_integration_tests::create_table(
                    api_context.clone(),
                    &warehouse_id,
                    &ns_name,
                    &table_name,
                    false,
                )
                .await
                .unwrap()
                .metadata
                .uuid(),
            )
        })
    });
    let table_name_to_uuid = join_all(create_futs)
        .await
        .into_iter()
        .map(|r| r.unwrap())
        .collect::<HashMap<_, _>>();

    // Delete half of the tables in parallel
    let delete_futs = (0..10).map(|i| {
        let api_context = api_context.clone();
        let warehouse_id = warehouse.warehouse_id.to_string();
        let ns_ident_clone = ns_ident.clone();
        let table_name = format!("table_{i}");
        let table_parameters = TableParameters {
            prefix: Some(Prefix(warehouse_id.clone())),
            table: TableIdent::new(ns_ident_clone, table_name),
        };
        tokio::spawn(async move {
            CatalogServer::drop_table(
                table_parameters,
                DropParams {
                    purge_requested: true,
                    force: false,
                },
                api_context,
                random_request_metadata(),
            )
            .await
            .unwrap();
        })
    });
    let drops = join_all(delete_futs).await;
    for j in drops {
        j.expect("drop_table task panicked");
    }

    // Verify that half of the tables are dropped
    let tables = CatalogServer::list_tables(
        NamespaceParameters {
            prefix: Some(Prefix(warehouse.warehouse_id.to_string())),
            namespace: ns_ident.clone(),
        },
        ListTablesQuery {
            return_uuids: true,
            ..Default::default()
        },
        api_context.clone(),
        random_request_metadata(),
    )
    .await
    .unwrap();
    let identifiers = tables.identifiers;
    assert_eq!(identifiers.len(), 10);
    for i in 10..20 {
        let table_name = format!("table_{i}");
        assert!(identifiers.contains(&TableIdent::new(ns_ident.clone(), table_name)));
    }
    for i in 0..10 {
        let table_name = format!("table_{i}");
        assert!(!identifiers.contains(&TableIdent::new(ns_ident.clone(), table_name)));
    }

    // List tasks and check that expiration tasks are enqueued
    let tasks = ApiServer::list_tasks(
        warehouse.warehouse_id,
        ListTasksRequest {
            status: Some(vec![TaskStatus::Scheduled]),
            queue_name: Some(vec![EXPIRATION_QUEUE_NAME.clone()]),
            ..Default::default()
        },
        api_context.clone(),
        random_request_metadata(),
    )
    .await
    .unwrap()
    .tasks;

    assert_eq!(tasks.len(), 10);
    for task in tasks {
        assert_eq!(&task.queue_name, &*EXPIRATION_QUEUE_NAME);
        assert_eq!(task.status, TaskStatus::Scheduled);
    }

    // List deleted tabulars
    let deleted_tabulars = ApiServer::list_soft_deleted_tabulars(
        warehouse.warehouse_id,
        ListDeletedTabularsQuery {
            namespace_id: Some(ns_id),
            ..Default::default()
        },
        api_context.clone(),
        random_request_metadata(),
    )
    .await
    .unwrap()
    .tabulars;

    assert_eq!(deleted_tabulars.len(), 10);
    for i in 0..10 {
        let table_name = format!("table_{i}");
        assert!(deleted_tabulars.iter().any(|t| { t.name == table_name }));
    }

    // Un-delete one of the deleted tables
    let undrop_table_name = "table_4";
    let undrop_table_id =
        TabularId::Table((*table_name_to_uuid.get(undrop_table_name).unwrap()).into());

    ApiServer::undrop_tabulars(
        warehouse.warehouse_id,
        random_request_metadata(),
        UndropTabularsRequest {
            targets: vec![undrop_table_id],
        },
        api_context.clone(),
    )
    .await
    .unwrap();

    // Verify we can load the table
    let table = CatalogServer::load_table(
        TableParameters {
            prefix: Some(Prefix(warehouse.warehouse_id.to_string())),
            table: TableIdent::new(ns_ident.clone(), undrop_table_name.to_string()),
        },
        LoadTableRequest::builder().build(),
        api_context.clone(),
        random_request_metadata(),
    )
    .await
    .unwrap();

    let LoadTableResultOrNotModified::LoadTableResult(table) = table else {
        panic!("Expected LoadTableResult, got NotModified");
    };

    assert_eq!(table.metadata.uuid(), *undrop_table_id);

    // Verify listing tables shows the undropped table
    let tables = CatalogServer::list_tables(
        NamespaceParameters {
            prefix: Some(Prefix(warehouse.warehouse_id.to_string())),
            namespace: ns_ident.clone(),
        },
        ListTablesQuery {
            ..Default::default()
        },
        api_context.clone(),
        random_request_metadata(),
    )
    .await
    .unwrap();
    let identifiers = tables.identifiers;
    assert_eq!(identifiers.len(), 11);
    assert!(identifiers.contains(&TableIdent::new(
        ns_ident.clone(),
        undrop_table_name.to_string()
    )));

    // List deleted tabulars, should now be 1 less
    let deleted_tabulars = ApiServer::list_soft_deleted_tabulars(
        warehouse.warehouse_id,
        ListDeletedTabularsQuery {
            namespace_id: Some(ns_id),
            ..Default::default()
        },
        api_context.clone(),
        random_request_metadata(),
    )
    .await
    .unwrap()
    .tabulars;
    assert_eq!(deleted_tabulars.len(), 9);
}

#[lakekeeper_storage_postgres::db_test]
async fn test_soft_delete_and_undrop_generic_table(pool: PgPool) {
    use lakekeeper::api::{
        data::v1::generic_tables::{
            GenericTableParameters, GenericTableService as _, ListGenericTablesQuery,
        },
        iceberg::types::DropParams,
    };

    let storage_profile = lakekeeper_integration_tests::memory_io_profile();
    let authorizer = AllowAllAuthorizer::default();

    let (api_context, warehouse) = lakekeeper_integration_tests::setup(
        pool.clone(),
        storage_profile,
        None,
        authorizer,
        TabularDeleteProfile::Soft {
            expiration_seconds: chrono::Duration::seconds(300),
        },
        None,
        1,
        None,
    )
    .await;

    let prefix = warehouse.warehouse_id.to_string();
    let ns_name = format!("test_namespace_{}", Uuid::now_v7());

    lakekeeper_integration_tests::create_ns(api_context.clone(), prefix.clone(), ns_name.clone())
        .await;

    let gt_name = "my_gt";
    lakekeeper_integration_tests::create_generic_table(
        api_context.clone(),
        prefix.clone(),
        ns_name.clone(),
        gt_name,
    )
    .await
    .unwrap();

    let listed = CatalogServer::list_generic_tables(
        NamespaceParameters {
            prefix: Some(Prefix(prefix.clone())),
            namespace: NamespaceIdent::new(ns_name.clone()),
        },
        ListGenericTablesQuery::default(),
        api_context.clone(),
        random_request_metadata(),
    )
    .await
    .unwrap();
    let gt_id = listed
        .identifiers
        .iter()
        .find(|i| i.name == gt_name)
        .and_then(|i| i.id)
        .expect("generic table id should be returned by list");

    // Soft-delete via drop
    CatalogServer::drop_generic_table(
        GenericTableParameters {
            prefix: Some(Prefix(prefix.clone())),
            namespace: NamespaceIdent::new(ns_name.clone()),
            table_name: gt_name.to_string(),
        },
        DropParams {
            purge_requested: false,
            force: false,
        },
        api_context.clone(),
        random_request_metadata(),
    )
    .await
    .unwrap();

    // Active list excludes the dropped generic table.
    let listed = CatalogServer::list_generic_tables(
        NamespaceParameters {
            prefix: Some(Prefix(prefix.clone())),
            namespace: NamespaceIdent::new(ns_name.clone()),
        },
        ListGenericTablesQuery::default(),
        api_context.clone(),
        random_request_metadata(),
    )
    .await
    .unwrap();
    assert!(!listed.identifiers.iter().any(|i| i.name == gt_name));

    // The dropped GT appears in the soft-deleted listing.
    let deleted = ApiServer::list_soft_deleted_tabulars(
        warehouse.warehouse_id,
        ListDeletedTabularsQuery::default(),
        api_context.clone(),
        random_request_metadata(),
    )
    .await
    .unwrap()
    .tabulars;
    assert!(
        deleted.iter().any(|t| t.name == gt_name && t.id == *gt_id),
        "expected dropped generic table in soft-deleted listing: {deleted:?}",
    );

    // Undrop: the GT is listable again, with the same id.
    ApiServer::undrop_tabulars(
        warehouse.warehouse_id,
        random_request_metadata(),
        UndropTabularsRequest {
            targets: vec![TabularId::GenericTable(gt_id)],
        },
        api_context.clone(),
    )
    .await
    .unwrap();

    let listed = CatalogServer::list_generic_tables(
        NamespaceParameters {
            prefix: Some(Prefix(prefix.clone())),
            namespace: NamespaceIdent::new(ns_name.clone()),
        },
        ListGenericTablesQuery::default(),
        api_context.clone(),
        random_request_metadata(),
    )
    .await
    .unwrap();
    assert!(
        listed
            .identifiers
            .iter()
            .any(|i| i.name == gt_name && i.id == Some(gt_id)),
        "undropped generic table should reappear in list with the same id",
    );
}

type HidingCtx =
    lakekeeper::api::ApiContext<State<HidingAuthorizer, PostgresBackend, SecretsState>>;

/// A soft-deleted table `ns.tbl` and its scheduled soft-deletion task.
struct SoftDeletedTable {
    ctx: HidingCtx,
    authz: HidingAuthorizer,
    project_id: ArcProjectId,
    warehouse_id: WarehouseId,
    table_id: TableId,
    task_id: TaskId,
}

async fn soft_deleted_table_with_task(pool: PgPool) -> SoftDeletedTable {
    let authz = HidingAuthorizer::new();
    let (ctx, warehouse) = lakekeeper_integration_tests::setup_simple(
        pool,
        lakekeeper_integration_tests::memory_io_profile(),
        None,
        authz.clone(),
        TabularDeleteProfile::Soft {
            expiration_seconds: chrono::Duration::seconds(300),
        },
        Some(UserId::new_unchecked("oidc", "test-user-id")),
    )
    .await;
    let warehouse_id = warehouse.warehouse_id;
    let prefix = warehouse_id.to_string();
    create_ns(ctx.clone(), prefix.clone(), "ns".to_string()).await;
    let table_id = TableId::from(
        create_table(ctx.clone(), prefix, "ns", "tbl", false)
            .await
            .unwrap()
            .metadata
            .uuid(),
    );
    drop_tbl(&ctx, warehouse_id).await;
    let tasks = scheduled_tasks(&ctx, warehouse_id, &EXPIRATION_QUEUE_NAME).await;
    assert_eq!(tasks.len(), 1);
    SoftDeletedTable {
        ctx,
        authz,
        project_id: warehouse.project_id,
        warehouse_id,
        table_id,
        task_id: tasks[0],
    }
}

/// Soft-delete `ns.tbl`, which schedules its soft-deletion task.
async fn drop_tbl(ctx: &HidingCtx, warehouse_id: WarehouseId) {
    CatalogServer::drop_table(
        TableParameters {
            prefix: Some(Prefix(warehouse_id.to_string())),
            table: TableIdent::new(NamespaceIdent::new("ns".to_string()), "tbl".to_string()),
        },
        DropParams {
            purge_requested: true,
            force: false,
        },
        ctx.clone(),
        random_request_metadata(),
    )
    .await
    .unwrap();
}

async fn undrop_tbl(
    ctx: &HidingCtx,
    warehouse_id: WarehouseId,
    table_id: TableId,
) -> lakekeeper::api::Result<()> {
    undrop(ctx, warehouse_id, TabularId::Table(table_id)).await
}

async fn undrop(
    ctx: &HidingCtx,
    warehouse_id: WarehouseId,
    target: TabularId,
) -> lakekeeper::api::Result<()> {
    undrop_all(ctx, warehouse_id, vec![target]).await
}

async fn undrop_all(
    ctx: &HidingCtx,
    warehouse_id: WarehouseId,
    targets: Vec<TabularId>,
) -> lakekeeper::api::Result<()> {
    ApiServer::undrop_tabulars(
        warehouse_id,
        random_request_metadata(),
        UndropTabularsRequest { targets },
        ctx.clone(),
    )
    .await
}

async fn scheduled_tasks(
    ctx: &HidingCtx,
    warehouse_id: WarehouseId,
    queue_name: &lakekeeper::service::tasks::TaskQueueName,
) -> Vec<TaskId> {
    ApiServer::list_tasks(
        warehouse_id,
        ListTasksRequest {
            status: Some(vec![TaskStatus::Scheduled]),
            queue_name: Some(vec![queue_name.clone()]),
            ..Default::default()
        },
        ctx.clone(),
        random_request_metadata(),
    )
    .await
    .unwrap()
    .tasks
    .into_iter()
    .map(|t| t.task_id)
    .collect()
}

async fn soft_deleted_names(ctx: &HidingCtx, warehouse_id: WarehouseId) -> Vec<String> {
    ApiServer::list_soft_deleted_tabulars(
        warehouse_id,
        ListDeletedTabularsQuery::default(),
        ctx.clone(),
        random_request_metadata(),
    )
    .await
    .unwrap()
    .tabulars
    .iter()
    .map(|t| t.name.clone())
    .collect()
}

async fn cancel_tasks(
    ctx: &HidingCtx,
    warehouse_id: WarehouseId,
    task_ids: Vec<TaskId>,
) -> lakekeeper::api::Result<()> {
    control_tasks(ctx, warehouse_id, ControlTaskAction::Cancel, task_ids).await
}

async fn control_tasks(
    ctx: &HidingCtx,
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

/// Cancelling a soft-deletion task undrops the table, so it needs `undrop` on the table even
/// when the caller may control all tasks of the warehouse.
#[lakekeeper_storage_postgres::db_test]
async fn test_cancel_soft_deletion_task_requires_undrop(pool: PgPool) {
    let SoftDeletedTable {
        ctx,
        authz,
        warehouse_id,
        task_id,
        ..
    } = soft_deleted_table_with_task(pool).await;
    authz.block_action("table:Undrop");

    let err = cancel_tasks(&ctx, warehouse_id, vec![task_id])
        .await
        .unwrap_err();
    assert_eq!(err.error.code, http::StatusCode::FORBIDDEN, "{err:?}");
    assert_eq!(err.error.r#type, "TableActionForbidden");

    assert_eq!(
        scheduled_tasks(&ctx, warehouse_id, &EXPIRATION_QUEUE_NAME).await,
        vec![task_id]
    );
    assert_eq!(soft_deleted_names(&ctx, warehouse_id).await, vec!["tbl"]);
}

/// A caller who may control every task of the warehouse, but may not see the table of a
/// soft-deletion task, may not cancel that task: the cancel would restore the table. The
/// answer is "forbidden" for the task and does not name the table.
#[lakekeeper_storage_postgres::db_test]
async fn test_cancel_soft_deletion_task_of_a_hidden_table_is_forbidden_for_the_task(pool: PgPool) {
    let SoftDeletedTable {
        ctx,
        authz,
        warehouse_id,
        table_id,
        task_id,
        ..
    } = soft_deleted_table_with_task(pool).await;
    let hidden = format!("table:{warehouse_id}/{table_id}");
    authz.hide(&hidden);

    let err = cancel_tasks(&ctx, warehouse_id, vec![task_id])
        .await
        .unwrap_err();
    assert_eq!(err.error.code, http::StatusCode::FORBIDDEN, "{err:?}");
    assert_eq!(err.error.r#type, "TaskCancelForbidden");
    assert_eq!(
        err.error.message,
        format!(
            "Not authorized to cancel task {task_id}: cancelling it restores the object the task would delete, and that needs `undrop` on the object."
        )
    );

    authz.unhide(&hidden);
    assert_eq!(
        scheduled_tasks(&ctx, warehouse_id, &EXPIRATION_QUEUE_NAME).await,
        vec![task_id]
    );
    assert_eq!(soft_deleted_names(&ctx, warehouse_id).await, vec!["tbl"]);
}

#[lakekeeper_storage_postgres::db_test]
async fn test_cancel_soft_deletion_task_with_undrop_restores_the_table(pool: PgPool) {
    let SoftDeletedTable {
        ctx,
        warehouse_id,
        task_id,
        ..
    } = soft_deleted_table_with_task(pool).await;

    cancel_tasks(&ctx, warehouse_id, vec![task_id])
        .await
        .unwrap();

    assert_eq!(
        scheduled_tasks(&ctx, warehouse_id, &EXPIRATION_QUEUE_NAME).await,
        Vec::<TaskId>::new()
    );
    assert_eq!(
        soft_deleted_names(&ctx, warehouse_id).await,
        Vec::<String>::new()
    );
}

/// A running expiration task would still drop the table, so neither undrop path may restore it.
#[sqlx::test]
async fn test_undrop_is_refused_while_the_expiration_task_runs(pool: PgPool) {
    let SoftDeletedTable {
        ctx,
        warehouse_id,
        table_id,
        task_id,
        ..
    } = soft_deleted_table_with_task(pool.clone()).await;
    control_tasks(&ctx, warehouse_id, ControlTaskAction::RunNow, vec![task_id])
        .await
        .unwrap();
    let picked =
        TabularExpirationTask::pick_new_task::<PostgresBackend>(ctx.v1_state.catalog.clone())
            .await
            .unwrap()
            .unwrap();
    assert_eq!(picked.task_id(), task_id);

    for status in ["running", "should-stop"] {
        if status == "should-stop" {
            control_tasks(&ctx, warehouse_id, ControlTaskAction::Stop, vec![task_id])
                .await
                .unwrap();
        }
        let err = undrop_tbl(&ctx, warehouse_id, table_id).await.unwrap_err();
        assert_eq!(
            err.error.code,
            http::StatusCode::CONFLICT,
            "{status}: {err:?}"
        );
        assert_eq!(err.error.r#type, "TabularHasRunningExpiration");

        let err = cancel_tasks(&ctx, warehouse_id, vec![task_id])
            .await
            .unwrap_err();
        assert_eq!(
            err.error.code,
            http::StatusCode::CONFLICT,
            "{status}: {err:?}"
        );
        assert_eq!(err.error.r#type, "TabularHasRunningExpiration");

        assert_eq!(soft_deleted_names(&ctx, warehouse_id).await, vec!["tbl"]);
        let stored: String = sqlx::query_scalar("SELECT status::text FROM task WHERE task_id = $1")
            .bind(*task_id)
            .fetch_one(&pool)
            .await
            .unwrap();
        assert_eq!(stored, status);
    }
}

/// Forwards every undrop event, so a test can assert what a request announced.
#[derive(Debug)]
struct UndropCapture(tokio::sync::mpsc::UnboundedSender<UndropTabularEvent>);

impl std::fmt::Display for UndropCapture {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(f, "UndropCapture")
    }
}

#[async_trait::async_trait]
impl EventListener for UndropCapture {
    async fn tabular_undropped(&self, event: UndropTabularEvent) -> anyhow::Result<()> {
        let _ = self.0.send(event);
        Ok(())
    }
}

async fn capture_undrops(
    ctx: &HidingCtx,
) -> tokio::sync::mpsc::UnboundedReceiver<UndropTabularEvent> {
    let (sender, receiver) = tokio::sync::mpsc::unbounded_channel();
    ctx.v1_state
        .events
        .append(std::sync::Arc::new(UndropCapture(sender)))
        .await;
    receiver
}

/// The next undrop event, then a check that no second one follows.
async fn the_only_undrop(
    events: &mut tokio::sync::mpsc::UnboundedReceiver<UndropTabularEvent>,
) -> UndropTabularEvent {
    let event = tokio::time::timeout(std::time::Duration::from_secs(5), events.recv())
        .await
        .expect("an undrop event is dispatched")
        .expect("the listener is still registered");
    tokio::time::sleep(std::time::Duration::from_millis(200)).await;
    assert!(events.try_recv().is_err(), "exactly one undrop event");
    event
}

/// Waits briefly, then checks that no undrop event was dispatched.
async fn no_undrop(events: &mut tokio::sync::mpsc::UnboundedReceiver<UndropTabularEvent>) {
    tokio::time::sleep(std::time::Duration::from_millis(500)).await;
    assert!(
        matches!(
            events.try_recv(),
            Err(tokio::sync::mpsc::error::TryRecvError::Empty)
        ),
        "no undrop event"
    );
}

/// Cancelling a soft-deletion task announces the undrop as `undrop_tabulars` does.
#[lakekeeper_storage_postgres::db_test]
async fn test_cancel_soft_deletion_task_emits_the_undrop(pool: PgPool) {
    let SoftDeletedTable {
        ctx,
        warehouse_id,
        table_id,
        task_id,
        ..
    } = soft_deleted_table_with_task(pool).await;
    let mut undrops = capture_undrops(&ctx).await;

    cancel_tasks(&ctx, warehouse_id, vec![task_id])
        .await
        .unwrap();

    let event = the_only_undrop(&mut undrops).await;
    assert_eq!(event.warehouse.warehouse_id, warehouse_id);
    assert_eq!(event.request.targets, vec![TabularId::Table(table_id)]);
    assert_eq!(
        event
            .responses
            .iter()
            .map(|r| (r.tabular_id(), r.requested_tabular_ident().clone()))
            .collect::<Vec<_>>(),
        vec![(
            TabularId::Table(table_id),
            TableIdent::new(NamespaceIdent::new("ns".to_string()), "tbl".to_string())
        )]
    );
}

/// Schedule a purge task for the active table `ns.<name>`: a task outside the soft-deletion
/// queue, which a cancel stops without undropping anything.
async fn scheduled_purge_task(table: &SoftDeletedTable, name: &str) -> TaskId {
    let prefix = table.warehouse_id.to_string();
    let created = create_table(table.ctx.clone(), prefix, "ns", name, false)
        .await
        .unwrap();
    let mut t = <PostgresBackend as CatalogStore>::Transaction::begin_write(
        table.ctx.v1_state.catalog.clone(),
    )
    .await
    .unwrap();
    let task_id = TabularPurgeTask::schedule_task::<PostgresBackend>(
        ScheduleTaskMetadata {
            resource_demand: None,
            project_id: table.project_id.clone(),
            parent_task_id: None,
            scheduled_for: Some(chrono::Utc::now() + chrono::Duration::hours(1)),
            entity: TaskEntity::EntityInWarehouse {
                warehouse_id: table.warehouse_id,
                entity_id: WarehouseTaskEntityId::Table {
                    table_id: created.metadata.uuid().into(),
                },
                entity_name: vec!["ns".to_string(), name.to_string()],
            },
        },
        TabularPurgePayload::new(created.metadata.location()),
        t.transaction(),
    )
    .await
    .unwrap()
    .inserted()
    .expect("a purge task is scheduled");
    t.commit().await.unwrap();
    task_id
}

/// One request cancelling a soft-deletion task and a task of another queue still needs
/// `undrop` on the soft-deleted table, and a refusal cancels neither task.
#[lakekeeper_storage_postgres::db_test]
async fn test_cancel_soft_deletion_task_together_with_another_task_requires_undrop(pool: PgPool) {
    let table = soft_deleted_table_with_task(pool).await;
    let purge_task_id = scheduled_purge_task(&table, "other").await;
    let SoftDeletedTable {
        ctx,
        authz,
        warehouse_id,
        task_id,
        ..
    } = table;
    authz.block_action("table:Undrop");

    let err = cancel_tasks(&ctx, warehouse_id, vec![task_id, purge_task_id])
        .await
        .unwrap_err();
    assert_eq!(err.error.code, http::StatusCode::FORBIDDEN, "{err:?}");
    assert_eq!(err.error.r#type, "TableActionForbidden");
    assert_eq!(
        scheduled_tasks(&ctx, warehouse_id, &EXPIRATION_QUEUE_NAME).await,
        vec![task_id]
    );
    assert_eq!(
        scheduled_tasks(&ctx, warehouse_id, &PURGE_QUEUE_NAME).await,
        vec![purge_task_id]
    );
    assert_eq!(soft_deleted_names(&ctx, warehouse_id).await, vec!["tbl"]);
}

/// One request cancelling a soft-deletion task and a task of another queue cancels both and
/// undrops only the soft-deleted table.
#[lakekeeper_storage_postgres::db_test]
async fn test_cancel_soft_deletion_task_together_with_another_task(pool: PgPool) {
    let table = soft_deleted_table_with_task(pool).await;
    let purge_task_id = scheduled_purge_task(&table, "other").await;
    let SoftDeletedTable {
        ctx,
        warehouse_id,
        table_id,
        task_id,
        ..
    } = table;
    let mut undrops = capture_undrops(&ctx).await;

    cancel_tasks(&ctx, warehouse_id, vec![task_id, purge_task_id])
        .await
        .unwrap();

    assert_eq!(
        scheduled_tasks(&ctx, warehouse_id, &EXPIRATION_QUEUE_NAME).await,
        Vec::<TaskId>::new()
    );
    assert_eq!(
        scheduled_tasks(&ctx, warehouse_id, &PURGE_QUEUE_NAME).await,
        Vec::<TaskId>::new()
    );
    assert_eq!(
        soft_deleted_names(&ctx, warehouse_id).await,
        Vec::<String>::new()
    );
    let event = the_only_undrop(&mut undrops).await;
    assert_eq!(event.request.targets, vec![TabularId::Table(table_id)]);
}

/// Cancelling a soft-deletion task that an undrop already cancelled changes nothing and
/// announces no undrop.
#[lakekeeper_storage_postgres::db_test]
async fn test_cancel_stale_soft_deletion_task_of_an_active_table(pool: PgPool) {
    let SoftDeletedTable {
        ctx,
        warehouse_id,
        table_id,
        task_id,
        ..
    } = soft_deleted_table_with_task(pool).await;
    let mut undrops = capture_undrops(&ctx).await;
    undrop_tbl(&ctx, warehouse_id, table_id).await.unwrap();
    let undrop = the_only_undrop(&mut undrops).await;
    assert_eq!(undrop.request.targets, vec![TabularId::Table(table_id)]);

    cancel_tasks(&ctx, warehouse_id, vec![task_id])
        .await
        .unwrap();

    no_undrop(&mut undrops).await;
    assert_eq!(
        scheduled_tasks(&ctx, warehouse_id, &EXPIRATION_QUEUE_NAME).await,
        Vec::<TaskId>::new()
    );
    assert_eq!(
        soft_deleted_names(&ctx, warehouse_id).await,
        Vec::<String>::new()
    );
}

/// Cancelling the soft-deletion task of an earlier drop leaves a table dropped again
/// soft-deleted, with its newer task still scheduled.
#[lakekeeper_storage_postgres::db_test]
async fn test_cancel_stale_soft_deletion_task_keeps_a_newer_drop(pool: PgPool) {
    let SoftDeletedTable {
        ctx,
        warehouse_id,
        table_id,
        task_id: stale_task_id,
        ..
    } = soft_deleted_table_with_task(pool).await;
    let mut undrops = capture_undrops(&ctx).await;
    undrop_tbl(&ctx, warehouse_id, table_id).await.unwrap();
    let undrop = the_only_undrop(&mut undrops).await;
    assert_eq!(undrop.request.targets, vec![TabularId::Table(table_id)]);
    drop_tbl(&ctx, warehouse_id).await;
    let tasks = scheduled_tasks(&ctx, warehouse_id, &EXPIRATION_QUEUE_NAME).await;
    assert_eq!(tasks.len(), 1);
    let newer_task_id = tasks[0];
    assert_ne!(newer_task_id, stale_task_id);

    cancel_tasks(&ctx, warehouse_id, vec![stale_task_id])
        .await
        .unwrap();

    no_undrop(&mut undrops).await;
    assert_eq!(
        scheduled_tasks(&ctx, warehouse_id, &EXPIRATION_QUEUE_NAME).await,
        vec![newer_task_id]
    );
    assert_eq!(soft_deleted_names(&ctx, warehouse_id).await, vec!["tbl"]);
}

/// Lists the tasks of the table `table_id` for a caller who may not list every task.
async fn list_table_tasks(
    ctx: &HidingCtx,
    warehouse_id: WarehouseId,
    table_id: TableId,
) -> lakekeeper::api::Result<()> {
    ApiServer::list_tasks(
        warehouse_id,
        ListTasksRequest {
            entities: Some(vec![WarehouseTaskEntityFilter::Table { table_id }]),
            ..Default::default()
        },
        ctx.clone(),
        random_request_metadata(),
    )
    .await
    .map(|_| ())
}

/// The answer for the task `task_id` that is missing, or that the caller may not see.
fn task_not_found(task_id: TaskId) -> (u16, String, String) {
    (
        http::StatusCode::NOT_FOUND.as_u16(),
        "TaskNotFoundError".to_string(),
        format!("Task with id `{task_id}` not found"),
    )
}

async fn task_details(
    ctx: &HidingCtx,
    warehouse_id: WarehouseId,
    task_id: TaskId,
) -> lakekeeper::api::Result<()> {
    ApiServer::get_task_details(
        warehouse_id,
        task_id,
        GetTaskDetailsQuery { num_attempts: None },
        ctx.clone(),
        random_request_metadata(),
    )
    .await
    .map(|_| ())
}

/// Listing and controlling the tasks of a table, and undropping it, answer "not found" to a
/// caller who cannot see the table, and "forbidden" to one who can see it but may not act. A
/// route that names the task answers like a missing task; one that names the table, like a
/// missing table.
#[lakekeeper_storage_postgres::db_test]
async fn a_hidden_tabular_is_not_found_on_task_endpoints_and_undrop(pool: PgPool) {
    let SoftDeletedTable {
        ctx,
        authz,
        warehouse_id,
        table_id,
        task_id,
        ..
    } = soft_deleted_table_with_task(pool).await;
    authz.block_action("warehouse:ListEverything");
    authz.block_action("warehouse:ControlAllTasks");
    authz.block_action("warehouse:GetAllTasks");
    authz.block_action("table:GetTasks");
    authz.block_action("table:ControlTasks");
    authz.block_action("table:Undrop");

    let forbidden = [
        list_table_tasks(&ctx, warehouse_id, table_id).await,
        cancel_tasks(&ctx, warehouse_id, vec![task_id]).await,
        undrop_tbl(&ctx, warehouse_id, table_id).await,
    ];
    for result in forbidden {
        let err = result.unwrap_err();
        assert_eq!(err.error.code, http::StatusCode::FORBIDDEN, "{err:?}");
        assert_eq!(err.error.r#type, "TableActionForbidden");
    }

    authz.hide(&format!("table:{warehouse_id}/{table_id}"));
    let hidden = [
        list_table_tasks(&ctx, warehouse_id, table_id).await,
        undrop_tbl(&ctx, warehouse_id, table_id).await,
    ];
    for result in hidden {
        let err = result.unwrap_err();
        assert_eq!(err.error.code, http::StatusCode::NOT_FOUND, "{err:?}");
        assert_eq!(err.error.r#type, "NoSuchTableException");
    }
    for result in [
        cancel_tasks(&ctx, warehouse_id, vec![task_id]).await,
        task_details(&ctx, warehouse_id, task_id).await,
        cancel_tasks(&ctx, WarehouseId::new_random(), vec![task_id]).await,
    ] {
        let error = result.unwrap_err().error;
        assert_eq!(
            (error.code, error.r#type, error.message),
            task_not_found(task_id)
        );
    }

    authz.unblock_action("warehouse:ListEverything");
    assert_eq!(
        scheduled_tasks(&ctx, warehouse_id, &EXPIRATION_QUEUE_NAME).await,
        vec![task_id]
    );
}

/// Controlling several tasks answers "task not found" for the first task in request order that
/// is missing or whose table the caller cannot see, before a task the caller may see but not
/// control: the answer for a hidden task does not depend on the other tasks. Task details
/// answer the same way, and so does a missing warehouse. The records keep what happened and
/// name the entity that failed where they do not name it.
#[lakekeeper_storage_postgres::db_test]
async fn a_hidden_task_answers_before_a_forbidden_one(pool: PgPool) {
    let SoftDeletedTable {
        ctx,
        authz,
        warehouse_id,
        task_id: forbidden_task,
        ..
    } = soft_deleted_table_with_task(pool).await;
    // A second soft-deleted table, which the caller cannot see.
    let prefix = warehouse_id.to_string();
    let hidden_table = create_table(ctx.clone(), prefix.clone(), "ns", "hidden", false)
        .await
        .unwrap();
    lakekeeper_integration_tests::drop_table(ctx.clone(), &prefix, "ns", "hidden", None, false)
        .await
        .unwrap();
    let hidden_task = scheduled_tasks(&ctx, warehouse_id, &EXPIRATION_QUEUE_NAME)
        .await
        .into_iter()
        .find(|task_id| *task_id != forbidden_task)
        .unwrap();
    let missing_task = TaskId::from(Uuid::now_v7());
    authz.block_action("warehouse:ControlAllTasks");
    authz.block_action("warehouse:GetAllTasks");
    authz.block_action("table:ControlTasks");
    let hidden_table_id = hidden_table.metadata.uuid();
    authz.hide(&format!("table:{warehouse_id}/{hidden_table_id}"));
    let listener = std::sync::Arc::new(CapturingAuthzListener::default());
    ctx.v1_state
        .events
        .append(listener.clone() as std::sync::Arc<dyn EventListener>)
        .await;

    let answer = |result: lakekeeper::api::Result<()>| {
        let error = result.unwrap_err().error;
        (error.code, error.r#type, error.message)
    };
    let cases = [
        (
            cancel_tasks(&ctx, warehouse_id, vec![forbidden_task, hidden_task]).await,
            hidden_task,
        ),
        (
            cancel_tasks(&ctx, warehouse_id, vec![hidden_task, forbidden_task]).await,
            hidden_task,
        ),
        (
            cancel_tasks(&ctx, warehouse_id, vec![forbidden_task, missing_task]).await,
            missing_task,
        ),
        (
            cancel_tasks(&ctx, warehouse_id, vec![hidden_task, missing_task]).await,
            hidden_task,
        ),
        (
            task_details(&ctx, warehouse_id, hidden_task).await,
            hidden_task,
        ),
        (
            cancel_tasks(&ctx, WarehouseId::new_random(), vec![hidden_task]).await,
            hidden_task,
        ),
    ];
    for (i, (result, task_id)) in cases.into_iter().enumerate() {
        assert_eq!(answer(result), task_not_found(task_id), "case {i}");
    }

    assert_eq!(listener.settled_counts(0, 6).await, (0, 6));
    assert_eq!(
        listener.failure_reasons(),
        vec![
            AuthorizationFailureReason::CannotSeeResource,
            AuthorizationFailureReason::CannotSeeResource,
            AuthorizationFailureReason::ResourceNotFound,
            AuthorizationFailureReason::CannotSeeResource,
            AuthorizationFailureReason::CannotSeeResource,
            AuthorizationFailureReason::ResourceNotFound,
        ]
    );
    // Control tasks record on the warehouse, task details on the task.
    assert_eq!(
        listener.failure_entity_types(),
        vec![
            Some(EntityType::Table),
            Some(EntityType::Table),
            Some(EntityType::Task),
            Some(EntityType::Table),
            Some(EntityType::Table),
            None,
        ]
    );
}

/// A queue no worker serves, so its tasks stay scheduled.
static IDLE_QUEUE_NAME: LazyLock<TaskQueueName> = LazyLock::new(|| "test_idle".into());

async fn listed_tasks(
    ctx: &HidingCtx,
    warehouse_id: WarehouseId,
    request: ListTasksRequest,
) -> Vec<TaskId> {
    ApiServer::list_tasks(
        warehouse_id,
        request,
        ctx.clone(),
        random_request_metadata(),
    )
    .await
    .unwrap()
    .tasks
    .into_iter()
    .map(|t| t.task_id)
    .collect()
}

async fn task_entity_name(
    ctx: &HidingCtx,
    warehouse_id: WarehouseId,
    task_id: TaskId,
) -> Option<Vec<String>> {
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
    .entity_name
    .clone()
}

/// A table registered under the id of a table dropped for good shows only its own tasks: the
/// past and the still scheduled tasks of the dropped table are missing from the table's list,
/// and their details answer "task not found" to a caller who may not see every task of the
/// warehouse. A caller who may see every task keeps them in the warehouse's list and gets
/// their details.
#[lakekeeper_storage_postgres::db_test]
async fn a_table_registered_under_a_dropped_tables_id_shows_only_its_own_tasks(pool: PgPool) {
    let SoftDeletedTable {
        ctx,
        authz,
        project_id,
        warehouse_id,
        table_id,
        task_id: cancelled_task,
    } = soft_deleted_table_with_task(pool).await;
    let prefix = warehouse_id.to_string();
    // Cancels the soft-deletion task, which stays in the task history.
    undrop_tbl(&ctx, warehouse_id, table_id).await.unwrap();
    let mut t =
        <PostgresBackend as CatalogStore>::Transaction::begin_write(ctx.v1_state.catalog.clone())
            .await
            .unwrap();
    let scheduled_task = PostgresBackend::enqueue_task(
        &IDLE_QUEUE_NAME,
        TaskInput {
            task_metadata: ScheduleTaskMetadata {
                resource_demand: None,
                project_id,
                parent_task_id: None,
                scheduled_for: Some(chrono::Utc::now() + chrono::Duration::hours(1)),
                entity: TaskEntity::EntityInWarehouse {
                    warehouse_id,
                    entity_id: WarehouseTaskEntityId::Table { table_id },
                    entity_name: vec!["ns".to_string(), "tbl".to_string()],
                },
            },
            payload: serde_json::json!({}),
        },
        t.transaction(),
    )
    .await
    .unwrap()
    .inserted()
    .unwrap();
    t.commit().await.unwrap();
    let LoadTableResultOrNotModified::LoadTableResult(table) = CatalogServer::load_table(
        TableParameters {
            prefix: Some(Prefix(prefix.clone())),
            table: TableIdent::new(NamespaceIdent::new("ns".to_string()), "tbl".to_string()),
        },
        LoadTableRequest::builder().build(),
        ctx.clone(),
        random_request_metadata(),
    )
    .await
    .unwrap() else {
        panic!("Expected LoadTableResult, got NotModified");
    };
    // Dropped for good, keeping its files.
    lakekeeper_integration_tests::drop_table(ctx.clone(), &prefix, "ns", "tbl", Some(false), true)
        .await
        .unwrap();
    create_ns(ctx.clone(), prefix.clone(), "other".to_string()).await;
    let registered = CatalogServer::register_table(
        NamespaceParameters {
            prefix: Some(Prefix(prefix.clone())),
            namespace: NamespaceIdent::new("other".to_string()),
        },
        RegisterTableRequest::builder()
            .name("later".to_string())
            .metadata_location(table.metadata_location.unwrap())
            .build(),
        DataAccess::not_specified(),
        ctx.clone(),
        random_request_metadata(),
    )
    .await
    .unwrap();
    assert_eq!(TableId::from(registered.metadata.uuid()), table_id);
    // Schedules the soft-deletion task of the registered table.
    lakekeeper_integration_tests::drop_table(
        ctx.clone(),
        &prefix,
        "other",
        "later",
        Some(false),
        false,
    )
    .await
    .unwrap();
    let own_tasks = scheduled_tasks(&ctx, warehouse_id, &EXPIRATION_QUEUE_NAME).await;
    assert_eq!(own_tasks.len(), 1);
    let own_task = own_tasks[0];
    // Without the `table_health` task that registering the table schedules.
    let table_tasks = ListTasksRequest {
        queue_name: Some(vec![EXPIRATION_QUEUE_NAME.clone(), IDLE_QUEUE_NAME.clone()]),
        entities: Some(vec![WarehouseTaskEntityFilter::Table { table_id }]),
        ..Default::default()
    };

    authz.block_action("warehouse:ListEverything");
    authz.block_action("warehouse:GetAllTasks");
    assert_eq!(
        listed_tasks(&ctx, warehouse_id, table_tasks.clone()).await,
        vec![own_task]
    );
    assert_eq!(
        task_entity_name(&ctx, warehouse_id, own_task).await,
        Some(vec!["other".to_string(), "later".to_string()])
    );
    for task_id in [scheduled_task, cancelled_task] {
        let error = task_details(&ctx, warehouse_id, task_id)
            .await
            .unwrap_err()
            .error;
        assert_eq!(
            (error.code, error.r#type, error.message),
            task_not_found(task_id)
        );
    }

    authz.unblock_action("warehouse:ListEverything");
    authz.unblock_action("warehouse:GetAllTasks");
    assert_eq!(
        listed_tasks(
            &ctx,
            warehouse_id,
            // Without the `table_health` task that creating a table schedules.
            ListTasksRequest {
                queue_name: Some(vec![EXPIRATION_QUEUE_NAME.clone(), IDLE_QUEUE_NAME.clone()]),
                ..Default::default()
            }
        )
        .await,
        vec![own_task, scheduled_task, cancelled_task]
    );
    assert_eq!(
        listed_tasks(&ctx, warehouse_id, table_tasks).await,
        vec![own_task]
    );
    for task_id in [scheduled_task, cancelled_task] {
        assert_eq!(
            task_entity_name(&ctx, warehouse_id, task_id).await,
            Some(vec!["ns".to_string(), "tbl".to_string()])
        );
    }
}

/// Undropping several tabulars answers "not found" for the first tabular of the request that
/// is missing or hidden, before any refusal of a tabular the caller may see: the answer for a
/// hidden view does not depend on the other tabulars.
#[lakekeeper_storage_postgres::db_test]
async fn undrop_answers_for_the_first_missing_or_hidden_tabular(pool: PgPool) {
    let SoftDeletedTable {
        ctx,
        authz,
        warehouse_id,
        table_id,
        ..
    } = soft_deleted_table_with_task(pool).await;
    let prefix = warehouse_id.to_string();
    let view_id = ViewId::from(
        create_view(ctx.clone(), &prefix, "ns", "vw", None)
            .await
            .unwrap()
            .metadata
            .uuid(),
    );
    CatalogServer::drop_view(
        ViewParameters {
            prefix: Some(Prefix(prefix.clone())),
            view: TableIdent::new(NamespaceIdent::new("ns".to_string()), "vw".to_string()),
        },
        DropParams {
            purge_requested: false,
            force: false,
        },
        ctx.clone(),
        random_request_metadata(),
    )
    .await
    .unwrap();
    authz.block_action("table:Undrop");
    authz.hide(&format!("view:{warehouse_id}/{view_id}"));
    let visible_table = TabularId::Table(table_id);
    let hidden_view = TabularId::View(view_id);
    let missing_view = TabularId::View(ViewId::from(Uuid::now_v7()));
    let missing_table = TabularId::Table(TableId::from(Uuid::now_v7()));

    for (targets, expected) in [
        (vec![visible_table, hidden_view], "NoSuchViewException"),
        (vec![hidden_view, missing_table], "NoSuchViewException"),
        (vec![missing_view, missing_table], "NoSuchViewException"),
        (vec![missing_table, hidden_view], "NoSuchTableException"),
        (vec![missing_table, missing_view], "NoSuchTableException"),
    ] {
        let error = undrop_all(&ctx, warehouse_id, targets.clone())
            .await
            .unwrap_err()
            .error;
        assert_eq!(
            (error.code, error.r#type.as_str()),
            (http::StatusCode::NOT_FOUND.as_u16(), expected),
            "{targets:?}"
        );
    }
}

/// Undropping a view or a generic table answers "not found" to a caller who cannot see it,
/// and "forbidden" to one who can see it but may not undrop it.
#[lakekeeper_storage_postgres::db_test]
async fn a_hidden_view_or_generic_table_is_not_found_on_undrop(pool: PgPool) {
    let SoftDeletedTable {
        ctx,
        authz,
        warehouse_id,
        ..
    } = soft_deleted_table_with_task(pool).await;
    let prefix = warehouse_id.to_string();
    let soft_delete = DropParams {
        purge_requested: false,
        force: false,
    };
    let view_id = ViewId::from(
        create_view(ctx.clone(), &prefix, "ns", "vw", None)
            .await
            .unwrap()
            .metadata
            .uuid(),
    );
    CatalogServer::drop_view(
        ViewParameters {
            prefix: Some(Prefix(prefix.clone())),
            view: TableIdent::new(NamespaceIdent::new("ns".to_string()), "vw".to_string()),
        },
        soft_delete.clone(),
        ctx.clone(),
        random_request_metadata(),
    )
    .await
    .unwrap();
    create_generic_table(ctx.clone(), prefix.clone(), "ns", "gt")
        .await
        .unwrap();
    CatalogServer::drop_generic_table(
        GenericTableParameters {
            prefix: Some(Prefix(prefix.clone())),
            namespace: NamespaceIdent::new("ns".to_string()),
            table_name: "gt".to_string(),
        },
        soft_delete,
        ctx.clone(),
        random_request_metadata(),
    )
    .await
    .unwrap();
    let generic_table_id = ApiServer::list_soft_deleted_tabulars(
        warehouse_id,
        ListDeletedTabularsQuery::default(),
        ctx.clone(),
        random_request_metadata(),
    )
    .await
    .unwrap()
    .tabulars
    .iter()
    .find(|tabular| tabular.name == "gt")
    .map(|tabular| GenericTableId::from(tabular.id))
    .unwrap();
    authz.block_action("view:Undrop");
    authz.block_action("generic_table:Undrop");

    let cases = [
        (
            TabularId::View(view_id),
            format!("view:{warehouse_id}/{view_id}"),
            "ViewActionForbidden",
            "NoSuchViewException",
        ),
        (
            TabularId::GenericTable(generic_table_id),
            format!("generic_table:{warehouse_id}/{generic_table_id}"),
            "GenericTableActionForbidden",
            "NoSuchGenericTableException",
        ),
    ];
    for (target, object, forbidden, not_found) in cases {
        let err = undrop(&ctx, warehouse_id, target).await.unwrap_err();
        assert_eq!(err.error.code, http::StatusCode::FORBIDDEN, "{err:?}");
        assert_eq!(err.error.r#type, forbidden);

        authz.hide(&object);
        let err = undrop(&ctx, warehouse_id, target).await.unwrap_err();
        assert_eq!(err.error.code, http::StatusCode::NOT_FOUND, "{err:?}");
        assert_eq!(err.error.r#type, not_found);
    }
}

/// The soft-deleted listing narrowed to a namespace the caller may not see answers like one
/// narrowed to a namespace that does not exist, and both records name the namespace.
#[lakekeeper_storage_postgres::db_test]
async fn a_soft_deleted_listing_of_a_hidden_namespace_answers_like_a_missing_one(pool: PgPool) {
    let SoftDeletedTable {
        ctx,
        authz,
        warehouse_id,
        ..
    } = soft_deleted_table_with_task(pool).await;
    let hidden = create_ns(ctx.clone(), warehouse_id.to_string(), "hidden".to_string()).await;
    let hidden_id = NamespaceId::from(
        Uuid::parse_str(&hidden.properties.as_ref().unwrap()[NAMESPACE_ID_PROPERTY]).unwrap(),
    );
    authz.block_action("warehouse:ListEverything");
    authz.hide(&format!("namespace:{hidden_id}"));
    let listener = std::sync::Arc::new(CapturingAuthzListener::default());
    ctx.v1_state
        .events
        .append(listener.clone() as std::sync::Arc<dyn EventListener>)
        .await;
    let list = async |namespace_id| {
        let error = ApiServer::list_soft_deleted_tabulars(
            warehouse_id,
            ListDeletedTabularsQuery {
                namespace_id: Some(namespace_id),
                ..Default::default()
            },
            ctx.clone(),
            random_request_metadata(),
        )
        .await
        .unwrap_err()
        .error;
        (error.code, error.r#type)
    };

    let not_found = (404, "NoSuchNamespaceException".to_string());
    assert_eq!(list(NamespaceId::new_random()).await, not_found);
    assert_eq!(list(hidden_id).await, not_found);
    assert_eq!(listener.settled_counts(2, 2).await, (2, 2));
    assert_eq!(
        listener.failure_reasons(),
        vec![
            AuthorizationFailureReason::ResourceNotFound,
            AuthorizationFailureReason::CannotSeeResource
        ]
    );
    assert_eq!(
        listener.failure_entity_types(),
        vec![Some(EntityType::Namespace); 2]
    );
}

/// An undrop by a caller who may undrop a table but not see it answers "not found" for the
/// table: the undrop asks whether the caller can see each tabular.
#[lakekeeper_storage_postgres::db_test]
async fn an_undrop_of_a_table_the_caller_cannot_see_answers_not_found(pool: PgPool) {
    let SoftDeletedTable {
        ctx,
        authz,
        warehouse_id,
        table_id,
        ..
    } = soft_deleted_table_with_task(pool).await;
    authz.block_action("table:GetMetadata");

    let error = undrop_tbl(&ctx, warehouse_id, table_id)
        .await
        .unwrap_err()
        .error;
    assert_eq!(
        (error.code, error.r#type.as_str()),
        (404, "NoSuchTableException")
    );
}

/// Task details in a warehouse that does not exist, or that the caller may not use, answer
/// "task not found", as for a missing task.
#[lakekeeper_storage_postgres::db_test]
async fn task_details_in_a_missing_or_unusable_warehouse_answer_task_not_found(pool: PgPool) {
    let SoftDeletedTable {
        ctx,
        authz,
        warehouse_id,
        task_id,
        ..
    } = soft_deleted_table_with_task(pool).await;

    let error = task_details(&ctx, WarehouseId::new_random(), task_id)
        .await
        .unwrap_err()
        .error;
    assert_eq!(
        (error.code, error.r#type, error.message),
        task_not_found(task_id)
    );

    authz.block_action_exact("warehouse:Use");
    let error = task_details(&ctx, warehouse_id, task_id)
        .await
        .unwrap_err()
        .error;
    assert_eq!(
        (error.code, error.r#type, error.message),
        task_not_found(task_id)
    );
}
