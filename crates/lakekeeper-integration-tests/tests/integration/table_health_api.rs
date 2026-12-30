//! The table health routes: each needs its own action, the detail shows the table's task only to
//! a caller who may see its tasks, and the totals sum the sizes over the warehouse's Iceberg
//! tables.

use std::{collections::HashMap, time::Duration};

use iceberg::{TableIdent, TableUpdate};
use iceberg_ext::catalog::rest::{CommitTableRequest, CommitTransactionRequest};
use lakekeeper::{
    api::{
        ApiContext, RequestMetadata,
        iceberg::{
            types::Prefix,
            v1::{DataAccess, NamespaceParameters, tables::TablesService as _},
        },
        management::v1::{
            ApiServer,
            table_health::{
                GetTableHealthResponse, GetTableHealthTotalsResponse, ListTableHealthQuery,
                TableHealthEvaluationVersionCount, TableHealthOrderBy, TableHealthService as _,
                TableHealthSoftDeletedTotals, TableHealthStatus, TableHealthTask,
            },
            tasks::TaskStatus,
            warehouse::{Service as _, TabularDeleteProfile},
        },
    },
    server::CatalogServer,
    service::{
        CatalogStore, CatalogTaskOps as _, State, TableId, Transaction, WarehouseId,
        authz::tests::HidingAuthorizer,
    },
};
use lakekeeper_integration_tests::{
    create_ns, create_table_request, memory_file_length, memory_io_profile, setup_simple,
    spawn_build_in_queues,
};
use lakekeeper_storage_postgres::{PostgresBackend, SecretsState};
use serde_json::json;
use sqlx::PgPool;
use uuid::Uuid;

type Ctx = ApiContext<State<HidingAuthorizer, PostgresBackend, SecretsState>>;
type Api = ApiServer<PostgresBackend, HidingAuthorizer, SecretsState>;

struct Setup {
    ctx: Ctx,
    authz: HidingAuthorizer,
    ns_params: NamespaceParameters,
    warehouse_id: WarehouseId,
}

async fn setup(pool: PgPool) -> Setup {
    let authz = HidingAuthorizer::new();
    let (ctx, warehouse) = setup_simple(
        pool,
        memory_io_profile(),
        None,
        authz.clone(),
        TabularDeleteProfile::Hard {},
        None,
    )
    .await;
    let prefix = warehouse.warehouse_id.to_string();
    let namespace = create_ns(ctx.clone(), prefix.clone(), "ns".to_string())
        .await
        .namespace;
    Setup {
        ctx,
        authz,
        ns_params: NamespaceParameters {
            prefix: Some(Prefix(prefix)),
            namespace,
        },
        warehouse_id: warehouse.warehouse_id,
    }
}

async fn create_table(setup: &Setup, name: &str) -> TableId {
    let table = CatalogServer::create_table(
        setup.ns_params.clone(),
        create_table_request(Some(name.to_string()), Some(false)),
        DataAccess::not_specified(),
        setup.ctx.clone(),
        RequestMetadata::new_unauthenticated(),
    )
    .await
    .unwrap();
    TableId::from(table.metadata.uuid())
}

/// Commits a property change to the table, which schedules an evaluation.
async fn commit(setup: &Setup, name: &str) {
    CatalogServer::commit_transaction(
        setup.ns_params.prefix.clone(),
        CommitTransactionRequest {
            table_changes: vec![CommitTableRequest {
                identifier: Some(TableIdent::new(
                    setup.ns_params.namespace.clone(),
                    name.to_string(),
                )),
                requirements: vec![],
                updates: vec![TableUpdate::SetProperties {
                    updates: HashMap::from([("key".to_string(), Uuid::now_v7().to_string())]),
                }],
            }],
        },
        setup.ctx.clone(),
        RequestMetadata::new_unauthenticated(),
    )
    .await
    .unwrap();
}

/// Stores a health row as a run of evaluation version 1 would. `sizes` are the live data,
/// delete and metadata bytes, `None` for a table whose evaluation failed.
async fn insert_health(
    pool: &PgPool,
    warehouse_id: WarehouseId,
    table_id: TableId,
    sizes: Option<(i64, i64, i64)>,
) {
    let (status, max_severity, result) = match sizes {
        Some(_) => (
            "evaluated",
            0_i16,
            json!({"failure-reason": null, "findings": []}),
        ),
        None => (
            "evaluation-failed",
            2,
            json!({"failure-reason": {"reason": "encrypted"}, "findings": []}),
        ),
    };
    sqlx::query(
        "INSERT INTO health_iceberg_table (warehouse_id, table_id, evaluation_version, status, \
         evaluated_at, next_not_before, max_severity, finding_count, result, live_data_bytes, \
         live_delete_bytes, live_metadata_bytes) \
         VALUES ($1, $2, 1, $3::health_status, now(), now(), $4, 0, $5, $6, $7, $8)",
    )
    .bind(*warehouse_id)
    .bind(*table_id)
    .bind(status)
    .bind(max_severity)
    .bind(result)
    .bind(sizes.map(|sizes| sizes.0))
    .bind(sizes.map(|sizes| sizes.1))
    .bind(sizes.map(|sizes| sizes.2))
    .execute(pool)
    .await
    .unwrap();
}

/// The ranking, read in pages of one.
async fn ranking(setup: &Setup) -> Vec<TableId> {
    let mut ids = vec![];
    let mut page_token = None;
    loop {
        let page = Api::list_table_health(
            setup.warehouse_id,
            ListTableHealthQuery {
                order_by: TableHealthOrderBy::Severity,
                include_soft_deleted: false,
                page_token: page_token.clone(),
                page_size: Some(1),
            },
            setup.ctx.clone(),
            RequestMetadata::new_unauthenticated(),
        )
        .await
        .unwrap();
        ids.extend(page.tables.iter().map(|table| table.table_id));
        match page.next_page_token {
            Some(token) => page_token = Some(token),
            None => return ids,
        }
    }
}

async fn detail(setup: &Setup, table_id: TableId) -> GetTableHealthResponse {
    Api::get_table_health(
        setup.warehouse_id,
        table_id,
        setup.ctx.clone(),
        RequestMetadata::new_unauthenticated(),
    )
    .await
    .unwrap()
}

async fn totals(setup: &Setup) -> lakekeeper::api::Result<GetTableHealthTotalsResponse> {
    Api::get_warehouse_health_totals(
        setup.warehouse_id,
        setup.ctx.clone(),
        RequestMetadata::new_unauthenticated(),
    )
    .await
}

/// The ranking pages through the tables and needs `ListTableHealth` on the warehouse. With
/// `ListEverything` it lists every table; without it, only those the caller may get the health of.
#[lakekeeper_storage_postgres::db_test]
async fn test_ranking_needs_list_table_health(pool: PgPool) {
    let setup = setup(pool.clone()).await;
    let mut tables = vec![];
    for (name, bytes) in [("large", 300), ("medium", 200), ("small", 100)] {
        let table_id = create_table(&setup, name).await;
        insert_health(&pool, setup.warehouse_id, table_id, Some((bytes, 0, 1))).await;
        tables.push(table_id);
    }
    setup
        .authz
        .hide(&format!("table:{}/{}", setup.warehouse_id, tables[1]));
    assert_eq!(ranking(&setup).await, tables);

    setup.authz.block_can_list_everything();
    setup.authz.block_action("warehouse:GetMetadata");
    assert_eq!(ranking(&setup).await, vec![tables[0], tables[2]]);
    setup.authz.block_action("table:GetHealth");
    assert_eq!(ranking(&setup).await, Vec::<TableId>::new());
    setup.authz.block_action("warehouse:ListTableHealth");
    let error = Api::list_table_health(
        setup.warehouse_id,
        ListTableHealthQuery::default(),
        setup.ctx.clone(),
        RequestMetadata::new_unauthenticated(),
    )
    .await
    .unwrap_err();
    assert_eq!(error.error.code, 403);
}

/// A table without a result shows `not-evaluated` and its waiting task. After the run, it shows
/// the result and the task's outcome, and then the next task together with that outcome. Without
/// the right to see tasks, there is no task.
#[lakekeeper_storage_postgres::db_test]
async fn test_detail_shows_the_result_and_the_task(pool: PgPool) {
    let setup = setup(pool.clone()).await;
    let table_id = create_table(&setup, "t").await;
    commit(&setup, "t").await;
    let (task_id, scheduled_for) = sqlx::query_as::<_, (Uuid, chrono::DateTime<chrono::Utc>)>(
        "SELECT task_id, scheduled_for FROM task WHERE queue_name = 'table_health'",
    )
    .fetch_one(&pool)
    .await
    .unwrap();

    let waiting_task = Some(TableHealthTask {
        task_id: Some(task_id.into()),
        status: Some(TaskStatus::Scheduled),
        scheduled_for: Some(scheduled_for),
        last_outcome: None,
    });
    let waiting = detail(&setup, table_id).await;
    assert_eq!(
        (
            waiting.status,
            waiting.namespace,
            waiting.name,
            waiting.task
        ),
        (
            TableHealthStatus::NotEvaluated,
            vec!["ns".to_string()],
            "t".to_string(),
            waiting_task.clone()
        )
    );

    // `GetTasks` on the table is enough.
    setup.authz.block_action("warehouse:GetAllTasks");
    assert_eq!(detail(&setup, table_id).await.task, waiting_task);
    setup.authz.block_action("table:GetTasks");
    assert_eq!(detail(&setup, table_id).await.task, None);
    setup.authz.unblock_action("warehouse:GetAllTasks");
    assert_eq!(detail(&setup, table_id).await.task, waiting_task);
    setup.authz.unblock_action("table:GetTasks");

    let mut transaction = <PostgresBackend as CatalogStore>::Transaction::begin_write(
        setup.ctx.v1_state.catalog.clone(),
    )
    .await
    .unwrap();
    PostgresBackend::run_tasks_at(&[task_id.into()], None, transaction.transaction())
        .await
        .unwrap();
    transaction.commit().await.unwrap();
    let cancellation_token = lakekeeper::CancellationToken::new();
    let _queues = spawn_build_in_queues(
        &setup.ctx,
        Some(Duration::from_millis(100)),
        cancellation_token.clone(),
    )
    .await;
    let mut evaluated = detail(&setup, table_id).await;
    for _ in 0..300 {
        if evaluated
            .task
            .as_ref()
            .and_then(|task| task.last_outcome)
            .is_some()
        {
            break;
        }
        tokio::time::sleep(Duration::from_millis(100)).await;
        evaluated = detail(&setup, table_id).await;
    }
    cancellation_token.cancel();

    // The table has no snapshot, so only metadata.json counts.
    assert_eq!(
        evaluated.live_metadata_bytes,
        Some(memory_file_length(evaluated.metadata_location.as_deref().unwrap()).await)
    );
    assert_eq!(
        (
            evaluated.status,
            (evaluated.live_data_bytes, evaluated.live_delete_bytes),
            evaluated.evaluation_version,
            evaluated.manifests_read,
            evaluated.findings,
            evaluated.task,
        ),
        (
            TableHealthStatus::Evaluated,
            (Some(0), Some(0)),
            Some(lakekeeper::service::table_health::EVALUATION_VERSION),
            Some(0),
            vec![],
            Some(TableHealthTask {
                task_id: None,
                status: None,
                scheduled_for: None,
                last_outcome: Some(TaskStatus::Success),
            }),
        )
    );

    // The next commit's task shows together with the last outcome.
    commit(&setup, "t").await;
    let (next_task_id, next_scheduled_for) =
        sqlx::query_as::<_, (Uuid, chrono::DateTime<chrono::Utc>)>(
            "SELECT task_id, scheduled_for FROM task WHERE queue_name = 'table_health'",
        )
        .fetch_one(&pool)
        .await
        .unwrap();
    assert_eq!(
        detail(&setup, table_id).await.task,
        Some(TableHealthTask {
            task_id: Some(next_task_id.into()),
            status: Some(TaskStatus::Scheduled),
            scheduled_for: Some(next_scheduled_for),
            last_outcome: Some(TaskStatus::Success),
        })
    );

    // A caller who sees the table but may not get its health is forbidden.
    setup.authz.block_action("table:GetHealth");
    let error = Api::get_table_health(
        setup.warehouse_id,
        table_id,
        setup.ctx.clone(),
        RequestMetadata::new_unauthenticated(),
    )
    .await
    .unwrap_err();
    assert_eq!(error.error.code, 403);
    setup.authz.unblock_action("table:GetHealth");

    // A table the caller may not see is not found.
    setup
        .authz
        .hide(&format!("table:{}/{table_id}", setup.warehouse_id));
    let error = Api::get_table_health(
        setup.warehouse_id,
        table_id,
        setup.ctx.clone(),
        RequestMetadata::new_unauthenticated(),
    )
    .await
    .unwrap_err();
    assert_eq!(error.error.code, 404);
}

/// Sums include soft-deleted tables, and break them out. A table without a row and a table
/// whose evaluation failed have no value. `enabled` is the warehouse switch. An inactive warehouse
/// has totals too, and they need `GetTableHealthTotals` on the warehouse.
#[lakekeeper_storage_postgres::db_test]
async fn test_totals_sum_the_sizes(pool: PgPool) {
    let setup = setup(pool.clone()).await;
    let evaluated = create_table(&setup, "evaluated").await;
    let deleted = create_table(&setup, "deleted").await;
    let failed = create_table(&setup, "evaluation_failed").await;
    create_table(&setup, "not_evaluated").await;
    insert_health(&pool, setup.warehouse_id, evaluated, Some((100, 20, 3))).await;
    insert_health(&pool, setup.warehouse_id, deleted, Some((10, 0, 5))).await;
    insert_health(&pool, setup.warehouse_id, failed, None).await;
    sqlx::query("UPDATE tabular SET deleted_at = now() WHERE tabular_id = $1")
        .bind(*deleted)
        .execute(&pool)
        .await
        .unwrap();

    let evaluated_totals = totals(&setup).await.unwrap();

    assert_eq!(
        evaluated_totals,
        GetTableHealthTotalsResponse {
            tables: 4,
            tables_evaluated: 2,
            tables_with_failed_evaluation: 1,
            tables_without_value: 2,
            live_data_bytes: 110,
            live_delete_bytes: 20,
            live_metadata_bytes: 8,
            soft_deleted: TableHealthSoftDeletedTotals {
                tables: 1,
                live_data_bytes: 10,
                live_delete_bytes: 0,
                live_metadata_bytes: 5,
            },
            evaluation_versions: vec![TableHealthEvaluationVersionCount {
                version: 1,
                tables: 3
            }],
            enabled: true,
        }
    );

    sqlx::query(
        "UPDATE task_config SET config = '{}' \
         WHERE warehouse_id = $1 AND queue_name = 'table_health'",
    )
    .bind(*setup.warehouse_id)
    .execute(&pool)
    .await
    .unwrap();
    let evaluated_totals = GetTableHealthTotalsResponse {
        enabled: false,
        ..evaluated_totals
    };
    assert_eq!(totals(&setup).await.unwrap(), evaluated_totals);

    // An inactive warehouse still holds its data.
    Api::deactivate_warehouse(
        setup.warehouse_id,
        setup.ctx.clone(),
        RequestMetadata::new_unauthenticated(),
    )
    .await
    .unwrap();
    // The detail sees only active warehouses, so this shows the warehouse is inactive.
    let error = Api::get_table_health(
        setup.warehouse_id,
        evaluated,
        setup.ctx.clone(),
        RequestMetadata::new_unauthenticated(),
    )
    .await
    .unwrap_err();
    assert_eq!(error.error.code, 404);
    assert_eq!(totals(&setup).await.unwrap(), evaluated_totals);

    setup.authz.block_action("warehouse:GetMetadata");
    assert_eq!(totals(&setup).await.unwrap(), evaluated_totals);
    // The sums cover every table.
    setup.authz.block_action("warehouse:ListEverything");
    assert_eq!(totals(&setup).await.unwrap_err().error.code, 403);
    setup.authz.unblock_action("warehouse:ListEverything");
    setup.authz.block_action("warehouse:GetTableHealthTotals");
    assert_eq!(totals(&setup).await.unwrap_err().error.code, 403);
}
