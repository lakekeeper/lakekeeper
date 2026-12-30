//! The `schedule-evaluations` task: a task of the `table_health` queue on a warehouse that
//! schedules an evaluation of each of its tables that needs one. Turning health on for a warehouse
//! schedules such a task at once.

use super::{HealthQueuePayload, HealthRunReason, RunEnd, TableHealthTask, unexpected_task_scope};
use crate::{
    WarehouseId,
    api::Result,
    service::{
        ArcProjectId, CatalogStore, CatalogTableHealthOps, Transaction,
        table_health::{EVALUATION_VERSION, HealthSwitch, TableNeedingEvaluation, health_switch},
        tasks::{
            EnqueueOutcome, ScheduleTaskMetadata, TaskCheckState, TaskEntity, TaskId,
            WarehouseTaskEntityId,
        },
    },
};

/// A `schedule-evaluations` task spreads the evaluations it schedules over this time.
const EVALUATION_SPREAD: chrono::TimeDelta = chrono::TimeDelta::hours(1);
/// Tables a `schedule-evaluations` task reads and schedules per transaction.
const PAGE_SIZE: i64 = 1000;

/// Schedule a `schedule-evaluations` task on the warehouse, due at once. A warehouse has at most
/// one waiting or running `schedule-evaluations` task; while it has one, nothing is scheduled.
///
/// # Errors
/// Returns an error if the task cannot be scheduled.
pub async fn schedule_warehouse_evaluations<C: CatalogStore>(
    project_id: ArcProjectId,
    warehouse_id: WarehouseId,
    transaction: <C::Transaction as Transaction<C::State>>::Transaction<'_>,
) -> Result<EnqueueOutcome> {
    Ok(TableHealthTask::schedule_task::<C>(
        ScheduleTaskMetadata {
            project_id,
            parent_task_id: None,
            scheduled_for: None,
            entity: TaskEntity::Warehouse { warehouse_id },
            resource_demand: None,
        },
        HealthQueuePayload::ScheduleEvaluations,
        transaction,
    )
    .await?)
}

/// Schedule an evaluation of each table of the task's warehouse where health is on that has no
/// stored result or one of an older evaluation version, spread over [`EVALUATION_SPREAD`]. A
/// waiting evaluation keeps its time.
pub(super) async fn run<C: CatalogStore>(
    catalog_state: C::State,
    task: &TableHealthTask,
) -> Result<RunEnd> {
    let TaskEntity::Warehouse { warehouse_id } = task.task_metadata.entity else {
        return Err(unexpected_task_scope(task.data));
    };
    let mut after = None;
    let mut scheduled = 0;
    loop {
        let mut transaction = C::Transaction::begin_write(catalog_state.clone()).await?;
        let warehouse_enabled = C::health_not_before(warehouse_id, &[], transaction.transaction())
            .await?
            .warehouse_enabled;
        let tables = C::list_tables_needing_evaluation(
            warehouse_id,
            EVALUATION_VERSION,
            after,
            PAGE_SIZE,
            transaction.transaction(),
        )
        .await?;
        after = tables.last().map(|table| table.table_id);
        let tasks = evaluations_of_page(
            &task.task_metadata.project_id,
            warehouse_id,
            warehouse_enabled,
            &tables,
            task.task_id(),
        );
        scheduled +=
            TableHealthTask::schedule_tasks::<C>(tasks.into_iter(), transaction.transaction())
                .await?
                .len();
        transaction.commit().await?;
        if i64::try_from(tables.len()).unwrap_or(i64::MAX) < PAGE_SIZE {
            break;
        }
        match task
            .heartbeat::<C>(catalog_state.clone(), 0.0, None)
            .await?
        {
            TaskCheckState::Continue => {}
            TaskCheckState::NotActive => return Ok(RunEnd::NotActive),
            TaskCheckState::Stop => return Ok(RunEnd::Stopped),
        }
    }

    let evaluations = if scheduled == 1 {
        "evaluation"
    } else {
        "evaluations"
    };
    let message = format!("Scheduled {scheduled} {evaluations}.");
    task.record_success::<C>(catalog_state, Some(&message))
        .await;
    Ok(RunEnd::Recorded)
}

/// An evaluation of each table where health is on, due at a random time within
/// [`EVALUATION_SPREAD`].
fn evaluations_of_page(
    project_id: &ArcProjectId,
    warehouse_id: WarehouseId,
    warehouse_enabled: bool,
    tables: &[TableNeedingEvaluation],
    parent_task_id: TaskId,
) -> Vec<(ScheduleTaskMetadata, HealthQueuePayload)> {
    let now = chrono::Utc::now();
    tables
        .iter()
        .filter(|table| {
            health_switch(warehouse_enabled, table.health_property.as_deref()) == HealthSwitch::On
        })
        .map(|table| {
            let spread = fastrand::i64(0..EVALUATION_SPREAD.num_milliseconds());
            (
                ScheduleTaskMetadata {
                    project_id: project_id.clone(),
                    parent_task_id: Some(parent_task_id),
                    scheduled_for: Some(now + chrono::TimeDelta::milliseconds(spread)),
                    entity: TaskEntity::EntityInWarehouse {
                        warehouse_id,
                        entity_id: WarehouseTaskEntityId::Table {
                            table_id: table.table_id,
                        },
                        entity_name: table.name.clone(),
                    },
                    resource_demand: None,
                },
                HealthQueuePayload::EvaluateTable {
                    reason: HealthRunReason::ScheduleEvaluations,
                },
            )
        })
        .collect()
}
