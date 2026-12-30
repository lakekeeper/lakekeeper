//! The `schedule-evaluations` task: a task of the `table_health` queue on a warehouse that
//! schedules an evaluation of each of its tables where health is on. Turning health on for a
//! warehouse schedules such a task at once, and a user can start one through the management API.

use super::{HealthQueuePayload, HealthRunReason, RunEnd, TableHealthTask, unexpected_task_scope};
use crate::{
    WarehouseId,
    api::Result,
    service::{
        ArcProjectId, CatalogStore, CatalogTableHealthOps, Transaction,
        table_health::{EarlierEvaluation, HealthSwitch, TableToEvaluate, health_switch},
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

/// Schedule an evaluation of each table of the task's warehouse where health is on, at a random
/// time within [`EVALUATION_SPREAD`]. A waiting evaluation due later moves to that time, also a
/// waiting retry of a failed run.
pub(super) async fn run<C: CatalogStore>(
    catalog_state: C::State,
    task: &TableHealthTask,
) -> Result<RunEnd> {
    let TaskEntity::Warehouse { warehouse_id } = task.task_metadata.entity else {
        return Err(unexpected_task_scope(task.data));
    };
    let mut after = None;
    let mut evaluation_count = 0;
    loop {
        let mut transaction = C::Transaction::begin_write(catalog_state.clone()).await?;
        let warehouse_enabled = C::health_not_before(warehouse_id, &[], transaction.transaction())
            .await?
            .warehouse_enabled;
        let tables =
            C::list_tables_to_evaluate(warehouse_id, after, PAGE_SIZE, transaction.transaction())
                .await?;
        after = tables.last().map(|table| table.table_id);
        let (tasks, earlier) = evaluations_of_page(
            &task.task_metadata.project_id,
            warehouse_id,
            warehouse_enabled,
            &tables,
            task.task_id(),
        );
        evaluation_count += earlier.len();
        TableHealthTask::schedule_tasks::<C>(tasks.into_iter(), transaction.transaction()).await?;
        C::move_health_evaluations_earlier(warehouse_id, &earlier, transaction.transaction())
            .await?;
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

    let message = if evaluation_count == 1 {
        "An evaluation is scheduled or running for 1 table.".to_string()
    } else {
        format!("Evaluations are scheduled or running for {evaluation_count} tables.")
    };
    task.record_success::<C>(catalog_state, Some(&message))
        .await;
    Ok(RunEnd::Recorded)
}

/// An evaluation of each table where health is on, due at a random time within
/// [`EVALUATION_SPREAD`], and the same time for a waiting evaluation of the table.
fn evaluations_of_page(
    project_id: &ArcProjectId,
    warehouse_id: WarehouseId,
    warehouse_enabled: bool,
    tables: &[TableToEvaluate],
    parent_task_id: TaskId,
) -> (
    Vec<(ScheduleTaskMetadata, HealthQueuePayload)>,
    Vec<EarlierEvaluation>,
) {
    let now = chrono::Utc::now();
    tables
        .iter()
        .filter(|table| {
            health_switch(warehouse_enabled, table.health_property.as_deref()) == HealthSwitch::On
        })
        .map(|table| {
            let spread = fastrand::i64(0..EVALUATION_SPREAD.num_milliseconds());
            let due = now + chrono::TimeDelta::milliseconds(spread);
            let task = (
                ScheduleTaskMetadata {
                    project_id: project_id.clone(),
                    parent_task_id: Some(parent_task_id),
                    scheduled_for: Some(due),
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
            );
            let earlier = EarlierEvaluation {
                table_id: table.table_id,
                due,
                retry: true,
            };
            (task, earlier)
        })
        .unzip()
}
