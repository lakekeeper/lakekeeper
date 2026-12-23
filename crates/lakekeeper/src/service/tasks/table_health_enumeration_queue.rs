//! Queue that enumerates the tables of one warehouse per task and schedules a `table_health`
//! measurement of each table that needs one. Users can't schedule or configure it: it reads the
//! warehouse switch from the `table_health` queue config.

use std::{
    sync::{
        Arc, LazyLock,
        atomic::{AtomicBool, Ordering},
    },
    time::Duration,
};

use iceberg_ext::catalog::rest::ErrorModel;
use serde::{Deserialize, Serialize};
use tracing::Instrument;
#[cfg(feature = "open-api")]
use utoipa::ToSchema;

use super::{
    CancelTasksFilter, OnWarehouseDelete, QueueRegistration, QueueScope, ScheduleTaskMetadata,
    SpecializedTask, TaskCheckState, TaskConfig, TaskData, TaskEntity, TaskExecutionDetails,
    TaskQueueName, TaskQueueRegistry, UserConfiguration, UserScheduling, WarehouseTaskEntityId,
    table_health_queue::{HealthQueuePayload, HealthRunReason, TableHealthTask},
};
use crate::{
    CONFIG, CancellationToken, WarehouseId,
    api::Result,
    service::{
        ArcProjectId, CatalogStore, CatalogTableHealthOps, Transaction,
        table_health::{HealthSwitch, MEASUREMENT_VERSION, TableNeedingMeasurement, health_switch},
    },
};

const QN_STR: &str = "table_health_enumeration";
pub static QUEUE_NAME: LazyLock<TaskQueueName> = LazyLock::new(|| QN_STR.into());

/// Time from a server's start to the enumerations it schedules, so that a rolling deploy finishes
/// first.
const START_ENUMERATION_DELAY: chrono::TimeDelta = chrono::TimeDelta::hours(1);
/// An enumeration spreads the measurements it schedules over this time.
const ENUMERATION_SPREAD: chrono::TimeDelta = chrono::TimeDelta::hours(1);
/// Time from the first pass of an enumeration to its final pass.
const FINAL_PASS_DELAY: chrono::TimeDelta = chrono::TimeDelta::hours(24);
/// Tables an enumeration reads and schedules per transaction.
const ENUMERATION_PAGE_SIZE: i64 = 1000;

pub type EnumerationTask =
    SpecializedTask<EnumerationQueueConfig, EnumeratePayload, EnumerationExecutionDetails>;

/// The queue has no settings: the warehouse switch is in the `table_health` queue config.
#[derive(Clone, Serialize, Deserialize, Default, Debug)]
#[cfg_attr(feature = "open-api", derive(ToSchema))]
pub struct EnumerationQueueConfig {}

impl TaskConfig for EnumerationQueueConfig {
    fn max_time_since_last_heartbeat() -> chrono::Duration {
        chrono::Duration::minutes(5)
    }

    fn queue_name() -> &'static TaskQueueName {
        &QUEUE_NAME
    }

    fn on_warehouse_delete() -> OnWarehouseDelete {
        OnWarehouseDelete::Cancel
    }
}

/// The payload of an enumeration of a warehouse's tables. Unknown fields are ignored.
#[derive(Clone, Copy, Serialize, Deserialize, Debug, PartialEq, Eq)]
#[serde(rename_all = "kebab-case")]
pub struct EnumeratePayload {
    /// The measurement version to enumerate for. A server with a newer version enumerates for
    /// its own.
    pub version: i32,
    pub pass: EnumeratePass,
}

impl TaskData for EnumeratePayload {}

/// A pass of an enumeration. Closed on purpose: a server that doesn't know a pass fails the
/// attempt, and a newer server retries it.
#[derive(Clone, Copy, Serialize, Deserialize, Debug, PartialEq, Eq)]
#[serde(rename_all = "kebab-case")]
pub enum EnumeratePass {
    /// Schedules the final pass and records the version the warehouse was enumerated for.
    First,
    /// Measures the tables a server of an older version measured while the first pass ran.
    Final,
}

#[derive(Clone, Serialize, Deserialize, Debug)]
pub struct EnumerationExecutionDetails {}

impl TaskExecutionDetails for EnumerationExecutionDetails {}

/// Schedule the first pass of an enumeration of the warehouse's tables for
/// [`MEASUREMENT_VERSION`]. A warehouse has one waiting or running enumeration at a time; while it
/// has one, nothing is scheduled.
///
/// # Errors
/// Returns an error if the task cannot be scheduled.
pub async fn schedule_enumeration<C: CatalogStore>(
    project_id: ArcProjectId,
    warehouse_id: WarehouseId,
    scheduled_for: Option<chrono::DateTime<chrono::Utc>>,
    transaction: <C::Transaction as Transaction<C::State>>::Transaction<'_>,
) -> Result<()> {
    EnumerationTask::schedule_task::<C>(
        ScheduleTaskMetadata {
            project_id,
            parent_task_id: None,
            scheduled_for,
            entity: TaskEntity::Warehouse { warehouse_id },
            resource_demand: None,
        },
        EnumeratePayload {
            version: MEASUREMENT_VERSION,
            pass: EnumeratePass::First,
        },
        transaction,
    )
    .await?;
    Ok(())
}

/// Schedule an enumeration, [`START_ENUMERATION_DELAY`] from now, of each warehouse whose tables
/// were not enumerated for [`MEASUREMENT_VERSION`] and where health is on for the warehouse or
/// for one of its tables. It replaces a waiting enumeration for an older version, which would take
/// its place: only one enumeration per warehouse waits.
async fn schedule_start_enumerations<C: CatalogStore>(catalog_state: C::State) -> Result<()> {
    let mut transaction = C::Transaction::begin_write(catalog_state).await?;
    let warehouses =
        C::list_warehouses_to_enumerate(MEASUREMENT_VERSION, transaction.transaction()).await?;
    let scheduled_for = chrono::Utc::now() + START_ENUMERATION_DELAY;
    for warehouse in warehouses {
        let on = warehouse.warehouse_enabled
            || warehouse
                .health_properties
                .iter()
                .any(|value| health_switch(false, Some(value)) == HealthSwitch::On);
        if on {
            if !warehouse.older_enumerations.is_empty() {
                EnumerationTask::cancel_scheduled_tasks::<C>(
                    CancelTasksFilter::TaskIds(warehouse.older_enumerations),
                    transaction.transaction(),
                    false,
                )
                .await?;
            }
            schedule_enumeration::<C>(
                warehouse.project_id,
                warehouse.warehouse_id,
                Some(scheduled_for),
                transaction.transaction(),
            )
            .await?;
        }
    }
    transaction.commit().await?;
    Ok(())
}

/// Register the queue and its worker. A process that runs no `table_health` workers runs no
/// enumeration worker either.
pub(crate) async fn register<C: CatalogStore>(
    registry: &TaskQueueRegistry,
    catalog_state: C::State,
    poll_interval: Duration,
) {
    // The first worker of this process schedules the enumerations a server start needs.
    let start_checked = Arc::new(AtomicBool::new(false));
    registry
        .register_queue::<EnumerationQueueConfig, EnumeratePayload>(QueueRegistration {
            queue_name: &QUEUE_NAME,
            worker_fn: Arc::new(move |cancellation_token| {
                let catalog_state = catalog_state.clone();
                let start_checked = start_checked.clone();
                Box::pin(async move {
                    if !start_checked.swap(true, Ordering::Relaxed)
                        && let Err(err) =
                            schedule_start_enumerations::<C>(catalog_state.clone()).await
                    {
                        tracing::error!(
                            "Failed to schedule `{QN_STR}` tasks at start: {}",
                            err.error
                        );
                    }
                    enumeration_worker::<C>(catalog_state, poll_interval, cancellation_token).await;
                })
            }),
            num_workers: CONFIG.task_table_health_workers.min(1),
            scope: QueueScope::Warehouse,
            user_scheduling: UserScheduling::Disabled,
            user_configuration: UserConfiguration::Disabled,
        })
        .await;
}

async fn enumeration_worker<C: CatalogStore>(
    catalog_state: C::State,
    poll_interval: Duration,
    cancellation_token: CancellationToken,
) {
    loop {
        let task = EnumerationTask::poll_for_new_task::<C>(
            catalog_state.clone(),
            &poll_interval,
            cancellation_token.clone(),
        )
        .await;
        let Some(task) = task else {
            tracing::info!("Graceful shutdown: exiting `{QN_STR}` worker");
            return;
        };
        let span = tracing::debug_span!(
            QN_STR,
            warehouse_id = ?task.task_metadata.warehouse_id(),
            attempt = %task.attempt(),
            task_id = %task.task_id(),
        );
        run::<C>(catalog_state.clone(), &task)
            .instrument(span.or_current())
            .await;
    }
}

/// Enumerate the task's warehouse and record the outcome.
async fn run<C: CatalogStore>(catalog_state: C::State, task: &EnumerationTask) {
    let TaskEntity::Warehouse { warehouse_id } = task.task_metadata.entity else {
        // Fail so the task is retried by a worker that knows its scope.
        task.record_failure::<C>(
            catalog_state,
            "Unexpected task scope for `table_health_enumeration` task. Task must have a warehouse scope.",
        )
        .await;
        return;
    };
    if let Err(err) = enumerate::<C>(catalog_state.clone(), task, warehouse_id).await {
        tracing::error!(%warehouse_id, "Table health enumeration failed: {}", err.error);
        let detail = format!("Failed to enumerate the tables.\nError: {}", err.error);
        task.record_failure::<C>(catalog_state, &detail).await;
    }
}

/// Schedule a measurement of each table of the warehouse where health is on that has no stored
/// result or one of an older measurement version, spread over [`ENUMERATION_SPREAD`]. A waiting
/// measurement keeps its time. The first pass then schedules the final pass and records the
/// version the warehouse was enumerated for, in the transaction that records the task's success.
async fn enumerate<C: CatalogStore>(
    catalog_state: C::State,
    task: &EnumerationTask,
    warehouse_id: WarehouseId,
) -> Result<()> {
    let version = task.data.version.max(MEASUREMENT_VERSION);
    let mut after = None;
    let mut scheduled = 0;
    loop {
        let mut transaction = C::Transaction::begin_write(catalog_state.clone()).await?;
        let warehouse_enabled = C::health_not_before(warehouse_id, &[], transaction.transaction())
            .await?
            .warehouse_enabled;
        let tables = C::list_tables_needing_measurement(
            warehouse_id,
            version,
            after,
            ENUMERATION_PAGE_SIZE,
            transaction.transaction(),
        )
        .await?;
        after = tables.last().map(|table| table.table_id);
        let tasks = enumerated_measurements(
            &task.task_metadata.project_id,
            warehouse_id,
            warehouse_enabled,
            &tables,
        );
        scheduled +=
            TableHealthTask::schedule_tasks::<C>(tasks.into_iter(), transaction.transaction())
                .await?
                .len();
        transaction.commit().await?;
        if i64::try_from(tables.len()).unwrap_or(i64::MAX) < ENUMERATION_PAGE_SIZE {
            break;
        }
        match task
            .heartbeat::<C>(catalog_state.clone(), 0.0, None)
            .await?
        {
            TaskCheckState::Continue => {}
            // Another worker holds a newer attempt and records the outcome.
            TaskCheckState::NotActive => return Ok(()),
            TaskCheckState::Stop => {
                return Err(ErrorModel::internal(
                    "Stopped before the enumeration finished.",
                    "TableHealthEnumerationStopped",
                    None,
                )
                .into());
            }
        }
    }

    let mut transaction = C::Transaction::begin_write(catalog_state).await?;
    if task
        .heartbeat_in_transaction::<C>(transaction.transaction(), 1.0, None)
        .await?
        == TaskCheckState::NotActive
    {
        return Ok(());
    }
    let message = format!("Scheduled {scheduled} measurements for version {version}.");
    task.record_success_in_transaction::<C>(transaction.transaction(), Some(&message))
        .await;
    if task.data.pass == EnumeratePass::First {
        EnumerationTask::schedule_task::<C>(
            ScheduleTaskMetadata {
                project_id: task.task_metadata.project_id.clone(),
                parent_task_id: None,
                scheduled_for: Some(chrono::Utc::now() + FINAL_PASS_DELAY),
                entity: TaskEntity::Warehouse { warehouse_id },
                resource_demand: None,
            },
            EnumeratePayload {
                version,
                pass: EnumeratePass::Final,
            },
            transaction.transaction(),
        )
        .await?;
        C::set_health_enumerated(warehouse_id, version, transaction.transaction()).await?;
    }
    transaction.commit().await?;
    Ok(())
}

/// A measurement of each table where health is on, due at a random time within
/// [`ENUMERATION_SPREAD`].
fn enumerated_measurements(
    project_id: &ArcProjectId,
    warehouse_id: WarehouseId,
    warehouse_enabled: bool,
    tables: &[TableNeedingMeasurement],
) -> Vec<(ScheduleTaskMetadata, HealthQueuePayload)> {
    let now = chrono::Utc::now();
    tables
        .iter()
        .filter(|table| {
            health_switch(warehouse_enabled, table.health_property.as_deref()) == HealthSwitch::On
        })
        .map(|table| {
            let spread = fastrand::i64(0..ENUMERATION_SPREAD.num_milliseconds());
            (
                ScheduleTaskMetadata {
                    project_id: project_id.clone(),
                    parent_task_id: None,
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
                HealthQueuePayload::new(HealthRunReason::Enumeration),
            )
        })
        .collect()
}
