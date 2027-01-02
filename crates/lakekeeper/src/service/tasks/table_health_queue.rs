//! Queue that evaluates the health of one Iceberg table per `evaluate-table` task. See
//! [`crate::service::table_health`]. A `schedule-evaluations` task on a warehouse schedules the
//! evaluations of its tables, see [`schedule_evaluations`].

use std::{
    collections::HashSet,
    future::Future,
    ops::ControlFlow,
    sync::{Arc, LazyLock},
    time::Duration,
};

use iceberg::{
    TableUpdate,
    spec::{Operation, TableMetadata},
};
use iceberg_ext::catalog::rest::{ErrorModel, IcebergErrorResponse};
use lakekeeper_io::{Location, StorageBackend};
use lakekeeper_maintenance_rules::targets::{TableHealthTargetOverrides, TableHealthTargets};
use lakekeeper_manifest::manifest_reader::{LakekeeperIoProvider, ManifestReader};
use serde::{Deserialize, Serialize};
use tracing::Instrument;
#[cfg(feature = "open-api")]
use utoipa::{PartialSchema, ToSchema};

use super::{
    CancelTasksFilter, OnWarehouseDelete, QueueRegistration, QueueScope, RegisteredTaskQueues,
    ScheduleTaskMetadata, SpecializedTask, TaskCheckState, TaskConfig, TaskData, TaskDetailsScope,
    TaskEntity, TaskExecutionDetails, TaskQueueName, TaskQueueRegistry, UserConfiguration,
    UserScheduling, WarehouseTaskEntityId, heartbeat::with_heartbeat,
};
use crate::{
    CONFIG, CancellationToken, WarehouseId,
    api::{
        Result,
        iceberg::v1::tables::LoadTableFilters,
        management::v1::task_queue::{QueueConfig, SetTaskQueueConfigRequest},
    },
    server::{maybe_get_secret, tables::CommitContext},
    service::{
        ArcProjectId, CatalogStore, CatalogTableHealthOps, CatalogTableOps, CatalogTabularOps,
        CatalogTaskOps, CatalogWarehouseOps, NamedEntity, SecretStore, TableId, TableInfo,
        TabularId, TabularListFlags, Transaction, ViewOrTableInfo, WarehouseStatus,
        table_health::{
            EVALUATION_VERSION, EarlierEvaluation, EvaluationAborted, EvaluationOutcome,
            FailureReason, HealthSwitch, PROPERTY_HEALTH_ENABLED, TableHealthWrite,
            TableHealthWriteOutcome, evaluate, health_switch,
        },
        task_configs::TaskQueueConfigFilter,
    },
};

pub mod schedule_evaluations;

const QN_STR: &str = "table_health";
pub static QUEUE_NAME: LazyLock<TaskQueueName> = LazyLock::new(|| QN_STR.into());

#[cfg(feature = "open-api")]
pub(crate) static API_CONFIG: LazyLock<super::QueueApiConfig> =
    LazyLock::new(|| super::QueueApiConfig {
        queue_name: &QUEUE_NAME,
        utoipa_type_name: TableHealthQueueConfig::name(),
        utoipa_schema: TableHealthQueueConfig::schema(),
        scope: super::QueueScope::Warehouse,
        user_scheduling: super::UserScheduling::Enabled {
            payload_schema: None,
        },
        user_configuration: super::UserConfiguration::Enabled,
    });

/// Shortest time between two runs of a table. All commits within it lead to one evaluation.
const MIN_INTERVAL: chrono::TimeDelta = chrono::TimeDelta::hours(1);
/// Longest time between two runs of a table, and the time after a run that hit its time limit or
/// whose workers were lost.
const MAX_INTERVAL: chrono::TimeDelta = chrono::TimeDelta::hours(24);
/// The time between two runs is this many times the run time, within [`MIN_INTERVAL`] and
/// [`MAX_INTERVAL`], so a table costs at most about 0.3% of a worker.
const INTERVAL_PER_RUN_TIME: u32 = 360;
/// Longest wait for an evaluation after a commit that replaces files or removes snapshots.
const MAINTENANCE_DELAY: chrono::TimeDelta = chrono::TimeDelta::hours(1);
/// Run time limit of an evaluation if the queue config sets none.
const DEFAULT_MAX_RUN_SECONDS: u64 = 900;
/// How often a running evaluation renews its heartbeat, well within
/// [`TableHealthQueueConfig::max_time_since_last_heartbeat`].
const HEARTBEAT_INTERVAL: Duration = Duration::from_secs(30);
/// An evaluation ends with [`FailureReason::WorkerLost`] after this many attempts whose heartbeat
/// timed out.
const MAX_LOST_ATTEMPTS: u16 = 2;

pub type TableHealthTask =
    SpecializedTask<TableHealthQueueConfig, HealthQueuePayload, HealthExecutionDetails>;

#[derive(Clone, Serialize, Deserialize, Default, Debug)]
#[cfg_attr(feature = "open-api", derive(ToSchema))]
#[serde(rename_all = "kebab-case")]
pub struct TableHealthQueueConfig {
    /// Evaluate the tables of this warehouse. A table overrides it with the table property
    /// `lakekeeper.health.enabled`. New warehouses start with `true`.
    #[serde(default)]
    #[cfg_attr(feature = "open-api", schema(default = false))]
    pub enable_table_health: bool,
    /// How long one evaluation may run, in seconds. An evaluation that takes longer fails with the
    /// reason `time-limit`. Default: 900
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub max_run_seconds: Option<u64>,
}

impl TableHealthQueueConfig {
    #[must_use]
    pub fn max_run_time(&self) -> Duration {
        Duration::from_secs(self.max_run_seconds.unwrap_or(DEFAULT_MAX_RUN_SECONDS))
    }
}

impl TaskConfig for TableHealthQueueConfig {
    fn max_time_since_last_heartbeat() -> chrono::Duration {
        chrono::Duration::minutes(5)
    }

    fn queue_name() -> &'static TaskQueueName {
        &QUEUE_NAME
    }

    fn on_warehouse_delete() -> OnWarehouseDelete {
        OnWarehouseDelete::Cancel
    }

    fn check_schedule_eligibility(
        config: &Self,
        entity_properties: &std::collections::HashMap<String, String>,
        entity: WarehouseTaskEntityId,
    ) -> Result<(), ErrorModel> {
        match entity {
            WarehouseTaskEntityId::Table { .. } => match health_switch(
                config.enable_table_health,
                entity_properties
                    .get(PROPERTY_HEALTH_ENABLED)
                    .map(String::as_str),
            ) {
                HealthSwitch::On => Ok(()),
                HealthSwitch::OffForTable => Err(ErrorModel::bad_request(
                    format!(
                        "Table has `{PROPERTY_HEALTH_ENABLED}={}`; table health is off for this \
                         table. Set the property to true or remove it to evaluate the table.",
                        entity_properties[PROPERTY_HEALTH_ENABLED]
                    ),
                    "TableHealthDisabledOnTable",
                    None,
                )),
                HealthSwitch::OffForWarehouse => Err(ErrorModel::bad_request(
                    format!(
                        "Queue `{QN_STR}` is not enabled for this warehouse and the table has no \
                         explicit per-table enable. Either POST .../task-queue/{QN_STR}/config \
                         with `enable-table-health: true`, or set \
                         `{PROPERTY_HEALTH_ENABLED}=true` on the table."
                    ),
                    "QueueDisabledForWarehouse",
                    None,
                )),
            },
            WarehouseTaskEntityId::View { .. } => Err(ErrorModel::bad_request(
                "table_health evaluates tables only; views have no data files.",
                "EntityTypeUnsupported",
                None,
            )),
            WarehouseTaskEntityId::GenericTable { .. } => Err(ErrorModel::bad_request(
                "table_health evaluates Iceberg tables only; generic tables have no Iceberg metadata.",
                "EntityTypeUnsupported",
                None,
            )),
        }
    }
}

/// What scheduled an evaluation of a table. Only recorded for debugging.
#[derive(Clone, Copy, Serialize, Deserialize, Debug, PartialEq, Eq)]
#[serde(rename_all = "kebab-case")]
pub enum HealthRunReason {
    /// A commit to the table.
    Commit,
    /// A maintenance run changed the table.
    Maintenance,
    /// A user scheduled it.
    Manual,
    /// A `schedule-evaluations` task, after health was turned on for the warehouse or a user
    /// started an evaluation of the warehouse.
    ScheduleEvaluations,
    /// A reason this server version doesn't know, from a task a newer server wrote.
    #[serde(other)]
    Unknown,
}

/// What one task of the queue does, by its `kind`. Fields this server does not know are ignored.
/// Each kind runs on its own entity type, `evaluate-table` on a table and `schedule-evaluations` on
/// a warehouse, as the queue allows one active task per entity. A server that does not know a
/// task's `kind` fails the attempt, and the queue retries it.
#[derive(Clone, Copy, Serialize, Deserialize, Debug, PartialEq, Eq, strum::IntoStaticStr)]
#[serde(tag = "kind", rename_all = "kebab-case")]
#[strum(serialize_all = "kebab-case")]
pub enum HealthQueuePayload {
    /// Evaluate the task's table.
    EvaluateTable { reason: HealthRunReason },
    /// Schedule an evaluation of each table of the task's warehouse where health is on, see
    /// [`schedule_evaluations`].
    ScheduleEvaluations,
}

impl TaskData for HealthQueuePayload {}

/// The payload a manual schedule accepts: none. It deserializes only from an empty JSON object.
/// The schedule stores an evaluation of the table with reason [`HealthRunReason::Manual`].
// `deny_unknown_fields` alone also accepts `[]`.
#[derive(Clone, Serialize, Deserialize, Default, Debug)]
#[serde(try_from = "serde_json::Map<String, serde_json::Value>")]
pub(crate) struct ManualHealthPayload {}

impl TryFrom<serde_json::Map<String, serde_json::Value>> for ManualHealthPayload {
    type Error = String;

    fn try_from(payload: serde_json::Map<String, serde_json::Value>) -> Result<Self, String> {
        match payload.keys().next() {
            None => Ok(Self {}),
            Some(key) => Err(format!(
                "unknown field `{key}`: a manual schedule takes no payload"
            )),
        }
    }
}

impl TaskData for ManualHealthPayload {
    fn into_stored_payload(
        self,
        _input: serde_json::Value,
    ) -> serde_json::Result<serde_json::Value> {
        serde_json::to_value(HealthQueuePayload::EvaluateTable {
            reason: HealthRunReason::Manual,
        })
    }
}

/// Schedule an evaluation of each committed table where health is on, in the commit's
/// transaction. See [`schedule_evaluations_of_changed_tables`].
///
/// # Errors
/// Returns an error if the tables' health cannot be read, deleted or scheduled.
pub(crate) async fn schedule_after_commit<C: CatalogStore>(
    project_id: &ArcProjectId,
    warehouse_id: WarehouseId,
    commits: &[CommitContext],
    transaction: &mut C::Transaction,
) -> Result<()> {
    let tables = commits.iter().map(|commit| {
        (
            &*commit.table_info,
            commit.new_metadata.properties(),
            fixes_or_expires(&commit.updates),
        )
    });
    schedule_evaluations_of_changed_tables::<C>(
        project_id,
        warehouse_id,
        tables.collect(),
        transaction,
    )
    .await
}

/// Schedule an evaluation of `table` where health is on, in the transaction that creates or
/// changes it. A staged table is evaluated after its first commit. `maintenance` says that the
/// change replaces files or removes snapshots: the evaluation then runs sooner.
///
/// Table commits, creates and registers schedule theirs. Call this after a write that goes to the
/// store directly, with the table as the store returned it.
///
/// # Errors
/// Returns an error if the table's health cannot be read or scheduled.
pub async fn schedule_table_evaluation<C: CatalogStore>(
    project_id: &ArcProjectId,
    table: &TableInfo,
    maintenance: bool,
    transaction: &mut C::Transaction,
) -> Result<()> {
    if table.metadata_location.is_none() {
        return Ok(());
    }
    let tables = vec![(table, &table.properties, maintenance)];
    schedule_evaluations_of_changed_tables::<C>(project_id, table.warehouse_id, tables, transaction)
        .await
}

/// Apply a change of the warehouse switch, before the config save stores it: turning it on
/// schedules a `schedule-evaluations` task, see [`schedule_evaluations`]. A waiting evaluation of a
/// table where health is off ends without reading the table, see [`evaluate_task`]. Stored results
/// stay.
///
/// # Errors
/// Returns an error if the config can't be read or a store call fails.
pub(crate) async fn apply_queue_config<C: CatalogStore>(
    project_id: ArcProjectId,
    warehouse_id: WarehouseId,
    config: &serde_json::Value,
    transaction: &mut C::Transaction,
) -> Result<()> {
    let enabled = serde_json::from_value::<TableHealthQueueConfig>(config.clone())
        .map_err(|e| {
            ErrorModel::bad_request(
                format!("Failed to read the `{QN_STR}` queue config."),
                "InvalidQueueConfig",
                Some(Box::new(e)),
            )
        })?
        .enable_table_health;
    let was_enabled = C::health_not_before(warehouse_id, &[], transaction.transaction())
        .await?
        .warehouse_enabled;
    if enabled && !was_enabled {
        schedule_evaluations::schedule_warehouse_evaluations::<C>(
            project_id,
            warehouse_id,
            transaction.transaction(),
        )
        .await?;
    }
    Ok(())
}

/// Schedule an evaluation of each table where health is on: `(table, properties, maintenance)`.
/// It is due at the table's `next_not_before`, at once for a table never evaluated, and within
/// [`MAINTENANCE_DELAY`] after maintenance, a commit that replaces files or removes snapshots. A
/// waiting evaluation due later moves earlier; a running one is followed up by its finish. A
/// table whose property turns health off loses its stored result.
async fn schedule_evaluations_of_changed_tables<C: CatalogStore>(
    project_id: &ArcProjectId,
    warehouse_id: WarehouseId,
    tables: Vec<(&TableInfo, &std::collections::HashMap<String, String>, bool)>,
    transaction: &mut C::Transaction,
) -> Result<()> {
    let table_ids = tables
        .iter()
        .map(|(table, _, _)| table.tabular_id)
        .collect::<Vec<_>>();
    let state = C::health_not_before(warehouse_id, &table_ids, transaction.transaction()).await?;
    // A waiting evaluation of an earlier table under the same id would take the place of the
    // new table's: only one task per table and queue waits.
    if !state.earlier_holder_tasks.is_empty() {
        TableHealthTask::cancel_scheduled_tasks::<C>(
            CancelTasksFilter::TaskIds(state.earlier_holder_tasks.clone()),
            transaction.transaction(),
            false,
        )
        .await?;
    }
    let now = chrono::Utc::now();
    let mut off_for_table = vec![];
    let mut tasks = vec![];
    let mut earlier = vec![];
    for (table, properties, maintenance) in tables {
        let property = properties.get(PROPERTY_HEALTH_ENABLED);
        match health_switch(state.warehouse_enabled, property.map(String::as_str)) {
            HealthSwitch::On => {}
            HealthSwitch::OffForTable => {
                off_for_table.push(table.tabular_id);
                continue;
            }
            HealthSwitch::OffForWarehouse => continue,
        }
        let due = state
            .next_not_before
            .get(&table.tabular_id)
            .map_or(now, |not_before| (*not_before).max(now));
        let (due, reason) = if maintenance {
            (
                due.min(now + MAINTENANCE_DELAY),
                HealthRunReason::Maintenance,
            )
        } else {
            (due, HealthRunReason::Commit)
        };
        tasks.push((
            ScheduleTaskMetadata {
                project_id: project_id.clone(),
                parent_task_id: None,
                scheduled_for: Some(due),
                entity: TaskEntity::EntityInWarehouse {
                    warehouse_id,
                    entity_id: WarehouseTaskEntityId::Table {
                        table_id: table.tabular_id,
                    },
                    entity_name: table.canonical_ident.clone().into_name_parts(),
                },
                resource_demand: None,
            },
            HealthQueuePayload::EvaluateTable { reason },
        ));
        earlier.push(EarlierEvaluation {
            table_id: table.tabular_id,
            due,
            retry: maintenance,
        });
    }
    if !off_for_table.is_empty() {
        C::delete_table_health(warehouse_id, &off_for_table, transaction.transaction()).await?;
    }
    TableHealthTask::schedule_tasks::<C>(tasks.into_iter(), transaction.transaction()).await?;
    C::move_health_evaluations_earlier(warehouse_id, &earlier, transaction.transaction()).await?;
    Ok(())
}

/// Whether a commit replaces files or removes snapshots, as maintenance does.
fn fixes_or_expires(updates: &[TableUpdate]) -> bool {
    updates.iter().any(|update| match update {
        TableUpdate::AddSnapshot { snapshot } => snapshot.summary().operation == Operation::Replace,
        TableUpdate::RemoveSnapshots { snapshot_ids } => !snapshot_ids.is_empty(),
        _ => false,
    })
}

/// Turn table health on for a new warehouse, in the transaction that creates it.
///
/// # Errors
/// Returns an error if the queue config cannot be stored.
pub(crate) async fn enable_for_new_warehouse<C: CatalogStore>(
    project_id: ArcProjectId,
    warehouse_id: WarehouseId,
    transaction: <C::Transaction as Transaction<C::State>>::Transaction<'_>,
) -> Result<()> {
    let config = TableHealthQueueConfig {
        enable_table_health: true,
        ..TableHealthQueueConfig::default()
    };
    C::set_task_queue_config(
        project_id,
        Some(warehouse_id),
        &QUEUE_NAME,
        &SetTaskQueueConfigRequest {
            queue_config: QueueConfig::from_json(serde_json::to_value(config).map_err(|e| {
                ErrorModel::internal(
                    "Failed to serialize the table health queue config.",
                    "TaskQueueConfigSerializationError",
                    Some(Box::new(e)),
                )
            })?),
            max_seconds_since_last_heartbeat: None,
        },
        transaction,
    )
    .await
}

#[derive(Clone, Serialize, Deserialize, Default, Debug)]
#[serde(rename_all = "kebab-case")]
pub struct HealthExecutionDetails {
    /// Version of the evaluation code that ran.
    pub evaluation_version: i32,
    pub run_duration_ms: i64,
    pub manifests_read: u64,
}

impl TaskExecutionDetails for HealthExecutionDetails {}

/// Register the queue and its workers.
pub(crate) async fn register<C: CatalogStore, S: SecretStore>(
    registry: &TaskQueueRegistry,
    catalog_state: C::State,
    secret_store: S,
    poll_interval: Duration,
) {
    // Shares the registry's state, so workers also see the queues registered after this one.
    let queues = registry.registered_task_queues();
    // The registered payload type reads the payload of a manual schedule and decides the one
    // stored; workers read the stored payload as `HealthQueuePayload`.
    registry
        .register_queue::<TableHealthQueueConfig, ManualHealthPayload>(QueueRegistration {
            queue_name: &QUEUE_NAME,
            worker_fn: Arc::new(move |cancellation_token| {
                let catalog_state = catalog_state.clone();
                let secret_store = secret_store.clone();
                let queues = queues.clone();
                Box::pin(async move {
                    table_health_worker::<C, S>(
                        catalog_state,
                        secret_store,
                        queues,
                        poll_interval,
                        cancellation_token,
                    )
                    .await;
                })
            }),
            num_workers: CONFIG.task_table_health_workers,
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

async fn table_health_worker<C: CatalogStore, S: SecretStore>(
    catalog_state: C::State,
    secret_state: S,
    queues: RegisteredTaskQueues,
    poll_interval: Duration,
    cancellation_token: CancellationToken,
) {
    loop {
        let task = TableHealthTask::poll_for_new_task::<C>(
            catalog_state.clone(),
            &poll_interval,
            cancellation_token.clone(),
        )
        .await;
        let Some(task) = task else {
            tracing::info!("Graceful shutdown: exiting `{QN_STR}` worker");
            return;
        };

        let span = if let Some((warehouse_id, entity_id, entity_name)) =
            task.task_metadata.warehouse_task_sub_entity()
        {
            tracing::debug_span!(
                QN_STR,
                warehouse_id = %warehouse_id,
                entity_id = %entity_id.as_uuid(),
                entity_name = %entity_name.join("."),
                attempt = %task.attempt(),
                task_id = %task.task_id(),
            )
        } else {
            tracing::debug_span!(
                QN_STR,
                warehouse_id = task.task_metadata.warehouse_id().map(tracing::field::display),
                attempt = %task.attempt(),
                task_id = %task.task_id(),
            )
        };

        run::<C, S>(catalog_state.clone(), &secret_state, &queues, &task)
            .instrument(span.or_current())
            .await;
    }
}

/// Run the task by its kind and record the outcome.
async fn run<C: CatalogStore, S: SecretStore>(
    catalog_state: C::State,
    secret_state: &S,
    queues: &RegisteredTaskQueues,
    task: &TableHealthTask,
) {
    let end = match task.data {
        HealthQueuePayload::EvaluateTable { .. } => {
            evaluate_task::<C, S>(catalog_state.clone(), secret_state, queues, task).await
        }
        HealthQueuePayload::ScheduleEvaluations => {
            schedule_evaluations::run::<C>(catalog_state.clone(), task).await
        }
    };
    let kind: &'static str = task.data.into();
    let warehouse_id = task
        .task_metadata
        .warehouse_id()
        .map(tracing::field::display);
    let table = task
        .task_metadata
        .warehouse_task_sub_entity()
        .map(|(_, entity_id, entity_name)| (entity_id.as_uuid(), entity_name.join(".")));
    let table_id = table
        .as_ref()
        .map(|(table_id, _)| tracing::field::display(table_id));
    let table_name = table.as_ref().map(|(_, table_name)| table_name.as_str());

    let result = match end {
        Ok(RunEnd::Recorded) => Ok(()),
        Ok(RunEnd::Skipped(reason)) => {
            tracing::info!(
                warehouse_id,
                table_id,
                table_name,
                "Table health evaluation skipped: {reason}"
            );
            task.record_success::<C>(catalog_state.clone(), Some(reason))
                .await;
            Ok(())
        }
        Ok(RunEnd::Ended(ended)) => finish::<C>(catalog_state.clone(), task, ended).await,
        Ok(RunEnd::Stopped) => {
            tracing::info!(
                warehouse_id,
                table_id,
                table_name,
                "Table health `{kind}` task stopped"
            );
            let message = format!("Stopped before the `{kind}` task finished.");
            task.record_failure::<C>(catalog_state.clone(), &message)
                .await;
            Ok(())
        }
        Ok(RunEnd::NotActive) => {
            tracing::info!(
                warehouse_id,
                table_id,
                table_name,
                "Table health `{kind}` task ended: another worker holds a newer attempt"
            );
            Ok(())
        }
        Err(err) => Err(err),
    };
    if let Err(err) = result {
        tracing::error!(
            warehouse_id,
            table_id,
            table_name,
            "Table health `{kind}` task failed: {err}"
        );
        let detail = format!("The `{kind}` task failed.\nError: {}", err.error);
        task.record_failure::<C>(catalog_state, &detail).await;
    }
}

/// The task log message of a stored outcome.
fn outcome_message(outcome: &EvaluationOutcome) -> Result<String> {
    match outcome {
        EvaluationOutcome::Evaluated(_) => Ok("Stored `evaluated`.".to_string()),
        EvaluationOutcome::Failed(reason) => {
            let reason = serde_json::to_string(reason).map_err(|e| {
                ErrorModel::internal(
                    "Failed to serialize the reason of a failed table health evaluation.",
                    "TableHealthFailureReasonSerializationError",
                    Some(Box::new(e)),
                )
            })?;
            Ok(format!("Stored `evaluation-failed`: {reason}"))
        }
    }
}

/// Store the result and record the task's success. If a commit changed the table during the run,
/// schedule the next evaluation in the same transaction; a missing file is then not stored.
///
/// `write_table_health` holds off commits to the table, which closes the race with a commit: a
/// commit that ran first is seen as a changed location; a commit that comes later waits until the
/// task is no longer active, so its own schedule succeeds. It also keeps the table from being
/// dropped before the result is stored.
async fn finish<C: CatalogStore>(
    catalog_state: C::State,
    task: &TableHealthTask,
    ended: EvaluationEnd,
) -> Result<()> {
    let Some((warehouse_id, &WarehouseTaskEntityId::Table { table_id }, _)) =
        task.task_metadata.warehouse_task_sub_entity()
    else {
        return Err(unexpected_task_scope(task.data));
    };
    let details = HealthExecutionDetails {
        evaluation_version: EVALUATION_VERSION,
        run_duration_ms: i64::try_from(ended.run_duration.as_millis()).unwrap_or(i64::MAX),
        manifests_read: match &ended.outcome {
            EvaluationOutcome::Evaluated(evaluation) => evaluation.manifests_read,
            EvaluationOutcome::Failed(_) => 0,
        },
    };
    let mut message = outcome_message(&ended.outcome)?;
    let evaluated_snapshots = ended.evaluated_snapshots;
    let write = TableHealthWrite {
        warehouse_id,
        table_id,
        evaluation_version: EVALUATION_VERSION,
        // Counted from after a running commit: the next run is due at least this long after it.
        next_run_delay: next_run_delay(&ended.outcome, ended.run_duration),
        outcome: ended.outcome,
        metadata_location: ended.metadata_location,
        run_duration: ended.run_duration,
    };
    let mut transaction = C::Transaction::begin_write(catalog_state).await?;
    // Before the heartbeat: a commit holds off the finish, then writes the task row.
    let outcome = C::write_table_health(&write, transaction.transaction()).await?;
    // A success moves the task's execution details into its log.
    if matches!(
        task.heartbeat_in_transaction::<C>(transaction.transaction(), 1.0, Some(details))
            .await?,
        TaskCheckState::NotActive
    ) {
        // Another worker holds a newer attempt and records the outcome. The transaction rolls
        // back, so nothing is written.
        return Ok(());
    }
    // Set if a commit changed the table during the run.
    let follow_up = match outcome {
        TableHealthWriteOutcome::TableGone => {
            message = "Not stored: the table no longer exists.".to_string();
            None
        }
        TableHealthWriteOutcome::Skipped => {
            message = "Not stored: table health is off for the table.".to_string();
            None
        }
        // The commit can have deleted the missing file; the follow-up evaluates the new metadata.
        TableHealthWriteOutcome::Raced(next_run) => {
            message =
                "Not stored: a file was missing and a commit changed the table during the run."
                    .to_string();
            Some(next_run.not_before)
        }
        TableHealthWriteOutcome::Written(next_run) => {
            next_run.location_changed.then_some(next_run.not_before)
        }
        TableHealthWriteOutcome::NewerExists(next_run) => {
            message = "Not stored: the stored result is of a newer evaluation version.".to_string();
            next_run.location_changed.then_some(next_run.not_before)
        }
    };
    let follow_up = match follow_up {
        Some(not_before) => Some(
            follow_up_of_commit::<C>(
                warehouse_id,
                table_id,
                &evaluated_snapshots,
                not_before,
                &mut transaction,
            )
            .await?,
        ),
        None => None,
    };
    task.record_success_in_transaction::<C>(transaction.transaction(), Some(&message))
        .await;
    if let Some((next_not_before, reason)) = follow_up {
        TableHealthTask::schedule_task::<C>(
            ScheduleTaskMetadata {
                project_id: task.task_metadata.project_id.clone(),
                parent_task_id: None,
                scheduled_for: Some(next_not_before),
                entity: task.task_metadata.entity.clone(),
                resource_demand: None,
            },
            HealthQueuePayload::EvaluateTable { reason },
            transaction.transaction(),
        )
        .await?;
    }
    transaction.commit().await?;
    Ok(())
}

/// The follow-up of a run during which a commit changed the table: due at `not_before`, and within
/// [`MAINTENANCE_DELAY`] of the last commit if the table was maintained since the `evaluated`
/// snapshots. The commit's schedule leaves a running evaluation to its finish, so the finish
/// keeps the commit's hour.
async fn follow_up_of_commit<C: CatalogStore>(
    warehouse_id: WarehouseId,
    table_id: TableId,
    evaluated: &HashSet<i64>,
    not_before: chrono::DateTime<chrono::Utc>,
    transaction: &mut C::Transaction,
) -> Result<(chrono::DateTime<chrono::Utc>, HealthRunReason)> {
    // Counted from the last commit, which is the maintenance or came after it.
    let maintained_at =
        C::table_maintained_since(warehouse_id, table_id, evaluated, transaction.transaction())
            .await?;
    Ok(match maintained_at {
        Some(at) => (
            not_before.min(at + MAINTENANCE_DELAY),
            HealthRunReason::Maintenance,
        ),
        None => (not_before, HealthRunReason::Commit),
    })
}

/// Time from the end of a run to the earliest next run: [`INTERVAL_PER_RUN_TIME`] times the run
/// time, within [`MIN_INTERVAL`] and [`MAX_INTERVAL`]; [`MAX_INTERVAL`] after the time limit or
/// lost workers.
fn next_run_delay(outcome: &EvaluationOutcome, run_duration: Duration) -> chrono::TimeDelta {
    if matches!(
        outcome,
        EvaluationOutcome::Failed(FailureReason::TimeLimit | FailureReason::WorkerLost)
    ) {
        return MAX_INTERVAL;
    }
    chrono::TimeDelta::from_std(run_duration.saturating_mul(INTERVAL_PER_RUN_TIME))
        .unwrap_or(MAX_INTERVAL)
        .clamp(MIN_INTERVAL, MAX_INTERVAL)
}

/// An evaluation that ended with an outcome.
struct EvaluationEnd {
    outcome: EvaluationOutcome,
    run_duration: Duration,
    /// The metadata location that was evaluated.
    metadata_location: Location,
    /// The snapshot ids of the evaluated metadata.
    evaluated_snapshots: HashSet<i64>,
}

/// The error of a task whose entity does not fit its `kind`.
fn unexpected_task_scope(payload: HealthQueuePayload) -> IcebergErrorResponse {
    let scope = match payload {
        HealthQueuePayload::EvaluateTable { .. } => "table",
        HealthQueuePayload::ScheduleEvaluations => "warehouse",
    };
    let kind: &'static str = payload.into();
    ErrorModel::internal(
        format!(
            "Unexpected task scope for kind `{kind}` of `{QN_STR}`: the task must have a {scope} \
             scope."
        ),
        "UnexpectedTaskScopeForTableHealth",
        None,
    )
    .into()
}

/// How a task ended without an error.
enum RunEnd {
    /// The task recorded its outcome.
    Recorded,
    /// Nothing to evaluate.
    Skipped(&'static str),
    /// The evaluation ended with an outcome to store.
    Ended(EvaluationEnd),
    /// A stop was requested before the task finished.
    Stopped,
    /// Another worker holds a newer attempt of the task, see [`TaskCheckState::NotActive`].
    NotActive,
}

/// The end of an evaluation that already lost [`MAX_LOST_ATTEMPTS`] attempts, `None` for any other.
async fn lost_evaluation<C: CatalogStore>(
    catalog_state: C::State,
    task: &TableHealthTask,
    warehouse_id: WarehouseId,
    table_id: TableId,
) -> Result<Option<EvaluationEnd>> {
    let num_attempts = u16::try_from(task.attempt()).unwrap_or(u16::MAX);
    if num_attempts <= MAX_LOST_ATTEMPTS {
        return Ok(None);
    }
    let scope = TaskDetailsScope::Warehouse {
        project_id: task.task_metadata.project_id.clone(),
        warehouse_id,
    };
    let details =
        C::get_task_details(task.task_id(), scope, num_attempts, catalog_state.clone()).await?;
    let lost = details
        .iter()
        .flat_map(|details| &details.attempts)
        .filter(|attempt| attempt.timed_out())
        .count();
    if lost < usize::from(MAX_LOST_ATTEMPTS) {
        return Ok(None);
    }
    let tables = C::get_tabular_infos_by_id(
        warehouse_id,
        &[TabularId::Table(table_id)],
        TabularListFlags::all(),
        catalog_state,
    )
    .await?;
    let table = tables
        .into_iter()
        .find_map(ViewOrTableInfo::into_table_info);
    Ok(table
        .and_then(|table| table.metadata_location)
        .map(|metadata_location| EvaluationEnd {
            outcome: EvaluationOutcome::Failed(FailureReason::WorkerLost),
            run_duration: Duration::ZERO,
            metadata_location,
            evaluated_snapshots: HashSet::new(),
        }))
}

async fn evaluate_task<C: CatalogStore, S: SecretStore>(
    catalog_state: C::State,
    secret_state: &S,
    queues: &RegisteredTaskQueues,
    task: &TableHealthTask,
) -> Result<RunEnd> {
    let Some((warehouse_id, &WarehouseTaskEntityId::Table { table_id }, _)) =
        task.task_metadata.warehouse_task_sub_entity()
    else {
        return Err(unexpected_task_scope(task.data));
    };

    // First, as loading the table can be what ends the worker.
    if let Some(ended) =
        lost_evaluation::<C>(catalog_state.clone(), task, warehouse_id, table_id).await?
    {
        return Ok(RunEnd::Ended(ended));
    }

    let Some(warehouse) = C::get_warehouse_by_id(
        warehouse_id,
        WarehouseStatus::active_and_inactive(),
        catalog_state.clone(),
    )
    .await
    .map_err(ErrorModel::from)?
    else {
        return Ok(RunEnd::Skipped("The warehouse no longer exists."));
    };

    // Soft-deleted tables are evaluated too. The transaction ends before the evaluation.
    let mut transaction = C::Transaction::begin_read(catalog_state.clone()).await?;
    let tables = C::load_tables(
        warehouse_id,
        [table_id],
        true,
        &LoadTableFilters::default(),
        transaction.transaction(),
    )
    .await?;
    transaction.commit().await?;
    let Some(table) = tables.into_iter().find(|table| table.table_id == table_id) else {
        return Ok(RunEnd::Skipped(
            "The table no longer exists or the warehouse is inactive.",
        ));
    };
    let Some(metadata_location) = table.metadata_location else {
        return Ok(RunEnd::Skipped("The table is staged."));
    };
    let warehouse_enabled = task
        .config
        .as_ref()
        .is_some_and(|config| config.enable_table_health);
    let property = table
        .table_metadata
        .properties()
        .get(PROPERTY_HEALTH_ENABLED)
        .map(String::as_str);
    if health_switch(warehouse_enabled, property) != HealthSwitch::On {
        return Ok(RunEnd::Skipped("Table health is off for the table."));
    }

    let targets =
        warehouse_health_targets::<C>(queues, warehouse_id, catalog_state.clone()).await?;
    let secret = maybe_get_secret(warehouse.storage_secret_id, secret_state).await?;
    let storage = warehouse
        .storage_profile
        .file_io(secret.as_deref())
        .await
        .map_err(IcebergErrorResponse::from)?;
    let reader = ManifestReader::new(WarehouseStorage(storage), crate::PARSE_SLOTS.clone());

    evaluate_with_heartbeat::<C>(
        catalog_state,
        task,
        &table.table_metadata,
        &metadata_location,
        &reader,
        &targets,
    )
    .await
}

/// The targets that table health judges the warehouse's tables by: what the saved configs declare
/// ([`TaskConfig::table_health_targets`]) of the queues whose targets this process reads, and the
/// default where none declares a value.
///
/// # Errors
/// Returns an error if a config cannot be read from the store or cannot be parsed: with the
/// defaults, health would judge the tables by other values than their maintenance.
pub async fn warehouse_health_targets<C: CatalogStore>(
    queues: &RegisteredTaskQueues,
    warehouse_id: WarehouseId,
    catalog_state: C::State,
) -> Result<TableHealthTargets> {
    let filter = TaskQueueConfigFilter::WarehouseId { warehouse_id };
    let mut overrides = TableHealthTargetOverrides::default();
    for (queue_name, table_health_targets) in queues.table_health_targets_fns().await {
        let Some(saved) =
            C::get_task_queue_config(&filter, queue_name, catalog_state.clone()).await?
        else {
            continue;
        };
        let declared =
            table_health_targets(saved.queue_config.config).map_err(IcebergErrorResponse::from)?;
        overrides = overrides.or(declared);
    }
    Ok(overrides.into())
}

/// Evaluate the table within the queue's run time limit, heartbeating while the evaluation runs.
async fn evaluate_with_heartbeat<C: CatalogStore>(
    catalog_state: C::State,
    task: &TableHealthTask,
    metadata: &TableMetadata,
    metadata_location: &Location,
    reader: &ManifestReader<WarehouseStorage>,
    targets: &TableHealthTargets,
) -> Result<RunEnd> {
    let cancellation_token = CancellationToken::new();
    let max_run_time = task.config.as_ref().map_or_else(
        || TableHealthQueueConfig::default().max_run_time(),
        TableHealthQueueConfig::max_run_time,
    );
    let started = tokio::time::Instant::now();
    let evaluation = async {
        let now_ms = chrono::Utc::now().timestamp_millis();
        let mut evaluating = std::pin::pin!(evaluate(
            metadata,
            metadata_location,
            reader,
            &cancellation_token,
            targets,
            now_ms,
        ));
        tokio::select! {
            result = &mut evaluating => (result, false),
            () = tokio::time::sleep(max_run_time) => {
                cancellation_token.cancel();
                (evaluating.await, true)
            }
        }
    };
    // A stop request cancels the evaluation; the task is then retried.
    let heartbeat = || {
        let catalog_state = catalog_state.clone();
        let cancellation_token = cancellation_token.clone();
        async move {
            match task.heartbeat::<C>(catalog_state, 0.0, None).await {
                Ok(TaskCheckState::NotActive) => ControlFlow::Break(()),
                Ok(TaskCheckState::Stop) => {
                    cancellation_token.cancel();
                    ControlFlow::Continue(())
                }
                Ok(TaskCheckState::Continue) => ControlFlow::Continue(()),
                Err(e) => {
                    tracing::warn!(
                        "Failed to heartbeat `{QN_STR}` task {}: {e}",
                        task.task_id()
                    );
                    ControlFlow::Continue(())
                }
            }
        }
    };
    let Some((result, deadline_reached)) =
        with_heartbeat(evaluation, HEARTBEAT_INTERVAL, heartbeat).await
    else {
        return Ok(RunEnd::NotActive);
    };
    let run_duration = started.elapsed();
    let ended = |outcome| {
        Ok(RunEnd::Ended(EvaluationEnd {
            outcome,
            run_duration,
            metadata_location: metadata_location.clone(),
            evaluated_snapshots: metadata.snapshots().map(|s| s.snapshot_id()).collect(),
        }))
    };

    match result {
        Ok(outcome) => ended(outcome),
        Err(EvaluationAborted::Cancelled) if deadline_reached => {
            ended(EvaluationOutcome::Failed(FailureReason::TimeLimit))
        }
        Err(EvaluationAborted::Cancelled) => Ok(RunEnd::Stopped),
        Err(EvaluationAborted::Read(e)) => Err(ErrorModel::internal(
            "Failed to read the table's metadata files.",
            "TableHealthReadFailed",
            Some(Box::new(e)),
        )
        .into()),
    }
}

/// The storage of a warehouse, for the manifest reader. Its credentials are fixed when the
/// evaluation starts.
#[derive(Debug, Clone)]
struct WarehouseStorage(StorageBackend);

impl LakekeeperIoProvider for WarehouseStorage {
    type LakekeeperIO = StorageBackend;

    fn lakekeeper_io(&self) -> impl Future<Output = Self::LakekeeperIO> + Send {
        std::future::ready(self.0.clone())
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    /// A manual schedule accepts only an empty payload, and stores a manual evaluation of the
    /// table.
    #[test]
    fn a_manual_schedule_accepts_only_an_empty_payload() {
        let manual = |value| serde_json::from_value::<ManualHealthPayload>(value);
        let error = |value| manual(value).unwrap_err().to_string();
        assert_eq!(
            manual(serde_json::json!({}))
                .unwrap()
                .into_stored_payload(serde_json::json!({}))
                .unwrap(),
            serde_json::json!({"kind": "evaluate-table", "reason": "manual"})
        );
        assert_eq!(
            error(serde_json::json!({"reason": "manual"})),
            "unknown field `reason`: a manual schedule takes no payload"
        );
        assert_eq!(
            error(serde_json::json!({"kind": "evaluate-table", "reason": "manual"})),
            "unknown field `kind`: a manual schedule takes no payload"
        );
        assert_eq!(
            error(serde_json::json!({"unexpected": 42})),
            "unknown field `unexpected`: a manual schedule takes no payload"
        );
        assert_eq!(
            error(serde_json::json!([])),
            "invalid type: sequence, expected a map"
        );
        assert_eq!(
            error(serde_json::json!("manual")),
            "invalid type: string \"manual\", expected a map"
        );
        assert_eq!(
            error(serde_json::Value::Null),
            "invalid type: null, expected a map"
        );
    }

    /// Each kind is written and read with its name. A kind this server doesn't know does not read,
    /// nor does a payload without a kind.
    #[test]
    fn a_payload_reads_by_its_kind() {
        for (payload, json) in [
            (
                HealthQueuePayload::EvaluateTable {
                    reason: HealthRunReason::ScheduleEvaluations,
                },
                serde_json::json!({"kind": "evaluate-table", "reason": "schedule-evaluations"}),
            ),
            (
                HealthQueuePayload::ScheduleEvaluations,
                serde_json::json!({"kind": "schedule-evaluations"}),
            ),
        ] {
            assert_eq!(serde_json::to_value(payload).unwrap(), json);
            assert_eq!(
                serde_json::from_value::<HealthQueuePayload>(json).unwrap(),
                payload
            );
        }

        let error = |value| {
            serde_json::from_value::<HealthQueuePayload>(value)
                .unwrap_err()
                .to_string()
        };
        assert_eq!(
            error(serde_json::json!({"kind": "something-new"})),
            "unknown variant `something-new`, expected `evaluate-table` or `schedule-evaluations`"
        );
        for payload in [
            serde_json::json!({}),
            serde_json::json!({"reason": "manual"}),
        ] {
            assert_eq!(error(payload), "missing field `kind`");
        }
    }

    /// A worker reads an evaluation a newer server wrote with a reason this version doesn't know.
    #[test]
    fn a_payload_with_an_unknown_reason_reads() {
        let stored: HealthQueuePayload = serde_json::from_value(
            serde_json::json!({"kind": "evaluate-table", "reason": "future-reason"}),
        )
        .unwrap();
        assert_eq!(
            stored,
            HealthQueuePayload::EvaluateTable {
                reason: HealthRunReason::Unknown
            }
        );
    }

    /// The next run waits 360 times the run time, from an hour to a day, and a day after the
    /// time limit or lost workers.
    #[test]
    fn the_interval_grows_with_the_run_time() {
        let evaluated = EvaluationOutcome::Evaluated(crate::service::table_health::Evaluation {
            sizes: crate::service::table_health::Sizes::default(),
            findings: vec![],
            snapshot_id: None,
            manifests_read: 0,
        });
        let delay = |seconds| next_run_delay(&evaluated, Duration::from_secs(seconds));
        let hours = chrono::TimeDelta::hours;
        assert_eq!(delay(0), hours(1));
        assert_eq!(delay(10), hours(1));
        assert_eq!(delay(100), hours(10));
        assert_eq!(delay(240), hours(24));
        assert_eq!(delay(10_000), hours(24));
        assert_eq!(
            next_run_delay(
                &EvaluationOutcome::Failed(FailureReason::TimeLimit),
                Duration::from_secs(1)
            ),
            hours(24)
        );
        assert_eq!(
            next_run_delay(
                &EvaluationOutcome::Failed(FailureReason::WorkerLost),
                Duration::ZERO
            ),
            hours(24)
        );
        assert_eq!(
            next_run_delay(
                &EvaluationOutcome::Failed(FailureReason::Encrypted),
                Duration::from_secs(1)
            ),
            hours(1)
        );
    }

    /// Removing snapshots counts as maintenance; removing none or changing properties does not.
    #[test]
    fn removing_snapshots_counts_as_maintenance() {
        let remove = |snapshot_ids| TableUpdate::RemoveSnapshots { snapshot_ids };
        assert!(fixes_or_expires(&[remove(vec![1])]));
        assert!(!fixes_or_expires(&[remove(vec![])]));
        assert!(!fixes_or_expires(&[TableUpdate::SetProperties {
            updates: std::collections::HashMap::new(),
        }]));
    }
}
