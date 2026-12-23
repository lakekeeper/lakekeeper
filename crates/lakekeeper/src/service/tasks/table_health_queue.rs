//! Queue that measures the health of one Iceberg table per task. See
//! [`crate::service::table_health`].

use std::{
    collections::HashSet,
    future::Future,
    ops::ControlFlow,
    sync::{Arc, LazyLock},
    time::Duration,
};

use iceberg::{
    TableUpdate,
    spec::{Operation, Snapshot, TableMetadata},
};
use iceberg_ext::catalog::rest::{ErrorModel, IcebergErrorResponse};
use lakekeeper_io::{Location, StorageBackend};
use lakekeeper_manifest::{
    manifest_reader::{LakekeeperIoProvider, ManifestReader},
    progress_tracker::ProgressTracker,
};
use serde::{Deserialize, Serialize};
use tracing::Instrument;
#[cfg(feature = "open-api")]
use utoipa::{PartialSchema, ToSchema};

use super::{
    CancelTasksFilter, FailedAttempt, OnWarehouseDelete, QueueRegistration, QueueScope,
    RetryDecision, ScheduleTaskMetadata, SpecializedTask, TaskCheckState, TaskConfig, TaskData,
    TaskEntity, TaskExecutionDetails, TaskQueueName, TaskQueueRegistry, UserConfiguration,
    UserScheduling, WarehouseTaskEntityId, heartbeat::with_heartbeat, retry_backoff,
    table_health_enumeration_queue,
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
        ArcProjectId, CachePolicy, CatalogStore, CatalogTableHealthOps, CatalogTableOps,
        CatalogTaskOps, CatalogWarehouseOps, NamedEntity, SecretStore, TableId, TableInfo,
        Transaction, WarehouseStatus,
        table_health::{
            EarlierMeasurement, HealthSwitch, MEASUREMENT_VERSION, MeasureError, MeasureOutcome,
            NotMeasurableReason, PROPERTY_HEALTH_ENABLED, TableHealthWrite,
            TableHealthWriteOutcome, health_switch, measure,
        },
    },
};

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

/// Shortest time between two runs of a table. All commits within it lead to one measurement.
const MIN_INTERVAL: chrono::TimeDelta = chrono::TimeDelta::hours(1);
/// Longest time between two runs of a table, and the time after a run that hit its time limit.
const MAX_INTERVAL: chrono::TimeDelta = chrono::TimeDelta::hours(24);
/// The time between two runs is this many times the scan time, within [`MIN_INTERVAL`] and
/// [`MAX_INTERVAL`], so a table costs at most about 0.3% of a worker.
const INTERVAL_PER_SCAN_TIME: u32 = 360;
/// Longest wait for a measurement after a commit that replaces files or removes snapshots.
const MAINTENANCE_DELAY: chrono::TimeDelta = chrono::TimeDelta::hours(1);
/// Run time limit of a measurement if the queue config sets none.
const DEFAULT_MAX_RUN_SECONDS: u64 = 900;
/// How often a running measurement renews its heartbeat, well within
/// [`TableHealthQueueConfig::max_time_since_last_heartbeat`].
const HEARTBEAT_INTERVAL: Duration = Duration::from_secs(30);
/// Longest wait before a failed measurement is retried.
const MAX_RETRY_BACKOFF: chrono::TimeDelta = chrono::TimeDelta::hours(24);

pub type TableHealthTask =
    SpecializedTask<TableHealthQueueConfig, HealthQueuePayload, HealthExecutionDetails>;

#[derive(Clone, Serialize, Deserialize, Default, Debug)]
#[cfg_attr(feature = "open-api", derive(ToSchema))]
#[serde(rename_all = "kebab-case")]
pub struct TableHealthQueueConfig {
    /// Measure the tables of this warehouse. A table overrides it with the table property
    /// `lakekeeper.health.enabled`. New warehouses start with `true`.
    #[serde(default)]
    #[cfg_attr(feature = "open-api", schema(default = false))]
    pub enable_table_health: bool,
    /// How long one measurement may run, in seconds. A table whose scan takes longer is reported
    /// as not measurable. Default: 900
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

    /// No limit: nothing else measures the table again until its next commit.
    fn max_retries() -> i32 {
        i32::MAX
    }

    /// Retries after [`retry_backoff`], at most [`MAX_RETRY_BACKOFF`] apart.
    fn retry_decision(failed: &FailedAttempt<'_>) -> RetryDecision {
        RetryDecision::retry(retry_backoff(failed, MAX_RETRY_BACKOFF))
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
                         table. Set the property to true or remove it to measure the table.",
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
                "table_health measures tables only; views have no data files.",
                "EntityTypeUnsupported",
                None,
            )),
            WarehouseTaskEntityId::GenericTable { .. } => Err(ErrorModel::bad_request(
                "table_health measures Iceberg tables only; generic tables have no Iceberg metadata.",
                "EntityTypeUnsupported",
                None,
            )),
        }
    }
}

/// What scheduled a measurement. Only recorded for debugging.
#[derive(Clone, Copy, Serialize, Deserialize, Default, Debug, PartialEq, Eq)]
#[serde(rename_all = "kebab-case")]
pub enum HealthRunReason {
    /// A commit to the table.
    Commit,
    /// A maintenance run changed the table.
    Maintenance,
    /// A user scheduled it.
    #[default]
    Manual,
    /// The warehouse's tables were enumerated, after health was turned on or the measurement
    /// version changed.
    Enumeration,
    /// A reason this server version doesn't know, from a task a newer server wrote.
    #[serde(other)]
    Unknown,
}

/// The payload of a measurement of a table. Unknown fields are ignored, so a server reads the
/// tasks a newer server wrote.
#[derive(Clone, Serialize, Deserialize, Default, Debug)]
#[serde(rename_all = "kebab-case")]
pub struct HealthQueuePayload {
    #[serde(default)]
    pub reason: HealthRunReason,
}

impl HealthQueuePayload {
    #[must_use]
    pub fn new(reason: HealthRunReason) -> Self {
        Self { reason }
    }
}

impl TaskData for HealthQueuePayload {}

/// The payload a manual schedule accepts: none. It deserializes only from an empty JSON object,
/// which the worker reads as a [`HealthQueuePayload`] with reason [`HealthRunReason::Manual`].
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

impl TaskData for ManualHealthPayload {}

/// Schedule a measurement of each committed table where health is on, in the commit's
/// transaction. See [`schedule_measurements`].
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
    schedule_measurements::<C>(project_id, warehouse_id, tables.collect(), transaction).await
}

/// Schedule a measurement of a created or registered table where health is on, in the
/// transaction that creates it. A staged table is measured after its first commit.
///
/// # Errors
/// Returns an error if the table's health cannot be read or scheduled.
pub(crate) async fn schedule_new_table<C: CatalogStore>(
    project_id: &ArcProjectId,
    table: &TableInfo,
    metadata: &TableMetadata,
    transaction: &mut C::Transaction,
) -> Result<()> {
    if table.metadata_location.is_none() {
        return Ok(());
    }
    let tables = vec![(table, metadata.properties(), false)];
    schedule_measurements::<C>(project_id, table.warehouse_id, tables, transaction).await
}

/// Apply a change of the warehouse switch, before the config save stores it: turning it on
/// schedules an enumeration of the warehouse. A waiting measurement of a table where health is
/// off ends without a scan, see [`measure_task`]. Stored results stay.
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
        table_health_enumeration_queue::schedule_enumeration::<C>(
            project_id,
            warehouse_id,
            None,
            transaction.transaction(),
        )
        .await?;
    }
    Ok(())
}

/// Schedule a measurement of each table where health is on: `(table, properties, maintenance)`.
/// It is due at the table's `next_not_before`, at once for a table never measured, and within
/// [`MAINTENANCE_DELAY`] after maintenance, a commit that replaces files or removes snapshots. A
/// waiting measurement due later moves earlier; a running one is followed up by its finish. A
/// table whose property turns health off loses its stored result.
async fn schedule_measurements<C: CatalogStore>(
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
    // A waiting measurement of an earlier table under the same id would take the place of the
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
            HealthQueuePayload::new(reason),
        ));
        earlier.push(EarlierMeasurement {
            table_id: table.tabular_id,
            due,
            retry: maintenance,
        });
    }
    if !off_for_table.is_empty() {
        C::delete_table_health(warehouse_id, &off_for_table, transaction.transaction()).await?;
    }
    TableHealthTask::schedule_tasks::<C>(tasks.into_iter(), transaction.transaction()).await?;
    C::move_health_measurements_earlier(warehouse_id, &earlier, transaction.transaction()).await?;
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

/// Whether `current` holds maintenance since the `measured` snapshots, as [`fixes_or_expires`]
/// sees it in a commit: a new snapshot that replaces files, or a measured snapshot removed.
fn maintained_since<'a>(
    measured: &HashSet<i64>,
    current: impl IntoIterator<Item = &'a Arc<Snapshot>>,
) -> bool {
    let mut kept = 0;
    for snapshot in current {
        if measured.contains(&snapshot.snapshot_id()) {
            kept += 1;
        } else if snapshot.summary().operation == Operation::Replace {
            return true;
        }
    }
    kept < measured.len()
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
            queue_config: QueueConfig::from_json(
                serde_json::to_value(config).expect("the config serializes"),
            ),
            max_seconds_since_last_heartbeat: None,
        },
        transaction,
    )
    .await
}

#[derive(Clone, Serialize, Deserialize, Default, Debug)]
#[serde(rename_all = "kebab-case")]
pub struct HealthExecutionDetails {
    /// Version of the measurement code that ran.
    pub measurement_version: i32,
    pub scan_duration_ms: i64,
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
    // The registered payload type only validates the payload of a manual schedule; workers
    // read the stored payload as `HealthQueuePayload`.
    registry
        .register_queue::<TableHealthQueueConfig, ManualHealthPayload>(QueueRegistration {
            queue_name: &QUEUE_NAME,
            worker_fn: Arc::new(move |cancellation_token| {
                let catalog_state = catalog_state.clone();
                let secret_store = secret_store.clone();
                Box::pin(async move {
                    table_health_worker::<C, S>(
                        catalog_state,
                        secret_store,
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
                attempt = %task.attempt(),
                task_id = %task.task_id(),
            )
        };

        run::<C, S>(catalog_state.clone(), &secret_state, &task)
            .instrument(span.or_current())
            .await;
    }
}

/// Measure the task's table and record the outcome.
async fn run<C: CatalogStore, S: SecretStore>(
    catalog_state: C::State,
    secret_state: &S,
    task: &TableHealthTask,
) {
    let table = task.task_metadata.warehouse_task_sub_entity().map(
        |(warehouse_id, entity_id, entity_name)| {
            (warehouse_id, entity_id.as_uuid(), entity_name.join("."))
        },
    );
    let (warehouse_id, table_id, table_name) = match &table {
        Some((warehouse_id, table_id, table_name)) => (
            warehouse_id.to_string(),
            table_id.to_string(),
            table_name.as_str(),
        ),
        None => (String::new(), String::new(), ""),
    };

    match measure_task::<C, S>(catalog_state.clone(), secret_state, task).await {
        Ok(RunEnd::Skipped(reason)) => {
            tracing::info!(%warehouse_id, %table_id, table_name, "Table health not measured: {reason}");
            task.record_success::<C>(catalog_state, Some(reason)).await;
        }
        Ok(RunEnd::Ended(scan)) => {
            finish::<C>(catalog_state, task, scan).await;
        }
        // An expected state: retried like a failure, without an error in the log.
        Ok(RunEnd::WarehouseInactive) => {
            tracing::info!(%warehouse_id, %table_id, table_name, "Table health not measured: the warehouse is inactive");
            task.record_failure::<C>(catalog_state, "Not measured: the warehouse is inactive.")
                .await;
        }
        Ok(RunEnd::Stopped) => {
            tracing::info!(%warehouse_id, %table_id, table_name, "Table health measurement stopped");
            task.record_failure::<C>(catalog_state, "Stopped before the measurement finished.")
                .await;
        }
        Ok(RunEnd::NotActive) => {
            tracing::info!(
                %warehouse_id,
                %table_id,
                table_name,
                "Table health measurement ended: another worker holds a newer attempt"
            );
        }
        Err(err) => {
            tracing::error!(%warehouse_id, %table_id, table_name, "Table health measurement failed: {err}");
            let detail = format!("Failed to measure table health.\nError: {}", err.error);
            task.record_failure::<C>(catalog_state, &detail).await;
        }
    }
}

/// Store the result and record the task's success. If a commit changed the table during the run,
/// schedule the next measurement in the same transaction; a missing file is then not stored.
///
/// `write_table_health` holds off commits to the table, which closes the race with a commit: a
/// commit that ran first is seen as a changed location; a commit that comes later waits until the
/// task is no longer active, so its own schedule succeeds. It also keeps the table from being
/// dropped before the result is stored. On an error the task is recorded as failed and retried.
async fn finish<C: CatalogStore>(catalog_state: C::State, task: &TableHealthTask, scan: ScanEnd) {
    if let Err(err) = finish_in_transaction::<C>(catalog_state.clone(), task, scan).await {
        tracing::error!("Failed to finish the table health measurement: {err}");
        let detail = format!(
            "Failed to record the table health measurement.\nError: {}",
            err.error
        );
        task.record_failure::<C>(catalog_state, &detail).await;
    }
}

async fn finish_in_transaction<C: CatalogStore>(
    catalog_state: C::State,
    task: &TableHealthTask,
    scan: ScanEnd,
) -> Result<()> {
    let Some((warehouse_id, &WarehouseTaskEntityId::Table { table_id }, _)) =
        task.task_metadata.warehouse_task_sub_entity()
    else {
        return Err(unexpected_task_scope());
    };
    let details = HealthExecutionDetails {
        measurement_version: MEASUREMENT_VERSION,
        scan_duration_ms: i64::try_from(scan.scan_duration.as_millis()).unwrap_or(i64::MAX),
        manifests_read: match &scan.outcome {
            MeasureOutcome::Measured(measurement) => measurement.manifests_read,
            MeasureOutcome::NotMeasurable(_) => 0,
        },
    };
    let mut message = match &scan.outcome {
        MeasureOutcome::Measured(_) => "Measured.".to_string(),
        MeasureOutcome::NotMeasurable(reason) => format!(
            "Not measurable: {}",
            serde_json::to_string(reason).expect("the reason serializes")
        ),
    };
    let measured_snapshots = scan.measured_snapshots;
    let write = TableHealthWrite {
        warehouse_id,
        table_id,
        measurement_version: MEASUREMENT_VERSION,
        // Counted from after a running commit: the next run is due at least this long after it.
        next_run_delay: next_run_delay(&scan.outcome, scan.scan_duration),
        outcome: scan.outcome,
        metadata_location: scan.metadata_location,
        scan_duration: scan.scan_duration,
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
        // The commit can have deleted the missing file; the follow-up measures the new metadata.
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
            message = "Not stored: a newer measurement version measured the table.".to_string();
            next_run.location_changed.then_some(next_run.not_before)
        }
    };
    let follow_up = match follow_up {
        Some(not_before) => Some(
            follow_up_of_commit::<C>(
                warehouse_id,
                table_id,
                &measured_snapshots,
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
            HealthQueuePayload::new(reason),
            transaction.transaction(),
        )
        .await?;
    }
    transaction.commit().await?;
    Ok(())
}

/// The follow-up of a run during which a commit changed the table: due at `not_before`, and within
/// [`MAINTENANCE_DELAY`] of the last commit if the table was maintained since the `measured`
/// snapshots. The commit's schedule leaves a running measurement to its finish, so the finish
/// keeps the commit's hour.
async fn follow_up_of_commit<C: CatalogStore>(
    warehouse_id: WarehouseId,
    table_id: TableId,
    measured: &HashSet<i64>,
    not_before: chrono::DateTime<chrono::Utc>,
    transaction: &mut C::Transaction,
) -> Result<(chrono::DateTime<chrono::Utc>, HealthRunReason)> {
    let tables = C::load_tables(
        warehouse_id,
        [table_id],
        true,
        &LoadTableFilters::default(),
        transaction.transaction(),
    )
    .await?;
    // Counted from the last commit, which is the maintenance or came after it.
    let maintained_at = tables
        .iter()
        .find(|table| table.table_id == table_id)
        .filter(|table| maintained_since(measured, table.table_metadata.snapshots()))
        .and_then(|table| {
            chrono::DateTime::from_timestamp_millis(table.table_metadata.last_updated_ms())
        });
    Ok(match maintained_at {
        Some(at) => (
            not_before.min(at + MAINTENANCE_DELAY),
            HealthRunReason::Maintenance,
        ),
        None => (not_before, HealthRunReason::Commit),
    })
}

/// Time from the end of a run to the earliest next run: [`INTERVAL_PER_SCAN_TIME`] times the scan
/// time, within [`MIN_INTERVAL`] and [`MAX_INTERVAL`]; [`MAX_INTERVAL`] after the time limit.
fn next_run_delay(outcome: &MeasureOutcome, scan_duration: Duration) -> chrono::TimeDelta {
    if matches!(
        outcome,
        MeasureOutcome::NotMeasurable(NotMeasurableReason::TimeLimit)
    ) {
        return MAX_INTERVAL;
    }
    chrono::TimeDelta::from_std(scan_duration.saturating_mul(INTERVAL_PER_SCAN_TIME))
        .unwrap_or(MAX_INTERVAL)
        .clamp(MIN_INTERVAL, MAX_INTERVAL)
}

/// A scan that ended with an outcome.
struct ScanEnd {
    outcome: MeasureOutcome,
    scan_duration: Duration,
    /// The metadata location that was measured.
    metadata_location: Location,
    /// The snapshot ids of the measured metadata.
    measured_snapshots: HashSet<i64>,
}

/// A task whose entity is not a table fails, so it is retried until a worker that knows it picks
/// it up.
fn unexpected_task_scope() -> IcebergErrorResponse {
    ErrorModel::internal(
        format!("Unexpected task scope for `{QN_STR}` task. Task must have a table scope."),
        "UnexpectedTaskScopeForTableHealth",
        None,
    )
    .into()
}

/// How a measurement task ended without an error.
enum RunEnd {
    /// Nothing to measure.
    Skipped(&'static str),
    /// The warehouse is inactive, so the table can't be read until it is active again.
    WarehouseInactive,
    /// The scan ended with an outcome.
    Ended(ScanEnd),
    /// A stop was requested during the scan.
    Stopped,
    /// Another worker holds a newer attempt of the task, see [`TaskCheckState::NotActive`].
    NotActive,
}

async fn measure_task<C: CatalogStore, S: SecretStore>(
    catalog_state: C::State,
    secret_state: &S,
    task: &TableHealthTask,
) -> Result<RunEnd> {
    let Some((warehouse_id, &WarehouseTaskEntityId::Table { table_id }, _)) =
        task.task_metadata.warehouse_task_sub_entity()
    else {
        return Err(unexpected_task_scope());
    };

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

    // Soft-deleted tables are measured too. The transaction ends before the scan.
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
        // An inactive warehouse lists no tables. Read past the cache, which can lag a
        // deactivation on another replica.
        let warehouse = C::get_warehouse_by_id_cache_aware(
            warehouse_id,
            WarehouseStatus::active_and_inactive(),
            CachePolicy::Skip,
            catalog_state,
        )
        .await
        .map_err(ErrorModel::from)?;
        return Ok(
            if warehouse.is_some_and(|warehouse| warehouse.status == WarehouseStatus::Inactive) {
                RunEnd::WarehouseInactive
            } else {
                RunEnd::Skipped("The table no longer exists.")
            },
        );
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

    let secret = maybe_get_secret(warehouse.storage_secret_id, secret_state).await?;
    let storage = warehouse
        .storage_profile
        .file_io(secret.as_deref())
        .await
        .map_err(IcebergErrorResponse::from)?;
    let reader = ManifestReader::new(WarehouseStorage(storage), crate::PARSE_SLOTS.clone());

    scan::<C>(
        catalog_state,
        task,
        &table.table_metadata,
        &metadata_location,
        &reader,
    )
    .await
}

/// Measure the table within the queue's run time limit, heartbeating while the scan runs.
async fn scan<C: CatalogStore>(
    catalog_state: C::State,
    task: &TableHealthTask,
    metadata: &TableMetadata,
    metadata_location: &Location,
    reader: &ManifestReader<WarehouseStorage>,
) -> Result<RunEnd> {
    let tracker = ProgressTracker::new();
    let max_run_time = task.config.as_ref().map_or_else(
        || TableHealthQueueConfig::default().max_run_time(),
        TableHealthQueueConfig::max_run_time,
    );
    let started = tokio::time::Instant::now();
    let scan = async {
        let now_ms = chrono::Utc::now().timestamp_millis();
        let mut measured = std::pin::pin!(measure(
            metadata,
            metadata_location,
            reader,
            &tracker,
            now_ms,
        ));
        tokio::select! {
            result = &mut measured => (result, false),
            () = tokio::time::sleep(max_run_time) => {
                tracker.cancel();
                (measured.await, true)
            }
        }
    };
    // A stop request cancels the scan; the task is then retried.
    let heartbeat = || {
        let catalog_state = catalog_state.clone();
        let tracker = tracker.clone();
        async move {
            match task.heartbeat::<C>(catalog_state, 0.0, None).await {
                Ok(TaskCheckState::NotActive) => ControlFlow::Break(()),
                Ok(TaskCheckState::Stop) => {
                    tracker.cancel();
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
        with_heartbeat(scan, HEARTBEAT_INTERVAL, heartbeat).await
    else {
        return Ok(RunEnd::NotActive);
    };
    let scan_duration = started.elapsed();
    let ended = |outcome| {
        Ok(RunEnd::Ended(ScanEnd {
            outcome,
            scan_duration,
            metadata_location: metadata_location.clone(),
            measured_snapshots: metadata.snapshots().map(|s| s.snapshot_id()).collect(),
        }))
    };

    match result {
        Ok(outcome) => ended(outcome),
        Err(MeasureError::Cancelled) if deadline_reached => ended(MeasureOutcome::NotMeasurable(
            NotMeasurableReason::TimeLimit,
        )),
        Err(MeasureError::Cancelled) => Ok(RunEnd::Stopped),
        Err(MeasureError::Read(e)) => Err(ErrorModel::internal(
            "Failed to read the table's metadata files.",
            "TableHealthReadFailed",
            Some(Box::new(e)),
        )
        .into()),
    }
}

/// The storage of a warehouse, for the manifest reader. Its credentials are fixed when the
/// measurement starts.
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
    use uuid::Uuid;

    use super::*;
    use crate::service::tasks::{FailureKind, RetryPolicy, TaskId};

    /// A manual schedule accepts only an empty payload, and the worker reads it as a manual run.
    #[test]
    fn a_manual_schedule_accepts_only_an_empty_payload() {
        let manual = |value| serde_json::from_value::<ManualHealthPayload>(value);
        assert!(manual(serde_json::json!({})).is_ok());
        assert!(manual(serde_json::json!({"reason": "manual"})).is_err());
        assert!(manual(serde_json::json!({"reason": "enumeration"})).is_err());
        assert!(manual(serde_json::json!({"unexpected": 42})).is_err());
        assert!(manual(serde_json::json!([])).is_err());
        assert!(manual(serde_json::json!("manual")).is_err());
        assert!(manual(serde_json::Value::Null).is_err());
        assert_eq!(
            serde_json::to_value(ManualHealthPayload::default()).unwrap(),
            serde_json::json!({})
        );

        let stored: HealthQueuePayload = serde_json::from_value(serde_json::json!({})).unwrap();
        assert_eq!(stored.reason, HealthRunReason::Manual);
    }

    /// A worker reads a task a newer server wrote with a reason this version doesn't know.
    #[test]
    fn a_payload_with_an_unknown_reason_reads() {
        let stored: HealthQueuePayload =
            serde_json::from_value(serde_json::json!({"reason": "future-reason"})).unwrap();
        assert_eq!(stored.reason, HealthRunReason::Unknown);
    }

    /// The next run waits 360 times the scan time, from an hour to a day, and a day after the
    /// time limit.
    #[test]
    fn the_interval_grows_with_the_scan_time() {
        let measured = MeasureOutcome::Measured(crate::service::table_health::Measurement {
            sizes: crate::service::table_health::Sizes::default(),
            findings: vec![],
            snapshot_id: None,
            manifests_read: 0,
        });
        let delay = |seconds| next_run_delay(&measured, Duration::from_secs(seconds));
        let hours = chrono::TimeDelta::hours;
        assert_eq!(delay(0), hours(1));
        assert_eq!(delay(10), hours(1));
        assert_eq!(delay(100), hours(10));
        assert_eq!(delay(240), hours(24));
        assert_eq!(delay(10_000), hours(24));
        assert_eq!(
            next_run_delay(
                &MeasureOutcome::NotMeasurable(NotMeasurableReason::TimeLimit),
                Duration::from_secs(1)
            ),
            hours(24)
        );
        assert_eq!(
            next_run_delay(
                &MeasureOutcome::NotMeasurable(NotMeasurableReason::Encrypted),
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

    /// A change since the measured snapshots is maintenance if it replaced files or removed a
    /// measured snapshot.
    #[test]
    fn a_replace_or_a_removed_snapshot_since_the_measurement_is_maintenance() {
        let snapshot = |id, operation| {
            Arc::new(
                Snapshot::builder()
                    .with_snapshot_id(id)
                    .with_sequence_number(id)
                    .with_timestamp_ms(0)
                    .with_manifest_list(String::new())
                    .with_summary(iceberg::spec::Summary {
                        operation,
                        additional_properties: std::collections::HashMap::new(),
                    })
                    .build(),
            )
        };
        let measured = HashSet::from([1, 2]);
        let one = snapshot(1, Operation::Append);
        let two = snapshot(2, Operation::Append);

        assert!(!maintained_since(&measured, [&one, &two]));
        assert!(!maintained_since(
            &measured,
            [&one, &two, &snapshot(3, Operation::Append)]
        ));
        assert!(maintained_since(
            &measured,
            [&one, &two, &snapshot(3, Operation::Replace)]
        ));
        assert!(maintained_since(
            &measured,
            [&two, &snapshot(3, Operation::Append)]
        ));
        // A replace that was measured is not new.
        assert!(!maintained_since(
            &measured,
            [&one, &snapshot(2, Operation::Replace)]
        ));
    }

    /// A failed measurement is retried with no limit on attempts; the wait doubles from 30 s up
    /// to a day, less up to 10% jitter.
    #[test]
    fn a_failed_measurement_is_retried_without_limit_at_most_a_day_apart() {
        let policy = RetryPolicy::of::<TableHealthQueueConfig>();
        assert_eq!(policy.max_retries, i32::MAX);

        let task_id =
            TaskId::from(Uuid::parse_str("01890a5d-ac96-774b-bcce-b302099a8057").unwrap());
        let delays = [1, 2, 12, 13, 1000].map(|attempt| {
            match policy.decide(&FailedAttempt {
                task_id,
                attempt,
                schedule_id: None,
                kind: FailureKind::Error,
                error: "",
                resource_demand: None,
                execution_details: None,
            }) {
                RetryDecision::Retry { backoff, .. } => backoff,
                decision @ RetryDecision::GiveUp { .. } => panic!("{decision:?}"),
            }
        });
        // Before shortening: 30 s, 60 s, 30 s × 2^11 = 61 440 s, then 24 h; shortened by 4.5%,
        // 5.4%, 2.5%, 3.0% and 0.6%.
        assert_eq!(
            delays,
            [28_650, 56_760, 59_904_000, 83_808_000, 85_881_600]
                .map(chrono::Duration::milliseconds)
        );
    }
}
