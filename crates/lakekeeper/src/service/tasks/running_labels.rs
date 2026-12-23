//! Labels that `loadTable` shows on a table while a task of a queue with a
//! [`TaskConfig::running_label`](super::TaskConfig::running_label) works on it.

#[cfg(feature = "router")]
use std::time::Duration;
use std::{
    collections::HashMap,
    sync::{Arc, PoisonError, RwLock},
};

#[cfg(feature = "router")]
use futures::future::BoxFuture;

use super::TaskQueueName;
#[cfg(feature = "router")]
use super::{RegisteredTaskQueues, RunningLabelTarget};
#[cfg(feature = "router")]
use crate::{
    CancellationToken,
    service::{
        CatalogBackendError, CatalogStore, CatalogTaskOps, SecretStore, State, authz::Authorizer,
    },
};
use crate::{WarehouseId, service::TableId};

/// How often [`RunningLabelSampler`] reads the running tasks, and the longest the read may run
/// on the server. The sampler gives up on a read after one and a half times as long.
#[cfg(feature = "router")]
const RUNNING_LABEL_REFRESH_INTERVAL: Duration = Duration::from_secs(2);

/// Which tasks [`crate::service::CatalogTaskOps::running_table_tasks`] reads.
#[derive(Debug, Clone, typed_builder::TypedBuilder)]
pub struct RunningTableTasksRequest<'a> {
    pub queue_name: &'a TaskQueueName,
    /// Earlier names of the queue; their tasks are read too.
    #[builder(default)]
    pub legacy_queue_names: &'a [&'static TaskQueueName],
    /// Used where no task configuration of the queue sets a heartbeat timeout.
    pub default_max_time_since_last_heartbeat: chrono::Duration,
    /// The read fails after this time.
    pub statement_timeout: std::time::Duration,
}

/// A task that works on a table, running or asked to stop.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct RunningTableTask {
    pub warehouse_id: WarehouseId,
    pub table_id: TableId,
    /// When the heartbeat times out, unless the worker sends another.
    pub heartbeat_expires_at: chrono::DateTime<chrono::Utc>,
}

/// Label names, each with the time its task's heartbeat times out, by table.
type Snapshot = HashMap<(WarehouseId, TableId), Vec<(String, chrono::DateTime<chrono::Utc>)>>;

/// The running labels of tables, as last read. Clones share the labels.
///
/// The sampler of each process that serves the API fills it, unless the process starts in
/// read-only maintenance. Tests fill it with `refresh_running_task_labels`.
#[derive(Clone, Debug, Default)]
pub struct RunningTaskLabels {
    snapshot: Arc<RwLock<Arc<Snapshot>>>,
}

impl RunningTaskLabels {
    /// The labels of the table from the tasks whose heartbeats have not timed out at `now`,
    /// sorted.
    #[must_use]
    pub(crate) fn labels_of(
        &self,
        warehouse_id: WarehouseId,
        table_id: TableId,
        now: chrono::DateTime<chrono::Utc>,
    ) -> Vec<String> {
        let snapshot = Arc::clone(&self.snapshot.read().unwrap_or_else(PoisonError::into_inner));
        let mut labels: Vec<_> = snapshot
            .get(&(warehouse_id, table_id))
            .into_iter()
            .flatten()
            .filter(|(_, heartbeat_expires_at)| *heartbeat_expires_at > now)
            .map(|(label, _)| label.clone())
            .collect();
        labels.sort_unstable();
        labels.dedup();
        labels
    }

    /// Replaces the labels with `entries`, each a label name and the task it comes from.
    #[cfg(any(test, feature = "router"))]
    pub(crate) fn replace(&self, entries: Vec<(String, RunningTableTask)>) {
        let mut snapshot = Snapshot::new();
        for (label, task) in entries {
            snapshot
                .entry((task.warehouse_id, task.table_id))
                .or_default()
                .push((label, task.heartbeat_expires_at));
        }
        *self
            .snapshot
            .write()
            .unwrap_or_else(PoisonError::into_inner) = Arc::new(snapshot);
    }
}

#[cfg(feature = "router")]
type RunningTableTasksFn = Arc<
    dyn Fn(
            RunningLabelTarget,
        ) -> BoxFuture<'static, Result<Vec<RunningTableTask>, CatalogBackendError>>
        + Send
        + Sync,
>;

/// Reads the running table tasks of the queues with a running label into [`RunningTaskLabels`].
#[cfg(feature = "router")]
pub(crate) struct RunningLabelSampler {
    queues: RegisteredTaskQueues,
    running_table_tasks: RunningTableTasksFn,
    labels: RunningTaskLabels,
}

#[cfg(feature = "router")]
impl RunningLabelSampler {
    /// Reads the queues of `state` with its catalog into its labels.
    pub(crate) fn new<A: Authorizer, C: CatalogStore, S: SecretStore>(
        state: &State<A, C, S>,
    ) -> Self {
        let catalog_state = state.catalog.clone();
        let running_table_tasks: RunningTableTasksFn =
            Arc::new(move |target: RunningLabelTarget| {
                let catalog_state = catalog_state.clone();
                Box::pin(async move {
                    let request = RunningTableTasksRequest::builder()
                        .queue_name(target.queue_name)
                        .legacy_queue_names(&target.legacy_queue_names)
                        .default_max_time_since_last_heartbeat(target.max_time_since_last_heartbeat)
                        .statement_timeout(RUNNING_LABEL_REFRESH_INTERVAL)
                        .build();
                    C::running_table_tasks(request, catalog_state).await
                })
            });
        Self {
            queues: state.registered_task_queues.clone(),
            running_table_tasks,
            labels: state.running_task_labels.clone(),
        }
    }

    /// Refreshes the labels every [`RUNNING_LABEL_REFRESH_INTERVAL`] until cancelled.
    pub(crate) async fn run(self, cancellation_token: CancellationToken) {
        let deadline =
            RUNNING_LABEL_REFRESH_INTERVAL.saturating_add(RUNNING_LABEL_REFRESH_INTERVAL / 2);
        let mut ticker = tokio::time::interval(RUNNING_LABEL_REFRESH_INTERVAL);
        ticker.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Delay);
        loop {
            let refreshed = async {
                ticker.tick().await;
                tokio::time::timeout(deadline, self.refresh()).await
            };
            tokio::select! {
                () = cancellation_token.cancelled() => break,
                refreshed = refreshed => match refreshed {
                    Ok(Ok(())) => {}
                    Ok(Err(error)) => tracing::warn!(
                        ?error,
                        "Failed to read the running tasks for table labels, keeping the last labels"
                    ),
                    Err(_) => tracing::warn!(
                        "Reading the running tasks for table labels took longer than \
                         {deadline:?}, keeping the last labels"
                    ),
                },
            }
        }
        tracing::info!("Running task label sampler cancelled");
    }

    /// Reads the running table tasks of each queue and replaces the labels with them.
    async fn refresh(&self) -> Result<(), CatalogBackendError> {
        let mut entries = Vec::new();
        for target in self.queues.running_label_targets().await {
            let label = target.label.clone();
            let tasks = (self.running_table_tasks)(target).await?;
            entries.extend(tasks.into_iter().map(|task| (label.clone(), task)));
        }
        self.labels.replace(entries);
        Ok(())
    }
}

/// Reads the running table tasks once into the running labels of `state`, as the sampler of an
/// API process does every [`RUNNING_LABEL_REFRESH_INTERVAL`].
///
/// # Errors
/// If the catalog fails to read the tasks. The labels stay as they were.
#[cfg(all(feature = "test-utils", feature = "router"))]
pub async fn refresh_running_task_labels<A: Authorizer, C: CatalogStore, S: SecretStore>(
    state: &State<A, C, S>,
) -> Result<(), CatalogBackendError> {
    RunningLabelSampler::new(state).refresh().await
}

#[cfg(test)]
mod tests {
    use super::*;

    /// 2026-01-01 at `hour`:`minute` UTC.
    fn at(hour: u32, minute: u32) -> chrono::DateTime<chrono::Utc> {
        chrono::NaiveDate::from_ymd_opt(2026, 1, 1)
            .and_then(|date| date.and_hms_opt(hour, minute, 0))
            .unwrap()
            .and_utc()
    }

    fn entry(
        label: &str,
        warehouse_id: WarehouseId,
        table_id: TableId,
        heartbeat_expires_at: chrono::DateTime<chrono::Utc>,
    ) -> (String, RunningTableTask) {
        (
            label.to_string(),
            RunningTableTask {
                warehouse_id,
                table_id,
                heartbeat_expires_at,
            },
        )
    }

    #[test]
    fn labels_of_ignores_expired_heartbeats() {
        let (warehouse_id, table_id) = (WarehouseId::new_random(), TableId::new_random());
        let labels = RunningTaskLabels::default();
        labels.replace(vec![entry(
            "lakekeeper.q.running",
            warehouse_id,
            table_id,
            at(10, 1),
        )]);

        assert_eq!(
            labels.labels_of(warehouse_id, table_id, at(10, 0)),
            vec!["lakekeeper.q.running".to_string()]
        );
        assert_eq!(
            labels.labels_of(warehouse_id, table_id, at(10, 1)),
            Vec::<String>::new()
        );
    }

    #[test]
    fn labels_of_lists_every_queue_on_the_table() {
        let warehouse_id = WarehouseId::new_random();
        let [t, u, unknown] = std::array::from_fn(|_| TableId::new_random());
        let labels = RunningTaskLabels::default();
        labels.replace(vec![
            entry("lakekeeper.b.running", warehouse_id, t, at(11, 0)),
            entry("lakekeeper.a.running", warehouse_id, u, at(11, 0)),
            entry("lakekeeper.a.running", warehouse_id, t, at(11, 0)),
            // A second task of the same queue, stored under an earlier name of the queue.
            entry("lakekeeper.a.running", warehouse_id, t, at(11, 0)),
        ]);

        let now = at(10, 0);
        assert_eq!(
            labels.labels_of(warehouse_id, t, now),
            vec![
                "lakekeeper.a.running".to_string(),
                "lakekeeper.b.running".to_string()
            ]
        );
        assert_eq!(
            labels.labels_of(warehouse_id, u, now),
            vec!["lakekeeper.a.running".to_string()]
        );
        assert_eq!(
            labels.labels_of(warehouse_id, unknown, now),
            Vec::<String>::new()
        );
        assert_eq!(
            labels.labels_of(WarehouseId::new_random(), t, now),
            Vec::<String>::new()
        );
    }

    #[cfg(feature = "router")]
    mod sampler {
        use std::sync::{
            Arc, LazyLock,
            atomic::{AtomicBool, Ordering},
        };

        use serde::{Deserialize, Serialize};

        use super::*;
        use crate::service::{
            CatalogBackendError,
            tasks::{
                QueueRegistration, QueueScope, RunningLabelTarget, TaskConfig, TaskData,
                TaskQueueRegistry, UserConfiguration, UserScheduling,
            },
        };

        static QUEUE_NAME: LazyLock<TaskQueueName> = LazyLock::new(|| "q".into());

        #[derive(Clone, Debug, Serialize, Deserialize)]
        #[cfg_attr(feature = "open-api", derive(utoipa::ToSchema))]
        struct Config {}

        impl TaskConfig for Config {
            fn queue_name() -> &'static TaskQueueName {
                &QUEUE_NAME
            }

            fn max_time_since_last_heartbeat() -> chrono::Duration {
                chrono::Duration::seconds(60)
            }

            fn running_label() -> Option<&'static str> {
                Some("q")
            }
        }

        #[derive(Clone, Debug, Serialize, Deserialize)]
        struct Payload {}
        impl TaskData for Payload {}

        /// A sampler of the queue `q` that reads with `running_table_tasks` into `labels`.
        async fn sampler(
            running_table_tasks: RunningTableTasksFn,
            labels: &RunningTaskLabels,
        ) -> RunningLabelSampler {
            let registry = TaskQueueRegistry::new();
            registry
                .register_queue::<Config, Payload>(QueueRegistration {
                    queue_name: &QUEUE_NAME,
                    worker_fn: Arc::new(|_| Box::pin(async {})),
                    num_workers: 0,
                    scope: QueueScope::Warehouse,
                    user_scheduling: UserScheduling::Disabled,
                    user_configuration: UserConfiguration::Enabled,
                })
                .await;
            RunningLabelSampler {
                queues: registry.registered_task_queues(),
                running_table_tasks,
                labels: labels.clone(),
            }
        }

        #[tokio::test]
        async fn a_failed_refresh_keeps_the_snapshot() {
            let (warehouse_id, table_id) = (WarehouseId::new_random(), TableId::new_random());
            let database_down =
                || CatalogBackendError::new_unexpected(std::io::Error::other("database down"));
            let fails = Arc::new(AtomicBool::new(false));
            let running_table_tasks: RunningTableTasksFn = {
                let fails = Arc::clone(&fails);
                Arc::new(move |_: RunningLabelTarget| {
                    let fails = fails.load(Ordering::SeqCst);
                    Box::pin(async move {
                        if fails {
                            return Err(database_down());
                        }
                        Ok(vec![RunningTableTask {
                            warehouse_id,
                            table_id,
                            heartbeat_expires_at: at(10, 1),
                        }])
                    })
                })
            };
            let labels = RunningTaskLabels::default();
            let sampler = sampler(running_table_tasks, &labels).await;

            assert_eq!(sampler.refresh().await, Ok(()));
            fails.store(true, Ordering::SeqCst);
            assert_eq!(sampler.refresh().await, Err(database_down()));

            assert_eq!(
                labels.labels_of(warehouse_id, table_id, at(10, 0)),
                vec!["lakekeeper.q.running".to_string()]
            );
            assert_eq!(
                labels.labels_of(warehouse_id, table_id, at(10, 1)),
                Vec::<String>::new()
            );
        }

        /// `run` reads at once and then every interval, each read replacing the labels, until
        /// it is cancelled.
        #[tokio::test(start_paused = true)]
        async fn run_refreshes_every_interval_until_cancelled() {
            let (warehouse_id, table_id) = (WarehouseId::new_random(), TableId::new_random());
            let running = Arc::new(AtomicBool::new(true));
            let running_table_tasks: RunningTableTasksFn = {
                let running = Arc::clone(&running);
                Arc::new(move |_: RunningLabelTarget| {
                    let tasks = if running.load(Ordering::SeqCst) {
                        vec![RunningTableTask {
                            warehouse_id,
                            table_id,
                            heartbeat_expires_at: at(10, 1),
                        }]
                    } else {
                        vec![]
                    };
                    Box::pin(async move { Ok(tasks) })
                })
            };
            let labels = RunningTaskLabels::default();
            let cancellation_token = CancellationToken::new();
            let run = tokio::spawn(
                sampler(running_table_tasks, &labels)
                    .await
                    .run(cancellation_token.clone()),
            );
            let labels_of_the_table = || labels.labels_of(warehouse_id, table_id, at(10, 0));

            // The first tick is at once.
            tokio::time::sleep(Duration::from_millis(1)).await;
            assert_eq!(
                labels_of_the_table(),
                vec!["lakekeeper.q.running".to_string()]
            );

            running.store(false, Ordering::SeqCst);
            tokio::time::sleep(RUNNING_LABEL_REFRESH_INTERVAL).await;
            assert_eq!(labels_of_the_table(), Vec::<String>::new());

            cancellation_token.cancel();
            tokio::time::timeout(Duration::from_secs(60), run)
                .await
                .expect("cancelling ends `run`")
                .unwrap();
        }
    }
}
