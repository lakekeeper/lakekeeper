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

/// How often [`RunningLabelSampler`] reads the running tasks of each queue, and the longest each
/// read may run on the server.
#[cfg(feature = "router")]
const RUNNING_LABEL_REFRESH_INTERVAL: Duration = Duration::from_secs(2);

/// How long [`RunningLabelSampler`] waits for the read of one queue: the statement timeout
/// ([`RUNNING_LABEL_REFRESH_INTERVAL`]) plus one second to get a connection.
#[cfg(feature = "router")]
const RUNNING_LABEL_READ_DEADLINE: Duration =
    RUNNING_LABEL_REFRESH_INTERVAL.saturating_add(Duration::from_secs(1));

#[cfg(feature = "router")]
#[derive(Debug, thiserror::Error)]
#[error(
    "Reading the running tasks of the queue `{0}` took longer than {RUNNING_LABEL_READ_DEADLINE:?}"
)]
struct ReadTimedOut(&'static TaskQueueName);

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

/// The running label of one queue, and the tables its tasks work on, each with the latest time
/// a heartbeat of its tasks on that table times out.
#[derive(Debug)]
struct QueueRunningLabel {
    label: String,
    tables: HashMap<(WarehouseId, TableId), chrono::DateTime<chrono::Utc>>,
}

/// The running labels of tables, as last read for each queue. Clones share the labels.
///
/// The sampler of each process that serves the API fills it, unless the process starts in
/// read-only maintenance. Tests fill it with `refresh_running_task_labels`.
#[derive(Clone, Debug, Default)]
pub struct RunningTaskLabels {
    queues: Arc<RwLock<HashMap<&'static TaskQueueName, QueueRunningLabel>>>,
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
        let mut labels: Vec<_> = self
            .queues
            .read()
            .unwrap_or_else(PoisonError::into_inner)
            .values()
            .filter(|queue| {
                queue
                    .tables
                    .get(&(warehouse_id, table_id))
                    .is_some_and(|expires_at| *expires_at > now)
            })
            .map(|queue| queue.label.clone())
            .collect();
        labels.sort_unstable();
        labels.dedup();
        labels
    }

    /// Replaces the labels of `queue_name` with `label` on the tables of `tasks`.
    #[cfg(any(test, feature = "router"))]
    pub(crate) fn replace_queue(
        &self,
        queue_name: &'static TaskQueueName,
        label: String,
        tasks: Vec<RunningTableTask>,
    ) {
        let mut tables = HashMap::with_capacity(tasks.len());
        for task in tasks {
            tables
                .entry((task.warehouse_id, task.table_id))
                .and_modify(|expires_at: &mut chrono::DateTime<chrono::Utc>| {
                    *expires_at = (*expires_at).max(task.heartbeat_expires_at);
                })
                .or_insert(task.heartbeat_expires_at);
        }
        self.queues
            .write()
            .unwrap_or_else(PoisonError::into_inner)
            .insert(queue_name, QueueRunningLabel { label, tables });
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
        let mut ticker = tokio::time::interval(RUNNING_LABEL_REFRESH_INTERVAL);
        ticker.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Delay);
        loop {
            tokio::select! {
                () = cancellation_token.cancelled() => break,
                () = async {
                    ticker.tick().await;
                    // `refresh` logs each failed read.
                    let _ = self.refresh().await;
                } => {}
            }
        }
        tracing::info!("Running task label sampler cancelled");
    }

    /// Reads the running table tasks of each queue and replaces the labels of the queue with
    /// them. A queue whose read fails or passes [`RUNNING_LABEL_READ_DEADLINE`] keeps its last
    /// labels; the failure is logged.
    ///
    /// # Errors
    /// The first failed read, after all queues are read.
    async fn refresh(&self) -> Result<(), CatalogBackendError> {
        let mut first_error = None;
        for target in self.queues.running_label_targets().await {
            let (queue_name, label) = (target.queue_name, target.label.clone());
            let read = (self.running_table_tasks)(target);
            let read = tokio::time::timeout(RUNNING_LABEL_READ_DEADLINE, read)
                .await
                .unwrap_or_else(|_| {
                    Err(CatalogBackendError::new_unexpected(ReadTimedOut(
                        queue_name,
                    )))
                });
            match read {
                Ok(tasks) => self.labels.replace_queue(queue_name, label, tasks),
                Err(error) => {
                    tracing::warn!(
                        %queue_name,
                        ?error,
                        "Failed to read the running tasks of the queue for table labels, keeping \
                         its last labels"
                    );
                    first_error.get_or_insert(error);
                }
            }
        }
        first_error.map_or(Ok(()), Err)
    }
}

/// Reads the running table tasks once into the running labels of `state`, as the sampler of an
/// API process does every [`RUNNING_LABEL_REFRESH_INTERVAL`]. A queue whose read fails keeps its
/// labels.
///
/// # Errors
/// The first failed read, after all queues are read.
#[cfg(all(feature = "test-utils", feature = "router"))]
pub async fn refresh_running_task_labels<A: Authorizer, C: CatalogStore, S: SecretStore>(
    state: &State<A, C, S>,
) -> Result<(), CatalogBackendError> {
    RunningLabelSampler::new(state).refresh().await
}

#[cfg(test)]
mod tests {
    use std::sync::LazyLock;

    use super::*;

    static QUEUE_A: LazyLock<TaskQueueName> = LazyLock::new(|| "a".into());
    static QUEUE_B: LazyLock<TaskQueueName> = LazyLock::new(|| "b".into());
    static QUEUE_C: LazyLock<TaskQueueName> = LazyLock::new(|| "c".into());

    /// 2026-01-01 at `hour`:`minute` UTC.
    fn at(hour: u32, minute: u32) -> chrono::DateTime<chrono::Utc> {
        chrono::NaiveDate::from_ymd_opt(2026, 1, 1)
            .and_then(|date| date.and_hms_opt(hour, minute, 0))
            .unwrap()
            .and_utc()
    }

    fn task(
        warehouse_id: WarehouseId,
        table_id: TableId,
        heartbeat_expires_at: chrono::DateTime<chrono::Utc>,
    ) -> RunningTableTask {
        RunningTableTask {
            warehouse_id,
            table_id,
            heartbeat_expires_at,
        }
    }

    #[test]
    fn labels_of_ignores_expired_heartbeats() {
        let (warehouse_id, table_id) = (WarehouseId::new_random(), TableId::new_random());
        let labels = RunningTaskLabels::default();
        labels.replace_queue(
            &QUEUE_A,
            "lakekeeper.a.running".to_string(),
            vec![task(warehouse_id, table_id, at(10, 1))],
        );

        assert_eq!(
            labels.labels_of(warehouse_id, table_id, at(10, 0)),
            vec!["lakekeeper.a.running".to_string()]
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
        labels.replace_queue(
            &QUEUE_B,
            "lakekeeper.b.running".to_string(),
            vec![task(warehouse_id, t, at(11, 0))],
        );
        labels.replace_queue(
            &QUEUE_A,
            "lakekeeper.a.running".to_string(),
            // Two tasks of the queue on a table, for example one under an earlier name of the
            // queue. The later heartbeat counts, in either order.
            vec![
                task(warehouse_id, t, at(11, 0)),
                task(warehouse_id, t, at(10, 30)),
                task(warehouse_id, u, at(10, 30)),
                task(warehouse_id, u, at(11, 0)),
            ],
        );
        // A queue that shares the label of `a` and has no tasks.
        labels.replace_queue(&QUEUE_C, "lakekeeper.a.running".to_string(), vec![]);

        let now = at(10, 45);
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

        labels.replace_queue(&QUEUE_A, "lakekeeper.a.running".to_string(), vec![]);
        assert_eq!(
            labels.labels_of(warehouse_id, t, now),
            vec!["lakekeeper.b.running".to_string()]
        );
    }

    #[cfg(feature = "router")]
    mod sampler {
        use std::sync::{
            Arc,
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

        /// A task configuration of the queue `$queue` with the running label `$label`.
        macro_rules! config {
            ($config:ident, $queue:ident, $label:literal) => {
                #[derive(Clone, Debug, Serialize, Deserialize)]
                #[cfg_attr(feature = "open-api", derive(utoipa::ToSchema))]
                struct $config {}

                impl TaskConfig for $config {
                    fn queue_name() -> &'static TaskQueueName {
                        &$queue
                    }

                    fn max_time_since_last_heartbeat() -> chrono::Duration {
                        chrono::Duration::seconds(60)
                    }

                    fn running_label() -> Option<&'static str> {
                        Some($label)
                    }
                }
            };
        }
        config!(ConfigA, QUEUE_A, "a");
        config!(ConfigB, QUEUE_B, "b");

        #[derive(Clone, Debug, Serialize, Deserialize)]
        struct Payload {}
        impl TaskData for Payload {}

        /// A sampler of the queues `a` and `b` that reads with `running_table_tasks` into
        /// `labels`.
        async fn sampler(
            running_table_tasks: RunningTableTasksFn,
            labels: &RunningTaskLabels,
        ) -> RunningLabelSampler {
            let registration = |queue_name| QueueRegistration {
                queue_name,
                worker_fn: Arc::new(|_| Box::pin(async {})),
                num_workers: 0,
                scope: QueueScope::Warehouse,
                user_scheduling: UserScheduling::Disabled,
                user_configuration: UserConfiguration::Enabled,
            };
            let registry = TaskQueueRegistry::new();
            registry
                .register_queue::<ConfigA, Payload>(registration(&QUEUE_A))
                .await;
            registry
                .register_queue::<ConfigB, Payload>(registration(&QUEUE_B))
                .await;
            RunningLabelSampler {
                queues: registry.registered_task_queues(),
                running_table_tasks,
                labels: labels.clone(),
            }
        }

        /// A read that fails or passes the deadline keeps the labels of its queue, the queue
        /// after it is still read, and `refresh` returns the error.
        #[tokio::test(start_paused = true)]
        async fn a_failed_or_hanging_read_keeps_the_labels_of_its_queue() {
            let (warehouse_id, table_id) = (WarehouseId::new_random(), TableId::new_random());
            let database_down =
                || CatalogBackendError::new_unexpected(std::io::Error::other("database down"));
            let [a_fails, a_hangs, b_runs] =
                std::array::from_fn(|_| Arc::new(AtomicBool::new(false)));
            let running_table_tasks: RunningTableTasksFn = {
                let [a_fails, a_hangs, b_runs] = [&a_fails, &a_hangs, &b_runs].map(Arc::clone);
                Arc::new(move |target: RunningLabelTarget| {
                    let [a_fails, a_hangs, b_runs] =
                        [&a_fails, &a_hangs, &b_runs].map(|flag| flag.load(Ordering::SeqCst));
                    Box::pin(async move {
                        let running = vec![task(warehouse_id, table_id, at(10, 1))];
                        match target.queue_name.as_str() {
                            "a" if a_hangs => std::future::pending().await,
                            "a" if a_fails => Err(database_down()),
                            "a" => Ok(running),
                            _ if b_runs => Ok(running),
                            _ => Ok(vec![]),
                        }
                    })
                })
            };
            let labels = RunningTaskLabels::default();
            let sampler = sampler(running_table_tasks, &labels).await;
            let labels_of_the_table = |now| labels.labels_of(warehouse_id, table_id, now);
            let both = vec![
                "lakekeeper.a.running".to_string(),
                "lakekeeper.b.running".to_string(),
            ];

            b_runs.store(true, Ordering::SeqCst);
            assert_eq!(sampler.refresh().await, Ok(()));
            assert_eq!(labels_of_the_table(at(10, 0)), both);

            a_fails.store(true, Ordering::SeqCst);
            b_runs.store(false, Ordering::SeqCst);
            assert_eq!(sampler.refresh().await, Err(database_down()));
            assert_eq!(
                labels_of_the_table(at(10, 0)),
                vec!["lakekeeper.a.running".to_string()]
            );
            assert_eq!(labels_of_the_table(at(10, 1)), Vec::<String>::new());

            a_hangs.store(true, Ordering::SeqCst);
            b_runs.store(true, Ordering::SeqCst);
            let started = tokio::time::Instant::now();
            let hung = tokio::time::timeout(Duration::from_secs(60), sampler.refresh())
                .await
                .expect("the read of `a` ends at the deadline");
            assert_eq!(started.elapsed(), RUNNING_LABEL_READ_DEADLINE);
            assert_eq!(
                hung,
                Err(CatalogBackendError::new_unexpected(ReadTimedOut(&QUEUE_A)))
            );
            assert_eq!(labels_of_the_table(at(10, 0)), both);
        }

        /// Reads of two queues that together take longer than [`RUNNING_LABEL_READ_DEADLINE`]
        /// both replace the labels of their queues.
        #[tokio::test(start_paused = true)]
        async fn slow_reads_of_two_queues_both_count() {
            let (warehouse_id, table_id) = (WarehouseId::new_random(), TableId::new_random());
            let read_time = RUNNING_LABEL_READ_DEADLINE * 3 / 5;
            let running_table_tasks: RunningTableTasksFn =
                Arc::new(move |_: RunningLabelTarget| {
                    Box::pin(async move {
                        tokio::time::sleep(read_time).await;
                        Ok(vec![task(warehouse_id, table_id, at(10, 1))])
                    })
                });
            let labels = RunningTaskLabels::default();
            let cancellation_token = CancellationToken::new();
            let run = tokio::spawn(
                sampler(running_table_tasks, &labels)
                    .await
                    .run(cancellation_token.clone()),
            );

            tokio::time::sleep(read_time * 2 + Duration::from_millis(1)).await;
            assert_eq!(
                labels.labels_of(warehouse_id, table_id, at(10, 0)),
                vec![
                    "lakekeeper.a.running".to_string(),
                    "lakekeeper.b.running".to_string()
                ]
            );

            cancellation_token.cancel();
            tokio::time::timeout(Duration::from_secs(60), run)
                .await
                .expect("cancelling ends `run`")
                .unwrap();
        }

        /// `run` reads at once and then every interval, each read replacing the labels, until
        /// it is cancelled.
        #[tokio::test(start_paused = true)]
        async fn run_refreshes_every_interval_until_cancelled() {
            let (warehouse_id, table_id) = (WarehouseId::new_random(), TableId::new_random());
            let running = Arc::new(AtomicBool::new(true));
            let running_table_tasks: RunningTableTasksFn = {
                let running = Arc::clone(&running);
                Arc::new(move |target: RunningLabelTarget| {
                    let tasks = if running.load(Ordering::SeqCst) && *target.queue_name == *QUEUE_A
                    {
                        vec![task(warehouse_id, table_id, at(10, 1))]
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
                vec!["lakekeeper.a.running".to_string()]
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
