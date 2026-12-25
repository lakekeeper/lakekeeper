//! Labels that `loadTable` shows on a table while a task of a queue with a
//! [`TaskConfig::running_label`](super::TaskConfig::running_label) works on it.

use std::{
    collections::HashMap,
    sync::{Arc, PoisonError, RwLock},
    time::Duration,
};

#[cfg(feature = "router")]
use futures::future::BoxFuture;
use tokio::time::Instant;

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

/// How often [`RunningLabelSampler`] reads the running tasks, and the longest a read may run in
/// the database.
#[cfg(feature = "router")]
const RUNNING_LABEL_REFRESH_INTERVAL: Duration = Duration::from_secs(2);

/// How long [`RunningLabelSampler`] waits for a read: the statement timeout
/// ([`RUNNING_LABEL_REFRESH_INTERVAL`]) plus one second to get a connection.
#[cfg(feature = "router")]
const RUNNING_LABEL_READ_DEADLINE: Duration =
    RUNNING_LABEL_REFRESH_INTERVAL.saturating_add(Duration::from_secs(1));

#[cfg(feature = "router")]
#[derive(Debug, thiserror::Error)]
#[error("Reading the running tasks took longer than {RUNNING_LABEL_READ_DEADLINE:?}")]
struct ReadTimedOut;

#[cfg(feature = "router")]
#[derive(Debug, thiserror::Error)]
#[error("The catalog returned a running task of the queue `{0}`, which the read did not ask for")]
struct UnrequestedQueue(TaskQueueName);

/// Which tasks [`crate::service::CatalogTaskOps::running_table_tasks`] reads.
#[derive(Debug, Clone, typed_builder::TypedBuilder)]
pub struct RunningTableTasksRequest<'a> {
    /// The queues whose tasks are read, in one read.
    pub queues: &'a [RunningTableTasksQueue<'a>],
    /// The read fails after this time.
    pub statement_timeout: Duration,
}

/// A queue whose tasks a [`RunningTableTasksRequest`] reads.
#[derive(Debug, Clone, typed_builder::TypedBuilder)]
pub struct RunningTableTasksQueue<'a> {
    pub queue_name: &'a TaskQueueName,
    /// Earlier names of the queue; their tasks are read too.
    #[builder(default)]
    pub legacy_queue_names: &'a [&'a TaskQueueName],
    /// Used where no task configuration of the queue sets a heartbeat timeout.
    pub default_max_time_since_last_heartbeat: chrono::Duration,
}

/// A task that works on a table, running or asked to stop.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct RunningTableTask {
    /// The `queue_name` of the task's [`RunningTableTasksQueue`], also for a task stored under
    /// an earlier name.
    pub queue_name: TaskQueueName,
    pub warehouse_id: WarehouseId,
    pub table_id: TableId,
    /// The time from the read until the heartbeat times out, unless the worker sends another.
    /// Measured on the clock that stamps the heartbeats, such as the database clock: the clock
    /// of this process may differ.
    pub heartbeat_expires_in: Duration,
}

/// The running labels of tables from one read.
#[derive(Debug)]
struct LastRead {
    /// When the read returned.
    read_at: Instant,
    /// For each table, the running labels of its tasks, each with how long after `read_at` the
    /// heartbeat of its task times out.
    tables: HashMap<(WarehouseId, TableId), Vec<(String, Duration)>>,
}

/// The running labels of tables, as last read. Clones share the labels.
///
/// The sampler of each process that serves the API fills it, unless the process starts in
/// read-only maintenance. Tests fill it with `refresh_running_task_labels`.
#[derive(Clone, Debug, Default)]
pub struct RunningTaskLabels {
    last_read: Arc<RwLock<Option<LastRead>>>,
}

impl RunningTaskLabels {
    /// The labels of the table from the tasks whose heartbeats have not timed out at `now`,
    /// sorted.
    #[must_use]
    pub(crate) fn labels_of(
        &self,
        warehouse_id: WarehouseId,
        table_id: TableId,
        now: Instant,
    ) -> Vec<String> {
        let last_read = self
            .last_read
            .read()
            .unwrap_or_else(PoisonError::into_inner);
        let Some(last_read) = last_read.as_ref() else {
            return Vec::new();
        };
        let since_read = now.saturating_duration_since(last_read.read_at);
        let mut labels: Vec<_> = last_read
            .tables
            .get(&(warehouse_id, table_id))
            .into_iter()
            .flatten()
            .filter(|(_, heartbeat_expires_in)| *heartbeat_expires_in > since_read)
            .map(|(label, _)| label.clone())
            .collect();
        labels.sort_unstable();
        labels.dedup();
        labels
    }

    /// Replaces the labels with `entries`, each a label and the task it comes from, of a read
    /// that returned at `read_at`.
    #[cfg(any(test, feature = "router"))]
    pub(crate) fn replace(&self, read_at: Instant, entries: Vec<(String, RunningTableTask)>) {
        let mut tables: HashMap<_, Vec<_>> = HashMap::new();
        for (label, task) in entries {
            tables
                .entry((task.warehouse_id, task.table_id))
                .or_default()
                .push((label, task.heartbeat_expires_in));
        }
        *self
            .last_read
            .write()
            .unwrap_or_else(PoisonError::into_inner) = Some(LastRead { read_at, tables });
    }
}

#[cfg(feature = "router")]
type RunningTableTasksFn = Arc<
    dyn for<'a> Fn(
            &'a [RunningLabelTarget],
        ) -> BoxFuture<'a, Result<Vec<RunningTableTask>, CatalogBackendError>>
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
            Arc::new(move |targets: &[RunningLabelTarget]| {
                let catalog_state = catalog_state.clone();
                Box::pin(async move {
                    let queues: Vec<_> = targets
                        .iter()
                        .map(|target| {
                            RunningTableTasksQueue::builder()
                                .queue_name(target.queue_name)
                                .legacy_queue_names(&target.legacy_queue_names)
                                .default_max_time_since_last_heartbeat(
                                    target.max_time_since_last_heartbeat,
                                )
                                .build()
                        })
                        .collect();
                    let request = RunningTableTasksRequest::builder()
                        .queues(&queues)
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
                refreshed = async {
                    ticker.tick().await;
                    self.refresh().await
                } => {
                    if let Err(error) = refreshed {
                        tracing::warn!(
                            ?error,
                            "Failed to read the running tasks for table labels, keeping the last \
                             labels"
                        );
                    }
                }
            }
        }
        tracing::info!("Running task label sampler cancelled");
    }

    /// Reads the running table tasks of all queues with a running label in one read and
    /// replaces the labels with them. Reads nothing if no queue has a running label.
    ///
    /// # Errors
    /// If the read fails or passes [`RUNNING_LABEL_READ_DEADLINE`]. The labels stay as they were.
    async fn refresh(&self) -> Result<(), CatalogBackendError> {
        let targets = self.queues.running_label_targets().await;
        if targets.is_empty() {
            return Ok(());
        }
        let read = (self.running_table_tasks)(&targets);
        let tasks = tokio::time::timeout(RUNNING_LABEL_READ_DEADLINE, read)
            .await
            .unwrap_or_else(|_| Err(CatalogBackendError::new_unexpected(ReadTimedOut)))?;
        // Taken after the read, so a slow read keeps a label longer, not shorter.
        let read_at = Instant::now();
        let entries = tasks
            .into_iter()
            .map(|task| {
                let target = targets
                    .iter()
                    .find(|target| *target.queue_name == task.queue_name)
                    .ok_or_else(|| {
                        CatalogBackendError::new_unexpected(UnrequestedQueue(
                            task.queue_name.clone(),
                        ))
                    })?;
                Ok((target.label.clone(), task))
            })
            .collect::<Result<_, CatalogBackendError>>()?;
        self.labels.replace(read_at, entries);
        Ok(())
    }
}

/// Reads the running table tasks once into the running labels of `state`, as the sampler of an
/// API process does every [`RUNNING_LABEL_REFRESH_INTERVAL`].
///
/// # Errors
/// If the read fails. The labels stay as they were.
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

    const SECOND: Duration = Duration::from_secs(1);

    fn task(
        queue_name: &TaskQueueName,
        warehouse_id: WarehouseId,
        table_id: TableId,
        heartbeat_expires_in: Duration,
    ) -> RunningTableTask {
        RunningTableTask {
            queue_name: queue_name.clone(),
            warehouse_id,
            table_id,
            heartbeat_expires_in,
        }
    }

    #[test]
    fn labels_of_ignores_expired_heartbeats() {
        let (warehouse_id, table_id) = (WarehouseId::new_random(), TableId::new_random());
        let labels = RunningTaskLabels::default();
        let read_at = Instant::now();
        assert_eq!(
            labels.labels_of(warehouse_id, table_id, read_at),
            Vec::<String>::new()
        );

        labels.replace(
            read_at,
            vec![(
                "lakekeeper.a.running".to_string(),
                task(&QUEUE_A, warehouse_id, table_id, 60 * SECOND),
            )],
        );
        assert_eq!(
            labels.labels_of(warehouse_id, table_id, read_at + 59 * SECOND),
            vec!["lakekeeper.a.running".to_string()]
        );
        assert_eq!(
            labels.labels_of(warehouse_id, table_id, read_at + 60 * SECOND),
            Vec::<String>::new()
        );
    }

    #[test]
    fn labels_of_lists_every_label_on_the_table() {
        let warehouse_id = WarehouseId::new_random();
        let [t, u, unknown] = std::array::from_fn(|_| TableId::new_random());
        let labels = RunningTaskLabels::default();
        let read_at = Instant::now();
        let a = || "lakekeeper.a.running".to_string();
        let b = || "lakekeeper.b.running".to_string();
        labels.replace(
            read_at,
            vec![
                (b(), task(&QUEUE_B, warehouse_id, t, 60 * SECOND)),
                // Two tasks with the same label on a table: the label shows while either
                // runs, in either order.
                (a(), task(&QUEUE_A, warehouse_id, t, 60 * SECOND)),
                (a(), task(&QUEUE_A, warehouse_id, t, 30 * SECOND)),
                (a(), task(&QUEUE_A, warehouse_id, u, 30 * SECOND)),
                (a(), task(&QUEUE_A, warehouse_id, u, 60 * SECOND)),
            ],
        );

        let now = read_at + 45 * SECOND;
        assert_eq!(labels.labels_of(warehouse_id, t, now), vec![a(), b()]);
        assert_eq!(labels.labels_of(warehouse_id, u, now), vec![a()]);
        assert_eq!(
            labels.labels_of(warehouse_id, unknown, now),
            Vec::<String>::new()
        );
        assert_eq!(
            labels.labels_of(WarehouseId::new_random(), t, now),
            Vec::<String>::new()
        );

        labels.replace(
            read_at,
            vec![(b(), task(&QUEUE_B, warehouse_id, t, 60 * SECOND))],
        );
        assert_eq!(labels.labels_of(warehouse_id, t, now), vec![b()]);
    }

    #[cfg(feature = "router")]
    mod sampler {
        use std::sync::{
            Arc,
            atomic::{AtomicBool, AtomicUsize, Ordering},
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

        static QUEUE_WITHOUT_LABEL: LazyLock<TaskQueueName> =
            LazyLock::new(|| "without-label".into());

        /// A task configuration of the queue `$queue` with the running label `$label`.
        macro_rules! config {
            ($config:ident, $queue:ident, $label:expr) => {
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
                        $label
                    }
                }
            };
        }
        config!(ConfigA, QUEUE_A, Some("a"));
        config!(ConfigB, QUEUE_B, Some("b"));
        config!(ConfigWithoutLabel, QUEUE_WITHOUT_LABEL, None);

        #[derive(Clone, Debug, Serialize, Deserialize)]
        struct Payload {}
        impl TaskData for Payload {}

        fn registration(queue_name: &'static TaskQueueName) -> QueueRegistration {
            QueueRegistration {
                queue_name,
                worker_fn: Arc::new(|_| Box::pin(async {})),
                num_workers: 0,
                scope: QueueScope::Warehouse,
                user_scheduling: UserScheduling::Disabled,
                user_configuration: UserConfiguration::Enabled,
            }
        }

        /// A sampler of the queues `a`, `b` and `without-label` that reads with
        /// `running_table_tasks` into `labels`.
        async fn sampler(
            running_table_tasks: RunningTableTasksFn,
            labels: &RunningTaskLabels,
        ) -> RunningLabelSampler {
            let registry = TaskQueueRegistry::new();
            registry
                .register_queue::<ConfigA, Payload>(registration(&QUEUE_A))
                .await;
            registry
                .register_queue::<ConfigB, Payload>(registration(&QUEUE_B))
                .await;
            registry
                .register_queue::<ConfigWithoutLabel, Payload>(registration(&QUEUE_WITHOUT_LABEL))
                .await;
            RunningLabelSampler {
                queues: registry.registered_task_queues(),
                running_table_tasks,
                labels: labels.clone(),
            }
        }

        fn queue_names(targets: &[RunningLabelTarget]) -> Vec<&'static TaskQueueName> {
            targets.iter().map(|target| target.queue_name).collect()
        }

        /// One read covers both queues with a label. A read that fails or passes the deadline
        /// keeps the labels until the heartbeats of the last read time out, and `refresh`
        /// returns the error.
        #[tokio::test(start_paused = true)]
        async fn a_failed_or_hanging_read_keeps_the_labels() {
            let (warehouse_id, table_id) = (WarehouseId::new_random(), TableId::new_random());
            let database_down =
                || CatalogBackendError::new_unexpected(std::io::Error::other("database down"));
            let reads = Arc::new(AtomicUsize::new(0));
            let [fails, hangs] = std::array::from_fn(|_| Arc::new(AtomicBool::new(false)));
            let running_table_tasks: RunningTableTasksFn = {
                let reads = Arc::clone(&reads);
                let [fails, hangs] = [&fails, &hangs].map(Arc::clone);
                Arc::new(move |targets: &[RunningLabelTarget]| {
                    reads.fetch_add(1, Ordering::SeqCst);
                    assert_eq!(queue_names(targets), vec![&*QUEUE_A, &*QUEUE_B]);
                    let [fails, hangs] = [&fails, &hangs].map(|flag| flag.load(Ordering::SeqCst));
                    Box::pin(async move {
                        if hangs {
                            std::future::pending().await
                        } else if fails {
                            Err(database_down())
                        } else {
                            Ok(vec![
                                task(&QUEUE_A, warehouse_id, table_id, 60 * SECOND),
                                task(&QUEUE_B, warehouse_id, table_id, 60 * SECOND),
                            ])
                        }
                    })
                })
            };
            let labels = RunningTaskLabels::default();
            let sampler = sampler(running_table_tasks, &labels).await;
            let read_at = Instant::now();
            let labels_of_the_table = || labels.labels_of(warehouse_id, table_id, Instant::now());
            let both = vec![
                "lakekeeper.a.running".to_string(),
                "lakekeeper.b.running".to_string(),
            ];

            assert_eq!(sampler.refresh().await, Ok(()));
            assert_eq!(labels_of_the_table(), both);

            fails.store(true, Ordering::SeqCst);
            assert_eq!(sampler.refresh().await, Err(database_down()));
            assert_eq!(labels_of_the_table(), both);

            hangs.store(true, Ordering::SeqCst);
            let started = Instant::now();
            let hung = tokio::time::timeout(Duration::from_secs(60), sampler.refresh())
                .await
                .expect("the read ends at the deadline");
            assert_eq!(started.elapsed(), RUNNING_LABEL_READ_DEADLINE);
            assert_eq!(hung, Err(CatalogBackendError::new_unexpected(ReadTimedOut)));
            assert_eq!(labels_of_the_table(), both);
            assert_eq!(reads.load(Ordering::SeqCst), 3);
            // The kept labels still go when the heartbeats of the last read time out.
            assert_eq!(
                labels.labels_of(warehouse_id, table_id, read_at + 60 * SECOND),
                Vec::<String>::new()
            );
        }

        /// A label goes when the heartbeat of its task times out, counted on the clock of this
        /// process from the end of the read.
        #[tokio::test(start_paused = true)]
        async fn a_label_goes_when_the_heartbeat_times_out_after_the_read() {
            let (warehouse_id, table_id) = (WarehouseId::new_random(), TableId::new_random());
            let running_table_tasks: RunningTableTasksFn =
                Arc::new(move |_: &[RunningLabelTarget]| {
                    Box::pin(async move {
                        tokio::time::sleep(SECOND).await;
                        Ok(vec![task(&QUEUE_A, warehouse_id, table_id, 60 * SECOND)])
                    })
                });
            let labels = RunningTaskLabels::default();
            let started = Instant::now();
            sampler(running_table_tasks, &labels)
                .await
                .refresh()
                .await
                .unwrap();

            assert_eq!(
                labels.labels_of(warehouse_id, table_id, started + 60 * SECOND),
                vec!["lakekeeper.a.running".to_string()]
            );
            assert_eq!(
                labels.labels_of(warehouse_id, table_id, started + 61 * SECOND),
                Vec::<String>::new()
            );
        }

        /// Without a queue with a running label, `refresh` reads nothing.
        #[tokio::test(start_paused = true)]
        async fn no_queue_with_a_label_reads_nothing() {
            let reads = Arc::new(AtomicUsize::new(0));
            let running_table_tasks: RunningTableTasksFn = {
                let reads = Arc::clone(&reads);
                Arc::new(move |_: &[RunningLabelTarget]| {
                    reads.fetch_add(1, Ordering::SeqCst);
                    Box::pin(async { Ok(vec![]) })
                })
            };
            let registry = TaskQueueRegistry::new();
            registry
                .register_queue::<ConfigWithoutLabel, Payload>(registration(&QUEUE_WITHOUT_LABEL))
                .await;
            let sampler = RunningLabelSampler {
                queues: registry.registered_task_queues(),
                running_table_tasks,
                labels: RunningTaskLabels::default(),
            };

            assert_eq!(sampler.refresh().await, Ok(()));
            assert_eq!(reads.load(Ordering::SeqCst), 0);
        }

        /// `run` reads at once and then every interval, each read replacing the labels, until
        /// it is cancelled.
        #[tokio::test(start_paused = true)]
        async fn run_refreshes_every_interval_until_cancelled() {
            let (warehouse_id, table_id) = (WarehouseId::new_random(), TableId::new_random());
            let running = Arc::new(AtomicBool::new(true));
            let running_table_tasks: RunningTableTasksFn = {
                let running = Arc::clone(&running);
                Arc::new(move |_: &[RunningLabelTarget]| {
                    let tasks = if running.load(Ordering::SeqCst) {
                        vec![task(&QUEUE_A, warehouse_id, table_id, 60 * SECOND)]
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
            let labels_of_the_table = || labels.labels_of(warehouse_id, table_id, Instant::now());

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
