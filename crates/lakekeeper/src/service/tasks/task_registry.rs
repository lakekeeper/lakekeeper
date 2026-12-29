use std::{collections::HashMap, fmt::Formatter, sync::Arc, time::Duration};

use lakekeeper_maintenance_rules::targets::TableHealthTargetOverrides;
use tokio::sync::RwLock;

use crate::{
    CONFIG, CancellationToken,
    service::{
        CatalogStore, SecretStore,
        authz::Authorizer,
        tasks::{
            OnWarehouseDelete, TaskConfig, TaskDemandClass, TaskQueueName, TaskQueueWorkerFn,
            TaskQueuesRunner, queue_demand::is_valid_demand_class_name,
            task_queues_runner::QueueWorkerConfig,
        },
    },
};

pub type ValidatorFn = Arc<dyn Fn(serde_json::Value) -> serde_json::Result<()> + Send + Sync>;

/// Reads the payload of a manual schedule as the queue's registered payload type and returns the
/// payload to store, see [`TaskData::into_stored_payload`](super::TaskData::into_stored_payload).
/// A payload that does not read as that type is a `400`.
pub type SchedulePayloadFn = Arc<
    dyn Fn(serde_json::Value) -> Result<serde_json::Value, iceberg_ext::catalog::rest::ErrorModel>
        + Send
        + Sync,
>;

/// Whether a queue is exposed via the schedule endpoint, and whether the task control endpoints
/// can move its tasks to a later time in the future. Under `open-api`, also what payload schema
/// the schedule request body uses.
///
/// Folds two coupled fields into one decision so a reader can't end up
/// with `Disabled` + a meaningless payload schema, or `Enabled` while
/// silently emitting an untyped body.
#[cfg(feature = "open-api")]
#[derive(Clone)]
pub enum UserScheduling {
    /// Not exposed via the schedule endpoint. The `OpenAPI` patcher omits
    /// the queue's path, and the endpoint refuses to enqueue a task of this
    /// queue with `400 QueueNotUserSchedulable`. The task control endpoints
    /// refuse a `run-at` that moves a task of this queue to a later time in
    /// the future, with `400 TaskCannotBeMovedLater`. Destructive or
    /// lifecycle-managed queues (e.g. `tabular_purge`, `soft_deletion`) must
    /// use this.
    Disabled,
    /// Exposed via the schedule endpoint. `payload_schema` shapes the
    /// per-queue request body: `None` strips the `payload` field;
    /// `Some(schema)` references the typed payload.
    Enabled {
        payload_schema: Option<utoipa::openapi::RefOr<utoipa::openapi::Schema>>,
    },
}

#[cfg(not(feature = "open-api"))]
#[derive(Clone, Debug)]
pub enum UserScheduling {
    Disabled,
    Enabled,
}

impl UserScheduling {
    /// Whether the queue is exposed via the schedule endpoint, and whether the task control
    /// endpoints can move its tasks to a later time in the future.
    #[must_use]
    pub fn is_enabled(&self) -> bool {
        !matches!(self, Self::Disabled)
    }
}

#[cfg(feature = "open-api")]
impl std::fmt::Debug for UserScheduling {
    fn fmt(&self, f: &mut Formatter<'_>) -> std::fmt::Result {
        match self {
            Self::Disabled => f.write_str("Disabled"),
            Self::Enabled { payload_schema } => f
                .debug_struct("Enabled")
                .field(
                    "payload_schema",
                    &payload_schema.as_ref().map(|_| "<schema>"),
                )
                .finish(),
        }
    }
}

/// Whether users configure a queue through the `task-queue/{name}/config` endpoints of its
/// scope: its config and its heartbeat timeout (`max-seconds-since-last-heartbeat`).
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum UserConfiguration {
    /// Users read and set the queue's configuration through the config endpoints.
    Enabled,
    /// The config endpoints answer as for a queue that is not registered, and the `OpenAPI`
    /// patcher omits the queue's config paths. For queues that were never configurable and
    /// whose workers depend on the queue's own [`TaskConfig::max_time_since_last_heartbeat`].
    Disabled,
}

impl UserConfiguration {
    /// Whether the queue is exposed via the config endpoints.
    #[must_use]
    pub fn is_enabled(self) -> bool {
        matches!(self, Self::Enabled)
    }
}

/// Eligibility pre-check invoked by the `task-queue/{name}/schedule`
/// endpoint after authz. Receives the queue's current raw config JSON and
/// the entity's table properties; returns `Err(ErrorModel)` to reject the
/// schedule call with a clear status (typically 400) instead of creating a
/// task the worker would immediately skip at pickup. See
/// `TaskConfig::check_schedule_eligibility` for the typed hook each queue
/// implements.
pub type ScheduleEligibilityFn = Arc<
    dyn Fn(
            serde_json::Value,
            std::collections::HashMap<String, String>,
            crate::service::tasks::WarehouseTaskEntityId,
        ) -> Result<(), iceberg_ext::catalog::rest::ErrorModel>
        + Send
        + Sync,
>;

/// Check run by the `task-queue/{name}/config` endpoint after the config is parsed. Receives
/// the raw config JSON and returns `Err(ErrorModel)` to refuse the save. Wraps
/// [`TaskConfig::check_config`].
pub type ConfigCheckFn = Arc<
    dyn Fn(serde_json::Value) -> Result<(), iceberg_ext::catalog::rest::ErrorModel> + Send + Sync,
>;

/// Fills in the values a queue uses in a saved config, see [`TaskConfig::effective`]. `None` if
/// the config cannot be parsed.
type EffectiveConfigFn = fn(serde_json::Value) -> Option<serde_json::Value>;

/// The table health targets a saved config sets, see [`TaskConfig::table_health_targets`]. An
/// error if the config cannot be parsed.
pub(crate) type TableHealthTargetsFn =
    fn(
        serde_json::Value,
    ) -> Result<TableHealthTargetOverrides, iceberg_ext::catalog::rest::ErrorModel>;

fn table_health_targets_fn<T: TaskConfig>() -> TableHealthTargetsFn {
    |raw_config| Ok(parse_queue_config::<T>(raw_config)?.table_health_targets())
}

#[derive(Clone)]
struct RegisteredQueue {
    /// API configuration for this queue
    api_config: QueueApiConfig,
    /// Schema validator function for the queue configuration
    /// This function is called to validate the configuration payload
    schema_validator_fn: ValidatorFn,
    /// Check called by the config endpoint. Wraps `T::check_config` into a type-erased dispatch.
    config_check_fn: ConfigCheckFn,
    /// Used by the config GET. Wraps `T::effective` into a type-erased dispatch.
    effective_config_fn: EffectiveConfigFn,
    /// Pre-check called by the schedule endpoint. Wraps
    /// `T::check_schedule_eligibility` into a type-erased dispatch.
    schedule_eligibility_fn: ScheduleEligibilityFn,
    /// Reads the caller-supplied JSON as the queue's `TaskData` type and
    /// returns the payload to store. The schedule endpoint runs this before
    /// enqueueing, so a malformed payload fails with `400` and never reaches a
    /// worker. Built from the `D` generic at `register_queue` time.
    schedule_payload_fn: SchedulePayloadFn,
    /// Names this queue was known by before a rename. The config endpoints
    /// resolve these to the queue's current name so requests against an old
    /// `task-queue/{name}/config` path keep working. From
    /// `TaskConfig::legacy_queue_names` at registration time.
    legacy_names: Vec<&'static TaskQueueName>,
    /// From `TaskConfig::on_warehouse_delete` at registration time.
    on_warehouse_delete: OnWarehouseDelete,
    /// From `TaskConfig::running_label` at registration time.
    running_label: Option<&'static str>,
    /// From `TaskConfig::max_time_since_last_heartbeat` at registration time.
    max_time_since_last_heartbeat: chrono::Duration,
    /// Named resource demand ranges autoscalers ask for.
    demand_classes: Vec<TaskDemandClass>,
}

impl std::fmt::Debug for RegisteredQueue {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("RegisteredQueue")
            .field("api_config", &self.api_config)
            .field("schema_validator_fn", &"Fn(...)")
            .field("config_check_fn", &"Fn(...)")
            .field("effective_config_fn", &"Fn(...)")
            .field("schedule_eligibility_fn", &"Fn(...)")
            .field("schedule_payload_fn", &"Fn(...)")
            .field("legacy_names", &self.legacy_names)
            .field("on_warehouse_delete", &self.on_warehouse_delete)
            .field("running_label", &self.running_label)
            .field(
                "max_time_since_last_heartbeat",
                &self.max_time_since_last_heartbeat,
            )
            .field("demand_classes", &self.demand_classes)
            .finish()
    }
}

/// A container for registered task queues that can be used for validation and API configuration,
/// and for the queues whose table health targets this process reads.
/// This can be included in the Axum application state.
#[derive(Clone, Default, Debug)]
pub struct RegisteredTaskQueues {
    // Mapping of queue names to their configurations
    queues: Arc<RwLock<HashMap<&'static TaskQueueName, RegisteredQueue>>>,
    // Queues whose config belongs to a warehouse, each with the function that reads the table
    // health targets from its config
    table_health_targets: Arc<RwLock<HashMap<&'static TaskQueueName, TableHealthTargetsFn>>>,
}

impl RegisteredTaskQueues {
    /// Get the validator function for a queue by name
    ///
    /// # Returns
    /// Some(ValidatorFn) if the queue exists, None otherwise
    #[must_use]
    pub async fn validate_config_fn(&self, queue_name: &TaskQueueName) -> Option<ValidatorFn> {
        self.queues
            .read()
            .await
            .get(queue_name)
            .map(|q| Arc::clone(&q.schema_validator_fn))
    }

    /// Config check for the config endpoint, run after [`Self::validate_config_fn`] accepted
    /// the config. Returns `None` if the queue is not registered.
    #[must_use]
    pub async fn config_check_fn(&self, queue_name: &TaskQueueName) -> Option<ConfigCheckFn> {
        self.queues
            .read()
            .await
            .get(queue_name)
            .map(|q| Arc::clone(&q.config_check_fn))
    }

    /// The values the queue uses for a saved config, see [`TaskConfig::effective`]. `None` if the
    /// queue is not registered or cannot read the config.
    #[must_use]
    pub async fn effective_config(
        &self,
        queue_name: &TaskQueueName,
        raw_config: serde_json::Value,
    ) -> Option<serde_json::Value> {
        let effective_config_fn = self
            .queues
            .read()
            .await
            .get(queue_name)?
            .effective_config_fn;
        effective_config_fn(raw_config)
    }

    /// The queues whose table health targets this process reads, each with the function that
    /// reads them from its config: the registered queues of scope [`QueueScope::Warehouse`] and
    /// those of [`TaskQueueRegistry::register_table_health_targets`]. Sorted by name.
    #[must_use]
    pub(crate) async fn table_health_targets_fns(
        &self,
    ) -> Vec<(&'static TaskQueueName, TableHealthTargetsFn)> {
        let mut v: Vec<_> = self
            .table_health_targets
            .read()
            .await
            .iter()
            .map(|(name, f)| (*name, *f))
            .collect();
        v.sort_unstable_by_key(|(name, _)| *name);
        v
    }

    /// Get the API configuration for all registered queues
    #[must_use]
    pub async fn api_config(&self) -> Vec<QueueApiConfig> {
        self.queues
            .read()
            .await
            .values()
            .map(|q| q.api_config.clone())
            .collect()
    }

    /// Get the names of all registered queues.
    /// Results are sorted by name for consistency.
    #[must_use]
    pub async fn queue_names(&self) -> Vec<&'static TaskQueueName> {
        let mut v: Vec<_> = self.queues.read().await.keys().copied().collect();
        v.sort_unstable();
        v
    }

    /// Resolve a user-provided `TaskQueueName` to the `&'static` reference
    /// the registry holds. Required by `C::enqueue_task`, which expects a
    /// `&'static` queue name.
    #[must_use]
    pub async fn static_queue_name(
        &self,
        queue_name: &TaskQueueName,
    ) -> Option<&'static TaskQueueName> {
        self.queues
            .read()
            .await
            .get_key_value(queue_name)
            .map(|(k, _)| *k)
    }

    /// Resolve a possibly-legacy queue name to the current name of the queue
    /// that answers to it. Returns the canonical `&'static TaskQueueName` when
    /// `queue_name` is a registered queue or one of its pre-rename aliases;
    /// `None` when no registered queue claims it.
    #[must_use]
    pub async fn resolve_queue_name(
        &self,
        queue_name: &TaskQueueName,
    ) -> Option<&'static TaskQueueName> {
        find_queue(&*self.queues.read().await, queue_name).map(|(name, _)| name)
    }

    /// [`Self::resolve_queue_name`] for the `task-queue/{name}/config` endpoints, so they accept
    /// requests against an old path. `None` also when the queue that answers to `queue_name`
    /// is registered with [`UserConfiguration::Disabled`].
    #[must_use]
    pub(crate) async fn resolve_configurable_queue_name(
        &self,
        queue_name: &TaskQueueName,
    ) -> Option<&'static TaskQueueName> {
        find_queue(&*self.queues.read().await, queue_name)
            .filter(|(_, q)| q.api_config.user_configuration.is_enabled())
            .map(|(name, _)| name)
    }

    /// Names of all registered queues whose configuration users set via the
    /// `task-queue/{name}/config` endpoints. Sorted for stable output.
    #[must_use]
    pub(crate) async fn configurable_queue_names(&self) -> Vec<&'static TaskQueueName> {
        let mut v: Vec<_> = self
            .queues
            .read()
            .await
            .iter()
            .filter_map(|(name, q)| {
                q.api_config
                    .user_configuration
                    .is_enabled()
                    .then_some(*name)
            })
            .collect();
        v.sort_unstable();
        v
    }

    /// The function that returns the payload a manual schedule stores, see
    /// [`SchedulePayloadFn`]. Returns `None` if the queue is not registered.
    #[must_use]
    pub async fn schedule_payload_fn(
        &self,
        queue_name: &TaskQueueName,
    ) -> Option<SchedulePayloadFn> {
        self.queues
            .read()
            .await
            .get(queue_name)
            .map(|q| Arc::clone(&q.schedule_payload_fn))
    }

    /// Eligibility pre-check for the schedule endpoint. Returns `None` if
    /// the queue is not registered.
    #[must_use]
    pub async fn schedule_eligibility_fn(
        &self,
        queue_name: &TaskQueueName,
    ) -> Option<ScheduleEligibilityFn> {
        self.queues
            .read()
            .await
            .get(queue_name)
            .map(|q| Arc::clone(&q.schedule_eligibility_fn))
    }

    /// Whether a registered queue accepts manual scheduling via the
    /// `task-queue/{name}/schedule` endpoint, and so whether the task control
    /// endpoints may move its tasks to a later time in the future. Returns
    /// `None` if the queue is not registered.
    #[must_use]
    pub async fn is_user_schedulable(&self, queue_name: &TaskQueueName) -> Option<bool> {
        self.queues
            .read()
            .await
            .get(queue_name)
            .map(|q| q.api_config.user_scheduling.is_enabled())
    }

    /// Names of all registered queues that opted in to manual scheduling.
    /// Sorted for stable output.
    #[must_use]
    pub async fn user_schedulable_queue_names(&self) -> Vec<&'static TaskQueueName> {
        let mut v: Vec<_> = self
            .queues
            .read()
            .await
            .iter()
            .filter_map(|(name, q)| q.api_config.user_scheduling.is_enabled().then_some(*name))
            .collect();
        v.sort_unstable();
        v
    }

    /// What the demand of `class` of the queue `queue_name` or of one of its earlier names
    /// counts. Without a class, the whole queue.
    ///
    /// # Errors
    /// If no registered queue answers to `queue_name`, or the queue has no such class.
    #[cfg(feature = "router")]
    pub(crate) async fn demand_target(
        &self,
        queue_name: &TaskQueueName,
        class: Option<&str>,
    ) -> Result<DemandTarget, DemandLookupError> {
        let queues = self.queues.read().await;
        let (name, queue) =
            find_queue(&queues, queue_name).ok_or(DemandLookupError::UnknownQueue)?;
        let resource_demand = match class {
            None => super::TaskResourceDemandRange::default(),
            Some(class) => {
                queue
                    .demand_classes
                    .iter()
                    .find(|c| c.name == class)
                    .ok_or(DemandLookupError::UnknownClass)?
                    .resource_demand
            }
        };
        Ok(DemandTarget {
            queue_name: name,
            legacy_queue_names: queue.legacy_names.clone(),
            max_time_since_last_heartbeat: queue.max_time_since_last_heartbeat,
            resource_demand,
        })
    }

    /// Each registered queue without a class, then with each of its demand classes. Sorted by
    /// queue name.
    #[cfg(feature = "router")]
    pub(crate) async fn demand_keys(&self) -> Vec<(&'static TaskQueueName, Option<String>)> {
        let queues = self.queues.read().await;
        let mut names: Vec<_> = queues.keys().copied().collect();
        names.sort_unstable();
        names
            .into_iter()
            .flat_map(|name| {
                std::iter::once((name, None)).chain(
                    queues[name]
                        .demand_classes
                        .iter()
                        .map(move |c| (name, Some(c.name.clone()))),
                )
            })
            .collect()
    }

    /// The queues with a [`TaskConfig::running_label`](super::TaskConfig::running_label). Sorted
    /// by queue name.
    #[cfg(feature = "router")]
    pub(crate) async fn running_label_targets(&self) -> Vec<RunningLabelTarget> {
        let mut targets: Vec<_> = self
            .queues
            .read()
            .await
            .iter()
            .filter_map(|(name, q)| {
                q.running_label.map(|label| RunningLabelTarget {
                    queue_name: name,
                    legacy_queue_names: q.legacy_names.clone(),
                    max_time_since_last_heartbeat: q.max_time_since_last_heartbeat,
                    label: format!("lakekeeper.{label}.running"),
                })
            })
            .collect();
        targets.sort_unstable_by_key(|target| target.queue_name);
        targets
    }

    /// Queues whose tasks are cancelled when their warehouse is deleted, each with its
    /// legacy names. Sorted by name, so concurrent deletes cancel the queues in the same order.
    #[must_use]
    pub(crate) async fn queues_cancelled_on_warehouse_delete(
        &self,
    ) -> Vec<(&'static TaskQueueName, Vec<&'static TaskQueueName>)> {
        let mut v: Vec<_> = self
            .queues
            .read()
            .await
            .iter()
            .filter(|(_, q)| match q.on_warehouse_delete {
                OnWarehouseDelete::Cancel => true,
                OnWarehouseDelete::Block => false,
            })
            .map(|(name, q)| (*name, q.legacy_names.clone()))
            .collect();
        v.sort_unstable();
        v
    }
}

/// The queue that answers to `queue_name`: the queue of that name, else the queue that had it
/// before a rename.
fn find_queue<'a>(
    queues: &'a HashMap<&'static TaskQueueName, RegisteredQueue>,
    queue_name: &TaskQueueName,
) -> Option<(&'static TaskQueueName, &'a RegisteredQueue)> {
    queues
        .get_key_value(queue_name)
        .or_else(|| {
            queues
                .iter()
                .find(|(_, q)| q.legacy_names.iter().any(|n| **n == *queue_name))
        })
        .map(|(name, queue)| (*name, queue))
}

/// The tasks a demand count covers.
#[cfg(feature = "router")]
#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) struct DemandTarget {
    pub(crate) queue_name: &'static TaskQueueName,
    pub(crate) legacy_queue_names: Vec<&'static TaskQueueName>,
    /// Used where no task configuration of the queue sets a heartbeat timeout.
    pub(crate) max_time_since_last_heartbeat: chrono::Duration,
    pub(crate) resource_demand: super::TaskResourceDemandRange,
}

/// A queue with a running label, and the label.
#[cfg(feature = "router")]
#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) struct RunningLabelTarget {
    pub(crate) queue_name: &'static TaskQueueName,
    pub(crate) legacy_queue_names: Vec<&'static TaskQueueName>,
    /// Used where no task configuration of the queue sets a heartbeat timeout.
    pub(crate) max_time_since_last_heartbeat: chrono::Duration,
    /// `lakekeeper.<running label>.running`.
    pub(crate) label: String,
}

#[cfg(feature = "router")]
#[derive(Debug, Clone, Copy, PartialEq, Eq, thiserror::Error)]
pub(crate) enum DemandLookupError {
    #[error("Unknown task queue")]
    UnknownQueue,
    #[error("Unknown demand class of the task queue")]
    UnknownClass,
}

#[derive(Clone)]
struct RegisteredTaskQueueWorker {
    worker_fn: TaskQueueWorkerFn,
    /// Number of workers that run locally for this queue
    num_workers: usize,
}

impl std::fmt::Debug for RegisteredTaskQueueWorker {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("RegisteredTaskQueueWorker")
            .field("worker_fn", &"Fn(...)")
            .field("num_workers", &self.num_workers)
            .finish()
    }
}

/// Task queue registry used for registering and starting task queues
#[derive(Debug, Clone)]
pub struct TaskQueueRegistry {
    // Mapping of queue names to their configurations
    registered_queues: Arc<RwLock<HashMap<&'static TaskQueueName, RegisteredQueue>>>,

    // Queues whose config belongs to a warehouse, each with the function that reads the table
    // health targets from its config
    table_health_targets: Arc<RwLock<HashMap<&'static TaskQueueName, TableHealthTargetsFn>>>,

    // Mapping of queue names to their worker configuration
    task_workers: Arc<RwLock<HashMap<&'static TaskQueueName, RegisteredTaskQueueWorker>>>,
}

impl Default for TaskQueueRegistry {
    fn default() -> Self {
        Self::new()
    }
}

#[derive(Clone)]
pub struct QueueRegistration {
    /// Name of the queue
    pub queue_name: &'static TaskQueueName,
    /// Worker function for the queue
    pub worker_fn: TaskQueueWorkerFn,
    /// Number of workers that run locally for this queue
    pub num_workers: usize,
    /// Scope of the queue configuration
    pub scope: QueueScope,
    /// Whether this queue is exposed via the schedule endpoint and (under
    /// `open-api`) the payload schema of its request body. See [`UserScheduling`].
    pub user_scheduling: UserScheduling,
    /// Whether this queue is exposed via the config endpoints. See [`UserConfiguration`].
    pub user_configuration: UserConfiguration,
}

impl std::fmt::Debug for QueueRegistration {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("QueueRegistration")
            .field("queue_name", &self.queue_name)
            .field("worker_fn", &"Fn(...)")
            .field("num_workers", &self.num_workers)
            .field("scope", &self.scope)
            .field("user_scheduling", &self.user_scheduling)
            .field("user_configuration", &self.user_configuration)
            .finish()
    }
}

impl TaskQueueRegistry {
    #[must_use]
    pub fn new() -> Self {
        Self {
            registered_queues: Arc::new(RwLock::new(HashMap::new())),
            table_health_targets: Arc::new(RwLock::new(HashMap::new())),
            task_workers: Arc::new(RwLock::new(HashMap::new())),
        }
    }

    pub async fn register_queue<T: TaskConfig, D: super::TaskData>(
        &self,
        task_queue: QueueRegistration,
    ) -> &Self {
        let QueueRegistration {
            queue_name,
            worker_fn,
            num_workers,
            scope,
            user_scheduling,
            user_configuration,
        } = task_queue;
        let schema_validator_fn = |v| serde_json::from_value::<T>(v).map(|_| ());
        let schema_validator_fn = Arc::new(schema_validator_fn) as ValidatorFn;
        // Reads caller-supplied JSON as the queue's `TaskData` type, which
        // decides the payload to store. A malformed payload fails at the
        // schedule endpoint and never reaches a worker.
        let schedule_payload_fn: SchedulePayloadFn = Arc::new(move |v: serde_json::Value| {
            serde_json::from_value::<D>(v.clone())
                .map_err(|e| {
                    iceberg_ext::catalog::rest::ErrorModel::bad_request(
                        format!(
                            "Payload does not match queue '{queue_name}' schema. \
                             The schedulable queues today take no payload; omit the field \
                             unless the queue documents a specific shape. Underlying error: {e}"
                        ),
                        "InvalidTaskPayload",
                        Some(Box::new(e)),
                    )
                })?
                .into_stored_payload(v)
                .map_err(|e| {
                    iceberg_ext::catalog::rest::ErrorModel::internal(
                        format!(
                            "Failed to serialize the payload to store for queue '{queue_name}'."
                        ),
                        "TaskPayloadSerializationError",
                        Some(Box::new(e)),
                    )
                })
        });
        let config_check_fn: ConfigCheckFn =
            Arc::new(|raw_config| T::check_config(&parse_queue_config::<T>(raw_config)?));
        let effective_config_fn: EffectiveConfigFn = |raw_config| {
            let config = parse_queue_config::<T>(raw_config).ok()?;
            serde_json::to_value(config.effective()).ok()
        };
        let schedule_eligibility_fn: ScheduleEligibilityFn =
            Arc::new(|raw_config, entity_props, entity| {
                let config = parse_queue_config::<T>(raw_config)?;
                T::check_schedule_eligibility(&config, &entity_props, entity)
            });
        let api_config = QueueApiConfig {
            queue_name,
            #[cfg(feature = "open-api")]
            utoipa_type_name: T::name().to_string().into(),
            #[cfg(feature = "open-api")]
            utoipa_schema: utoipa::openapi::RefOr::Ref(utoipa::openapi::Ref::from_schema_name(
                T::name(),
            )),
            #[cfg(not(feature = "open-api"))]
            utoipa_type_name: (),
            #[cfg(not(feature = "open-api"))]
            utoipa_schema: (),
            scope,
            user_scheduling,
            user_configuration,
        };

        if let Some(_prev) = self.registered_queues.write().await.insert(
            queue_name,
            RegisteredQueue {
                api_config,
                schema_validator_fn,
                config_check_fn,
                effective_config_fn,
                schedule_eligibility_fn,
                schedule_payload_fn,
                legacy_names: T::legacy_queue_names(),
                on_warehouse_delete: T::on_warehouse_delete(),
                running_label: T::running_label(),
                max_time_since_last_heartbeat: T::max_time_since_last_heartbeat(),
                demand_classes: Vec::new(),
            },
        ) {
            tracing::warn!("Overwriting registration for queue `{queue_name}`");
        }
        if let QueueScope::Warehouse = scope {
            self.table_health_targets
                .write()
                .await
                .insert(queue_name, table_health_targets_fn::<T>());
        }

        self.task_workers.write().await.insert(
            queue_name,
            RegisteredTaskQueueWorker {
                worker_fn,
                num_workers,
            },
        );
        self
    }

    /// Makes table health in this process read the targets ([`TaskConfig::table_health_targets`])
    /// from the warehouse configs saved for the queue [`TaskConfig::queue_name`] of `T`, without
    /// registering the queue. Registering the queue with scope [`QueueScope::Warehouse`] does this
    /// too. Call it in each process that runs table health workers but does not register the
    /// queue, so that every process judges the tables by the same targets.
    pub async fn register_table_health_targets<T: TaskConfig>(&self) -> &Self {
        self.table_health_targets
            .write()
            .await
            .insert(T::queue_name(), table_health_targets_fn::<T>());
        self
    }

    /// Names ranges of resource demands of a registered queue, so that autoscalers can ask for
    /// the demand of each by its name. Replaces the queue's earlier classes.
    ///
    /// # Errors
    /// If the queue is not registered, or a class name is not lower case letters, digits and
    /// `-`, or two classes share a name.
    pub async fn register_demand_classes(
        &self,
        queue_name: &TaskQueueName,
        classes: Vec<TaskDemandClass>,
    ) -> anyhow::Result<()> {
        for (i, class) in classes.iter().enumerate() {
            anyhow::ensure!(
                is_valid_demand_class_name(&class.name),
                "Demand class `{}` of queue `{queue_name}`: a name consists of lower case letters, \
                 digits and `-`",
                class.name
            );
            anyhow::ensure!(
                classes[..i].iter().all(|c| c.name != class.name),
                "Demand class `{}` of queue `{queue_name}` is named twice",
                class.name
            );
        }
        let mut queues = self.registered_queues.write().await;
        let queue = queues
            .get_mut(queue_name)
            .ok_or_else(|| anyhow::anyhow!("Queue `{queue_name}` is not registered"))?;
        queue.demand_classes = classes;
        Ok(())
    }

    pub async fn register_built_in_queues<C: CatalogStore, S: SecretStore, A: Authorizer>(
        &self,
        catalog_state: C::State,
        secret_store: S,
        authorizer: A,
        poll_interval: Duration,
    ) -> &Self {
        use super::{
            table_health_queue, tabular_expiration_queue, tabular_purge_queue,
            task_log_cleanup_queue,
        };

        let catalog_state_clone_for_tabular_expiration = catalog_state.clone();
        self.register_queue::<
            tabular_expiration_queue::SoftDeletionQueueConfig,
            tabular_expiration_queue::TabularExpirationPayload,
        >(
            QueueRegistration {
                queue_name: &tabular_expiration_queue::QUEUE_NAME,
                worker_fn: Arc::new(move |cancellation_token| {
                    let authorizer = authorizer.clone();
                    let catalog_state_clone = catalog_state_clone_for_tabular_expiration.clone();
                    Box::pin({
                        async move {
                            tabular_expiration_queue::tabular_expiration_worker::<C, A>(
                                catalog_state_clone,
                                authorizer.clone(),
                                poll_interval,
                                cancellation_token,
                            )
                            .await;
                        }
                    })
                }),
                num_workers: CONFIG.task_soft_deletion_workers,
                scope: QueueScope::Warehouse,
                user_scheduling: UserScheduling::Disabled,
                user_configuration: UserConfiguration::Enabled,
            },
        )
        .await;

        let secret_store_for_table_health = secret_store.clone();
        let catalog_state_clone_for_tabular_purge = catalog_state.clone();
        self.register_queue::<
            tabular_purge_queue::PurgeQueueConfig,
            tabular_purge_queue::TabularPurgePayload,
        >(QueueRegistration {
            queue_name: &tabular_purge_queue::QUEUE_NAME,
            worker_fn: Arc::new(move |cancellation_token| {
                let catalog_state_clone = catalog_state_clone_for_tabular_purge.clone();
                let secret_store = secret_store.clone();
                Box::pin(async move {
                    tabular_purge_queue::tabular_purge_worker::<C, S>(
                        catalog_state_clone,
                        secret_store,
                        poll_interval,
                        cancellation_token,
                    )
                    .await;
                })
            }),
            num_workers: CONFIG.task_tabular_purge_workers,
            scope: QueueScope::Warehouse,
            user_scheduling: UserScheduling::Disabled,
            user_configuration: UserConfiguration::Enabled,
        })
        .await;

        let catalog_state_for_task_log_cleanup = catalog_state.clone();
        self.register_queue::<
            task_log_cleanup_queue::TaskLogCleanupConfig,
            task_log_cleanup_queue::TaskLogCleanupPayload,
        >(QueueRegistration {
            queue_name: &task_log_cleanup_queue::QUEUE_NAME,
            worker_fn: Arc::new(move |cancellation_token| {
                let catalog_state_clone = catalog_state_for_task_log_cleanup.clone();
                Box::pin(async move {
                    task_log_cleanup_queue::log_cleanup_worker::<C>(
                        catalog_state_clone,
                        poll_interval,
                        cancellation_token,
                    )
                    .await;
                })
            }),
            num_workers: CONFIG.task_log_cleanup_workers,
            scope: QueueScope::Project,
            user_scheduling: UserScheduling::Disabled,
            user_configuration: UserConfiguration::Enabled,
        })
        .await;

        table_health_queue::register::<C, S>(
            self,
            catalog_state,
            secret_store_for_table_health,
            poll_interval,
        )
        .await;

        self
    }

    /// Creates [`RegisteredTaskQueues`] for use in application state
    #[must_use]
    pub fn registered_task_queues(&self) -> RegisteredTaskQueues {
        RegisteredTaskQueues {
            // It is important to share the interior mutable state,
            // so that tasks that register later are reflected to the state
            // that previously registered tasks have a reference to.
            queues: self.registered_queues.clone(),
            table_health_targets: self.table_health_targets.clone(),
        }
    }

    #[must_use]
    pub async fn len(&self) -> usize {
        self.registered_queues.read().await.len()
    }

    #[must_use]
    pub async fn is_empty(&self) -> bool {
        self.registered_queues.read().await.is_empty()
    }

    /// Total number of workers across all registered queues. A queue registers
    /// even with `num_workers = 0`, so this differs from `is_empty`: the registry
    /// can be non-empty yet schedule no workers (e.g. every `TASK_*_WORKERS=0`).
    #[must_use]
    pub async fn total_workers(&self) -> usize {
        self.task_workers
            .read()
            .await
            .values()
            .map(|w| w.num_workers)
            .sum()
    }

    /// Creates a [`TaskQueuesRunner`] that can be used to start the task queue workers
    #[must_use]
    pub async fn task_queues_runner(
        &self,
        cancellation_token: CancellationToken,
    ) -> TaskQueuesRunner {
        let mut registered_task_queues = HashMap::new();

        let queues = self.registered_queues.read().await;
        let workers = self.task_workers.read().await;

        for name in queues.keys() {
            if let Some(worker) = workers.get(name) {
                registered_task_queues.insert(
                    *name,
                    QueueWorkerConfig {
                        worker_fn: Arc::clone(&worker.worker_fn),
                        num_workers: worker.num_workers,
                    },
                );
            }
        }

        TaskQueuesRunner {
            registered_queues: Arc::new(registered_task_queues),
            cancellation_token,
            control: Arc::default(),
        }
    }
}

#[derive(Clone, Copy, Debug)]
pub enum QueueScope {
    /// Warehouse-specific configuration
    Warehouse,
    /// Project-specific configuration
    Project,
}

#[derive(Clone)]
/// Contains all required information to dynamically generate API documentation
/// for the warehouse-specific configuration of a task queue.
pub struct QueueApiConfig {
    /// Name of the task queue
    pub queue_name: &'static TaskQueueName,
    /// Name of the configuration type used in the API documentation
    #[cfg(feature = "open-api")]
    pub utoipa_type_name: std::borrow::Cow<'static, str>,
    #[cfg(not(feature = "open-api"))]
    pub utoipa_type_name: (),
    /// Schema for the configuration type used in the API documentation
    #[cfg(feature = "open-api")]
    pub utoipa_schema: utoipa::openapi::RefOr<utoipa::openapi::Schema>,
    #[cfg(not(feature = "open-api"))]
    pub utoipa_schema: (),
    pub scope: QueueScope,
    /// Whether this queue is exposed via the schedule endpoint and (under
    /// `open-api`) the schema of its request payload. See [`UserScheduling`].
    pub user_scheduling: UserScheduling,
    /// Whether this queue is exposed via the config endpoints. See [`UserConfiguration`].
    pub user_configuration: UserConfiguration,
}

impl std::fmt::Debug for QueueApiConfig {
    fn fmt(&self, f: &mut Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("QueueApiConfig")
            .field("queue_name", &self.queue_name)
            .field("utoipa_type_name", &self.utoipa_type_name)
            .field("utoipa_schema", &"<schema>")
            .field("scope", &self.scope)
            .field("user_scheduling", &self.user_scheduling)
            .field("user_configuration", &self.user_configuration)
            .finish()
    }
}

/// Parse a stored or just-validated queue config. A failure is an internal error.
fn parse_queue_config<T: TaskConfig>(
    raw_config: serde_json::Value,
) -> Result<T, iceberg_ext::catalog::rest::ErrorModel> {
    serde_json::from_value(raw_config).map_err(|e| {
        iceberg_ext::catalog::rest::ErrorModel::internal(
            format!(
                "Failed to deserialize queue config for queue '{}': {e}",
                T::queue_name()
            ),
            "TaskConfigDeserializeError",
            Some(Box::new(e)),
        )
    })
}

#[cfg(test)]
mod test {

    use std::sync::LazyLock;

    use serde::{Deserialize, Serialize};

    use super::*;
    use crate::service::tasks::{TaskData, TaskQueueName, TaskResourceDemandRange};

    /// Placeholder payload used by the test queues below. Real queues bind
    /// their actual `TaskData` via the `D` generic of `register_queue`;
    /// these tests don't run a worker so the type just needs to be empty
    /// and `TaskData`-conformant.
    #[derive(Clone, Debug, Serialize, Deserialize, Default)]
    struct TestPayload {}
    impl TaskData for TestPayload {}

    #[tokio::test]
    #[allow(clippy::too_many_lines)]
    async fn test_shared_interior_mutable_state() {
        // This test verifies that RegisteredTaskQueues instances share the same
        // interior mutable state, so that tasks registered later are reflected
        // in previously created RegisteredTaskQueues instances.

        static FIRST_QUEUE_NAME: LazyLock<TaskQueueName> = LazyLock::new(|| "test-queue".into());
        static SECOND_QUEUE_NAME: LazyLock<TaskQueueName> =
            LazyLock::new(|| "second-test-queue".into());

        #[derive(Clone, Debug, Serialize, Deserialize)]
        #[cfg_attr(feature = "open-api", derive(utoipa::ToSchema))]
        struct TestQueueConfig {
            test_field: String,
        }

        impl TaskConfig for TestQueueConfig {
            fn queue_name() -> &'static TaskQueueName {
                &FIRST_QUEUE_NAME
            }

            fn max_time_since_last_heartbeat() -> chrono::Duration {
                chrono::Duration::seconds(300)
            }
        }

        // Register another queue and verify both instances see it
        #[derive(Clone, Debug, Serialize, Deserialize)]
        #[cfg_attr(feature = "open-api", derive(utoipa::ToSchema))]
        struct SecondTestQueueConfig {
            other_field: i32,
        }

        impl TaskConfig for SecondTestQueueConfig {
            fn queue_name() -> &'static TaskQueueName {
                &SECOND_QUEUE_NAME
            }

            fn max_time_since_last_heartbeat() -> chrono::Duration {
                chrono::Duration::seconds(300)
            }
        }

        let registry = TaskQueueRegistry::new();

        // Create an initial RegisteredTaskQueues instance before registering any queues
        let initial_queues = registry.registered_task_queues();

        // Verify registry starts empty and initial_queues reflects this
        assert_eq!(registry.len().await, 0);
        assert!(registry.is_empty().await);
        assert!(initial_queues.api_config().await.is_empty());

        registry
            .register_queue::<TestQueueConfig, TestPayload>(super::QueueRegistration {
                queue_name: &FIRST_QUEUE_NAME,
                worker_fn: std::sync::Arc::new(move |_cancellation_token| {
                    Box::pin(async {
                        // Empty worker for testing
                    })
                }),
                num_workers: 1,
                scope: QueueScope::Warehouse,
                user_scheduling: UserScheduling::Disabled,
                user_configuration: UserConfiguration::Enabled,
            })
            .await;

        // Create another RegisteredTaskQueues instance after registration
        let later_queues = registry.registered_task_queues();

        // Registry should now show the registered queue
        assert_eq!(registry.len().await, 1);
        assert!(!registry.is_empty().await);

        // Both RegisteredTaskQueues instances should now see the registered queue due to shared state
        let initial_api_config = initial_queues.api_config().await;
        let later_api_config = later_queues.api_config().await;
        assert_eq!(initial_api_config.len(), 1);
        assert_eq!(later_api_config.len(), 1);
        assert_eq!(initial_api_config[0].queue_name, &*FIRST_QUEUE_NAME);
        assert_eq!(later_api_config[0].queue_name, &*FIRST_QUEUE_NAME);

        // Both should have access to the validator function
        assert!(
            initial_queues
                .validate_config_fn(&FIRST_QUEUE_NAME)
                .await
                .is_some()
        );
        assert!(
            later_queues
                .validate_config_fn(&FIRST_QUEUE_NAME)
                .await
                .is_some()
        );
        let non_existent_queue = TaskQueueName::from("non-existent");
        assert!(
            initial_queues
                .validate_config_fn(&non_existent_queue)
                .await
                .is_none()
        );
        assert!(
            later_queues
                .validate_config_fn(&non_existent_queue)
                .await
                .is_none()
        );

        registry
            .register_queue::<SecondTestQueueConfig, TestPayload>(super::QueueRegistration {
                queue_name: &SECOND_QUEUE_NAME,
                worker_fn: std::sync::Arc::new(move |_cancellation_token| {
                    Box::pin(async {
                        // Empty worker for testing
                    })
                }),
                num_workers: 2,
                scope: QueueScope::Warehouse,
                user_scheduling: UserScheduling::Disabled,
                user_configuration: UserConfiguration::Enabled,
            })
            .await;

        // Registry should now show both queues
        assert_eq!(registry.len().await, 2);

        // Both RegisteredTaskQueues instances should now see both queues due to shared interior mutable state
        let initial_api_config = initial_queues.api_config().await;
        let later_api_config = later_queues.api_config().await;
        assert_eq!(initial_api_config.len(), 2);
        assert_eq!(later_api_config.len(), 2);

        // Check that both queues are accessible from both instances
        assert!(
            initial_queues
                .validate_config_fn(&FIRST_QUEUE_NAME)
                .await
                .is_some()
        );
        assert!(
            initial_queues
                .validate_config_fn(&SECOND_QUEUE_NAME)
                .await
                .is_some()
        );
        assert!(
            later_queues
                .validate_config_fn(&FIRST_QUEUE_NAME)
                .await
                .is_some()
        );
        assert!(
            later_queues
                .validate_config_fn(&SECOND_QUEUE_NAME)
                .await
                .is_some()
        );

        // Verify that the queue names are correctly registered in both instances
        let mut initial_queue_names = initial_api_config
            .iter()
            .map(|q| q.queue_name)
            .collect::<Vec<_>>();
        let mut later_queue_names = later_api_config
            .iter()
            .map(|q| q.queue_name)
            .collect::<Vec<_>>();
        initial_queue_names.sort_unstable();
        later_queue_names.sort_unstable();

        assert_eq!(
            initial_queue_names,
            vec![&*SECOND_QUEUE_NAME, &*FIRST_QUEUE_NAME]
        );
        assert_eq!(
            later_queue_names,
            vec![&*SECOND_QUEUE_NAME, &*FIRST_QUEUE_NAME]
        );
    }

    #[tokio::test]
    async fn test_total_workers_counts_configured_workers_not_registrations() {
        static ZERO_QN: LazyLock<TaskQueueName> = LazyLock::new(|| "zero-worker-queue".into());
        static BUSY_QN: LazyLock<TaskQueueName> = LazyLock::new(|| "busy-queue".into());

        #[derive(Clone, Debug, Serialize, Deserialize)]
        #[cfg_attr(feature = "open-api", derive(utoipa::ToSchema))]
        struct Cfg {}
        impl TaskConfig for Cfg {
            fn queue_name() -> &'static TaskQueueName {
                &ZERO_QN
            }
            fn max_time_since_last_heartbeat() -> chrono::Duration {
                chrono::Duration::seconds(60)
            }
        }

        let registry = TaskQueueRegistry::new();
        assert_eq!(registry.total_workers().await, 0);

        // A queue registered with zero workers: the registry is non-empty, yet no
        // workers will run. This is the state that `TASK_*_WORKERS=0` produces and
        // that the worker-monitor gate must detect.
        registry
            .register_queue::<Cfg, TestPayload>(QueueRegistration {
                queue_name: &ZERO_QN,
                worker_fn: Arc::new(|_| Box::pin(async {})),
                num_workers: 0,
                scope: QueueScope::Warehouse,
                user_scheduling: UserScheduling::Disabled,
                user_configuration: UserConfiguration::Enabled,
            })
            .await;
        assert!(!registry.is_empty().await);
        assert_eq!(registry.total_workers().await, 0);

        registry
            .register_queue::<Cfg, TestPayload>(QueueRegistration {
                queue_name: &BUSY_QN,
                worker_fn: Arc::new(|_| Box::pin(async {})),
                num_workers: 3,
                scope: QueueScope::Warehouse,
                user_scheduling: UserScheduling::Disabled,
                user_configuration: UserConfiguration::Enabled,
            })
            .await;
        assert_eq!(registry.total_workers().await, 3);
    }

    #[tokio::test]
    async fn test_user_schedulable_propagates_through_register_queue() {
        static DEFAULT_QN: LazyLock<TaskQueueName> = LazyLock::new(|| "default-schedulable".into());
        static OPTED_IN_QN: LazyLock<TaskQueueName> =
            LazyLock::new(|| "opted-in-schedulable".into());

        #[derive(Clone, Debug, Serialize, Deserialize)]
        #[cfg_attr(feature = "open-api", derive(utoipa::ToSchema))]
        struct Cfg {}
        impl TaskConfig for Cfg {
            fn queue_name() -> &'static TaskQueueName {
                &DEFAULT_QN
            }
            fn max_time_since_last_heartbeat() -> chrono::Duration {
                chrono::Duration::seconds(60)
            }
        }

        let registry = TaskQueueRegistry::new();
        let queues = registry.registered_task_queues();
        registry
            .register_queue::<Cfg, TestPayload>(QueueRegistration {
                queue_name: &DEFAULT_QN,
                worker_fn: Arc::new(|_| Box::pin(async {})),
                num_workers: 0,
                scope: QueueScope::Warehouse,
                user_scheduling: UserScheduling::Disabled,
                user_configuration: UserConfiguration::Enabled,
            })
            .await;
        registry
            .register_queue::<Cfg, TestPayload>(QueueRegistration {
                queue_name: &OPTED_IN_QN,
                worker_fn: Arc::new(|_| Box::pin(async {})),
                num_workers: 0,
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

        assert_eq!(queues.is_user_schedulable(&DEFAULT_QN).await, Some(false));
        assert_eq!(queues.is_user_schedulable(&OPTED_IN_QN).await, Some(true));
        assert_eq!(
            queues
                .is_user_schedulable(&TaskQueueName::from("never-registered"))
                .await,
            None
        );

        assert_eq!(
            queues.user_schedulable_queue_names().await,
            vec![&*OPTED_IN_QN]
        );

        let api_configs = queues.api_config().await;
        let default_cfg = api_configs
            .iter()
            .find(|c| c.queue_name == &*DEFAULT_QN)
            .expect("default queue registered");
        let opted_in_cfg = api_configs
            .iter()
            .find(|c| c.queue_name == &*OPTED_IN_QN)
            .expect("opted-in queue registered");
        assert!(!default_cfg.user_scheduling.is_enabled());
        assert!(opted_in_cfg.user_scheduling.is_enabled());
    }

    #[tokio::test]
    async fn test_user_configuration_propagates_through_register_queue() {
        static UNCONFIGURABLE_QN: LazyLock<TaskQueueName> =
            LazyLock::new(|| "unconfigurable-queue".into());
        static UNCONFIGURABLE_LEGACY_QN: LazyLock<TaskQueueName> =
            LazyLock::new(|| "unconfigurable-queue-legacy".into());

        #[derive(Clone, Debug, Serialize, Deserialize)]
        #[cfg_attr(feature = "open-api", derive(utoipa::ToSchema))]
        struct UnconfigurableCfg {}
        impl TaskConfig for UnconfigurableCfg {
            fn queue_name() -> &'static TaskQueueName {
                &UNCONFIGURABLE_QN
            }
            fn max_time_since_last_heartbeat() -> chrono::Duration {
                chrono::Duration::seconds(60)
            }
            fn legacy_queue_names() -> Vec<&'static TaskQueueName> {
                vec![&UNCONFIGURABLE_LEGACY_QN]
            }
        }

        let registry = TaskQueueRegistry::new();
        let queues = registry.registered_task_queues();
        // With `UserConfiguration::Enabled`.
        register_demand_queue(&registry).await;
        registry
            .register_queue::<UnconfigurableCfg, TestPayload>(QueueRegistration {
                queue_name: &UNCONFIGURABLE_QN,
                worker_fn: Arc::new(|_| Box::pin(async {})),
                num_workers: 0,
                scope: QueueScope::Warehouse,
                user_scheduling: UserScheduling::Disabled,
                user_configuration: UserConfiguration::Disabled,
            })
            .await;

        // Only the config endpoints leave out the unconfigurable queue.
        let demand_queue = Some(&*DEMAND_QUEUE_NAME);
        let unconfigurable = Some(&*UNCONFIGURABLE_QN);
        for (queue_name, resolved, configurable) in [
            (&*DEMAND_QUEUE_NAME, demand_queue, demand_queue),
            (&*DEMAND_LEGACY_NAME, demand_queue, demand_queue),
            (&*UNCONFIGURABLE_QN, unconfigurable, None),
            (&*UNCONFIGURABLE_LEGACY_QN, unconfigurable, None),
            (&TaskQueueName::from("never-registered"), None, None),
        ] {
            assert_eq!(
                queues.resolve_queue_name(queue_name).await,
                resolved,
                "{queue_name}"
            );
            assert_eq!(
                queues.resolve_configurable_queue_name(queue_name).await,
                configurable,
                "{queue_name}"
            );
        }
        assert_eq!(
            queues.queue_names().await,
            vec![&*DEMAND_QUEUE_NAME, &*UNCONFIGURABLE_QN]
        );
        assert_eq!(
            queues.configurable_queue_names().await,
            vec![&*DEMAND_QUEUE_NAME]
        );

        let mut api_configs = queues
            .api_config()
            .await
            .into_iter()
            .map(|c| (c.queue_name, c.user_configuration))
            .collect::<Vec<_>>();
        api_configs.sort_unstable_by_key(|(queue_name, _)| *queue_name);
        assert_eq!(
            api_configs,
            vec![
                (&*DEMAND_QUEUE_NAME, UserConfiguration::Enabled),
                (&*UNCONFIGURABLE_QN, UserConfiguration::Disabled),
            ]
        );
    }

    #[tokio::test]
    async fn test_check_schedule_eligibility_dispatches_through_registry() {
        use std::collections::HashMap;

        use crate::service::tasks::WarehouseTaskEntityId;

        static EAGER_QN: LazyLock<TaskQueueName> = LazyLock::new(|| "eager-eligibility".into());
        static PICKY_QN: LazyLock<TaskQueueName> = LazyLock::new(|| "picky-eligibility".into());

        // Eager queue: always eligible. Picky queue: rejects when
        // `disabled-by-table-prop` is present, so we can verify the
        // dispatcher passes entity_properties through faithfully.

        #[derive(Clone, Debug, Default, Serialize, Deserialize)]
        #[cfg_attr(feature = "open-api", derive(utoipa::ToSchema))]
        struct EagerCfg {}
        impl TaskConfig for EagerCfg {
            fn queue_name() -> &'static TaskQueueName {
                &EAGER_QN
            }
            fn max_time_since_last_heartbeat() -> chrono::Duration {
                chrono::Duration::seconds(60)
            }
        }

        #[derive(Clone, Debug, Default, Serialize, Deserialize)]
        #[cfg_attr(feature = "open-api", derive(utoipa::ToSchema))]
        struct PickyCfg {}
        impl TaskConfig for PickyCfg {
            fn queue_name() -> &'static TaskQueueName {
                &PICKY_QN
            }
            fn max_time_since_last_heartbeat() -> chrono::Duration {
                chrono::Duration::seconds(60)
            }
            fn check_schedule_eligibility(
                _config: &Self,
                entity_properties: &HashMap<String, String>,
                _entity: WarehouseTaskEntityId,
            ) -> Result<(), iceberg_ext::catalog::rest::ErrorModel> {
                if entity_properties
                    .get("disabled-by-table-prop")
                    .map(String::as_str)
                    == Some("true")
                {
                    return Err(iceberg_ext::catalog::rest::ErrorModel::bad_request(
                        "rejected",
                        "PickyRejected",
                        None,
                    ));
                }
                Ok(())
            }
        }

        let registry = TaskQueueRegistry::new();
        let queues = registry.registered_task_queues();
        registry
            .register_queue::<EagerCfg, TestPayload>(QueueRegistration {
                queue_name: &EAGER_QN,
                worker_fn: Arc::new(|_| Box::pin(async {})),
                num_workers: 0,
                scope: QueueScope::Warehouse,
                user_scheduling: UserScheduling::Disabled,
                user_configuration: UserConfiguration::Enabled,
            })
            .await;
        registry
            .register_queue::<PickyCfg, TestPayload>(QueueRegistration {
                queue_name: &PICKY_QN,
                worker_fn: Arc::new(|_| Box::pin(async {})),
                num_workers: 0,
                scope: QueueScope::Warehouse,
                user_scheduling: UserScheduling::Disabled,
                user_configuration: UserConfiguration::Enabled,
            })
            .await;

        let entity = WarehouseTaskEntityId::Table {
            table_id: crate::service::TableId::new_random(),
        };

        // Eager queue: any input passes.
        let eager_fn = queues
            .schedule_eligibility_fn(&EAGER_QN)
            .await
            .expect("eager queue registered");
        assert!(
            eager_fn(serde_json::json!({}), HashMap::new(), entity).is_ok(),
            "eager queue should accept empty inputs"
        );

        // Picky queue: rejects when the marker property is set, accepts otherwise.
        let picky_fn = queues
            .schedule_eligibility_fn(&PICKY_QN)
            .await
            .expect("picky queue registered");
        let mut bad_props = HashMap::new();
        bad_props.insert("disabled-by-table-prop".to_string(), "true".to_string());
        let err = picky_fn(serde_json::json!({}), bad_props.clone(), entity)
            .expect_err("picky queue should reject when marker prop is set");
        assert_eq!(err.r#type, "PickyRejected");

        // Without the marker, the same picky queue accepts.
        assert!(
            picky_fn(serde_json::json!({}), HashMap::new(), entity).is_ok(),
            "picky queue should accept when the marker prop is absent"
        );
    }

    #[tokio::test]
    async fn test_check_config_dispatches_through_registry() {
        static STRICT_QN: LazyLock<TaskQueueName> = LazyLock::new(|| "strict-config-check".into());

        // Refuses `level: 0`.
        #[derive(Clone, Debug, Default, Serialize, Deserialize)]
        #[cfg_attr(feature = "open-api", derive(utoipa::ToSchema))]
        struct StrictCheckCfg {
            #[serde(default)]
            level: u32,
        }
        impl TaskConfig for StrictCheckCfg {
            fn queue_name() -> &'static TaskQueueName {
                &STRICT_QN
            }
            fn max_time_since_last_heartbeat() -> chrono::Duration {
                chrono::Duration::seconds(60)
            }
            fn check_config(config: &Self) -> Result<(), iceberg_ext::catalog::rest::ErrorModel> {
                if config.level == 0 {
                    return Err(iceberg_ext::catalog::rest::ErrorModel::bad_request(
                        "level must be at least 1",
                        "StrictLevelTooLow",
                        None,
                    ));
                }
                Ok(())
            }
        }

        let registry = TaskQueueRegistry::new();
        let queues = registry.registered_task_queues();
        registry
            .register_queue::<StrictCheckCfg, TestPayload>(QueueRegistration {
                queue_name: &STRICT_QN,
                worker_fn: Arc::new(|_| Box::pin(async {})),
                num_workers: 0,
                scope: QueueScope::Warehouse,
                user_scheduling: UserScheduling::Disabled,
                user_configuration: UserConfiguration::Enabled,
            })
            .await;

        let strict_fn = queues
            .config_check_fn(&STRICT_QN)
            .await
            .expect("strict queue registered");
        let err = strict_fn(serde_json::json!({"level": 0}))
            .expect_err("strict queue must refuse level 0");
        assert_eq!(err.code, 400);
        assert_eq!(err.r#type, "StrictLevelTooLow");
        assert_eq!(err.message, "level must be at least 1");
        assert!(strict_fn(serde_json::json!({"level": 1})).is_ok());
    }

    #[tokio::test]
    async fn test_schedule_payload_dispatches_through_registry() {
        static EMPTY_QN: LazyLock<TaskQueueName> = LazyLock::new(|| "empty-payload".into());
        static REQUIRED_FIELD_QN: LazyLock<TaskQueueName> =
            LazyLock::new(|| "required-field-payload".into());

        // Empty-payload queue: accepts `{}` and ignores extras (default serde behavior).
        #[derive(Clone, Debug, Default, Serialize, Deserialize)]
        #[cfg_attr(feature = "open-api", derive(utoipa::ToSchema))]
        struct EmptyCfg {}
        impl TaskConfig for EmptyCfg {
            fn queue_name() -> &'static TaskQueueName {
                &EMPTY_QN
            }
            fn max_time_since_last_heartbeat() -> chrono::Duration {
                chrono::Duration::seconds(60)
            }
        }
        #[derive(Clone, Debug, Default, Serialize, Deserialize)]
        struct EmptyPayload {}
        impl TaskData for EmptyPayload {}

        // Required-field-payload queue: rejects anything missing `must_have`.
        #[derive(Clone, Debug, Default, Serialize, Deserialize)]
        #[cfg_attr(feature = "open-api", derive(utoipa::ToSchema))]
        struct RequiredFieldCfg {}
        impl TaskConfig for RequiredFieldCfg {
            fn queue_name() -> &'static TaskQueueName {
                &REQUIRED_FIELD_QN
            }
            fn max_time_since_last_heartbeat() -> chrono::Duration {
                chrono::Duration::seconds(60)
            }
        }
        #[derive(Clone, Debug, Serialize, Deserialize)]
        struct RequiredFieldPayload {
            #[allow(dead_code)]
            must_have: String,
        }
        impl TaskData for RequiredFieldPayload {}

        let registry = TaskQueueRegistry::new();
        let queues = registry.registered_task_queues();
        registry
            .register_queue::<EmptyCfg, EmptyPayload>(QueueRegistration {
                queue_name: &EMPTY_QN,
                worker_fn: Arc::new(|_| Box::pin(async {})),
                num_workers: 0,
                scope: QueueScope::Warehouse,
                user_scheduling: UserScheduling::Disabled,
                user_configuration: UserConfiguration::Enabled,
            })
            .await;
        registry
            .register_queue::<RequiredFieldCfg, RequiredFieldPayload>(QueueRegistration {
                queue_name: &REQUIRED_FIELD_QN,
                worker_fn: Arc::new(|_| Box::pin(async {})),
                num_workers: 0,
                scope: QueueScope::Warehouse,
                user_scheduling: UserScheduling::Disabled,
                user_configuration: UserConfiguration::Enabled,
            })
            .await;

        let empty_payload = queues
            .schedule_payload_fn(&EMPTY_QN)
            .await
            .expect("empty queue registered");
        // Empty queue accepts the canonical `{}` the endpoint defaults to.
        assert_eq!(
            empty_payload(serde_json::json!({})).unwrap(),
            serde_json::json!({})
        );
        // A payload type that keeps the default stores the request payload unchanged.
        assert_eq!(
            empty_payload(serde_json::json!({"extra": 1})).unwrap(),
            serde_json::json!({"extra": 1})
        );

        let required_payload = queues
            .schedule_payload_fn(&REQUIRED_FIELD_QN)
            .await
            .expect("required-field queue registered");
        // Required-field queue rejects `{}` (the endpoint's default) when the
        // payload type has a non-optional field.
        let error = required_payload(serde_json::json!({}))
            .expect_err("required-field payload must reject empty `{}`");
        assert_eq!(
            (error.code, error.r#type.as_str(), error.message.as_str()),
            (
                400,
                "InvalidTaskPayload",
                "Payload does not match queue 'required-field-payload' schema. The schedulable \
                 queues today take no payload; omit the field unless the queue documents a \
                 specific shape. Underlying error: missing field `must_have`"
            )
        );
        assert_eq!(
            required_payload(serde_json::json!({"must_have": "yes"})).unwrap(),
            serde_json::json!({"must_have": "yes"})
        );
    }

    #[tokio::test]
    async fn test_queues_cancelled_on_warehouse_delete() {
        use crate::service::tasks::{
            tabular_expiration_queue::SoftDeletionQueueConfig,
            tabular_purge_queue::PurgeQueueConfig, task_log_cleanup_queue::TaskLogCleanupConfig,
        };

        static BLOCKING_QN: LazyLock<TaskQueueName> = LazyLock::new(|| "blocking-queue".into());
        static CANCELLED_QN: LazyLock<TaskQueueName> = LazyLock::new(|| "cancelled-queue".into());
        static CANCELLED_LEGACY_QN: LazyLock<TaskQueueName> =
            LazyLock::new(|| "cancelled-queue-legacy".into());

        #[derive(Clone, Debug, Serialize, Deserialize)]
        #[cfg_attr(feature = "open-api", derive(utoipa::ToSchema))]
        struct BlockingCfg {}
        impl TaskConfig for BlockingCfg {
            fn queue_name() -> &'static TaskQueueName {
                &BLOCKING_QN
            }
            fn max_time_since_last_heartbeat() -> chrono::Duration {
                chrono::Duration::seconds(60)
            }
        }

        #[derive(Clone, Debug, Serialize, Deserialize)]
        #[cfg_attr(feature = "open-api", derive(utoipa::ToSchema))]
        struct CancelledCfg {}
        impl TaskConfig for CancelledCfg {
            fn queue_name() -> &'static TaskQueueName {
                &CANCELLED_QN
            }
            fn max_time_since_last_heartbeat() -> chrono::Duration {
                chrono::Duration::seconds(60)
            }
            fn legacy_queue_names() -> Vec<&'static TaskQueueName> {
                vec![&CANCELLED_LEGACY_QN]
            }
            fn on_warehouse_delete() -> OnWarehouseDelete {
                OnWarehouseDelete::Cancel
            }
        }

        // Built-in queues keep the default, so pending purges and soft deletions keep their
        // warehouse.
        assert_eq!(
            SoftDeletionQueueConfig::on_warehouse_delete(),
            OnWarehouseDelete::Block
        );
        assert_eq!(
            PurgeQueueConfig::on_warehouse_delete(),
            OnWarehouseDelete::Block
        );
        assert_eq!(
            TaskLogCleanupConfig::on_warehouse_delete(),
            OnWarehouseDelete::Block
        );

        let registry = TaskQueueRegistry::new();
        let queues = registry.registered_task_queues();
        assert_eq!(queues.queues_cancelled_on_warehouse_delete().await, vec![]);
        registry
            .register_queue::<BlockingCfg, TestPayload>(QueueRegistration {
                queue_name: &BLOCKING_QN,
                worker_fn: Arc::new(|_| Box::pin(async {})),
                num_workers: 0,
                scope: QueueScope::Warehouse,
                user_scheduling: UserScheduling::Disabled,
                user_configuration: UserConfiguration::Enabled,
            })
            .await;
        registry
            .register_queue::<CancelledCfg, TestPayload>(QueueRegistration {
                queue_name: &CANCELLED_QN,
                worker_fn: Arc::new(|_| Box::pin(async {})),
                num_workers: 0,
                scope: QueueScope::Warehouse,
                user_scheduling: UserScheduling::Disabled,
                user_configuration: UserConfiguration::Enabled,
            })
            .await;

        assert_eq!(
            queues.queues_cancelled_on_warehouse_delete().await,
            vec![(&*CANCELLED_QN, vec![&*CANCELLED_LEGACY_QN])]
        );
    }

    static DEMAND_QUEUE_NAME: LazyLock<TaskQueueName> = LazyLock::new(|| "demand-queue".into());
    static DEMAND_LEGACY_NAME: LazyLock<TaskQueueName> =
        LazyLock::new(|| "old-demand-queue".into());

    #[derive(Clone, Debug, Serialize, Deserialize)]
    #[cfg_attr(feature = "open-api", derive(utoipa::ToSchema))]
    struct DemandQueueConfig {}

    impl TaskConfig for DemandQueueConfig {
        fn queue_name() -> &'static TaskQueueName {
            &DEMAND_QUEUE_NAME
        }

        fn legacy_queue_names() -> Vec<&'static TaskQueueName> {
            vec![&DEMAND_LEGACY_NAME]
        }

        fn max_time_since_last_heartbeat() -> chrono::Duration {
            chrono::Duration::seconds(60)
        }
    }

    async fn register_demand_queue(registry: &TaskQueueRegistry) {
        registry
            .register_queue::<DemandQueueConfig, TestPayload>(super::QueueRegistration {
                queue_name: &DEMAND_QUEUE_NAME,
                worker_fn: std::sync::Arc::new(|_| Box::pin(async {})),
                num_workers: 0,
                scope: QueueScope::Warehouse,
                user_scheduling: UserScheduling::Disabled,
                user_configuration: UserConfiguration::Enabled,
            })
            .await;
    }

    fn demand_class(name: &str, resource_demand: TaskResourceDemandRange) -> TaskDemandClass {
        TaskDemandClass::builder()
            .name(name)
            .resource_demand(resource_demand)
            .build()
    }

    #[cfg(feature = "router")]
    #[tokio::test]
    async fn demand_targets_resolve_legacy_names_and_classes() {
        let registry = TaskQueueRegistry::new();
        let small = TaskResourceDemandRange::builder().at_most(10).build();
        let large = TaskResourceDemandRange::builder().above(10).build();
        let classes = vec![
            demand_class("small", small),
            demand_class("x-large-2", large),
        ];
        register_demand_queue(&registry).await;
        registry
            .register_demand_classes(&DEMAND_QUEUE_NAME, classes)
            .await
            .unwrap();
        let queues = registry.registered_task_queues();

        let expected = |resource_demand| DemandTarget {
            queue_name: &DEMAND_QUEUE_NAME,
            legacy_queue_names: vec![&DEMAND_LEGACY_NAME],
            max_time_since_last_heartbeat: chrono::Duration::seconds(60),
            resource_demand,
        };
        let whole = TaskResourceDemandRange::default();
        for (queue_name, class, target) in [
            (&*DEMAND_QUEUE_NAME, None, Ok(expected(whole))),
            (&*DEMAND_LEGACY_NAME, None, Ok(expected(whole))),
            (&*DEMAND_QUEUE_NAME, Some("small"), Ok(expected(small))),
            (&*DEMAND_LEGACY_NAME, Some("x-large-2"), Ok(expected(large))),
            (
                &*DEMAND_QUEUE_NAME,
                Some("medium"),
                Err(DemandLookupError::UnknownClass),
            ),
            (
                &TaskQueueName::from("other"),
                None,
                Err(DemandLookupError::UnknownQueue),
            ),
        ] {
            assert_eq!(
                queues.demand_target(queue_name, class).await,
                target,
                "{queue_name} {class:?}"
            );
        }
    }

    #[cfg(feature = "router")]
    #[tokio::test]
    async fn running_label_targets_list_only_queues_with_a_label() {
        static A: LazyLock<TaskQueueName> = LazyLock::new(|| "a".into());
        static A_LEGACY: LazyLock<TaskQueueName> = LazyLock::new(|| "old-a".into());
        static B: LazyLock<TaskQueueName> = LazyLock::new(|| "b".into());

        #[derive(Clone, Debug, Serialize, Deserialize)]
        #[cfg_attr(feature = "open-api", derive(utoipa::ToSchema))]
        struct ACfg {}
        impl TaskConfig for ACfg {
            fn queue_name() -> &'static TaskQueueName {
                &A
            }
            fn legacy_queue_names() -> Vec<&'static TaskQueueName> {
                vec![&A_LEGACY]
            }
            fn max_time_since_last_heartbeat() -> chrono::Duration {
                chrono::Duration::seconds(90)
            }
            fn running_label() -> Option<&'static str> {
                Some("a-label")
            }
        }

        #[derive(Clone, Debug, Serialize, Deserialize)]
        #[cfg_attr(feature = "open-api", derive(utoipa::ToSchema))]
        struct BCfg {}
        impl TaskConfig for BCfg {
            fn queue_name() -> &'static TaskQueueName {
                &B
            }
            fn max_time_since_last_heartbeat() -> chrono::Duration {
                chrono::Duration::seconds(60)
            }
        }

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
            .register_queue::<ACfg, TestPayload>(registration(&A))
            .await;
        registry
            .register_queue::<BCfg, TestPayload>(registration(&B))
            .await;

        assert_eq!(
            registry
                .registered_task_queues()
                .running_label_targets()
                .await,
            vec![RunningLabelTarget {
                queue_name: &A,
                legacy_queue_names: vec![&A_LEGACY],
                max_time_since_last_heartbeat: chrono::Duration::seconds(90),
                label: "lakekeeper.a-label.running".to_string(),
            }]
        );
    }

    #[tokio::test]
    async fn demand_classes_need_a_registered_queue_and_unique_valid_names() {
        let registry = TaskQueueRegistry::new();
        let small = TaskResourceDemandRange::builder().at_most(10).build();
        let not_registered = registry
            .register_demand_classes(&DEMAND_QUEUE_NAME, vec![demand_class("small", small)])
            .await
            .unwrap_err();
        assert_eq!(
            not_registered.to_string(),
            "Queue `demand-queue` is not registered"
        );

        register_demand_queue(&registry).await;
        for (names, error) in [
            (
                vec!["Small"],
                "Demand class `Small` of queue `demand-queue`: a name consists of lower case \
                 letters, digits and `-`",
            ),
            (
                vec![""],
                "Demand class `` of queue `demand-queue`: a name consists of lower case letters, \
                 digits and `-`",
            ),
            (
                vec!["small", "small"],
                "Demand class `small` of queue `demand-queue` is named twice",
            ),
        ] {
            let classes = names
                .into_iter()
                .map(|name| demand_class(name, small))
                .collect();
            let result = registry
                .register_demand_classes(&DEMAND_QUEUE_NAME, classes)
                .await;
            assert_eq!(result.unwrap_err().to_string(), error);
        }
    }
}
