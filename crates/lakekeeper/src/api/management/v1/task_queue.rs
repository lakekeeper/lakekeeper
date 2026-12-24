use std::collections::HashMap;

use iceberg_ext::catalog::rest::ErrorModel;
use itertools::Itertools;
use serde::{Deserialize, Serialize};

use crate::{
    WarehouseId,
    api::{ApiContext, Result},
    service::{
        ArcProjectId, CatalogStore, CatalogTaskOps, SecretStore, State, Transaction,
        authz::Authorizer,
        task_configs::TaskQueueConfigFilter,
        tasks::{
            EnqueueOutcome, TaskId, TaskQueueName, WarehouseTaskEntityId, table_health_queue,
            task_log_cleanup_queue,
        },
    },
};

#[derive(Debug, Deserialize)]
#[cfg_attr(feature = "open-api", derive(utoipa::ToSchema))]
#[serde(rename_all = "kebab-case")]
pub struct SetTaskQueueConfigRequest {
    pub queue_config: QueueConfig,
    #[cfg_attr(feature = "open-api", schema(minimum = 1))]
    pub max_seconds_since_last_heartbeat: Option<i64>,
}

/// Structural validation, independent of the queue and the authorizer.
pub(crate) fn validate_request_shape(request: &SetTaskQueueConfigRequest) -> Result<()> {
    if let Some(seconds) = request.max_seconds_since_last_heartbeat
        && seconds < 1
    {
        return Err(ErrorModel::bad_request(
            format!("`max-seconds-since-last-heartbeat` must be at least 1, got {seconds}"),
            "InvalidMaxSecondsSinceLastHeartbeat",
            None,
        )
        .into());
    }
    Ok(())
}

#[derive(Debug, Serialize, Deserialize)]
#[cfg_attr(feature = "open-api", derive(utoipa::ToSchema))]
#[serde(transparent)]
pub struct QueueConfig(pub(crate) serde_json::Value);

impl QueueConfig {
    /// Wraps a raw JSON value as a queue-config payload. Used by storage
    /// backends when reading the value back from the catalog.
    #[must_use]
    pub fn from_json(value: serde_json::Value) -> Self {
        Self(value)
    }

    /// The wrapped JSON value, by reference. Used by storage backends when
    /// inserting the value into the catalog.
    #[must_use]
    pub fn as_json(&self) -> &serde_json::Value {
        &self.0
    }
}

#[derive(Debug, Serialize, Deserialize)]
#[cfg_attr(feature = "open-api", derive(utoipa::ToSchema))]
#[serde(rename_all = "kebab-case")]
pub struct GetTaskQueueConfigResponse {
    pub queue_config: QueueConfigResponse,
    pub max_seconds_since_last_heartbeat: Option<i64>,
    /// The config in force: the values the queue runs with. Each value the saved config leaves
    /// out is filled in, and a saved value the queue does not accept is replaced by the one it
    /// uses. `queue-config` holds what was saved. Left out when the queue cannot read the saved
    /// config. Do not save it as the config: that would save every filled-in value, and later
    /// changes to the defaults would not apply.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub effective_config: Option<serde_json::Value>,
}

#[derive(Debug, Serialize, Deserialize)]
#[cfg_attr(feature = "open-api", derive(utoipa::ToSchema))]
#[serde(rename_all = "kebab-case")]
pub struct QueueConfigResponse {
    #[serde(flatten)]
    pub config: serde_json::Value,
    #[cfg_attr(feature = "open-api", schema(value_type=String))]
    pub queue_name: TaskQueueName,
}

impl axum::response::IntoResponse for GetTaskQueueConfigResponse {
    fn into_response(self) -> axum::http::Response<axum::body::Body> {
        (http::StatusCode::OK, axum::Json(self)).into_response()
    }
}

pub(crate) async fn set_task_queue_config<C: CatalogStore, A: Authorizer, S: SecretStore>(
    project_id: ArcProjectId,
    warehouse_id: Option<WarehouseId>,
    queue_name: &TaskQueueName,
    request: &SetTaskQueueConfigRequest,
    context: ApiContext<State<A, C, S>>,
) -> Result<()> {
    let task_queues = context.v1_state.registered_task_queues;

    // Accept the queue's pre-rename name on the config path: resolve it to the
    // current name before validating and persisting, so config set against an
    // old name lands on the same row the worker reads.
    let configurable = match task_queues
        .resolve_configurable_queue_name(queue_name)
        .await
    {
        Some(resolved) => task_queues
            .validate_config_fn(resolved)
            .await
            .map(|validate_config_fn| (resolved, validate_config_fn)),
        None => None,
    };
    let Some((queue_name, validate_config_fn)) = configurable else {
        return Err(ErrorModel::bad_request(
            queue_not_found_message(&task_queues, queue_name).await,
            "QueueNotFound",
            None,
        )
        .into());
    };
    validate_config_fn(request.queue_config.0.clone()).map_err(|e| {
        ErrorModel::bad_request(
            format!("Failed to deserialize queue config for queue-name '{queue_name}': '{e}'"),
            "InvalidQueueConfig",
            Some(Box::new(e)),
        )
    })?;
    if let Some(config_check_fn) = task_queues.config_check_fn(queue_name).await {
        config_check_fn(request.queue_config.0.clone())?;
    }
    let mut transaction = C::Transaction::begin_write(context.v1_state.catalog).await?;
    if let Some(warehouse_id) = warehouse_id
        && queue_name == &*table_health_queue::QUEUE_NAME
    {
        table_health_queue::apply_queue_config::<C>(
            project_id.clone(),
            warehouse_id,
            &request.queue_config.0,
            &mut transaction,
        )
        .await?;
    }
    C::set_task_queue_config(
        project_id.clone(),
        warehouse_id,
        queue_name,
        request,
        transaction.transaction(),
    )
    .await?;
    if queue_name == &*task_log_cleanup_queue::QUEUE_NAME && warehouse_id.is_none() {
        task_log_cleanup_queue::apply_queue_config::<C>(
            project_id,
            &request.queue_config.0,
            &mut transaction,
        )
        .await?;
    }
    transaction.commit().await?;
    Ok(())
}

/// Request body for scheduling a task.
#[derive(Clone, Debug, Deserialize)]
#[cfg_attr(feature = "open-api", derive(utoipa::ToSchema))]
#[serde(rename_all = "kebab-case")]
pub struct ScheduleTaskRequest {
    /// Entity to schedule the task for. Unsupported entity types return
    /// `400` from the pre-check.
    pub entity: WarehouseTaskEntityId,
    /// When the task should run. Omit (or pass `null`) to run on the next
    /// worker poll. RFC 3339 / ISO 8601 format. Fails with
    /// `400 ScheduledForTooFarInFuture` for a time more than 365 days in the future.
    #[serde(default)]
    #[cfg_attr(feature = "open-api", schema(example = "2026-12-31T23:59:59Z"))]
    pub scheduled_for: Option<chrono::DateTime<chrono::Utc>>,
    /// Optional payload. Validated against the expected shape before
    /// enqueue; a mismatch returns `400 InvalidTaskPayload`. Omit unless a
    /// payload is documented for this endpoint.
    #[serde(default)]
    pub payload: Option<serde_json::Value>,
}

/// Response returned on a successful schedule call.
#[derive(Debug, Serialize)]
#[cfg_attr(feature = "open-api", derive(utoipa::ToSchema))]
#[serde(rename_all = "kebab-case")]
pub struct ScheduleTaskResponse {
    /// The id of the newly scheduled task.
    #[cfg_attr(feature = "open-api", schema(value_type = uuid::Uuid))]
    pub task_id: TaskId,
}

impl axum::response::IntoResponse for ScheduleTaskResponse {
    fn into_response(self) -> axum::http::Response<axum::body::Body> {
        (http::StatusCode::OK, axum::Json(self)).into_response()
    }
}

/// The current name of the queue registered on this server that answers to `queue_name` and
/// whose configuration users set. A pre-rename name resolves to the current name, so a config
/// read against an old path returns the config the worker uses.
///
/// # Errors
/// `404 QueueNotFound` if no such queue answers to `queue_name`.
pub(crate) async fn require_configurable_queue(
    task_queues: &crate::service::tasks::RegisteredTaskQueues,
    queue_name: &TaskQueueName,
) -> Result<&'static TaskQueueName> {
    match task_queues
        .resolve_configurable_queue_name(queue_name)
        .await
    {
        Some(queue_name) => Ok(queue_name),
        None => Err(ErrorModel::not_found(
            queue_not_found_message(task_queues, queue_name).await,
            "QueueNotFound",
            None,
        )
        .into()),
    }
}

/// The not-found message of the config endpoints. Lists the queues they accept.
async fn queue_not_found_message(
    task_queues: &crate::service::tasks::RegisteredTaskQueues,
    queue_name: &TaskQueueName,
) -> String {
    let configurable_queue_names = task_queues
        .configurable_queue_names()
        .await
        .iter()
        .join(", ");
    format!("Queue '{queue_name}' not found! Configurable queues: [{configurable_queue_names}]")
}

/// The stored config of the queue, or an empty config if none is stored, and the values in force.
/// `queue_name` is the current name from [`require_configurable_queue`].
pub(crate) async fn get_task_queue_config<C: CatalogStore, A: Authorizer, S: SecretStore>(
    filter: &TaskQueueConfigFilter,
    queue_name: &TaskQueueName,
    context: ApiContext<State<A, C, S>>,
) -> Result<GetTaskQueueConfigResponse> {
    let mut response = C::get_task_queue_config(filter, queue_name, context.v1_state.catalog)
        .await?
        .unwrap_or_else(|| GetTaskQueueConfigResponse {
            queue_config: QueueConfigResponse {
                config: serde_json::json!({}),
                queue_name: queue_name.clone(),
            },
            max_seconds_since_last_heartbeat: None,
            effective_config: None,
        });
    response.effective_config = context
        .v1_state
        .registered_task_queues
        .effective_config(queue_name, response.queue_config.config.clone())
        .await;
    Ok(response)
}

/// Schedule a single task on `queue_name` for a previously-resolved entity.
///
/// Callers must have performed warehouse/entity resolution and authz before
/// invoking this. The function gates on registry membership +
/// `user_schedulable`, runs the queue-specific eligibility and payload
/// validators, then enqueues via `C::enqueue_task`. On the unique
/// `(warehouse_id, entity_type, entity_id, queue_name)` index conflict it
/// returns a 409 enriched with the existing `task_id`.
#[allow(clippy::too_many_arguments)]
pub(crate) async fn schedule_task<C: CatalogStore, A: Authorizer, S: SecretStore>(
    project_id: ArcProjectId,
    warehouse_id: WarehouseId,
    queue_name: &TaskQueueName,
    entity_id: WarehouseTaskEntityId,
    entity_name: Vec<String>,
    entity_properties: HashMap<String, String>,
    request: ScheduleTaskRequest,
    context: ApiContext<State<A, C, S>>,
) -> Result<ScheduleTaskResponse> {
    let task_queues = &context.v1_state.registered_task_queues;
    let catalog_state = context.v1_state.catalog.clone();

    let queue_name_static = resolve_schedulable_queue(task_queues, queue_name).await?;

    run_eligibility_check::<C>(
        task_queues,
        catalog_state.clone(),
        warehouse_id,
        queue_name,
        queue_name_static,
        entity_properties,
        entity_id,
    )
    .await?;

    let payload = validate_and_default_payload(task_queues, queue_name, request.payload).await?;
    let task_input = build_task_input(
        project_id.clone(),
        warehouse_id,
        entity_id,
        entity_name,
        request.scheduled_for,
        payload,
    );

    enqueue_or_format_conflict::<C>(catalog_state, queue_name, queue_name_static, task_input).await
}

/// Reject the schedule call early when the queue is unknown or is not
/// registered with `UserScheduling::Enabled`. Returns the
/// `&'static TaskQueueName` the registry holds (needed by `enqueue_task`).
async fn resolve_schedulable_queue(
    task_queues: &crate::service::tasks::RegisteredTaskQueues,
    queue_name: &TaskQueueName,
) -> Result<&'static TaskQueueName> {
    match task_queues.is_user_schedulable(queue_name).await {
        Some(true) => {}
        Some(false) => {
            let schedulable = task_queues.user_schedulable_queue_names().await;
            let schedulable = schedulable.iter().join(", ");
            return Err(ErrorModel::bad_request(
                format!(
                    "Queue '{queue_name}' is not user-schedulable. \
                     Schedulable queues: [{schedulable}]"
                ),
                "QueueNotUserSchedulable",
                None,
            )
            .into());
        }
        None => {
            let mut existing = task_queues.queue_names().await;
            existing.sort_unstable();
            let existing = existing.iter().join(", ");
            return Err(ErrorModel::not_found(
                format!("Queue '{queue_name}' not found. Registered queues: [{existing}]"),
                "QueueNotFound",
                None,
            )
            .into());
        }
    }

    task_queues
        .static_queue_name(queue_name)
        .await
        .ok_or_else(|| {
            ErrorModel::internal(
                format!("Queue '{queue_name}' vanished between schedulability check and enqueue"),
                "QueueRaceDuringSchedule",
                None,
            )
            .into()
        })
}

/// Fetch the warehouse's queue config and hand it, with the entity's table
/// properties, to `TaskConfig::check_schedule_eligibility`. Catches the
/// "create then no-op at pickup" footgun for disabled queues /
/// `gc.enabled=false` / per-table veto.
#[allow(clippy::too_many_arguments)]
async fn run_eligibility_check<C: CatalogStore>(
    task_queues: &crate::service::tasks::RegisteredTaskQueues,
    catalog_state: C::State,
    warehouse_id: WarehouseId,
    queue_name: &TaskQueueName,
    queue_name_static: &'static TaskQueueName,
    entity_properties: HashMap<String, String>,
    entity_id: WarehouseTaskEntityId,
) -> Result<()> {
    let raw_queue_config = C::get_task_queue_config(
        &TaskQueueConfigFilter::WarehouseId { warehouse_id },
        queue_name_static,
        catalog_state,
    )
    .await?
    .map_or_else(
        || serde_json::json!({}),
        |resp| resp.queue_config.config.clone(),
    );
    let eligibility_fn = task_queues
        .schedule_eligibility_fn(queue_name)
        .await
        .ok_or_else(|| {
            ErrorModel::internal(
                format!("Queue '{queue_name}' lost its eligibility fn between gate and check"),
                "EligibilityFnRaceDuringSchedule",
                None,
            )
        })?;
    eligibility_fn(raw_queue_config, entity_properties, entity_id)?;
    Ok(())
}

/// Structurally validate the user-supplied payload against the queue's
/// `TaskData` type (registered at queue-registration time). Returns the
/// payload to forward into `TaskInput`, defaulting to `{}` when omitted —
/// queues with an empty `TaskData` accept this, queues with required
/// fields reject it. Fails with `400 InvalidTaskPayload` on a structural
/// mismatch so a bad shape never reaches the worker.
async fn validate_and_default_payload(
    task_queues: &crate::service::tasks::RegisteredTaskQueues,
    queue_name: &TaskQueueName,
    payload: Option<serde_json::Value>,
) -> Result<serde_json::Value> {
    let payload = payload.unwrap_or_else(|| serde_json::json!({}));
    let validator = task_queues
        .payload_validator_fn(queue_name)
        .await
        .ok_or_else(|| {
            ErrorModel::internal(
                format!("Queue '{queue_name}' lost its payload validator between gate and check"),
                "PayloadValidatorRaceDuringSchedule",
                None,
            )
        })?;
    validator(payload.clone()).map_err(|e| {
        ErrorModel::bad_request(
            format!(
                "Payload does not match queue '{queue_name}' schema. \
                 The schedulable queues today take no payload; omit the field \
                 unless the queue documents a specific shape. Underlying error: {e}"
            ),
            "InvalidTaskPayload",
            Some(Box::new(e)),
        )
    })?;
    Ok(payload)
}

fn build_task_input(
    project_id: ArcProjectId,
    warehouse_id: WarehouseId,
    entity_id: WarehouseTaskEntityId,
    entity_name: Vec<String>,
    scheduled_for: Option<chrono::DateTime<chrono::Utc>>,
    payload: serde_json::Value,
) -> crate::service::tasks::TaskInput {
    crate::service::tasks::TaskInput {
        task_metadata: crate::service::tasks::ScheduleTaskMetadata {
            resource_demand: None,
            project_id,
            parent_task_id: None,
            scheduled_for,
            entity: crate::service::tasks::TaskEntity::EntityInWarehouse {
                warehouse_id,
                entity_id,
                entity_name,
            },
        },
        payload,
    }
}

/// Run the actual `enqueue_task` write and translate the result into either
/// `200 { task_id }` or `409 TaskAlreadyActive` naming the active task.
async fn enqueue_or_format_conflict<C: CatalogStore>(
    catalog_state: C::State,
    queue_name: &TaskQueueName,
    queue_name_static: &'static TaskQueueName,
    task_input: crate::service::tasks::TaskInput,
) -> Result<ScheduleTaskResponse> {
    let mut tx = C::Transaction::begin_write(catalog_state).await?;
    let outcome = C::enqueue_task(queue_name_static, task_input, tx.transaction()).await?;
    tx.commit().await?;

    match outcome {
        EnqueueOutcome::Inserted(task_id) => Ok(ScheduleTaskResponse { task_id }),
        EnqueueOutcome::Existing { task_id, .. } => {
            Err(format_task_already_active_error(queue_name, task_id).into())
        }
    }
}

/// Build the 409 conflict body for "schedule attempted but a task is
/// already active on this `(warehouse, entity, queue)` triple".
fn format_task_already_active_error(
    queue_name: &TaskQueueName,
    existing_task_id: TaskId,
) -> ErrorModel {
    ErrorModel::conflict(
        format!(
            "A task on queue '{queue_name}' is already active for this entity \
             (task-id={existing_task_id}). POST /task/control with this id to retime \
             (run-now / run-at) or cancel it."
        ),
        "TaskAlreadyActive",
        None,
    )
}

#[cfg(test)]
mod test {
    use super::*;

    #[test]
    fn task_already_active_error_includes_task_id_when_found() {
        let queue: TaskQueueName = "remove_orphan_files".into();
        let id =
            TaskId::from(uuid::Uuid::parse_str("550e8400-e29b-41d4-a716-446655440000").unwrap());

        let err = format_task_already_active_error(&queue, id);

        assert_eq!(err.code, 409);
        assert_eq!(err.r#type, "TaskAlreadyActive");
        assert!(
            err.message
                .contains("task-id=550e8400-e29b-41d4-a716-446655440000"),
            "409 body must include the existing task-id so operators can chain to /task/control without an extra /task/list round-trip; got: {}",
            err.message
        );
        assert!(err.message.contains("run-now"));
        assert!(err.message.contains("run-at"));
    }

    // Postgres-backed lifecycle coverage lives in
    // `tasks::test::schedule_lifecycle`, which uses the
    // `setup_and_registry` harness to register a `user_schedulable=true`
    // test queue and exercises the full schedule → 409 → RunNow chain.
}
