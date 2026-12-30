use std::{
    collections::{HashMap, HashSet},
    sync::Arc,
};

use axum::{Json, response::IntoResponse};
use iceberg_ext::catalog::rest::ErrorModel;
use itertools::Itertools as _;
use serde::{Deserialize, Serialize};

use crate::{
    WarehouseId,
    api::{
        ApiContext,
        management::v1::{
            ApiServer, impl_arc_into_response, warehouse::require_undrop_for_task_cancel,
        },
    },
    request_metadata::{ProjectIdMissing, RequestMetadata},
    server::authorize_soft_deletion_skip,
    service::{
        ArcProjectId, ArcResolvedWarehouse, CachePolicy, CatalogStore, CatalogTabularOps,
        CatalogTaskOps, GenericTableId, NamedEntity, NoWarehouseTaskError, ResolvedTask,
        ResolvedWarehouse, Result, SecretStore, State, TableId, TabularId, TabularListFlags,
        TaskDetails, TaskList, TaskNotFoundError, Transaction, UnexpectedTabularInResponse, ViewId,
        ViewOrTableDeletionInfo, ViewOrTableInfo, WarehouseStatus,
        authz::{
            AuthZCannotListAllTasks, AuthZError, AuthZGenericTableOps as _, AuthZProjectOps,
            AuthZTableOps as _, AuthZViewOps as _, AuthZWarehouseActionForbidden, Authorizer,
            AuthzWarehouseOps, CatalogGenericTableAction, CatalogProjectAction, CatalogTableAction,
            CatalogViewAction, CatalogWarehouseAction, DecidingRequest, ObjectBelowWarehouse,
            RefusalAnsweredAsNotFound, RequestedTask, RequireTableActionError,
            RequireWarehouseActionError, answer_for_task,
        },
        events::{
            APIEventContext, AuthorizationFailureReason, AuthorizationFailureSource,
            context::{
                EntityType, GetTaskDetailsAction, HandlerContextKey, Unresolved, UserProvidedTask,
            },
        },
        requested_objects::{
            NamedTabular, WarehouseDecisionScope, resolve_generic_table_by_id, resolve_table_by_id,
            resolve_tabular_batch_by_id_in_warehouse, resolve_view_by_id, resolve_warehouse_by_id,
        },
        tasks::{
            CancelTasksFilter, MovedTask, RegisteredTaskQueues, ResolvedTaskEntity,
            TaskDetailsScope, TaskEntity, TaskFilter, TaskId, TaskInfo, TaskIntermediateStatus,
            TaskMetadata, TaskOutcome, TaskQueueName, TaskResolveScope, WarehouseTaskEntityId,
            tabular_expiration_queue::{
                LEGACY_QUEUE_NAME as SOFT_DELETION_LEGACY_QUEUE_NAME,
                QUEUE_NAME as SOFT_DELETION_QUEUE_NAME,
            },
        },
    },
};

const GET_TASK_PERMISSION_TABLE: CatalogTableAction = CatalogTableAction::GetTasks;
const GET_TASK_PERMISSION_VIEW: CatalogViewAction = CatalogViewAction::GetTasks;
const GET_TASK_PERMISSION_GENERIC_TABLE: CatalogGenericTableAction =
    CatalogGenericTableAction::GetTasks;
const CONTROL_TASK_PERMISSION_TABLE: CatalogTableAction = CatalogTableAction::ControlTasks;
const CONTROL_TASK_PERMISSION_VIEW: CatalogViewAction = CatalogViewAction::ControlTasks;
const CONTROL_TASK_PERMISSION_GENERIC_TABLE: CatalogGenericTableAction =
    CatalogGenericTableAction::ControlTasks;
const CONTROL_TASK_WAREHOUSE_PERMISSION: CatalogWarehouseAction =
    CatalogWarehouseAction::ControlAllTasks;
// `schedule` is a form of `control` over the queue for an entity, so it
// reuses the same per-entity / warehouse-bypass permission split.
const SCHEDULE_TASK_PERMISSION_TABLE: CatalogTableAction = CatalogTableAction::ControlTasks;
const SCHEDULE_TASK_PERMISSION_VIEW: CatalogViewAction = CatalogViewAction::ControlTasks;
const SCHEDULE_TASK_PERMISSION_GENERIC_TABLE: CatalogGenericTableAction =
    CatalogGenericTableAction::ControlTasks;
const SCHEDULE_TASK_WAREHOUSE_PERMISSION: CatalogWarehouseAction =
    CatalogWarehouseAction::ControlAllTasks;
/// Maximum number of days ahead that `scheduled-for` accepts on the
/// `task-queue/{name}/schedule` endpoint. A `run-at` on the task control endpoints
/// can move a task to a later time at most this many days from now. A task that
/// waits for a time far ahead holds its slot for its entity and queue, so no other
/// run of that queue for the entity can be enqueued until the task runs or someone
/// cancels it. Such a time is usually a typo.
const MAX_SCHEDULE_HORIZON_DAYS: i64 = 365;
const CAN_GET_ALL_TASKS_DETAILS_WAREHOUSE_PERMISSION: CatalogWarehouseAction =
    CatalogWarehouseAction::GetAllTasks;
const DEFAULT_ATTEMPTS: u16 = 5;

// -------------------- REQUEST/RESPONSE TYPES --------------------
#[derive(Debug, Serialize, PartialEq)]
#[cfg_attr(feature = "open-api", derive(utoipa::ToSchema))]
#[serde(rename_all = "kebab-case")]
pub struct WarehouseTaskInfo {
    /// Unique identifier for the task
    #[cfg_attr(feature = "open-api", schema(value_type = uuid::Uuid))]
    pub task_id: TaskId,
    /// Project ID associated with the task
    #[cfg_attr(feature = "open-api", schema(value_type = String))]
    pub project_id: ArcProjectId,
    /// Warehouse ID associated with the task
    #[cfg_attr(feature = "open-api", schema(value_type = uuid::Uuid))]
    pub warehouse_id: WarehouseId,
    /// Name of the queue processing this task
    #[cfg_attr(feature = "open-api", schema(value_type = String))]
    pub queue_name: TaskQueueName,
    /// Type of the sub-entity this task operates on. None if this is a warehouse-level task.
    pub entity: Option<WarehouseTaskEntityId>,
    /// Name of the entity this task operates on. None if this is a warehouse-level task.
    pub entity_name: Option<Vec<String>>,
    /// Current status of the task
    pub status: TaskStatus,
    /// When the latest attempt of the task is scheduled for
    pub scheduled_for: chrono::DateTime<chrono::Utc>,
    /// When the latest attempt of the task was picked up for processing by a worker.
    pub picked_up_at: Option<chrono::DateTime<chrono::Utc>>,
    /// Current attempt number
    pub attempt: i32,
    /// Last heartbeat timestamp for running tasks
    pub last_heartbeat_at: Option<chrono::DateTime<chrono::Utc>>,
    /// Progress of the task (0.0 to 1.0)
    pub progress: f32,
    /// Parent task ID if this is a sub-task
    #[cfg_attr(feature = "open-api", schema(value_type = Option<uuid::Uuid>))]
    pub parent_task_id: Option<TaskId>,
    /// When this task attempt was created
    pub created_at: chrono::DateTime<chrono::Utc>,
    /// When the task was last updated
    pub updated_at: Option<chrono::DateTime<chrono::Utc>>,
    /// How much worker capacity the task needs, in a unit its queue chooses; unset if the task
    /// has none.
    pub resource_demand: Option<i64>,
}

impl TryFrom<TaskInfo> for WarehouseTaskInfo {
    type Error = ErrorModel;

    fn try_from(value: TaskInfo) -> Result<Self, Self::Error> {
        let TaskInfo {
            task_metadata,
            queue_name,
            id,
            status,
            picked_up_at,
            last_heartbeat_at,
            progress,
            created_at,
            updated_at,
        } = value;

        let task_id = id.task_id;
        let attempt = id.attempt;

        let TaskMetadata {
            resource_demand,
            project_id,
            parent_task_id,
            scheduled_for,
            entity: scope,
            schedule_id: _,
        } = task_metadata;

        let (warehouse_id, sub_entity) = match scope {
            TaskEntity::Project => {
                return Err(ErrorModel::internal(
                    "Expected Warehouse task but received project task",
                    "EntityMetadataMissing",
                    None,
                ));
            }
            TaskEntity::Warehouse { warehouse_id } => (warehouse_id, None),
            TaskEntity::EntityInWarehouse {
                warehouse_id,
                entity_id,
                entity_name,
            } => (warehouse_id, Some((entity_id, entity_name))),
        };

        let (entity_id, entity_name) = match sub_entity {
            Some((entity_id, entity_name)) => (Some(entity_id), Some(entity_name)),
            None => (None, None),
        };

        Ok(WarehouseTaskInfo {
            task_id,
            warehouse_id,
            entity: entity_id,
            status,
            scheduled_for,
            picked_up_at,
            attempt,
            last_heartbeat_at,
            progress,
            parent_task_id,
            created_at,
            updated_at,
            entity_name,
            queue_name,
            project_id,
            resource_demand,
        })
    }
}

#[derive(Debug, Serialize, PartialEq)]
#[cfg_attr(feature = "open-api", derive(utoipa::ToSchema))]
#[serde(rename_all = "kebab-case")]
pub struct ProjectTaskInfo {
    /// Unique identifier for the task
    #[cfg_attr(feature = "open-api", schema(value_type = uuid::Uuid))]
    pub task_id: TaskId,
    /// Project ID associated with the task
    #[cfg_attr(feature = "open-api", schema(value_type = String))]
    pub project_id: ArcProjectId,
    /// Name of the queue processing this task
    #[cfg_attr(feature = "open-api", schema(value_type = String))]
    pub queue_name: TaskQueueName,
    /// Current status of the task
    pub status: TaskStatus,
    /// When the latest attempt of the task is scheduled for
    pub scheduled_for: chrono::DateTime<chrono::Utc>,
    /// When the latest attempt of the task was picked up for processing by a worker.
    pub picked_up_at: Option<chrono::DateTime<chrono::Utc>>,
    /// Current attempt number
    pub attempt: i32,
    /// Last heartbeat timestamp for running tasks
    pub last_heartbeat_at: Option<chrono::DateTime<chrono::Utc>>,
    /// Progress of the task (0.0 to 1.0)
    pub progress: f32,
    /// Parent task ID if this is a sub-task
    #[cfg_attr(feature = "open-api", schema(value_type = Option<uuid::Uuid>))]
    pub parent_task_id: Option<TaskId>,
    /// When this task attempt was created
    pub created_at: chrono::DateTime<chrono::Utc>,
    /// When the task was last updated
    pub updated_at: Option<chrono::DateTime<chrono::Utc>>,
    /// How much worker capacity the task needs, in a unit its queue chooses; unset if the task
    /// has none.
    pub resource_demand: Option<i64>,
}

impl TryFrom<TaskInfo> for ProjectTaskInfo {
    type Error = ErrorModel;

    fn try_from(value: TaskInfo) -> Result<Self, Self::Error> {
        // Validate that this is actually a project-scoped task
        if !matches!(value.task_metadata.entity, TaskEntity::Project) {
            return Err(ErrorModel::internal(
                "Expected Project task but received warehouse or entity task",
                "ProjectTaskExpected",
                None,
            ));
        }

        Ok(ProjectTaskInfo {
            task_id: value.task_id(),
            status: value.status(),
            scheduled_for: value.scheduled_for(),
            picked_up_at: value.picked_up_at(),
            attempt: value.attempt(),
            last_heartbeat_at: value.last_heartbeat_at(),
            progress: value.progress(),
            parent_task_id: value.parent_task_id(),
            created_at: value.created_at(),
            updated_at: value.updated_at(),
            project_id: value.task_metadata.project_id().clone(),
            resource_demand: value.task_metadata.resource_demand(),
            queue_name: value.queue_name,
        })
    }
}

#[derive(Debug, Serialize)]
#[cfg_attr(feature = "open-api", derive(utoipa::ToSchema))]
#[serde(rename_all = "kebab-case")]
pub struct GetTaskDetailsResponse {
    /// Most recent task information
    #[serde(flatten)]
    pub task: WarehouseTaskInfo,
    /// Task-specific data
    #[cfg_attr(feature = "open-api", schema(value_type = Object))]
    pub task_data: serde_json::Value,
    /// Execution details for the current attempt
    #[cfg_attr(feature = "open-api", schema(value_type = Option<Object>))]
    pub execution_details: Option<serde_json::Value>,
    /// Message for the current attempt: success result details if it
    /// succeeded, or the failure reason if it failed. `null` while the
    /// attempt is still running or scheduled.
    pub message: Option<String>,
    /// History of past attempts
    pub attempts: Vec<TaskAttempt>,
}

impl TryFrom<TaskDetails> for GetTaskDetailsResponse {
    type Error = ErrorModel;

    fn try_from(value: TaskDetails) -> Result<Self, Self::Error> {
        let TaskDetails {
            task,
            data,
            execution_details,
            attempts,
            message,
        } = value;

        Ok(Self {
            task: WarehouseTaskInfo::try_from(task)?,
            task_data: data,
            execution_details,
            message,
            attempts,
        })
    }
}

#[derive(Debug, Serialize)]
#[cfg_attr(feature = "open-api", derive(utoipa::ToSchema))]
#[serde(rename_all = "kebab-case")]
pub struct GetProjectTaskDetailsResponse {
    /// Most recent task information
    #[serde(flatten)]
    pub task: ProjectTaskInfo,
    /// Task-specific data
    #[cfg_attr(feature = "open-api", schema(value_type = Object))]
    pub task_data: serde_json::Value,
    /// Execution details for the current attempt
    #[cfg_attr(feature = "open-api", schema(value_type = Option<Object>))]
    pub execution_details: Option<serde_json::Value>,
    /// Message for the current attempt: success result details if it
    /// succeeded, or the failure reason if it failed. `null` while the
    /// attempt is still running or scheduled.
    pub message: Option<String>,
    /// History of past attempts
    pub attempts: Vec<TaskAttempt>,
}

impl IntoResponse for GetProjectTaskDetailsResponse {
    fn into_response(self) -> axum::response::Response {
        (http::StatusCode::OK, Json(self)).into_response()
    }
}

impl TryFrom<TaskDetails> for GetProjectTaskDetailsResponse {
    type Error = ErrorModel;

    fn try_from(value: TaskDetails) -> Result<Self, Self::Error> {
        let TaskDetails {
            task,
            data,
            execution_details,
            attempts,
            message,
        } = value;

        Ok(Self {
            task: ProjectTaskInfo::try_from(task)?,
            task_data: data,
            execution_details,
            message,
            attempts,
        })
    }
}

#[derive(Debug, Serialize, Deserialize)]
#[cfg_attr(feature = "open-api", derive(utoipa::ToSchema))]
#[serde(rename_all = "kebab-case")]
pub struct TaskAttempt {
    /// Attempt number
    pub attempt: i32,
    /// Status of this attempt
    pub status: TaskStatus,
    /// When this attempt was scheduled for
    pub scheduled_for: chrono::DateTime<chrono::Utc>,
    /// When this attempt started
    pub started_at: Option<chrono::DateTime<chrono::Utc>>,
    /// When this attempt last sent a heartbeat. Its start counts as one.
    pub last_heartbeat_at: Option<chrono::DateTime<chrono::Utc>>,
    /// How long this attempt took
    #[cfg_attr(feature = "open-api", schema(example = "PT1H30M45.5S"))]
    #[serde(with = "crate::utils::time_conversion::iso8601_option_duration_serde")]
    pub duration: Option<chrono::Duration>,
    /// Message associated with this attempt
    pub message: Option<String>,
    /// When this attempt was created
    pub created_at: chrono::DateTime<chrono::Utc>,
    /// Progress achieved in this attempt
    pub progress: f32,
    /// How much worker capacity this attempt needed, in a unit its queue chooses; unset if it
    /// had none.
    pub resource_demand: Option<i64>,
    /// Execution details for this attempt
    #[cfg_attr(feature = "open-api", schema(value_type = Option<Object>))]
    pub execution_details: Option<serde_json::Value>,
}

#[derive(Debug, Serialize, Deserialize, Clone, Copy, PartialEq, Eq)]
#[cfg_attr(feature = "open-api", derive(utoipa::ToSchema))]
#[serde(rename_all = "SCREAMING_SNAKE_CASE")]
pub enum TaskStatus {
    /// Task is currently being processed
    Running,
    /// Task is scheduled and waiting to be picked up after the `scheduled_for` time
    Scheduled,
    /// Stop signal has been sent to the task, but termination is not yet reported
    Stopping,
    /// Task has been cancelled. This is a final state. The task won't be retried.
    Cancelled,
    /// Task completed successfully. This is a final state.
    Success,
    /// Task failed. This is a final state.
    Failed,
}

impl From<TaskIntermediateStatus> for TaskStatus {
    fn from(value: TaskIntermediateStatus) -> Self {
        match value {
            TaskIntermediateStatus::Running => TaskStatus::Running,
            TaskIntermediateStatus::Scheduled => TaskStatus::Scheduled,
            TaskIntermediateStatus::ShouldStop => TaskStatus::Stopping,
        }
    }
}

impl From<TaskOutcome> for TaskStatus {
    fn from(value: TaskOutcome) -> Self {
        match value {
            TaskOutcome::Cancelled => TaskStatus::Cancelled,
            TaskOutcome::Success => TaskStatus::Success,
            TaskOutcome::Failed => TaskStatus::Failed,
        }
    }
}

impl TaskStatus {
    #[must_use]
    pub fn split(&self) -> (Option<TaskIntermediateStatus>, Option<TaskOutcome>) {
        match self {
            TaskStatus::Running => (Some(TaskIntermediateStatus::Running), None),
            TaskStatus::Scheduled => (Some(TaskIntermediateStatus::Scheduled), None),
            TaskStatus::Stopping => (Some(TaskIntermediateStatus::ShouldStop), None),
            TaskStatus::Cancelled => (None, Some(TaskOutcome::Cancelled)),
            TaskStatus::Success => (None, Some(TaskOutcome::Success)),
            TaskStatus::Failed => (None, Some(TaskOutcome::Failed)),
        }
    }
}

#[derive(Debug, Serialize)]
#[cfg_attr(feature = "open-api", derive(utoipa::ToSchema))]
#[serde(rename_all = "kebab-case")]
pub struct ListTasksResponse {
    /// List of tasks
    pub tasks: Vec<WarehouseTaskInfo>,
    /// Token for the next page of results
    pub next_page_token: Option<String>,
}

impl TryFrom<TaskList> for ListTasksResponse {
    type Error = ErrorModel;

    fn try_from(value: TaskList) -> Result<Self, Self::Error> {
        Ok(Self {
            tasks: value
                .tasks
                .into_iter()
                .map(WarehouseTaskInfo::try_from)
                .collect::<Result<Vec<_>, _>>()?,
            next_page_token: value.next_page_token,
        })
    }
}

impl IntoResponse for ListTasksResponse {
    fn into_response(self) -> axum::response::Response {
        (http::StatusCode::OK, Json(self)).into_response()
    }
}

#[derive(Debug, Serialize)]
#[cfg_attr(feature = "open-api", derive(utoipa::ToSchema))]
#[serde(rename_all = "kebab-case")]
pub struct ListProjectTasksResponse {
    /// List of tasks
    pub tasks: Vec<ProjectTaskInfo>,
    /// Token for the next page of results
    pub next_page_token: Option<String>,
}

impl IntoResponse for ListProjectTasksResponse {
    fn into_response(self) -> axum::response::Response {
        (http::StatusCode::OK, Json(self)).into_response()
    }
}

impl TryFrom<TaskList> for ListProjectTasksResponse {
    type Error = ErrorModel;

    fn try_from(value: TaskList) -> std::result::Result<Self, Self::Error> {
        Ok(Self {
            tasks: value
                .tasks
                .into_iter()
                .map(ProjectTaskInfo::try_from)
                .collect::<Result<Vec<_>, _>>()?,
            next_page_token: value.next_page_token,
        })
    }
}

impl_arc_into_response!(GetTaskDetailsResponse);

// -------------------- QUERY PARAMETERS --------------------
#[derive(Hash, Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[cfg_attr(feature = "open-api", derive(utoipa::ToSchema))]
#[serde(rename_all = "kebab-case", tag = "type")]
pub enum WarehouseTaskEntityFilter {
    /// Get tasks for a specific table
    #[serde(rename_all = "kebab-case")]
    Table {
        #[cfg_attr(feature = "open-api", schema(value_type = uuid::Uuid))]
        table_id: TableId,
    },
    /// Get tasks for a specific view
    #[serde(rename_all = "kebab-case")]
    View {
        #[cfg_attr(feature = "open-api", schema(value_type = uuid::Uuid))]
        view_id: ViewId,
    },
    /// Get tasks for a specific generic table
    #[serde(rename_all = "kebab-case")]
    GenericTable {
        #[cfg_attr(feature = "open-api", schema(value_type = uuid::Uuid))]
        generic_table_id: GenericTableId,
    },
    /// Get Warehouse-level tasks which are not associated with a specific entity
    /// inside the warehouse
    Warehouse,
}

#[derive(Clone, Debug, Deserialize, Default, typed_builder::TypedBuilder)]
#[cfg_attr(feature = "open-api", derive(utoipa::ToSchema))]
#[serde(rename_all = "kebab-case")]
pub struct ListTasksRequest {
    /// Filter by task status
    #[serde(default)]
    #[builder(default)]
    pub status: Option<Vec<TaskStatus>>,
    /// Filter by one or more queue names
    #[serde(default)]
    #[cfg_attr(feature = "open-api", schema(value_type = Option<Vec<String>>))]
    #[builder(default)]
    pub queue_name: Option<Vec<TaskQueueName>>,
    /// Filter by specific entity
    #[serde(default)]
    #[builder(default)]
    pub entities: Option<Vec<WarehouseTaskEntityFilter>>,
    /// Filter tasks created after this timestamp
    #[serde(default)]
    #[builder(default)]
    #[cfg_attr(feature = "open-api", schema(example = "2025-12-31T23:59:59Z"))]
    pub created_after: Option<chrono::DateTime<chrono::Utc>>,
    /// Filter tasks created before this timestamp
    #[serde(default)]
    #[builder(default)]
    #[cfg_attr(feature = "open-api", schema(example = "2025-12-31T23:59:59Z"))]
    pub created_before: Option<chrono::DateTime<chrono::Utc>>,
    /// Only list the tasks whose parent is this task. Older servers ignore it and list all tasks;
    /// a client that depends on it checks `parent-task-id` of each returned task.
    #[serde(default)]
    #[builder(default)]
    #[cfg_attr(feature = "open-api", schema(value_type = Option<uuid::Uuid>))]
    pub parent_task_id: Option<TaskId>,
    /// Next page token, re-use the same request as for the original request,
    /// but set this to the `next_page_token` from the previous response.
    /// Stop iterating when no more items are returned in a page.
    #[serde(default)]
    #[builder(default)]
    pub page_token: Option<String>,
    /// Number of results per page
    #[serde(default)]
    #[builder(default)]
    pub page_size: Option<i64>,
}

impl From<ListProjectTasksRequest> for ListTasksRequest {
    fn from(value: ListProjectTasksRequest) -> Self {
        Self {
            status: value.status,
            queue_name: value.queue_name,
            entities: None,
            created_after: value.created_after,
            created_before: value.created_before,
            parent_task_id: value.parent_task_id,
            page_token: value.page_token,
            page_size: value.page_size,
        }
    }
}

#[derive(Debug, Deserialize, Default, typed_builder::TypedBuilder)]
#[cfg_attr(feature = "open-api", derive(utoipa::ToSchema))]
#[serde(rename_all = "kebab-case")]
pub struct ListProjectTasksRequest {
    /// Filter by task status
    #[serde(default)]
    #[builder(default)]
    pub status: Option<Vec<TaskStatus>>,
    /// Filter by one or more queue names
    #[serde(default)]
    #[cfg_attr(feature = "open-api", schema(value_type = Option<Vec<String>>))]
    #[builder(default)]
    pub queue_name: Option<Vec<TaskQueueName>>,
    /// Filter tasks created after this timestamp
    #[serde(default)]
    #[builder(default)]
    #[cfg_attr(feature = "open-api", schema(example = "2025-12-31T23:59:59Z"))]
    pub created_after: Option<chrono::DateTime<chrono::Utc>>,
    /// Filter tasks created before this timestamp
    #[serde(default)]
    #[builder(default)]
    #[cfg_attr(feature = "open-api", schema(example = "2025-12-31T23:59:59Z"))]
    pub created_before: Option<chrono::DateTime<chrono::Utc>>,
    /// Only list the tasks whose parent is this task. Older servers ignore it and list all tasks;
    /// a client that depends on it checks `parent-task-id` of each returned task.
    #[serde(default)]
    #[builder(default)]
    #[cfg_attr(feature = "open-api", schema(value_type = Option<uuid::Uuid>))]
    pub parent_task_id: Option<TaskId>,
    /// Next page token, re-use the same request as for the original request,
    /// but set this to the `next_page_token` from the previous response.
    /// Stop iterating when no more items are returned in a page.
    #[serde(default)]
    #[builder(default)]
    pub page_token: Option<String>,
    /// Number of results per page
    #[serde(default)]
    #[builder(default)]
    pub page_size: Option<i64>,
}

#[derive(Debug, Deserialize)]
#[cfg_attr(feature = "open-api", derive(utoipa::IntoParams))]
#[serde(rename_all = "camelCase")]
pub struct GetTaskDetailsQuery {
    /// Number of attempts to retrieve (default: 5)
    #[cfg_attr(feature = "open-api", param(default = 5))]
    pub num_attempts: Option<u16>,
}

// -------------------- CONTROL REQUESTS --------------------

#[derive(Debug, Deserialize, Serialize, PartialEq)]
#[cfg_attr(feature = "open-api", derive(utoipa::ToSchema))]
#[serde(rename_all = "kebab-case")]
pub struct ControlTasksRequest {
    /// The action to perform on the task
    pub action: ControlTaskAction,
    /// Tasks to apply the action to
    #[cfg_attr(feature = "open-api", schema(value_type = Vec<uuid::Uuid>))]
    pub task_ids: Vec<TaskId>,
}

#[derive(Debug, Deserialize, Serialize, PartialEq)]
#[cfg_attr(feature = "open-api", derive(utoipa::ToSchema))]
#[serde(rename_all = "kebab-case", tag = "action-type")]
pub enum ControlTaskAction {
    /// Stop the task gracefully. The task will be retried. An attempt that does not stop before
    /// its heartbeat times out counts as failed; after its last try, the task fails.
    Stop,
    /// Cancel the task permanently. The task is not retried.
    Cancel,
    /// Run the task immediately, moving the `scheduled_for` time to now.
    /// Affects only tasks in `Scheduled` or `Stopping` state.
    RunNow,
    /// Run the task at the specified time, moving the `scheduled_for` time to the provided timestamp.
    /// Affects only tasks in `Scheduled` or `Stopping` state.
    /// Timestamps must be in RFC 3339 format.
    /// A `run-at` that would move a task to a later time in the future fails with
    /// `400 TaskCannotBeMovedLater` if the task's queue has no schedule endpoint or is not known to
    /// this server, and otherwise with `400 ScheduledForTooFarInFuture` if the time is more than
    /// 365 days in the future. No task of the request moves then. If several tasks are refused,
    /// the error names the first of them in `task-ids`.
    #[serde(rename_all = "kebab-case")]
    RunAt {
        /// The time to run the task at
        #[cfg_attr(feature = "open-api", schema(example = "2025-12-31T23:59:59Z"))]
        #[serde(alias = "scheduled_for")]
        scheduled_for: chrono::DateTime<chrono::Utc>,
    },
}

// -------------------- SERVICE TRAIT --------------------
impl<C: CatalogStore, A: Authorizer + Clone, S: SecretStore> Service<C, A, S>
    for ApiServer<C, A, S>
{
}

#[async_trait::async_trait]
pub trait Service<C: CatalogStore, A: Authorizer, S: SecretStore> {
    /// List tasks with optional filtering
    async fn list_tasks(
        warehouse_id: WarehouseId,
        query: ListTasksRequest,
        context: ApiContext<State<A, C, S>>,
        request_metadata: RequestMetadata,
    ) -> Result<ListTasksResponse> {
        if let Some(entities) = &query.entities {
            if entities.len() > 100 {
                return Err(ErrorModel::bad_request(
                    "Cannot filter by more than 100 entities at once.",
                    "TooManyEntities",
                    None,
                )
                .into());
            }
            if entities.is_empty() {
                return Ok(ListTasksResponse {
                    tasks: vec![],
                    next_page_token: None,
                });
            }
        }

        if let Some(queue_names) = &query.queue_name {
            if queue_names.len() > 100 {
                return Err(ErrorModel::bad_request(
                    "Cannot filter by more than 100 queue names at once.",
                    "TooManyQueueNames",
                    None,
                )
                .into());
            }
            if queue_names.is_empty() {
                return Ok(ListTasksResponse {
                    tasks: vec![],
                    next_page_token: None,
                });
            }
        }

        // -------------------- AUTHZ --------------------
        let events = context.v1_state.events.clone();
        let event_ctx =
            APIEventContext::for_warehouse(request_metadata.into(), events, warehouse_id, query);
        let authz_result = authorize_list_tasks(
            &context.v1_state,
            &event_ctx.deciding().required(),
            warehouse_id,
            event_ctx.action().entities.as_ref(),
        )
        .await;

        let (event_ctx, warehouse) = event_ctx.record_decided(authz_result)?;

        let event_ctx = Arc::new(event_ctx.resolve(warehouse));

        // -------------------- Business Logic --------------------
        let project_id = event_ctx.resolved().project_id.clone();
        let filter = TaskFilter::WarehouseId {
            warehouse_id,
            project_id,
        };
        let mut t = C::Transaction::begin_read(context.v1_state.catalog).await?;
        let tasks = C::list_tasks(&filter, event_ctx.action(), t.transaction()).await?;
        t.commit().await?;
        Ok(ListTasksResponse::try_from(tasks)?)
    }

    /// Get detailed information about a specific task including attempt history
    async fn get_task_details(
        warehouse_id: WarehouseId,
        task_id: TaskId,
        query: GetTaskDetailsQuery,
        context: ApiContext<State<A, C, S>>,
        request_metadata: RequestMetadata,
    ) -> Result<Arc<GetTaskDetailsResponse>> {
        // -------------------- AUTHZ --------------------
        let event_ctx = APIEventContext::for_task(
            Arc::new(request_metadata),
            context.v1_state.events.clone(),
            warehouse_id,
            task_id,
            GetTaskDetailsAction {},
        );

        let authz_result = check_get_task_details_authorization(
            &context.v1_state,
            &query,
            &event_ctx,
            warehouse_id,
        )
        .await;

        let (event_ctx, task_details) = event_ctx.record_decided(authz_result)?;
        let event_ctx = Arc::new(event_ctx.resolve(task_details));

        Ok(event_ctx.resolved().clone())
    }

    /// Control a task (stop or cancel)
    async fn control_tasks(
        warehouse_id: WarehouseId,
        query: ControlTasksRequest,
        context: ApiContext<State<A, C, S>>,
        request_metadata: RequestMetadata,
    ) -> Result<()> {
        if query.task_ids.is_empty() {
            return Ok(());
        }
        validate_control_tasks_request(&query)?;

        // -------------------- AUTHZ --------------------
        let event_ctx = APIEventContext::for_warehouse(
            Arc::new(request_metadata),
            context.v1_state.events.clone(),
            warehouse_id,
            query,
        );

        let authz_result = check_control_tasks_authorization(
            &context.v1_state,
            &event_ctx.deciding().required(),
            event_ctx.action(),
            *event_ctx.user_provided_entity(),
        )
        .await;
        let authorizer = context.v1_state.authz;
        let catalog_state = context.v1_state.catalog;

        let (event_ctx, (warehouse, tabular_expiration_entities)) =
            event_ctx.record_decided(authz_result)?;
        // Running a soft-deletion task early hard-deletes its tabular before the window ends,
        // whatever task permissions the caller holds.
        if matches!(
            event_ctx.action().action,
            ControlTaskAction::RunNow | ControlTaskAction::RunAt { .. }
        ) && !tabular_expiration_entities.is_empty()
            && warehouse.warehouse().tabular_delete_profile.is_soft()
        {
            authorize_soft_deletion_skip(
                &authorizer,
                event_ctx.request_metadata_arc(),
                event_ctx.dispatcher().clone(),
                &warehouse,
            )
            .await?;
        }

        let event_ctx = Arc::new(event_ctx.resolve(tabular_expiration_entities));

        // -------------------- Business Logic --------------------
        let ControlTasksRequest { action, task_ids } = event_ctx.action();
        let mut t = C::Transaction::begin_write(catalog_state).await?;
        let undropped = if *action == ControlTaskAction::Cancel && !event_ctx.resolved().is_empty()
        {
            C::clear_tabular_deleted_at_for_tasks(
                event_ctx.resolved(),
                task_ids,
                warehouse_id,
                t.transaction(),
            )
            .await.map_err(|e| e.append_detail("Some of the specified tasks are tabular expiration / soft-deletion tasks that require Table undrop."))?
        } else {
            Vec::new()
        };
        apply_control_task_action::<C>(
            &context.v1_state.registered_task_queues,
            action,
            task_ids,
            t.transaction(),
        )
        .await?;
        t.commit().await?;

        if !undropped.is_empty() {
            event_ctx.emit_tabular_undropped_by_task_cancel(
                warehouse.into_warehouse(),
                Arc::new(
                    undropped
                        .into_iter()
                        .map(ViewOrTableDeletionInfo::into_table_or_view_info)
                        .collect(),
                ),
            );
        }

        Ok(())
    }

    /// Schedule a task on a queue for a specific entity.
    ///
    /// Only queues registered with `UserScheduling::Enabled` are accepted;
    /// others return `400 QueueNotUserSchedulable`. Per-queue eligibility
    /// (`check_schedule_eligibility`) decides which entity types and
    /// configurations the queue accepts. `AuthZ` mirrors `control_tasks`:
    /// per-entity `ControlTasks` with a warehouse-level `ControlAllTasks`
    /// bypass.
    async fn schedule_task(
        warehouse_id: WarehouseId,
        queue_name: &TaskQueueName,
        request: crate::api::management::v1::task_queue::ScheduleTaskRequest,
        context: ApiContext<State<A, C, S>>,
        request_metadata: RequestMetadata,
    ) -> Result<crate::api::management::v1::task_queue::ScheduleTaskResponse> {
        // Pure validation runs *before* AuthZ on purpose: the scheduled-for
        // clamp neither references catalog state nor depends on caller
        // identity. The error it emits (`ScheduledForTooFarInFuture`) carries
        // no info an unauthenticated caller couldn't already infer from the
        // published API spec, so failing fast here is safe and saves a DB
        // roundtrip on obviously-malformed requests.
        validate_schedule_request_static_checks(&request, chrono::Utc::now())?;

        // -------------------- AUTHZ + AUDIT --------------------
        let mut event_ctx = APIEventContext::for_warehouse(
            Arc::new(request_metadata),
            context.v1_state.events.clone(),
            warehouse_id,
            request.clone(),
        );
        // Path-encoded queue and the requested entity aren't part of the
        // `schedule_task` action descriptor, so stamp them into the audit
        // payload directly. Both authz-success and authz-failure events
        // surface this context.
        event_ctx.push_extra_context(HandlerContextKey::QueueName(queue_name.to_string()));
        event_ctx.push_extra_context(HandlerContextKey::EntityId(
            event_ctx.action().entity.as_uuid().to_string(),
        ));

        let authz_result = check_schedule_task_authorization(
            &context.v1_state,
            &event_ctx.deciding().required(),
            warehouse_id,
            event_ctx.action().entity,
        )
        .await;

        let (event_ctx, (warehouse, tabular_info)) = event_ctx.record_decided(authz_result)?;
        let event_ctx = event_ctx.resolve(warehouse.clone());

        // -------------------- Business Logic --------------------
        let entity_name = tabular_info
            .canonical_tabular_ident()
            .clone()
            .into_name_parts();
        let entity_id = match &tabular_info {
            ViewOrTableInfo::Table(t) => WarehouseTaskEntityId::Table {
                table_id: t.tabular_id,
            },
            ViewOrTableInfo::View(v) => WarehouseTaskEntityId::View {
                view_id: v.tabular_id,
            },
            ViewOrTableInfo::GenericTable(g) => WarehouseTaskEntityId::GenericTable {
                generic_table_id: g.tabular_id,
            },
        };
        let entity_properties = crate::service::AuthZTabularInfo::properties(&tabular_info).clone();
        let project_id = event_ctx.resolved().project_id.clone();

        crate::api::management::v1::task_queue::schedule_task::<C, A, S>(
            project_id,
            warehouse_id,
            queue_name,
            entity_id,
            entity_name,
            entity_properties,
            request,
            context,
        )
        .await
    }

    async fn list_project_tasks(
        query: ListProjectTasksRequest,
        context: ApiContext<State<A, C, S>>,
        request_metadata: RequestMetadata,
    ) -> Result<ListProjectTasksResponse> {
        let authorizer = context.v1_state.authz;

        let query = ListTasksRequest::from(query);

        // -------------------- AUTHZ --------------------
        let project_id = request_metadata.require_project_id(None)?;
        let event_ctx = APIEventContext::for_project_arc(
            request_metadata.clone().into(),
            context.v1_state.events,
            project_id.clone(),
            Arc::new(CatalogProjectAction::GetProjectTasks),
        );

        let authz_result = authorizer
            .require_project_action(
                &event_ctx.deciding(),
                &project_id,
                event_ctx.action().clone(),
            )
            .await;

        let (event_ctx, ()) = event_ctx.record_decided(authz_result)?;

        // -------------------- Business Logic --------------------
        let project_id = event_ctx.user_provided_entity_arc();
        let filter = TaskFilter::ProjectId {
            project_id,
            include_sub_tasks: false, // Not yet implemented, so hardcoded here
        };
        let mut t = C::Transaction::begin_read(context.v1_state.catalog).await?;
        let tasks = C::list_tasks(&filter, &query, t.transaction()).await?;
        t.commit().await?;
        Ok(ListProjectTasksResponse::try_from(tasks)?)
    }

    async fn get_project_task_details(
        task_id: TaskId,
        query: GetTaskDetailsQuery,
        context: ApiContext<State<A, C, S>>,
        request_metadata: RequestMetadata,
    ) -> Result<GetProjectTaskDetailsResponse> {
        let authorizer = context.v1_state.authz;

        // -------------------- AUTHZ --------------------
        let project_id = request_metadata.require_project_id(None)?;

        let event_ctx = APIEventContext::for_project_arc(
            request_metadata.clone().into(),
            context.v1_state.events,
            project_id.clone(),
            Arc::new(CatalogProjectAction::GetProjectTasks),
        );

        let authz_result = authorizer
            .require_project_action(
                &event_ctx.deciding(),
                &project_id,
                event_ctx.action().clone(),
            )
            .await;
        let (event_ctx, ()) = event_ctx.record_decided(authz_result)?;

        // -------------------- Business Logic --------------------
        let project_id = event_ctx.user_provided_entity_arc();
        let num_attempts = query.num_attempts.unwrap_or(DEFAULT_ATTEMPTS);
        let r = C::get_task_details(
            task_id,
            TaskDetailsScope::Project { project_id },
            num_attempts,
            context.v1_state.catalog.clone(),
        )
        .await?;

        let task_details = r.ok_or_else(|| {
            ErrorModel::not_found(
                format!("Task with id {task_id} not found"),
                "TaskNotFound",
                None,
            )
        })?;

        Ok(GetProjectTaskDetailsResponse::try_from(task_details)?)
    }

    async fn control_project_tasks(
        query: ControlTasksRequest,
        context: ApiContext<State<A, C, S>>,
        request_metadata: RequestMetadata,
    ) -> Result<()> {
        if query.task_ids.is_empty() {
            return Ok(());
        }
        validate_control_tasks_request(&query)?;

        // -------------------- AUTHZ --------------------
        let project_id = request_metadata.require_project_id(None)?;

        let event_ctx = APIEventContext::for_project_arc(
            request_metadata.clone().into(),
            context.v1_state.events,
            project_id.clone(),
            Arc::new(CatalogProjectAction::ControlProjectTasks),
        );

        let authorizer = context.v1_state.authz;

        let authz_result = authorizer
            .require_project_action(
                &event_ctx.deciding(),
                &project_id,
                event_ctx.action().clone(),
            )
            .await;

        let (event_ctx, ()) = event_ctx.record_decided(authz_result)?;

        let project_id = event_ctx.user_provided_entity_arc();

        // If some tasks are not part of this project, this will return an error.
        C::resolve_required_tasks(
            TaskResolveScope::Project { project_id },
            &query.task_ids,
            context.v1_state.catalog.clone(),
        )
        .await?;

        // -------------------- Business Logic --------------------
        let mut t = C::Transaction::begin_write(context.v1_state.catalog).await?;
        apply_control_task_action::<C>(
            &context.v1_state.registered_task_queues,
            &query.action,
            &query.task_ids,
            t.transaction(),
        )
        .await?;
        t.commit().await?;

        Ok(())
    }
}

async fn authorize_list_tasks<A: Authorizer + Clone, C: CatalogStore, S: SecretStore>(
    state: &State<A, C, S>,
    deciding: &DecidingRequest<'_>,
    warehouse_id: WarehouseId,
    entities: Option<&Vec<WarehouseTaskEntityFilter>>,
) -> Result<ArcResolvedWarehouse, AuthZError> {
    let authorizer = &state.authz;
    let warehouse = resolve_warehouse_by_id(
        state,
        CachePolicy::Use,
        WarehouseStatus::active(),
        warehouse_id,
    )
    .await?;
    // With a filter, its first tabular is the deepest object the request names.
    let first_tabular = entities.and_then(|entities| match entities.first()? {
        WarehouseTaskEntityFilter::Table { table_id } => Some(TabularId::from(*table_id)),
        WarehouseTaskEntityFilter::View { view_id } => Some(TabularId::from(*view_id)),
        WarehouseTaskEntityFilter::GenericTable { generic_table_id } => {
            Some(TabularId::GenericTable(*generic_table_id))
        }
        WarehouseTaskEntityFilter::Warehouse => None,
    });
    let below = first_tabular.map(|tabular| ObjectBelowWarehouse::Tabular(tabular.into()));
    // A task that belongs to no single tabular needs `ListEverything`.
    let names_only_tabulars = entities.is_some_and(|entities| {
        entities
            .iter()
            .all(|entity| !matches!(entity, WarehouseTaskEntityFilter::Warehouse))
    });
    let (warehouse, [can_list_everything]) = authorizer
        .require_warehouse_actions_and_decide(
            deciding,
            warehouse,
            below,
            &[CatalogWarehouseAction::Use],
            [CatalogWarehouseAction::ListEverything],
        )
        .await?;

    if can_list_everything {
        return Ok(warehouse.into_warehouse());
    }

    if !names_only_tabulars {
        deciding.refused_by_extra(&CatalogWarehouseAction::ListEverything);
    }
    let Some(entities) = entities else {
        return Err(
            RequireWarehouseActionError::from(AuthZCannotListAllTasks::new(warehouse_id)).into(),
        );
    };

    let tabular_ids = entities
        .iter()
        .map(|entity| match entity {
            WarehouseTaskEntityFilter::Table { table_id } => Ok(TabularId::from(*table_id)),
            WarehouseTaskEntityFilter::View { view_id } => Ok(TabularId::from(*view_id)),
            WarehouseTaskEntityFilter::GenericTable { generic_table_id } => {
                Ok(TabularId::GenericTable(*generic_table_id))
            }
            WarehouseTaskEntityFilter::Warehouse => Err(RequireWarehouseActionError::from(
                AuthZCannotListAllTasks::new(warehouse_id),
            )),
        })
        .collect::<Result<Vec<_>, _>>()?;

    let tabulars = resolve_tabular_batch_by_id_in_warehouse(
        state,
        &warehouse,
        &tabular_ids,
        TabularListFlags::all(),
    )
    .await?;
    authorizer
        .require_tabular_actions(
            deciding,
            tabulars,
            GET_TASK_PERMISSION_TABLE,
            GET_TASK_PERMISSION_VIEW,
            GET_TASK_PERMISSION_GENERIC_TABLE,
        )
        .await?;

    Ok(warehouse.into_warehouse())
}
async fn check_get_task_details_authorization<
    A: Authorizer + Clone,
    C: CatalogStore,
    S: SecretStore,
>(
    state: &State<A, C, S>,
    query: &GetTaskDetailsQuery,
    event_ctx: &APIEventContext<UserProvidedTask, Unresolved, GetTaskDetailsAction>,
    warehouse_id: WarehouseId,
) -> Result<Arc<GetTaskDetailsResponse>, AuthZError> {
    let authorizer = &state.authz;
    let catalog_state = state.catalog.clone();
    let task_id = event_ctx.user_provided_entity().task_id;
    let deciding = event_ctx.deciding().required();
    let warehouse = resolve_warehouse_by_id(
        state,
        CachePolicy::Use,
        WarehouseStatus::active(),
        warehouse_id,
    )
    .await?;
    // The task is the deepest object the request names.
    let (warehouse, [authz_get_all_warehouse]) = authorizer
        .require_warehouse_actions_and_decide(
            &deciding,
            warehouse,
            Some(ObjectBelowWarehouse::Task(task_id)),
            &[CatalogWarehouseAction::Use],
            [CAN_GET_ALL_TASKS_DETAILS_WAREHOUSE_PERMISSION],
        )
        .await?;
    let warehouse = warehouse.into_warehouse();
    // -------------------- Business Logic --------------------
    let num_attempts = query.num_attempts.unwrap_or(DEFAULT_ATTEMPTS);
    let project_id = warehouse.project_id.clone();
    // Without `GetAllTasks`, a task is authorized through the tabular holding its id now,
    // so the task of an earlier tabular with that id is left out.
    let scope = if authz_get_all_warehouse {
        TaskDetailsScope::Warehouse {
            project_id,
            warehouse_id,
        }
    } else {
        TaskDetailsScope::WarehouseCurrentTabulars {
            project_id,
            warehouse_id,
        }
    };
    let r = C::get_task_details(task_id, scope, num_attempts, catalog_state.clone()).await?;
    let task_details = r.ok_or_else(|| TaskNotFoundError {
        task_id,
        stack: Vec::new(),
    })?;

    let task_details = GetTaskDetailsResponse::try_from(task_details)
        .map_err(|_| NoWarehouseTaskError { stack: Vec::new() })?;

    if !authz_get_all_warehouse {
        if task_details.task.entity.is_none() {
            deciding.refused_by_extra(&CAN_GET_ALL_TASKS_DETAILS_WAREHOUSE_PERMISSION);
        }
        authorize_get_task_details(state, &deciding, &warehouse, task_id, &task_details).await?;
    }

    Ok(task_details.into())
}

/// Requires the get-task permission on the tabular of the task `task_id`. A tabular that is
/// missing or hidden answers "task not found".
async fn authorize_get_task_details<A: Authorizer + Clone, C: CatalogStore, S: SecretStore>(
    state: &State<A, C, S>,
    deciding: &DecidingRequest<'_>,
    warehouse: &ResolvedWarehouse,
    task_id: TaskId,
    details: &GetTaskDetailsResponse,
) -> Result<(), AuthZError> {
    let warehouse_id = warehouse.warehouse_id;
    let Some(sub_entity) = &details.task.entity else {
        // Warehouse permission already checked before calling this function
        return Err(AuthZWarehouseActionForbidden::new(
            warehouse_id,
            &CAN_GET_ALL_TASKS_DETAILS_WAREHOUSE_PERMISSION,
        )
        .into());
    };
    let flags = TabularListFlags::all();
    match sub_entity {
        WarehouseTaskEntityId::Table { table_id } => {
            let table =
                resolve_table_by_id(state, CachePolicy::Use, warehouse_id, *table_id, flags)
                    .await?;
            let decided = state
                .authz
                .require_table_action(deciding, table, GET_TASK_PERMISSION_TABLE)
                .await
                .map_err(|e| answer_for_task(task_id, e.into(), EntityType::Table));
            decided?;
        }
        WarehouseTaskEntityId::View { view_id } => {
            let view =
                resolve_view_by_id(state, CachePolicy::Use, warehouse_id, *view_id, flags).await?;
            let decided = state
                .authz
                .require_view_action(deciding, view, GET_TASK_PERMISSION_VIEW)
                .await
                .map_err(|e| answer_for_task(task_id, e.into(), EntityType::View));
            decided?;
        }
        WarehouseTaskEntityId::GenericTable { generic_table_id } => {
            let generic_table = resolve_generic_table_by_id(
                state,
                CachePolicy::Use,
                warehouse_id,
                *generic_table_id,
                flags,
            )
            .await?;
            let decided = state
                .authz
                .require_generic_table_action(
                    deciding,
                    generic_table,
                    GET_TASK_PERMISSION_GENERIC_TABLE,
                )
                .await
                .map_err(|e| answer_for_task(task_id, e.into(), EntityType::GenericTable));
            decided?;
        }
    }
    Ok(())
}

/// Requires `ControlTasks` on the tabular of each of `task_ids`, in the order of the request.
/// The first task that is missing, or whose tabular is missing or hidden, answers "task not
/// found", before any refused one. A task of the warehouse itself needs the permission on the
/// warehouse.
async fn authorize_control_tasks<A: Authorizer + Clone, C: CatalogStore, S: SecretStore>(
    state: &State<A, C, S>,
    deciding: &DecidingRequest<'_>,
    warehouse: &WarehouseDecisionScope,
    task_ids: &[TaskId],
    resolved_tasks: &HashMap<TaskId, Arc<ResolvedTask>>,
) -> Result<(), AuthZError> {
    let mut tabular_ids = Vec::new();
    let mut tasks = Vec::with_capacity(task_ids.len());
    for task_id in task_ids {
        let tabular_id = match resolved_tasks.get(task_id).map(|task| &task.entity) {
            None => {
                tasks.push(RequestedTask::Missing(*task_id));
                continue;
            }
            Some(ResolvedTaskEntity::Table(tabular)) => TabularId::Table(tabular.table_id),
            Some(ResolvedTaskEntity::View(tabular)) => TabularId::View(tabular.view_id),
            Some(ResolvedTaskEntity::GenericTable(tabular)) => {
                TabularId::GenericTable(tabular.generic_table_id)
            }
            Some(ResolvedTaskEntity::Warehouse(warehouse_id)) => {
                let refusal = AuthZWarehouseActionForbidden::new(
                    *warehouse_id,
                    &CONTROL_TASK_WAREHOUSE_PERMISSION,
                );
                tasks.push(RequestedTask::Refused(refusal.into()));
                continue;
            }
            Some(ResolvedTaskEntity::Project) => {
                return Err(AuthZError::ProjectIdMissing(ProjectIdMissing));
            }
        };
        tabular_ids.push(tabular_id);
        tasks.push(RequestedTask::OfTabular(*task_id));
    }

    let tabulars = resolve_tabular_batch_by_id_in_warehouse(
        state,
        warehouse,
        &tabular_ids,
        TabularListFlags::all(),
    )
    .await?;
    state
        .authz
        .require_tabular_actions_for_tasks(
            deciding,
            tabulars,
            tasks,
            CONTROL_TASK_PERMISSION_TABLE,
            CONTROL_TASK_PERMISSION_VIEW,
            CONTROL_TASK_PERMISSION_GENERIC_TABLE,
        )
        .await
}

/// The soft-deletion tasks of `tasks`, each with the tabular it would delete.
fn soft_deletion_tasks_of(tasks: &[&Arc<ResolvedTask>]) -> Vec<(TaskId, TabularId)> {
    tasks
        .iter()
        // Match the current name and the pre-rename alias so cancelling a
        // soft-deletion task enqueued before the rename still triggers the
        // tabular undrop (clear `deleted_at`).
        .filter(|task| {
            task.queue_name == *SOFT_DELETION_QUEUE_NAME
                || task.queue_name == *SOFT_DELETION_LEGACY_QUEUE_NAME
        })
        .filter_map(|task| {
            let tabular_id = match &task.entity {
                ResolvedTaskEntity::Table(t) => TabularId::Table(t.table_id),
                ResolvedTaskEntity::View(v) => TabularId::View(v.view_id),
                ResolvedTaskEntity::GenericTable(g) => TabularId::GenericTable(g.generic_table_id),
                // Project not returned due to scope
                ResolvedTaskEntity::Warehouse(_) | ResolvedTaskEntity::Project => return None,
            };
            Some((task.task_id, tabular_id))
        })
        .collect()
}

/// Returns the warehouse and the tabulars of the soft-deletion tasks of the request.
async fn check_control_tasks_authorization<
    A: Authorizer + Clone,
    C: CatalogStore,
    S: SecretStore,
>(
    state: &State<A, C, S>,
    deciding: &DecidingRequest<'_>,
    query: &ControlTasksRequest,
    warehouse_id: WarehouseId,
) -> Result<(WarehouseDecisionScope, Vec<TabularId>), AuthZError> {
    let authorizer = &state.authz;
    let warehouse = resolve_warehouse_by_id(
        state,
        CachePolicy::Skip,
        WarehouseStatus::active(),
        warehouse_id,
    )
    .await?;
    // The tasks are the deepest objects the request names: the first answers for the
    // warehouse.
    let below = query
        .task_ids
        .first()
        .map(|task_id| ObjectBelowWarehouse::Task(*task_id));
    let (warehouse, [authz_control_all]) = authorizer
        .require_warehouse_actions_and_decide(
            deciding,
            warehouse,
            below,
            &[CatalogWarehouseAction::Use],
            [CONTROL_TASK_WAREHOUSE_PERMISSION],
        )
        .await?;

    let project_id = warehouse.warehouse().project_id.clone();

    // A task that is not part of this warehouse is missing from the map.
    let resolved_tasks = C::resolve_tasks(
        TaskResolveScope::Warehouse {
            project_id,
            warehouse_id: Some(warehouse_id),
        },
        &query.task_ids,
        state.catalog.clone(),
    )
    .await?;
    let tasks = query
        .task_ids
        .iter()
        .filter_map(|task_id| resolved_tasks.get(task_id))
        .collect_vec();

    let soft_deletion_tasks = soft_deletion_tasks_of(&tasks);
    let tabular_expiration_entities = soft_deletion_tasks
        .iter()
        .map(|(_, tabular_id)| *tabular_id)
        .collect_vec();
    if authz_control_all {
        // A permission on every task of the warehouse: only a missing task answers.
        let missing = query
            .task_ids
            .iter()
            .find(|id| !resolved_tasks.contains_key(id));
        if let Some(task_id) = missing {
            let reason = AuthorizationFailureReason::ResourceNotFound;
            let refusal =
                RefusalAnsweredAsNotFound::task_not_found(*task_id, reason, EntityType::Task);
            return Err(refusal.into());
        }
    } else {
        let decided = authorize_control_tasks(
            state,
            deciding,
            &warehouse,
            &query.task_ids,
            &resolved_tasks,
        )
        .await;
        let refused = decided
            .as_ref()
            .err()
            .map(AuthorizationFailureSource::to_failure_reason);
        let of_warehouse =
            |task: &&Arc<ResolvedTask>| matches!(task.entity, ResolvedTaskEntity::Warehouse(_));
        if refused == Some(AuthorizationFailureReason::ActionForbidden)
            && tasks.iter().copied().any(|task| of_warehouse(&task))
        {
            deciding.refused_by_extra(&CONTROL_TASK_WAREHOUSE_PERMISSION);
        }
        decided?;
    }
    // Cancelling a soft-deletion task undrops its tabular, so it needs `undrop` on it,
    // whatever task permissions the caller holds.
    if query.action == ControlTaskAction::Cancel && !soft_deletion_tasks.is_empty() {
        require_undrop_for_task_cancel(state, &warehouse, &soft_deletion_tasks, deciding).await?;
    }
    Ok((warehouse, tabular_expiration_entities))
}

/// Checks a control request before authorization.
fn validate_control_tasks_request(query: &ControlTasksRequest) -> Result<()> {
    if query.task_ids.len() > 100 {
        return Err(ErrorModel::bad_request(
            "Cannot control more than 100 tasks at once.",
            "TooManyTasks",
            None,
        )
        .into());
    }

    // Each task id may only appear once
    let unique_task_ids: HashSet<TaskId> = query.task_ids.iter().copied().collect();
    if unique_task_ids.len() != query.task_ids.len() {
        return Err(ErrorModel::bad_request(
            "Duplicate task IDs are not allowed in the request.",
            "DuplicateTaskIds",
            None,
        )
        .into());
    }
    Ok(())
}

/// Refuses a `run-at` to `scheduled_for` that moved a task to a later time in the future that is
/// not allowed. The caller must not commit after an error, so that no task of the request moves.
/// The error names the first refused task in the order of `task_ids`.
///
/// The server decides when a task of a queue registered with
/// [`UserScheduling::Disabled`](crate::service::tasks::UserScheduling::Disabled) runs: a caller
/// can run it sooner, but cannot hold it back. For a queue it does not register, the server cannot
/// tell whether the queue allows the move. Both get `TaskCannotBeMovedLater`. A task of any other
/// queue can move to a later time at most [`MAX_SCHEDULE_HORIZON_DAYS`] days from now; a time
/// further ahead gets `ScheduledForTooFarInFuture`.
async fn refuse_moving_tasks_later(
    task_queues: &RegisteredTaskQueues,
    task_ids: &[TaskId],
    scheduled_for: chrono::DateTime<chrono::Utc>,
    moved: &HashMap<TaskId, MovedTask>,
) -> Result<()> {
    let now = chrono::Utc::now();
    if scheduled_for <= now {
        return Ok(());
    }
    for task_id in task_ids {
        // A task that runs or has ended is not moved.
        let Some(task) = moved.get(task_id) else {
            continue;
        };
        let before = task.scheduled_for_before_move;
        if scheduled_for <= before {
            continue;
        }
        let (message, error_type) = match task_queues.resolve_queue_name(&task.queue_name).await {
            Some(queue_name) => {
                if task_queues.is_user_schedulable(queue_name).await != Some(true) {
                    (
                        format!(
                            "Task '{task_id}' of queue '{queue_name}' is scheduled for {before}. A \
                             task of this queue cannot be moved to a later time in the future."
                        ),
                        "TaskCannotBeMovedLater",
                    )
                } else if beyond_schedule_horizon(scheduled_for, now) {
                    (
                        format!(
                            "Task '{task_id}' of queue '{queue_name}' is scheduled for {before}. \
                             It cannot be moved to a later time more than \
                             {MAX_SCHEDULE_HORIZON_DAYS} days in the future (got {scheduled_for})."
                        ),
                        "ScheduledForTooFarInFuture",
                    )
                } else {
                    continue;
                }
            }
            None => (
                format!(
                    "Task '{task_id}' of queue '{}' is scheduled for {before}. This server does \
                     not know the queue, so the task cannot be moved to a later time in the \
                     future.",
                    task.queue_name
                ),
                "TaskCannotBeMovedLater",
            ),
        };
        return Err(ErrorModel::bad_request(message, error_type, None).into());
    }
    Ok(())
}

/// Applies `action` to the tasks `task_ids`. A refused `run-at` returns its error after it moved
/// the tasks, so the caller must not commit the transaction then.
async fn apply_control_task_action<C: CatalogStore>(
    task_queues: &RegisteredTaskQueues,
    action: &ControlTaskAction,
    task_ids: &[TaskId],
    transaction: <C::Transaction as Transaction<C::State>>::Transaction<'_>,
) -> Result<()> {
    match action {
        ControlTaskAction::Stop => C::stop_tasks(task_ids, transaction).await,
        ControlTaskAction::Cancel => {
            C::cancel_scheduled_tasks(
                None,
                &[],
                CancelTasksFilter::TaskIds(task_ids.to_vec()),
                true,
                transaction,
            )
            .await
        }
        ControlTaskAction::RunNow => C::run_tasks_at(task_ids, None, transaction)
            .await
            .map(|_| ()),
        ControlTaskAction::RunAt { scheduled_for } => {
            // The database keeps task times to the microsecond, so a repeated request equals the
            // time it stored.
            let scheduled_for = chrono::SubsecRound::trunc_subsecs(*scheduled_for, 6);
            let moved = C::run_tasks_at(task_ids, Some(scheduled_for), transaction).await?;
            refuse_moving_tasks_later(task_queues, task_ids, scheduled_for, &moved).await
        }
    }
}

/// Checks a schedule request before authorization.
fn validate_schedule_request_static_checks(
    request: &crate::api::management::v1::task_queue::ScheduleTaskRequest,
    now: chrono::DateTime<chrono::Utc>,
) -> Result<()> {
    if let Some(when) = request.scheduled_for {
        require_within_schedule_horizon(when, now)?;
    }

    Ok(())
}

/// Whether `scheduled_for` is more than [`MAX_SCHEDULE_HORIZON_DAYS`] after `now`.
fn beyond_schedule_horizon(
    scheduled_for: chrono::DateTime<chrono::Utc>,
    now: chrono::DateTime<chrono::Utc>,
) -> bool {
    scheduled_for > now + chrono::Duration::days(MAX_SCHEDULE_HORIZON_DAYS)
}

/// Refuses a `scheduled-for` more than [`MAX_SCHEDULE_HORIZON_DAYS`] after `now`.
fn require_within_schedule_horizon(
    scheduled_for: chrono::DateTime<chrono::Utc>,
    now: chrono::DateTime<chrono::Utc>,
) -> Result<()> {
    if beyond_schedule_horizon(scheduled_for, now) {
        return Err(ErrorModel::bad_request(
            format!(
                "`scheduled-for` cannot be more than {MAX_SCHEDULE_HORIZON_DAYS} days in the \
                 future (got {scheduled_for}). Use a closer timestamp."
            ),
            "ScheduledForTooFarInFuture",
            None,
        )
        .into());
    }
    Ok(())
}

/// `AuthZ` + entity resolution for the schedule endpoint.
///
/// Resolves the warehouse and the target entity (table or view), then checks:
/// 1. `Use` on the warehouse (must be allowed to address the warehouse at all),
/// 2. Either `ControlAllTasks` on the warehouse OR `ControlTasks` on the entity.
///
/// Returns `AuthZError` on any failure path; callers convert to a public
/// response (same pattern as `check_control_tasks_authorization`).
async fn check_schedule_task_authorization<
    A: Authorizer + Clone,
    C: CatalogStore,
    S: SecretStore,
>(
    state: &State<A, C, S>,
    deciding: &DecidingRequest<'_>,
    warehouse_id: WarehouseId,
    entity: WarehouseTaskEntityId,
) -> Result<(ArcResolvedWarehouse, ViewOrTableInfo), AuthZError> {
    let authorizer = &state.authz;
    let tabular_id = match entity {
        WarehouseTaskEntityId::Table { table_id } => TabularId::Table(table_id),
        WarehouseTaskEntityId::View { view_id } => TabularId::View(view_id),
        WarehouseTaskEntityId::GenericTable { generic_table_id } => {
            TabularId::GenericTable(generic_table_id)
        }
    };
    let warehouse = resolve_warehouse_by_id(
        state,
        CachePolicy::Use,
        WarehouseStatus::active(),
        warehouse_id,
    )
    .await?;
    // The tabular is the deepest object the request names.
    let (warehouse, [authz_control_all]) = authorizer
        .require_warehouse_actions_and_decide(
            deciding,
            warehouse,
            Some(ObjectBelowWarehouse::Tabular(tabular_id.into())),
            &[CatalogWarehouseAction::Use],
            [SCHEDULE_TASK_WAREHOUSE_PERMISSION],
        )
        .await?;

    // Resolve the entity regardless of authz_control_all so we can build
    // `entity_name` for the task metadata, and so that scheduling for a
    // non-existent table returns 404 (via AuthZCannotSee*) instead of
    // creating an orphaned task row.
    // Restrict to active entities only. Soft-deleted or staged tabulars
    // can't be a meaningful schedule target — the worker would either skip
    // or fail at pickup. Returning "not found" here matches what the
    // operator would expect anyway.
    let tabulars = resolve_tabular_batch_by_id_in_warehouse(
        state,
        &warehouse,
        &[tabular_id],
        TabularListFlags::active(),
    )
    .await?;
    let tabulars = if authz_control_all {
        authorizer.require_tabulars_found(tabulars)?
    } else {
        let decided = authorizer
            .require_tabular_actions(
                deciding,
                tabulars,
                SCHEDULE_TASK_PERMISSION_TABLE,
                SCHEDULE_TASK_PERMISSION_VIEW,
                SCHEDULE_TASK_PERMISSION_GENERIC_TABLE,
            )
            .await;
        decided?
    };
    let tabular_info = tabulars
        .named_tabulars()
        .iter()
        .find_map(NamedTabular::found)
        .ok_or_else(|| {
            let unexpected = UnexpectedTabularInResponse::new()
                .append_detail("A decided batch holds no tabular it found");
            AuthZError::from(RequireTableActionError::from(unexpected))
        })?;

    Ok((warehouse.into_warehouse(), tabular_info))
}

#[cfg(test)]
mod test {
    use super::*;
    #[test]
    fn test_control_task_request_serde() {
        let request = ControlTasksRequest {
            action: ControlTaskAction::RunAt {
                scheduled_for: "2025-12-31T23:59:59Z"
                    .parse()
                    .expect("Failed to parse datetime"),
            },
            task_ids: vec![TaskId::from(
                uuid::Uuid::parse_str("550e8400-e29b-41d4-a716-446655440000").unwrap(),
            )],
        };
        let request_json = serde_json::json!({
            "action": {
                "action-type": "run-at",
                "scheduled-for": "2025-12-31T23:59:59Z"
            },
            "task-ids": ["550e8400-e29b-41d4-a716-446655440000"]
        });

        assert_eq!(
            serde_json::to_value(&request).expect("Failed to serialize"),
            request_json
        );

        let deserialized: ControlTasksRequest =
            serde_json::from_value(request_json).expect("Failed to deserialize");
        assert_eq!(deserialized, request);
    }

    mod schedule_static_validation {
        use super::super::{MAX_SCHEDULE_HORIZON_DAYS, validate_schedule_request_static_checks};
        use crate::{
            api::management::v1::task_queue::ScheduleTaskRequest,
            service::{TableId, tasks::WarehouseTaskEntityId},
        };

        fn now() -> chrono::DateTime<chrono::Utc> {
            "2026-05-28T00:00:00Z".parse().unwrap()
        }

        fn req_with(
            entity: WarehouseTaskEntityId,
            scheduled_for: Option<chrono::DateTime<chrono::Utc>>,
        ) -> ScheduleTaskRequest {
            ScheduleTaskRequest {
                entity,
                scheduled_for,
                payload: None,
            }
        }

        #[test]
        fn table_with_no_scheduled_for_passes() {
            let req = req_with(
                WarehouseTaskEntityId::Table {
                    table_id: TableId::new_random(),
                },
                None,
            );
            assert!(validate_schedule_request_static_checks(&req, now()).is_ok());
        }

        #[test]
        fn far_future_scheduled_for_is_rejected() {
            let req = req_with(
                WarehouseTaskEntityId::Table {
                    table_id: TableId::new_random(),
                },
                Some(now() + chrono::Duration::days(MAX_SCHEDULE_HORIZON_DAYS + 1)),
            );
            let err = validate_schedule_request_static_checks(&req, now())
                .expect_err("year-2099-style scheduled-for should be rejected");
            assert_eq!(err.error.r#type, "ScheduledForTooFarInFuture");
            assert_eq!(err.error.code, 400);
            // Operator-facing message names the horizon so they know what to fix.
            assert!(
                err.error
                    .message
                    .contains(&MAX_SCHEDULE_HORIZON_DAYS.to_string()),
                "error message should mention the horizon, got: {}",
                err.error.message
            );
        }

        #[test]
        fn scheduled_for_at_exact_horizon_is_accepted() {
            // Boundary: == max is allowed; > max is rejected.
            let req = req_with(
                WarehouseTaskEntityId::Table {
                    table_id: TableId::new_random(),
                },
                Some(now() + chrono::Duration::days(MAX_SCHEDULE_HORIZON_DAYS)),
            );
            assert!(validate_schedule_request_static_checks(&req, now()).is_ok());
        }

        #[test]
        fn past_scheduled_for_is_accepted() {
            // "Past" timestamps are intentionally allowed — operators sometimes
            // pass `now - small_delta` racily; the worker picks it up on its
            // next poll. We only bound the future side.
            let req = req_with(
                WarehouseTaskEntityId::Table {
                    table_id: TableId::new_random(),
                },
                Some(now() - chrono::Duration::days(30)),
            );
            assert!(validate_schedule_request_static_checks(&req, now()).is_ok());
        }
    }
}
