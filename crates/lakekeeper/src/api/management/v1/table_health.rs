//! Table health: sizes and findings of the Iceberg tables in a warehouse.

use std::{collections::HashSet, sync::Arc};

use chrono::{DateTime, Utc};
use futures::FutureExt as _;
use iceberg_ext::catalog::rest::ErrorModel;
use itertools::Itertools as _;
use serde::{Deserialize, Serialize};

use super::{
    ApiServer,
    task_queue::ScheduleTaskResponse,
    tasks::{ListTasksRequest, TaskStatus, WarehouseTaskEntityFilter},
};
use crate::{
    WarehouseId,
    api::{
        ApiContext, RequestMetadata, Result,
        iceberg::{types::PageToken, v1::PaginationQuery},
    },
    server::UnfilteredPage,
    service::{
        ArcResolvedWarehouse, CachePolicy, CatalogStore, CatalogTableHealthOps, CatalogTabularOps,
        CatalogTaskOps, SecretStore, State, TableId, TableInfo, TabularId, TabularListFlags,
        Transaction, ViewOrTableInfo, WarehouseStatus,
        authz::{
            AuthZCannotUseWarehouseId, AuthZError, AuthZTableOps, Authorizer, AuthzWarehouseOps,
            CatalogTableAction, CatalogWarehouseAction,
        },
        events::{
            APIEventContext,
            context::{WarehouseActionScheduleTableHealthEvaluations, authz_to_error_no_audit},
        },
        requested_objects::{
            WarehouseDecisionScope, resolve_parents_of_tabulars, resolve_table_by_id,
            resolve_warehouse_by_id,
        },
        tasks::{
            EnqueueOutcome, TaskFilter, TaskId, TaskInfo,
            table_health_queue::{
                QUEUE_NAME, schedule_evaluations::schedule_warehouse_evaluations,
            },
        },
    },
};

/// Sort order of the table health ranking.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq, Serialize, Deserialize)]
#[cfg_attr(feature = "open-api", derive(utoipa::ToSchema))]
#[serde(rename_all = "kebab-case")]
pub enum TableHealthOrderBy {
    /// Highest severity first, then most live data bytes.
    #[default]
    Severity,
}

#[derive(Debug, Deserialize, Default)]
#[cfg_attr(feature = "open-api", derive(utoipa::IntoParams))]
#[serde(rename_all = "camelCase")]
pub struct ListTableHealthQuery {
    /// Sort order. Default: `severity`
    #[serde(default)]
    pub order_by: TableHealthOrderBy,
    /// Include soft-deleted tables. Default: false
    #[serde(default)]
    pub include_soft_deleted: bool,
    /// Next page token
    #[serde(default)]
    pub page_token: Option<String>,
    /// Signals an upper bound of the number of results that a client will receive.
    /// Default: 100
    #[serde(default)]
    pub page_size: Option<i64>,
}

impl ListTableHealthQuery {
    #[must_use]
    pub fn pagination_query(&self) -> PaginationQuery {
        PaginationQuery {
            page_token: self
                .page_token
                .clone()
                .map_or(PageToken::Empty, PageToken::Present),
            page_size: self.page_size,
        }
    }
}

/// Outcome of the table's last evaluation, or `not-evaluated` if it has none. A task error that the
/// queue retries leaves the status unchanged.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[cfg_attr(feature = "open-api", derive(utoipa::ToSchema))]
#[serde(rename_all = "kebab-case")]
pub enum TableHealthStatus {
    /// The table was evaluated. Sizes and findings are set.
    Evaluated,
    /// The evaluation of the table failed. `failure-reason` says why. Sizes are not set.
    EvaluationFailed,
    /// The table has no result yet. Only the table health detail returns this status.
    NotEvaluated,
}

/// Why the evaluation of a table failed. An open object: new reasons and their keys are added
/// without a schema change, so clients must accept a `reason` and keys they don't know.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[cfg_attr(feature = "open-api", derive(utoipa::ToSchema))]
#[serde(rename_all = "kebab-case")]
pub struct TableHealthFailureReason {
    /// `encrypted`, `time-limit`, `worker-lost`, `missing-file-size`, `metadata-unreadable`,
    /// `metadata-too-large` or `metadata-missing`. `worker-lost`: the process that
    /// evaluated the table stopped twice before there was a result, for example because it ran out
    /// of memory or was restarted. The cause can lie outside the table. A later commit or a
    /// manually scheduled evaluation tries again.
    pub reason: String,
    /// The other keys of the reason. `missing-file-size`, `metadata-unreadable`,
    /// `metadata-too-large` and `metadata-missing` have `path`, the file the reason is about.
    #[serde(flatten)]
    pub details: serde_json::Map<String, serde_json::Value>,
}

/// Severity of a finding.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[cfg_attr(feature = "open-api", derive(utoipa::ToSchema))]
#[serde(rename_all = "kebab-case")]
pub enum TableHealthFindingSeverity {
    Info,
    Warning,
    Critical,
    /// A severity this server version doesn't know.
    #[serde(other)]
    Unknown,
}

/// One table in the health ranking of a warehouse.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
#[cfg_attr(feature = "open-api", derive(utoipa::ToSchema))]
#[serde(rename_all = "kebab-case")]
pub struct TableHealthSummary {
    #[cfg_attr(feature = "open-api", schema(value_type = uuid::Uuid))]
    pub table_id: TableId,
    /// Namespace parts of the table
    pub namespace: Vec<String>,
    /// Name of the table
    pub name: String,
    /// `evaluated` or `evaluation-failed`
    pub status: TableHealthStatus,
    /// Set if `status` is `evaluation-failed`
    pub failure_reason: Option<TableHealthFailureReason>,
    /// Highest severity of the table's findings. Not set if the table has no findings, or if
    /// `status` is not `evaluated`.
    pub max_severity: Option<TableHealthFindingSeverity>,
    /// Number of findings
    pub finding_count: i32,
    /// Total size of the data files of the current snapshot, in bytes. Not set if `status` is
    /// `evaluation-failed`.
    pub live_data_bytes: Option<i64>,
    /// Total size of the delete files of the current snapshot, in bytes. Not set if `status` is
    /// `evaluation-failed`.
    pub live_delete_bytes: Option<i64>,
    /// Total size of the table's metadata.json and of the manifest list, manifests and statistics
    /// files of the current snapshot, in bytes. Not set if `status` is `evaluation-failed`.
    pub live_metadata_bytes: Option<i64>,
    /// End of the last run
    pub evaluated_at: DateTime<Utc>,
    /// Version of the evaluation code that produced these values
    pub evaluation_version: i32,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
#[cfg_attr(feature = "open-api", derive(utoipa::ToSchema))]
#[serde(rename_all = "kebab-case")]
pub struct ListTableHealthResponse {
    pub tables: Vec<TableHealthSummary>,
    /// Token to fetch the next page
    pub next_page_token: Option<String>,
}

/// The number that decides the severity of a finding, and the limits it is compared with.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
#[cfg_attr(feature = "open-api", derive(utoipa::ToSchema))]
#[serde(rename_all = "kebab-case")]
pub struct TableHealthSeverityBasis {
    /// What `value` counts. Later versions can add others.
    /// - `excess-data-files`: how many fewer data files the table would have, at most, after a
    ///   compaction of its small data files. Data files that are too large are not counted.
    /// - `small-data-files`: data files to repartition that are below `min-file-size-bytes`
    /// - `excess-manifests`: how many fewer manifests the table would have, at most, after a rewrite
    ///   of its small manifests
    /// - `max-equality-delete-files-per-data-file`: equality-delete files that apply to the data
    ///   file with the most of them
    /// - `snapshots-past-retention`: snapshots that snapshot expiry would remove. Branches and tags
    ///   that it would remove are not counted.
    pub metric: String,
    /// The number that is compared with `warning` and `critical`
    pub value: i64,
    /// The finding is at least a `warning` if `value` is this number or more. Below it, the finding
    /// is `info`.
    pub warning: i64,
    /// The finding is `critical` if `value` is this number or more
    pub critical: i64,
}

/// A problem that table health found in a table.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
#[cfg_attr(feature = "open-api", derive(utoipa::ToSchema))]
#[serde(rename_all = "kebab-case")]
pub struct TableHealthFinding {
    /// Kind of the finding, e.g. `files-to-compact`. The schema
    /// `TableHealthFindingDetailsFilesToCompact` describes `evidence` and `thresholds` of this
    /// kind, and each other kind has a schema with the same name pattern. Later versions can add
    /// kinds and fields, so clients must accept a kind or field they do not know.
    pub kind: String,
    pub severity: TableHealthFindingSeverity,
    /// Why the finding has this severity. `null` if the kind always has the same severity.
    #[serde(default)]
    pub severity_basis: Option<TableHealthSeverityBasis>,
    /// What was found. The fields depend on `kind` and on the `evaluation-version` of the response.
    #[cfg_attr(feature = "open-api", schema(value_type = Object, required = true))]
    #[serde(default)]
    pub evidence: serde_json::Map<String, serde_json::Value>,
    /// Limits that decide whether there is a finding. The fields depend on `kind` and on the
    /// `evaluation-version` of the response. Empty if the kind has no limits.
    #[cfg_attr(feature = "open-api", schema(value_type = Object, required = true))]
    #[serde(default)]
    pub thresholds: serde_json::Map<String, serde_json::Value>,
}

/// The `table_health` task of a table.
#[derive(Debug, Clone, Default, PartialEq, Serialize, Deserialize)]
#[cfg_attr(feature = "open-api", derive(utoipa::ToSchema))]
#[serde(rename_all = "kebab-case")]
pub struct TableHealthTask {
    /// The active task. Not set if no task is scheduled or running.
    #[cfg_attr(feature = "open-api", schema(value_type = Option<uuid::Uuid>))]
    pub task_id: Option<TaskId>,
    /// Status of the active task
    pub status: Option<TaskStatus>,
    /// When the active task runs
    pub scheduled_for: Option<DateTime<Utc>>,
    /// Outcome of the last finished attempt
    pub last_outcome: Option<TaskStatus>,
}

impl TableHealthTask {
    /// Reads the active task and the last finished attempt from the `table_health` tasks of one
    /// table, newest first.
    fn from_tasks(tasks: &[TaskInfo]) -> Self {
        let is_active = |t: &&TaskInfo| t.status.split().0.is_some();
        let active = tasks.iter().find(is_active);
        let finished = tasks.iter().find(|t| !is_active(t));
        Self {
            task_id: active.map(TaskInfo::task_id),
            status: active.map(|t| t.status),
            scheduled_for: active.map(|t| t.task_metadata.scheduled_for),
            last_outcome: finished.map(|t| t.status),
        }
    }
}

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
#[cfg_attr(feature = "open-api", derive(utoipa::ToSchema))]
#[serde(rename_all = "kebab-case")]
pub struct GetTableHealthResponse {
    #[cfg_attr(feature = "open-api", schema(value_type = uuid::Uuid))]
    pub table_id: TableId,
    /// Namespace parts of the table
    pub namespace: Vec<String>,
    /// Name of the table
    pub name: String,
    pub status: TableHealthStatus,
    /// Set if `status` is `evaluation-failed`
    pub failure_reason: Option<TableHealthFailureReason>,
    /// Highest severity of the table's findings. Not set if the table has no findings, or if
    /// `status` is not `evaluated`.
    pub max_severity: Option<TableHealthFindingSeverity>,
    /// Number of findings
    pub finding_count: i32,
    /// Total size of the data files of the current snapshot, in bytes. Set if `status` is
    /// `evaluated`.
    pub live_data_bytes: Option<i64>,
    /// Total size of the delete files of the current snapshot, in bytes. Set if `status` is
    /// `evaluated`.
    pub live_delete_bytes: Option<i64>,
    /// Total size of the table's metadata.json and of the manifest list, manifests and statistics
    /// files of the current snapshot, in bytes. Set if `status` is `evaluated`.
    pub live_metadata_bytes: Option<i64>,
    /// End of the last run. Not set if `status` is `not-evaluated`.
    pub evaluated_at: Option<DateTime<Utc>>,
    /// Version of the evaluation code that produced these values. Not set if `status` is
    /// `not-evaluated`.
    pub evaluation_version: Option<i32>,
    pub findings: Vec<TableHealthFinding>,
    /// Duration of the last run
    pub run_duration_ms: Option<i64>,
    /// Metadata file that was evaluated
    pub metadata_location: Option<String>,
    /// Current snapshot that was evaluated. Not set for a table without a snapshot or if the
    /// evaluation failed.
    pub snapshot_id: Option<i64>,
    /// Number of manifests read. Set if `status` is `evaluated`.
    pub manifests_read: Option<i64>,
    /// Earliest time of a run that an ordinary commit schedules. A commit that replaces files or
    /// removes snapshots, or a manual run, can start one earlier. Not set if `status` is
    /// `not-evaluated`.
    pub next_not_before: Option<DateTime<Utc>>,
    /// Only set if the caller may see the table's tasks
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub task: Option<TableHealthTask>,
}

impl GetTableHealthResponse {
    /// The response for a table without a result.
    fn not_evaluated(table: &TableInfo) -> Self {
        Self {
            table_id: table.tabular_id,
            namespace: table.canonical_ident.namespace.clone().inner(),
            name: table.canonical_ident.name.clone(),
            status: TableHealthStatus::NotEvaluated,
            failure_reason: None,
            max_severity: None,
            finding_count: 0,
            live_data_bytes: None,
            live_delete_bytes: None,
            live_metadata_bytes: None,
            evaluated_at: None,
            evaluation_version: None,
            findings: vec![],
            run_duration_ms: None,
            metadata_location: None,
            snapshot_id: None,
            manifests_read: None,
            next_not_before: None,
            task: None,
        }
    }
}

/// The part of the health totals of a warehouse that comes from soft-deleted tables.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[cfg_attr(feature = "open-api", derive(utoipa::ToSchema))]
#[serde(rename_all = "kebab-case")]
pub struct TableHealthSoftDeletedTotals {
    /// Number of soft-deleted Iceberg tables
    pub tables: i64,
    pub live_data_bytes: i64,
    pub live_delete_bytes: i64,
    pub live_metadata_bytes: i64,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[cfg_attr(feature = "open-api", derive(utoipa::ToSchema))]
#[serde(rename_all = "kebab-case")]
pub struct TableHealthEvaluationVersionCount {
    pub version: i32,
    pub tables: i64,
}

/// Health totals of the Iceberg tables of a warehouse. Sums include soft-deleted tables.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[cfg_attr(feature = "open-api", derive(utoipa::ToSchema))]
#[serde(rename_all = "kebab-case")]
pub struct GetTableHealthTotalsResponse {
    /// Number of Iceberg tables, soft-deleted tables included
    pub tables: i64,
    pub tables_evaluated: i64,
    pub tables_with_failed_evaluation: i64,
    /// Tables never evaluated or whose evaluation failed
    pub tables_without_value: i64,
    /// Sum over the evaluated tables
    pub live_data_bytes: i64,
    /// Sum over the evaluated tables
    pub live_delete_bytes: i64,
    /// Sum over the evaluated tables
    pub live_metadata_bytes: i64,
    /// The part of the counts and sums that comes from soft-deleted tables
    pub soft_deleted: TableHealthSoftDeletedTotals,
    /// Evaluation versions in use, with the number of tables evaluated by each
    pub evaluation_versions: Vec<TableHealthEvaluationVersionCount>,
    /// The warehouse switch `enable-table-health` of the `table_health` queue config. A table
    /// with the property `lakekeeper.health.enabled=true` is evaluated even if it is off.
    pub enabled: bool,
}

impl<C: CatalogStore, A: Authorizer + Clone, S: SecretStore> TableHealthService<C, A, S>
    for ApiServer<C, A, S>
{
}

#[async_trait::async_trait]
pub trait TableHealthService<C: CatalogStore, A: Authorizer + Clone, S: SecretStore>
where
    Self: Send + Sync + 'static,
{
    async fn list_table_health(
        warehouse_id: WarehouseId,
        query: ListTableHealthQuery,
        context: ApiContext<State<A, C, S>>,
        request_metadata: RequestMetadata,
    ) -> Result<ListTableHealthResponse> {
        // ------------------- AuthZ -------------------
        let event_ctx = APIEventContext::for_warehouse(
            Arc::new(request_metadata),
            context.v1_state.events.clone(),
            warehouse_id,
            CatalogWarehouseAction::ListTableHealth,
        );
        // With `ListEverything` the ranking shows every table; without it, the tables the caller
        // may get the health of.
        let authz_result = authorize_warehouse_health_action(
            &context.v1_state,
            &event_ctx,
            WarehouseStatus::active(),
        )
        .await;
        let (event_ctx, (warehouse, can_list_everything)) =
            event_ctx.record_authorization_result(authz_result)?;
        let v1_state = &context.v1_state;
        let request_metadata = event_ctx.request_metadata().clone();

        // ------------------- Business Logic -------------------
        let ListTableHealthQuery {
            order_by,
            include_soft_deleted,
            ..
        } = query;
        let pagination_query = query.pagination_query();
        let (tables, _, next_page_token) = crate::server::fetch_until_full_page::<_, _, _, C>(
            pagination_query.page_size,
            pagination_query.page_token,
            v1_state.catalog.clone(),
            |page_size, page_token, t| {
                async move {
                    C::list_table_health(
                        warehouse_id,
                        order_by,
                        include_soft_deleted,
                        PaginationQuery {
                            page_size: Some(page_size),
                            page_token: page_token.into(),
                        },
                        t.transaction(),
                    )
                    .await
                }
                .boxed()
            },
            |page_size, page| {
                let request_metadata = request_metadata.clone();
                let warehouse = &warehouse;
                let event_ctx = &event_ctx;
                async move {
                    let (ids, summaries, tokens): (Vec<_>, Vec<_>, Vec<_>) =
                        itertools::multiunzip(page.into_iter_with_page_tokens());
                    let allowed = if can_list_everything {
                        vec![true; ids.len()]
                    } else {
                        may_get_health(v1_state, warehouse, &request_metadata, &ids)
                            .await?
                            .ok_or_else(|| {
                                event_ctx.record_late_authorization_failure(
                                    AuthZCannotUseWarehouseId::new_not_found(warehouse_id),
                                )
                            })?
                    };
                    Ok(UnfilteredPage::new(
                        summaries,
                        ids,
                        tokens,
                        allowed,
                        page_size
                            .clamp(0, i64::MAX)
                            .try_into()
                            .expect("We clamped."),
                    ))
                }
                .boxed()
            },
        )
        .await?;

        Ok(ListTableHealthResponse {
            tables,
            next_page_token,
        })
    }

    async fn get_table_health(
        warehouse_id: WarehouseId,
        table_id: TableId,
        context: ApiContext<State<A, C, S>>,
        request_metadata: RequestMetadata,
    ) -> Result<GetTableHealthResponse> {
        // ------------------- AuthZ -------------------
        let event_ctx = APIEventContext::for_table(
            Arc::new(request_metadata),
            context.v1_state.events.clone(),
            warehouse_id,
            table_id,
            CatalogTableAction::GetHealth,
        );
        let authz_result =
            authorize_get_table_health(&context.v1_state, &event_ctx, warehouse_id, table_id).await;
        let (_event_ctx, (warehouse, table, can_see_tasks)) =
            event_ctx.record_authorization_result(authz_result)?;
        let catalog = context.v1_state.catalog;

        // ------------------- Business Logic -------------------
        // The task is read first. A run stores its result in the transaction that ends its task, so
        // the result read afterwards is at least as new as the task.
        let task = if can_see_tasks {
            let filter = TaskFilter::WarehouseId {
                warehouse_id,
                project_id: warehouse.project_id.clone(),
            };
            // A table has at most one active task per queue, and it is the newest. The list has
            // one finished row per task, so two rows hold the active task and the last finished
            // attempt.
            let query = ListTasksRequest::builder()
                .queue_name(Some(vec![QUEUE_NAME.clone()]))
                .entities(Some(vec![WarehouseTaskEntityFilter::Table { table_id }]))
                .page_size(Some(2))
                .build();
            let mut t = C::Transaction::begin_read(catalog.clone()).await?;
            let tasks = C::list_tasks(&filter, &query, t.transaction()).await?;
            t.commit().await?;
            Some(TableHealthTask::from_tasks(&tasks.tasks))
        } else {
            None
        };
        let health = C::get_table_health(warehouse_id, table_id, catalog).await?;
        let mut response = health.unwrap_or_else(|| GetTableHealthResponse::not_evaluated(&table));
        response.task = task;
        Ok(response)
    }

    async fn get_warehouse_health_totals(
        warehouse_id: WarehouseId,
        context: ApiContext<State<A, C, S>>,
        request_metadata: RequestMetadata,
    ) -> Result<GetTableHealthTotalsResponse> {
        // ------------------- AuthZ -------------------
        let event_ctx = APIEventContext::for_warehouse(
            Arc::new(request_metadata),
            context.v1_state.events.clone(),
            warehouse_id,
            // The totals sum every table's sizes, so they need `ListEverything` too.
            vec![
                CatalogWarehouseAction::GetTableHealthTotals,
                CatalogWarehouseAction::ListEverything,
            ],
        );
        let authz_result = async {
            let warehouse = resolve_warehouse_by_id(
                &context.v1_state,
                CachePolicy::Use,
                WarehouseStatus::active_and_inactive(),
                warehouse_id,
            )
            .await?;
            context
                .v1_state
                .authz
                .require_warehouse_actions(
                    event_ctx.request_metadata(),
                    warehouse,
                    event_ctx.action(),
                )
                .await?;
            Ok::<_, AuthZError>(())
        }
        .await;
        let (_event_ctx, ()) = event_ctx.record_authorization_result(authz_result)?;

        // ------------------- Business Logic -------------------
        C::get_warehouse_health_totals(warehouse_id, context.v1_state.catalog).await
    }

    /// Schedule a `schedule-evaluations` task on the warehouse, due at once. If the warehouse
    /// already has one waiting or running, returns that task.
    async fn schedule_table_health_evaluations(
        warehouse_id: WarehouseId,
        context: ApiContext<State<A, C, S>>,
        request_metadata: RequestMetadata,
    ) -> Result<ScheduleTaskResponse> {
        // ------------------- AuthZ -------------------
        let event_ctx = APIEventContext::for_warehouse(
            Arc::new(request_metadata),
            context.v1_state.events.clone(),
            warehouse_id,
            WarehouseActionScheduleTableHealthEvaluations {},
        );
        let authz_result = async {
            let warehouse = resolve_warehouse_by_id(
                &context.v1_state,
                CachePolicy::Use,
                WarehouseStatus::active(),
                warehouse_id,
            )
            .await?;
            let warehouse = context
                .v1_state
                .authz
                .require_warehouse_actions(
                    event_ctx.request_metadata(),
                    warehouse,
                    &[
                        CatalogWarehouseAction::Use,
                        CatalogWarehouseAction::ControlAllTasks,
                    ],
                )
                .await?;
            Ok::<_, AuthZError>(warehouse)
        }
        .await;
        let (_event_ctx, warehouse) = event_ctx.record_authorization_result(authz_result)?;

        // ------------------- Business Logic -------------------
        let mut transaction = C::Transaction::begin_write(context.v1_state.catalog).await?;
        let outcome = schedule_warehouse_evaluations::<C>(
            warehouse.warehouse().project_id.clone(),
            warehouse_id,
            transaction.transaction(),
        )
        .await?;
        transaction.commit().await?;
        let task_id = match outcome {
            EnqueueOutcome::Inserted(task_id) | EnqueueOutcome::Existing { task_id, .. } => task_id,
        };
        Ok(ScheduleTaskResponse { task_id })
    }
}

/// Requires the event's warehouse action on the warehouse, in one of `status`. Returns whether
/// `ListEverything` is allowed.
async fn authorize_warehouse_health_action<
    A: Authorizer + Clone,
    C: CatalogStore,
    S: SecretStore,
>(
    state: &State<A, C, S>,
    event_ctx: &APIEventContext<
        WarehouseId,
        crate::service::events::context::Unresolved,
        CatalogWarehouseAction,
    >,
    status: &[WarehouseStatus],
) -> std::result::Result<(WarehouseDecisionScope, bool), AuthZError> {
    let warehouse = resolve_warehouse_by_id(
        state,
        CachePolicy::Use,
        status,
        *event_ctx.user_provided_entity(),
    )
    .await?;
    let (warehouse, [can_list_everything]) = state
        .authz
        .require_warehouse_actions_and_decide(
            event_ctx.request_metadata(),
            warehouse,
            None,
            &[event_ctx.action().clone()],
            [CatalogWarehouseAction::ListEverything],
        )
        .await?;
    Ok((warehouse, can_list_everything))
}

/// Whether the caller may get the health of each table of `ids`, in that order. A table dropped
/// since `ids` was read is not allowed. `None` if the warehouse is gone.
async fn may_get_health<A: Authorizer + Clone, C: CatalogStore, S: SecretStore>(
    state: &State<A, C, S>,
    warehouse: &WarehouseDecisionScope,
    metadata: &RequestMetadata,
    ids: &[TableId],
) -> Result<Option<Vec<bool>>> {
    let tabular_ids = ids.iter().copied().map(TabularId::from).collect_vec();
    let tables = C::get_tabular_infos_by_id(
        warehouse.warehouse().warehouse_id,
        &tabular_ids,
        TabularListFlags::all(),
        state.catalog.clone(),
    )
    .await
    .map_err(ErrorModel::from)?
    .into_iter()
    .filter_map(ViewOrTableInfo::into_table_info)
    .collect_vec();
    let Some(batch) = resolve_parents_of_tabulars(state, warehouse, &tables)
        .await
        .map_err(ErrorModel::from)?
    else {
        return Ok(None);
    };
    let decisions = state
        .authz
        .are_allowed_table_actions_in_batch(
            metadata,
            &batch,
            &tables,
            CatalogTableAction::GetHealth,
        )
        .await
        .map_err(authz_to_error_no_audit)?
        .into_allowed();
    let allowed: HashSet<TableId> = tables
        .iter()
        .zip(decisions)
        .filter_map(|(table, allowed)| allowed.then_some(table.tabular_id))
        .collect();
    Ok(Some(ids.iter().map(|id| allowed.contains(id)).collect()))
}

/// Requires `GetHealth` on the table, and says whether the caller may also see its tasks:
/// `GetTasks` on the table or `GetAllTasks` on the warehouse, as for the task details.
async fn authorize_get_table_health<A: Authorizer + Clone, C: CatalogStore, S: SecretStore>(
    state: &State<A, C, S>,
    event_ctx: &APIEventContext<
        crate::service::events::context::UserProvidedTable,
        crate::service::events::context::Unresolved,
        CatalogTableAction,
    >,
    warehouse_id: WarehouseId,
    table_id: TableId,
) -> std::result::Result<(ArcResolvedWarehouse, TableInfo, bool), AuthZError> {
    let authorizer = &state.authz;
    let metadata = event_ctx.request_metadata();
    let table = resolve_table_by_id(
        state,
        CachePolicy::Use,
        warehouse_id,
        table_id,
        TabularListFlags::all(),
    )
    .await?;
    let table = authorizer
        .require_table_action(metadata, table, event_ctx.action().clone())
        .await?;

    let [can_get_all_tasks] = authorizer
        .are_allowed_warehouse_actions_arr(
            metadata,
            None,
            &table.to_warehouse_scope(),
            [CatalogWarehouseAction::GetAllTasks],
        )
        .await?
        .into_inner();
    let can_see_tasks = can_get_all_tasks || {
        let [can_get_tasks] = authorizer
            .are_allowed_table_actions_arr(metadata, None, &table, [CatalogTableAction::GetTasks])
            .await?
            .into_inner();
        can_get_tasks
    };
    let (warehouse, _namespace, table) = table.into_parts();
    Ok((warehouse, table, can_see_tasks))
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::service::table_health::{FailureReason, Severity};

    /// Every reason a run stores reads back with its name and path. A renamed reason fails here.
    #[test]
    fn every_reason_keeps_its_wire_name() {
        let path = || "s3://b/f".to_string();
        for (reason, expected) in [
            (
                FailureReason::Encrypted,
                serde_json::json!({"reason": "encrypted"}),
            ),
            (
                FailureReason::TimeLimit,
                serde_json::json!({"reason": "time-limit"}),
            ),
            (
                FailureReason::WorkerLost,
                serde_json::json!({"reason": "worker-lost"}),
            ),
            (
                FailureReason::MissingFileSize { path: path() },
                serde_json::json!({"reason": "missing-file-size", "path": "s3://b/f"}),
            ),
            (
                FailureReason::MetadataUnreadable { path: path() },
                serde_json::json!({"reason": "metadata-unreadable", "path": "s3://b/f"}),
            ),
            (
                FailureReason::MetadataTooLarge { path: path() },
                serde_json::json!({"reason": "metadata-too-large", "path": "s3://b/f"}),
            ),
            (
                FailureReason::MetadataMissing { path: path() },
                serde_json::json!({"reason": "metadata-missing", "path": "s3://b/f"}),
            ),
        ] {
            let read: TableHealthFailureReason =
                serde_json::from_value(serde_json::to_value(&reason).unwrap()).unwrap();
            assert_eq!(serde_json::to_value(read).unwrap(), expected);
        }
    }

    /// Every severity a run stores reads back with its name. A renamed severity fails here, instead
    /// of reading as `unknown`.
    #[test]
    fn every_severity_keeps_its_wire_name() {
        for (severity, name, expected) in [
            (Severity::Info, "info", TableHealthFindingSeverity::Info),
            (
                Severity::Warning,
                "warning",
                TableHealthFindingSeverity::Warning,
            ),
            (
                Severity::Critical,
                "critical",
                TableHealthFindingSeverity::Critical,
            ),
        ] {
            let stored = serde_json::to_value(severity).unwrap();
            assert_eq!(stored, serde_json::json!(name));
            let read: TableHealthFindingSeverity = serde_json::from_value(stored).unwrap();
            assert_eq!(read, expected);
        }
    }
}
