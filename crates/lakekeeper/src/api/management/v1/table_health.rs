//! Table health: sizes and findings of the Iceberg tables in a warehouse.

use std::{collections::HashSet, sync::Arc};

use chrono::{DateTime, Utc};
use futures::FutureExt as _;
use iceberg_ext::catalog::rest::ErrorModel;
use itertools::Itertools as _;
use serde::{Deserialize, Serialize};

use super::{
    ApiServer,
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
            CatalogTableAction, CatalogWarehouseAction, DecidingRequest, may_get_tasks_of_table,
            single_answer,
        },
        events::{
            APIEventContext,
            context::{ListingRecord, Unresolved},
        },
        requested_objects::{
            TableDecisionScope, WarehouseDecisionScope, resolve_parents_of_tabulars,
            resolve_table_by_id, resolve_warehouse_by_id,
        },
        tasks::{TaskFilter, TaskId, TaskInfo, table_health_queue::QUEUE_NAME},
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

/// Whether the last run measured the table.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[cfg_attr(feature = "open-api", derive(utoipa::ToSchema))]
#[serde(rename_all = "kebab-case")]
pub enum TableHealthStatus {
    /// The table was measured. Sizes and findings are set.
    Measured,
    /// The table cannot be measured. `not-measurable-reason` says why. Sizes are not set.
    NotMeasurable,
    /// The table has no result yet. Only the table health detail returns this status.
    NotMeasured,
}

/// Why a table cannot be measured. An open object: new reasons and their keys are added without a
/// schema change, so clients must accept a `reason` and keys they don't know.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[cfg_attr(feature = "open-api", derive(utoipa::ToSchema))]
#[serde(rename_all = "kebab-case")]
pub struct TableHealthNotMeasurableReason {
    /// `encrypted`, `time-limit`, `missing-file-size`, `metadata-unreadable`,
    /// `metadata-too-large` or `metadata-missing`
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
    /// `measured` or `not-measurable`
    pub status: TableHealthStatus,
    /// Set if `status` is `not-measurable`
    pub not_measurable_reason: Option<TableHealthNotMeasurableReason>,
    /// Highest severity of the table's findings. Not set if the table has no findings, or if
    /// `status` is not `measured`.
    pub max_severity: Option<TableHealthFindingSeverity>,
    pub finding_count: i32,
    /// Bytes of the data files of the current snapshot. Not set if `status` is `not-measurable`.
    pub live_data_bytes: Option<i64>,
    /// Bytes of the delete files of the current snapshot. Not set if `status` is
    /// `not-measurable`.
    pub live_delete_bytes: Option<i64>,
    /// Bytes of the metadata files of the current snapshot. Not set if `status` is
    /// `not-measurable`.
    pub live_metadata_bytes: Option<i64>,
    /// End of the last run
    pub measured_at: DateTime<Utc>,
    /// Version of the measurement code that produced these values
    pub measurement_version: i32,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
#[cfg_attr(feature = "open-api", derive(utoipa::ToSchema))]
#[serde(rename_all = "kebab-case")]
pub struct ListTableHealthResponse {
    pub tables: Vec<TableHealthSummary>,
    /// Token to fetch the next page
    pub next_page_token: Option<String>,
}

/// A problem health found in a table.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
#[cfg_attr(feature = "open-api", derive(utoipa::ToSchema))]
#[serde(rename_all = "kebab-case")]
pub struct TableHealthFinding {
    /// Kind of the finding, e.g. `manifest-length-mismatch`
    pub kind: String,
    pub severity: TableHealthFindingSeverity,
    /// Kind-specific data that shows the problem
    #[serde(default)]
    pub evidence: serde_json::Value,
    /// The values the decision used
    #[serde(default)]
    pub thresholds: serde_json::Value,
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
    /// Set if `status` is `not-measurable`
    pub not_measurable_reason: Option<TableHealthNotMeasurableReason>,
    /// Highest severity of the table's findings. Not set if the table has no findings, or if
    /// `status` is not `measured`.
    pub max_severity: Option<TableHealthFindingSeverity>,
    pub finding_count: i32,
    /// Bytes of the data files of the current snapshot. Set if `status` is `measured`.
    pub live_data_bytes: Option<i64>,
    /// Bytes of the delete files of the current snapshot. Set if `status` is `measured`.
    pub live_delete_bytes: Option<i64>,
    /// Bytes of the metadata files of the current snapshot. Set if `status` is `measured`.
    pub live_metadata_bytes: Option<i64>,
    /// End of the last run. Not set if `status` is `not-measured`.
    pub measured_at: Option<DateTime<Utc>>,
    /// Version of the measurement code that produced these values. Not set if `status` is
    /// `not-measured`.
    pub measurement_version: Option<i32>,
    pub findings: Vec<TableHealthFinding>,
    /// Duration of the last run
    pub scan_duration_ms: Option<i64>,
    /// Metadata file that was measured
    pub metadata_location: Option<String>,
    /// Current snapshot that was measured. Not set for a table without a snapshot or a table
    /// that cannot be measured.
    pub snapshot_id: Option<i64>,
    /// Number of manifests read. Set if `status` is `measured`.
    pub manifests_read: Option<i64>,
    /// Earliest time of a run that an ordinary commit schedules. A commit that replaces files or
    /// removes snapshots, or a manual run, can start one earlier. Not set if `status` is
    /// `not-measured`.
    pub next_not_before: Option<DateTime<Utc>>,
    /// Only set if the caller may see the table's tasks
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub task: Option<TableHealthTask>,
}

impl GetTableHealthResponse {
    /// The response for a table without a result.
    fn not_measured(table: &TableInfo) -> Self {
        Self {
            table_id: table.tabular_id,
            namespace: table.canonical_ident.namespace.clone().inner(),
            name: table.canonical_ident.name.clone(),
            status: TableHealthStatus::NotMeasured,
            not_measurable_reason: None,
            max_severity: None,
            finding_count: 0,
            live_data_bytes: None,
            live_delete_bytes: None,
            live_metadata_bytes: None,
            measured_at: None,
            measurement_version: None,
            findings: vec![],
            scan_duration_ms: None,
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
pub struct TableHealthMeasurementVersionCount {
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
    pub tables_measured: i64,
    pub tables_not_measurable: i64,
    /// Tables never measured or not measurable
    pub tables_without_value: i64,
    /// Sum over the measured tables
    pub live_data_bytes: i64,
    /// Sum over the measured tables
    pub live_delete_bytes: i64,
    /// Sum over the measured tables
    pub live_metadata_bytes: i64,
    /// The part of the counts and sums that comes from soft-deleted tables
    pub soft_deleted: TableHealthSoftDeletedTotals,
    /// Measurement versions in use, with the number of tables measured by each
    pub measurement_versions: Vec<TableHealthMeasurementVersionCount>,
    /// The warehouse switch `enable-table-health` of the `table_health` queue config. A table
    /// with the property `lakekeeper.health.enabled=true` is measured even if it is off.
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
        let (record, (warehouse, can_list_everything)) = event_ctx.record_listing(authz_result)?;
        let v1_state = &context.v1_state;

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
                let warehouse = &warehouse;
                let record = &record;
                async move {
                    let deciding = record.deciding().listed().step();
                    let (ids, summaries, tokens): (Vec<_>, Vec<_>, Vec<_>) =
                        itertools::multiunzip(page.into_iter_with_page_tokens());
                    let allowed = if can_list_everything {
                        vec![true; ids.len()]
                    } else {
                        may_get_health(v1_state, warehouse, record, &deciding, &ids)
                            .await?
                            .ok_or_else(|| {
                                record.record_failure(AuthZCannotUseWarehouseId::new_not_found(
                                    warehouse_id,
                                ))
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
                        deciding.listed_page(),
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
            event_ctx.record_decided(authz_result)?;
        let catalog = context.v1_state.catalog;

        // ------------------- Business Logic -------------------
        let health = C::get_table_health(warehouse_id, table_id, catalog.clone()).await?;
        let mut response = health.unwrap_or_else(|| GetTableHealthResponse::not_measured(&table));
        if can_see_tasks {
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
            let mut t = C::Transaction::begin_read(catalog).await?;
            let tasks = C::list_tasks(&filter, &query, t.transaction()).await?;
            t.commit().await?;
            response.task = Some(TableHealthTask::from_tasks(&tasks.tasks));
        }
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
        let result = async {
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
                .require_warehouse_actions(&event_ctx.deciding(), warehouse, event_ctx.action())
                .await?;
            Ok::<_, AuthZError>(())
        }
        .await;
        let (_event_ctx, ()) = event_ctx.record_decided(result)?;

        // ------------------- Business Logic -------------------
        C::get_warehouse_health_totals(warehouse_id, context.v1_state.catalog).await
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
) -> Result<(WarehouseDecisionScope, bool), AuthZError> {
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
            &event_ctx.deciding(),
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
    record: &ListingRecord<WarehouseId, Unresolved, CatalogWarehouseAction>,
    deciding: &DecidingRequest<'_>,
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
            deciding,
            &batch,
            &tables,
            CatalogTableAction::GetHealth,
        )
        .await
        .map_err(|error| record.record_failure(error))?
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
) -> Result<(ArcResolvedWarehouse, TableInfo, bool), AuthZError> {
    let authorizer = &state.authz;
    let deciding = event_ctx.deciding();
    let table = resolve_table_by_id(
        state,
        CachePolicy::Use,
        warehouse_id,
        table_id,
        TabularListFlags::all(),
    )
    .await?;
    let table = authorizer
        .require_table_action(&deciding, table, event_ctx.action().clone())
        .await?;

    let can_see_tasks = may_see_tasks(authorizer, &deciding, &table).await?;
    let (warehouse, _namespace, table) = table.into_parts();
    Ok((warehouse, table, can_see_tasks))
}

/// Whether the caller may see the tasks of `table`: `GetAllTasks` on the warehouse, or else
/// `GetTasks` on the table. The request does not need it.
async fn may_see_tasks<A: Authorizer>(
    authorizer: &A,
    deciding: &DecidingRequest<'_>,
    table: &TableDecisionScope,
) -> Result<bool, AuthZError> {
    let deciding = deciding.extra();
    let warehouse = table.to_warehouse_scope();
    let of_all_tables = authorizer
        .are_allowed_warehouse_actions_vec(
            &deciding,
            None,
            &warehouse,
            &[CatalogWarehouseAction::GetAllTasks],
        )
        .await;
    if single_answer(of_all_tables)? {
        return Ok(true);
    }
    Ok(may_get_tasks_of_table(authorizer, &deciding, table).await?)
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::service::table_health::{NotMeasurableReason, Severity};

    /// Every reason a run stores reads back with its name and path. A renamed reason fails here.
    #[test]
    fn every_reason_keeps_its_wire_name() {
        let path = || "s3://b/f".to_string();
        for (reason, expected) in [
            (
                NotMeasurableReason::Encrypted,
                serde_json::json!({"reason": "encrypted"}),
            ),
            (
                NotMeasurableReason::TimeLimit,
                serde_json::json!({"reason": "time-limit"}),
            ),
            (
                NotMeasurableReason::MissingFileSize { path: path() },
                serde_json::json!({"reason": "missing-file-size", "path": "s3://b/f"}),
            ),
            (
                NotMeasurableReason::MetadataUnreadable { path: path() },
                serde_json::json!({"reason": "metadata-unreadable", "path": "s3://b/f"}),
            ),
            (
                NotMeasurableReason::MetadataTooLarge { path: path() },
                serde_json::json!({"reason": "metadata-too-large", "path": "s3://b/f"}),
            ),
            (
                NotMeasurableReason::MetadataMissing { path: path() },
                serde_json::json!({"reason": "metadata-missing", "path": "s3://b/f"}),
            ),
        ] {
            let read: TableHealthNotMeasurableReason =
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
