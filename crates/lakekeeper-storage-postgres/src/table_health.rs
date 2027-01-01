use std::collections::HashSet;

use base64::Engine as _;
use chrono::{DateTime, SubsecRound as _, Utc};
use lakekeeper::{
    WarehouseId,
    api::{
        ErrorModel, Result,
        iceberg::v1::{PaginatedMapping, PaginationQuery},
        management::v1::table_health::{
            GetTableHealthResponse, GetTableHealthTotalsResponse,
            TableHealthEvaluationVersionCount, TableHealthFailureReason, TableHealthFinding,
            TableHealthFindingSeverity, TableHealthOrderBy, TableHealthSoftDeletedTotals,
            TableHealthStatus, TableHealthSummary,
        },
    },
    service::{
        InvalidPaginationToken, TableId,
        table_health::{
            self, EarlierEvaluation, EvaluationOutcome, HealthCommitState, HealthSwitch, NextRun,
            Severity, TableHealthWrite, TableHealthWriteOutcome, TableToEvaluate,
        },
        tasks::{TaskId, table_health_queue},
    },
};
use serde::Deserialize;
use sqlx::types::Json;
use uuid::Uuid;

use crate::{dbutils::DBErrorHandler as _, tabular::table::lock_table_metadata_location};

#[derive(Debug, Clone, Copy, PartialEq, Eq, sqlx::Type)]
#[sqlx(type_name = "health_status", rename_all = "kebab-case")]
enum DbHealthStatus {
    Evaluated,
    EvaluationFailed,
}

impl From<DbHealthStatus> for TableHealthStatus {
    fn from(status: DbHealthStatus) -> Self {
        match status {
            DbHealthStatus::Evaluated => TableHealthStatus::Evaluated,
            DbHealthStatus::EvaluationFailed => TableHealthStatus::EvaluationFailed,
        }
    }
}

/// `max_severity` as stored: 0 for no finding, then increasing with the severity.
fn db_severity(severity: Option<Severity>) -> i16 {
    match severity {
        None => 0,
        Some(Severity::Info) => 1,
        Some(Severity::Warning) => 2,
        Some(Severity::Critical) => 3,
    }
}

/// The severity of a stored `max_severity`. The table's check allows 0 to 3 only. A row whose
/// evaluation failed has no findings and so no severity: its stored `warning` only ranks it.
fn severity_from_db(status: DbHealthStatus, severity: i16) -> Option<TableHealthFindingSeverity> {
    match severity {
        _ if status == DbHealthStatus::EvaluationFailed => None,
        1 => Some(TableHealthFindingSeverity::Info),
        2 => Some(TableHealthFindingSeverity::Warning),
        3.. => Some(TableHealthFindingSeverity::Critical),
        _ => None,
    }
}

pub(crate) async fn write_table_health(
    write: &TableHealthWrite,
    transaction: &mut sqlx::Transaction<'_, sqlx::Postgres>,
) -> Result<TableHealthWriteOutcome> {
    // `FOR SHARE`: waits for a running commit and holds off later ones.
    let Some(current_location) =
        lock_table_metadata_location(write.warehouse_id, write.table_id, &mut *transaction)
            .await
            .map_err(ErrorModel::from)?
    else {
        return Ok(TableHealthWriteOutcome::TableGone);
    };
    let switch = sqlx::query!(
        r#"
        SELECT coalesce((SELECT config -> 'enable-table-health' = 'true'::jsonb
                         FROM task_config
                         WHERE warehouse_id = $1 AND queue_name = $3), false) AS "warehouse_enabled!",
               (SELECT value FROM table_properties
                WHERE warehouse_id = $1 AND table_id = $2 AND key = $4) AS "property?"
        "#,
        *write.warehouse_id,
        *write.table_id,
        table_health_queue::QUEUE_NAME.as_str(),
        table_health::PROPERTY_HEALTH_ENABLED,
    )
    .fetch_one(&mut **transaction)
    .await
    .map_err(|e| e.into_error_model("Error reading the table health switches".to_string()))?;
    match table_health::health_switch(switch.warehouse_enabled, switch.property.as_deref()) {
        HealthSwitch::On => {}
        HealthSwitch::OffForTable => {
            delete_table_health(write.warehouse_id, &[write.table_id], transaction).await?;
            return Ok(TableHealthWriteOutcome::Skipped);
        }
        HealthSwitch::OffForWarehouse => return Ok(TableHealthWriteOutcome::Skipped),
    }
    // Rounded to what Postgres stores, so the returned time equals the stored one.
    let evaluated_at = Utc::now().trunc_subsecs(6);
    let next_run = NextRun {
        not_before: evaluated_at + write.next_run_delay,
        location_changed: current_location != write.metadata_location,
    };
    if next_run.location_changed
        && matches!(
            write.outcome,
            EvaluationOutcome::Failed(table_health::FailureReason::MetadataMissing { .. })
        )
    {
        return Ok(TableHealthWriteOutcome::Raced(next_run));
    }

    let sizes = write.sizes();
    let status = if sizes.is_some() {
        DbHealthStatus::Evaluated
    } else {
        DbHealthStatus::EvaluationFailed
    };
    let finding_count = i32::try_from(write.findings().len()).unwrap_or(i32::MAX);
    let written = sqlx::query_scalar!(
        r#"
        INSERT INTO health_iceberg_table (warehouse_id, table_id, evaluation_version, status,
                                          evaluated_at, next_not_before, max_severity,
                                          finding_count, result, live_data_bytes,
                                          live_delete_bytes, live_metadata_bytes)
        VALUES ($1, $2, $3, $4, $5, $6, $7, $8, $9, $10, $11, $12)
        ON CONFLICT (warehouse_id, table_id) DO UPDATE SET
            evaluation_version  = excluded.evaluation_version,
            status              = excluded.status,
            evaluated_at        = excluded.evaluated_at,
            next_not_before     = excluded.next_not_before,
            max_severity        = excluded.max_severity,
            finding_count       = excluded.finding_count,
            result              = excluded.result,
            live_data_bytes     = excluded.live_data_bytes,
            live_delete_bytes   = excluded.live_delete_bytes,
            live_metadata_bytes = excluded.live_metadata_bytes
        WHERE health_iceberg_table.evaluation_version <= excluded.evaluation_version
        RETURNING true AS "written!"
        "#,
        *write.warehouse_id,
        *write.table_id,
        write.evaluation_version,
        status as _,
        evaluated_at,
        next_run.not_before,
        db_severity(write.max_severity()),
        finding_count,
        Json(write.result()) as _,
        sizes.map(|sizes| sizes.live_data_bytes),
        sizes.map(|sizes| sizes.live_delete_bytes),
        sizes.map(|sizes| sizes.live_metadata_bytes),
    )
    .fetch_optional(&mut **transaction)
    .await
    .map_err(|e| e.into_error_model("Error writing table health".to_string()))?;

    Ok(if written.is_some() {
        TableHealthWriteOutcome::Written(next_run)
    } else {
        TableHealthWriteOutcome::NewerExists(next_run)
    })
}

/// The warehouse switch and the `next_not_before` of the given tables, in one statement.
pub(crate) async fn health_not_before(
    warehouse_id: WarehouseId,
    table_ids: &[TableId],
    transaction: &mut sqlx::Transaction<'_, sqlx::Postgres>,
) -> Result<HealthCommitState> {
    let table_ids = table_ids.iter().map(|id| **id).collect::<Vec<_>>();
    let rows = sqlx::query!(
        r#"
        SELECT s.enabled AS "warehouse_enabled!",
               -- The task lists' rule for an id taken by a later table: a task created before
               -- the table that holds the id belongs to an earlier table.
               ARRAY(SELECT t.task_id
                     FROM task t
                     JOIN tabular tb
                          ON tb.warehouse_id = t.warehouse_id AND tb.tabular_id = t.entity_id
                     WHERE t.warehouse_id = $1
                       AND t.queue_name = $3
                       AND t.entity_type = 'table'
                       AND t.entity_id = ANY($2::uuid[])
                       AND t.status = 'scheduled'
                       AND t.created_at < tb.created_at
                     ORDER BY t.task_id) AS "earlier_holder_tasks!",
               h.table_id AS "table_id?",
               h.next_not_before AS "next_not_before?"
        FROM (SELECT coalesce((SELECT config -> 'enable-table-health' = 'true'::jsonb
                               FROM task_config
                               WHERE warehouse_id = $1 AND queue_name = $3), false) AS enabled) s
        LEFT JOIN health_iceberg_table h
               ON h.warehouse_id = $1 AND h.table_id = ANY($2::uuid[])
        "#,
        *warehouse_id,
        &table_ids,
        table_health_queue::QUEUE_NAME.as_str(),
    )
    .fetch_all(&mut **transaction)
    .await
    .map_err(|e| e.into_error_model("Error reading table health before a commit".to_string()))?;

    Ok(HealthCommitState {
        warehouse_enabled: rows.first().is_some_and(|row| row.warehouse_enabled),
        earlier_holder_tasks: rows.first().map_or_else(Vec::new, |row| {
            row.earlier_holder_tasks
                .iter()
                .copied()
                .map(TaskId::from)
                .collect()
        }),
        next_not_before: rows
            .into_iter()
            .filter_map(|row| Some((TableId::from(row.table_id?), row.next_not_before?)))
            .collect(),
    })
}

/// Reads only snapshot ids and operations: the caller holds a lock that commits wait for.
pub(crate) async fn table_maintained_since(
    warehouse_id: WarehouseId,
    table_id: TableId,
    evaluated_snapshots: &HashSet<i64>,
    transaction: &mut sqlx::Transaction<'_, sqlx::Postgres>,
) -> Result<Option<DateTime<Utc>>> {
    let evaluated_snapshots = evaluated_snapshots.iter().copied().collect::<Vec<_>>();
    let last_updated_ms = sqlx::query_scalar!(
        r#"
        SELECT t.last_updated_ms
        FROM "table" t
        WHERE t.warehouse_id = $1
          AND t.table_id = $2
          AND (EXISTS (SELECT 1
                       FROM unnest($3::bigint[]) AS evaluated(snapshot_id)
                       WHERE NOT EXISTS (SELECT 1
                                         FROM table_snapshot s
                                         WHERE s.warehouse_id = $1
                                           AND s.table_id = $2
                                           AND s.snapshot_id = evaluated.snapshot_id))
               OR EXISTS (SELECT 1
                          FROM table_snapshot s
                          WHERE s.warehouse_id = $1
                            AND s.table_id = $2
                            AND s.summary ->> 'operation' = 'replace'
                            AND s.snapshot_id <> ALL ($3::bigint[])))
        "#,
        *warehouse_id,
        *table_id,
        &evaluated_snapshots,
    )
    .fetch_optional(&mut **transaction)
    .await
    .map_err(|e| e.into_error_model("Error reading the changes since an evaluation".to_string()))?;
    Ok(last_updated_ms.and_then(DateTime::from_timestamp_millis))
}

pub(crate) async fn delete_table_health(
    warehouse_id: WarehouseId,
    table_ids: &[TableId],
    transaction: &mut sqlx::Transaction<'_, sqlx::Postgres>,
) -> Result<()> {
    let table_ids = table_ids.iter().map(|id| **id).collect::<Vec<_>>();
    sqlx::query!(
        "DELETE FROM health_iceberg_table WHERE warehouse_id = $1 AND table_id = ANY($2::uuid[])",
        *warehouse_id,
        &table_ids,
    )
    .execute(&mut **transaction)
    .await
    .map_err(|e| e.into_error_model("Error deleting table health".to_string()))?;
    Ok(())
}

pub(crate) async fn list_tables_to_evaluate(
    warehouse_id: WarehouseId,
    after: Option<TableId>,
    limit: i64,
    transaction: &mut sqlx::Transaction<'_, sqlx::Postgres>,
) -> Result<Vec<TableToEvaluate>> {
    // The first page starts at the nil UUID, the smallest id, so it needs no `IS NULL` branch.
    let Some(from) = after.map_or(Some(0), |id| id.as_u128().checked_add(1)) else {
        return Ok(Vec::new());
    };
    let rows = sqlx::query!(
        r#"
        SELECT t.tabular_id AS table_id,
               t.tabular_namespace_name AS namespace,
               t.name,
               p.value AS "health_property?"
        FROM tabular t
        LEFT JOIN table_properties p
               ON p.warehouse_id = t.warehouse_id AND p.table_id = t.tabular_id AND p.key = $3
        WHERE t.warehouse_id = $1
          AND t.typ = 'table'
          AND t.metadata_location IS NOT NULL
          AND t.tabular_id >= $2
        ORDER BY t.tabular_id
        LIMIT $4
        "#,
        *warehouse_id,
        Uuid::from_u128(from),
        table_health::PROPERTY_HEALTH_ENABLED,
        limit,
    )
    .fetch_all(&mut **transaction)
    .await
    .map_err(|e| e.into_error_model("Error listing tables to evaluate".to_string()))?;

    Ok(rows
        .into_iter()
        .map(|row| TableToEvaluate {
            table_id: TableId::from(row.table_id),
            name: row.namespace.into_iter().chain([row.name]).collect(),
            health_property: row.health_property,
        })
        .collect())
}

/// A task that was never picked has attempt 0; a waiting retry has a higher one.
pub(crate) async fn move_health_evaluations_earlier(
    warehouse_id: WarehouseId,
    evaluations: &[EarlierEvaluation],
    transaction: &mut sqlx::Transaction<'_, sqlx::Postgres>,
) -> Result<()> {
    if evaluations.is_empty() {
        return Ok(());
    }
    let table_ids = evaluations
        .iter()
        .map(|evaluation| *evaluation.table_id)
        .collect::<Vec<_>>();
    let dues = evaluations
        .iter()
        .map(|evaluation| evaluation.due)
        .collect::<Vec<_>>();
    let retries = evaluations
        .iter()
        .map(|evaluation| evaluation.retry)
        .collect::<Vec<_>>();
    sqlx::query!(
        r#"
        UPDATE task t SET scheduled_for = earlier.due
        FROM unnest($2::uuid[], $3::timestamptz[], $4::bool[]) AS earlier(table_id, due, retry)
        WHERE t.warehouse_id = $1
          AND t.queue_name = $5
          AND t.entity_type = 'table'
          AND t.entity_id = earlier.table_id
          AND t.status = 'scheduled'
          AND t.scheduled_for > earlier.due
          AND (t.attempt = 0 OR earlier.retry)
        "#,
        *warehouse_id,
        &table_ids,
        &dues,
        &retries,
        table_health_queue::QUEUE_NAME.as_str(),
    )
    .execute(&mut **transaction)
    .await
    .map_err(|e| e.into_error_model("Error moving table health evaluations".to_string()))?;
    Ok(())
}

/// Position in the ranking: the last row's sort keys.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
struct RankToken {
    max_severity: i16,
    live_data_bytes: i64,
    table_id: Uuid,
}

impl RankToken {
    fn encode(self) -> String {
        let RankToken {
            max_severity,
            live_data_bytes,
            table_id,
        } = self;
        base64::prelude::BASE64_URL_SAFE_NO_PAD
            .encode(format!("s&{max_severity}&{live_data_bytes}&{table_id}"))
    }

    /// Reads a token of the ranking in `order_by`. A token of another order is invalid.
    fn decode(token: &str, order_by: TableHealthOrderBy) -> Result<Self, InvalidPaginationToken> {
        let invalid = || InvalidPaginationToken::new("Invalid table health page token", token);
        let decoded = base64::prelude::BASE64_URL_SAFE_NO_PAD
            .decode(token)
            .ok()
            .and_then(|bytes| String::from_utf8(bytes).ok())
            .ok_or_else(invalid)?;
        let parts = decoded.split('&').collect::<Vec<_>>();
        let parsed = match (order_by, parts.as_slice()) {
            (TableHealthOrderBy::Severity, ["s", severity, bytes, id]) => (|| {
                Some(RankToken {
                    max_severity: severity.parse().ok()?,
                    live_data_bytes: bytes.parse().ok()?,
                    table_id: id.parse().ok()?,
                })
            })(),
            _ => None,
        };
        parsed.ok_or_else(invalid)
    }
}

/// A row of the ranking. `rank_bytes` is the second sort key.
struct RankingRow {
    table_id: Uuid,
    namespace: Vec<String>,
    name: String,
    status: DbHealthStatus,
    max_severity: i16,
    finding_count: i32,
    live_data_bytes: Option<i64>,
    live_delete_bytes: Option<i64>,
    live_metadata_bytes: Option<i64>,
    failure_reason: Option<Json<TableHealthFailureReason>>,
    evaluated_at: DateTime<Utc>,
    evaluation_version: i32,
    rank_bytes: i64,
}

/// The ranking's sort expressions are the same as in the index
/// `health_iceberg_table_rank_severity`, so that a page reads only its rows from the index.
fn rank_by_severity(
    warehouse_id: WarehouseId,
    include_soft_deleted: bool,
    token: Option<RankToken>,
    page_size: i64,
) -> sqlx::query::Map<
    'static,
    sqlx::Postgres,
    impl FnMut(sqlx::postgres::PgRow) -> Result<RankingRow, sqlx::Error> + Send,
    sqlx::postgres::PgArguments,
> {
    // The first page starts after a key above every row, so the query has no `IS NULL` branch.
    let token = token.unwrap_or(RankToken {
        max_severity: i16::MAX,
        live_data_bytes: i64::MAX,
        table_id: Uuid::max(),
    });
    sqlx::query_as!(
        RankingRow,
        r#"
                SELECT h.table_id,
                       t.tabular_namespace_name AS namespace,
                       t.name,
                       h.status AS "status: DbHealthStatus",
                       h.max_severity,
                       h.finding_count,
                       h.live_data_bytes,
                       h.live_delete_bytes,
                       h.live_metadata_bytes,
                       CASE WHEN h.status = 'evaluation-failed'
                           THEN h.result -> 'failure-reason' END
                           AS "failure_reason: Json<TableHealthFailureReason>",
                       h.evaluated_at,
                       h.evaluation_version,
                       coalesce(h.live_data_bytes, -1) AS "rank_bytes!"
                FROM health_iceberg_table h
                JOIN tabular t ON t.warehouse_id = h.warehouse_id AND t.tabular_id = h.table_id
                WHERE h.warehouse_id = $1
                  AND t.typ = 'table'
                  AND ($2 OR t.deleted_at IS NULL)
                  AND (h.max_severity, coalesce(h.live_data_bytes, -1), h.table_id)
                      < ($3, $4, $5)
                ORDER BY h.max_severity DESC,
                         coalesce(h.live_data_bytes, -1) DESC,
                         h.table_id DESC
                LIMIT $6
                "#,
        *warehouse_id,
        include_soft_deleted,
        token.max_severity,
        token.live_data_bytes,
        token.table_id,
        page_size,
    )
}

pub(crate) async fn list_table_health(
    warehouse_id: WarehouseId,
    order_by: TableHealthOrderBy,
    include_soft_deleted: bool,
    PaginationQuery {
        page_size,
        page_token,
    }: PaginationQuery,
    connection: &mut sqlx::PgConnection,
) -> Result<PaginatedMapping<TableId, TableHealthSummary>> {
    let page_size = lakekeeper::CONFIG.page_size_or_pagination_default(page_size);
    let token = page_token
        .as_option()
        .map(|token| RankToken::decode(token, order_by))
        .transpose()?;

    let rows = match order_by {
        TableHealthOrderBy::Severity => {
            rank_by_severity(warehouse_id, include_soft_deleted, token, page_size)
                .fetch_all(connection)
                .await
        }
    }
    .map_err(|e| e.into_error_model("Error listing table health".to_string()))?;

    let mut page = PaginatedMapping::with_capacity(rows.len());
    for row in rows {
        let token = RankToken {
            max_severity: row.max_severity,
            live_data_bytes: row.rank_bytes,
            table_id: row.table_id,
        };
        let table_id = TableId::from(row.table_id);
        page.insert(
            table_id,
            TableHealthSummary {
                table_id,
                namespace: row.namespace,
                name: row.name,
                status: row.status.into(),
                failure_reason: row.failure_reason.map(|Json(reason)| reason),
                max_severity: severity_from_db(row.status, row.max_severity),
                finding_count: row.finding_count,
                live_data_bytes: row.live_data_bytes,
                live_delete_bytes: row.live_delete_bytes,
                live_metadata_bytes: row.live_metadata_bytes,
                evaluated_at: row.evaluated_at,
                evaluation_version: row.evaluation_version,
            },
            token.encode(),
        );
    }
    Ok(page)
}

/// The `result` column as the detail route reads it. Keys a newer version adds are ignored.
#[derive(Debug, PartialEq, Deserialize)]
#[serde(rename_all = "kebab-case")]
struct StoredResult {
    failure_reason: Option<TableHealthFailureReason>,
    #[serde(default)]
    findings: Vec<TableHealthFinding>,
    metadata_location: Option<String>,
    snapshot_id: Option<i64>,
    run_duration_ms: Option<i64>,
    manifests_read: Option<i64>,
}

pub(crate) async fn get_table_health(
    warehouse_id: WarehouseId,
    table_id: TableId,
    connection: &sqlx::PgPool,
) -> Result<Option<GetTableHealthResponse>> {
    let row = sqlx::query!(
        r#"
        SELECT t.tabular_namespace_name AS namespace,
               t.name,
               h.status AS "status: DbHealthStatus",
               h.max_severity,
               h.finding_count,
               h.live_data_bytes,
               h.live_delete_bytes,
               h.live_metadata_bytes,
               h.evaluated_at,
               h.evaluation_version,
               h.next_not_before,
               h.result AS "result: Json<StoredResult>"
        FROM health_iceberg_table h
        JOIN tabular t ON t.warehouse_id = h.warehouse_id AND t.tabular_id = h.table_id
        WHERE h.warehouse_id = $1 AND h.table_id = $2
        "#,
        *warehouse_id,
        *table_id,
    )
    .fetch_optional(connection)
    .await
    .map_err(|e| e.into_error_model("Error reading table health".to_string()))?;

    Ok(row.map(|row| {
        let Json(result) = row.result;
        GetTableHealthResponse {
            table_id,
            namespace: row.namespace,
            name: row.name,
            status: row.status.into(),
            failure_reason: result.failure_reason,
            max_severity: severity_from_db(row.status, row.max_severity),
            finding_count: row.finding_count,
            live_data_bytes: row.live_data_bytes,
            live_delete_bytes: row.live_delete_bytes,
            live_metadata_bytes: row.live_metadata_bytes,
            evaluated_at: Some(row.evaluated_at),
            evaluation_version: Some(row.evaluation_version),
            findings: result.findings,
            run_duration_ms: result.run_duration_ms,
            metadata_location: result.metadata_location,
            snapshot_id: result.snapshot_id,
            manifests_read: result.manifests_read,
            next_not_before: Some(row.next_not_before),
            task: None,
        }
    }))
}

/// Counts and sums over the Iceberg tables of the warehouse, read in one statement.
pub(crate) async fn get_warehouse_health_totals(
    warehouse_id: WarehouseId,
    connection: &sqlx::PgPool,
) -> Result<GetTableHealthTotalsResponse> {
    let row = sqlx::query!(
        r#"
        WITH t AS (
            SELECT tb.deleted_at IS NOT NULL AS deleted,
                   h.status,
                   h.evaluation_version,
                   h.live_data_bytes,
                   h.live_delete_bytes,
                   h.live_metadata_bytes
            FROM tabular tb
            LEFT JOIN health_iceberg_table h
                   ON h.warehouse_id = tb.warehouse_id AND h.table_id = tb.tabular_id
            WHERE tb.warehouse_id = $1 AND tb.typ = 'table'
        )
        -- A sum of bigints is a numeric: stop it at the largest bigint.
        SELECT count(*) AS "tables!",
               count(*) FILTER (WHERE status = 'evaluated') AS "tables_evaluated!",
               count(*) FILTER (WHERE status = 'evaluation-failed') AS "tables_with_failed_evaluation!",
               least(coalesce(sum(live_data_bytes), 0), 9223372036854775807)::bigint
                   AS "live_data_bytes!",
               least(coalesce(sum(live_delete_bytes), 0), 9223372036854775807)::bigint
                   AS "live_delete_bytes!",
               least(coalesce(sum(live_metadata_bytes), 0), 9223372036854775807)::bigint
                   AS "live_metadata_bytes!",
               count(*) FILTER (WHERE deleted) AS "soft_deleted_tables!",
               least(coalesce(sum(live_data_bytes) FILTER (WHERE deleted), 0), 9223372036854775807)::bigint
                   AS "soft_deleted_live_data_bytes!",
               least(coalesce(sum(live_delete_bytes) FILTER (WHERE deleted), 0), 9223372036854775807)::bigint
                   AS "soft_deleted_live_delete_bytes!",
               least(coalesce(sum(live_metadata_bytes) FILTER (WHERE deleted), 0), 9223372036854775807)::bigint
                   AS "soft_deleted_live_metadata_bytes!",
               (SELECT coalesce(jsonb_agg(jsonb_build_object(
                           'version', v.evaluation_version,
                           'tables', v.tables) ORDER BY v.evaluation_version), '[]'::jsonb)
                FROM (SELECT evaluation_version, count(*) AS tables
                      FROM health_iceberg_table
                      WHERE warehouse_id = $1
                      GROUP BY evaluation_version) v
               ) AS "versions!: Json<Vec<TableHealthEvaluationVersionCount>>",
               coalesce((SELECT config -> 'enable-table-health' = 'true'::jsonb
                         FROM task_config
                         WHERE warehouse_id = $1 AND queue_name = $2), false) AS "enabled!"
        FROM t
        "#,
        *warehouse_id,
        table_health_queue::QUEUE_NAME.as_str(),
    )
    .fetch_one(connection)
    .await
    .map_err(|e| e.into_error_model("Error reading warehouse health totals".to_string()))?;

    Ok(GetTableHealthTotalsResponse {
        tables: row.tables,
        tables_evaluated: row.tables_evaluated,
        tables_with_failed_evaluation: row.tables_with_failed_evaluation,
        tables_without_value: row.tables - row.tables_evaluated,
        live_data_bytes: row.live_data_bytes,
        live_delete_bytes: row.live_delete_bytes,
        live_metadata_bytes: row.live_metadata_bytes,
        soft_deleted: TableHealthSoftDeletedTotals {
            tables: row.soft_deleted_tables,
            live_data_bytes: row.soft_deleted_live_data_bytes,
            live_delete_bytes: row.soft_deleted_live_delete_bytes,
            live_metadata_bytes: row.soft_deleted_live_metadata_bytes,
        },
        evaluation_versions: row.versions.0,
        enabled: row.enabled,
    })
}

#[cfg(test)]
mod tests {
    use std::{str::FromStr, time::Duration};

    use base64::Engine as _;
    use chrono::{DateTime, Utc};
    use lakekeeper::{
        WarehouseId,
        api::{
            iceberg::{types::PageToken, v1::PaginationQuery},
            management::v1::table_health::{
                GetTableHealthResponse, TableHealthFailureReason as ApiReason, TableHealthFinding,
                TableHealthFindingSeverity, TableHealthOrderBy, TableHealthSeverityBasis,
                TableHealthStatus, TableHealthSummary,
            },
        },
        service::{
            TableId, TabularId,
            table_health::{
                Evaluation, EvaluationOutcome, FailureReason, Finding, FindingDetails, NextRun,
                Severity, SeverityBasis, SeverityMetric, Sizes, TableHealthWrite,
                TableHealthWriteOutcome,
                finding_details::{EqualityDeletesEvidence, EqualityDeletesThresholds},
            },
        },
    };
    use lakekeeper_io::Location;
    use serde_json::{Value, json};
    use uuid::Uuid;

    use super::{
        RankToken, StoredResult, get_table_health, get_warehouse_health_totals, list_table_health,
        list_tables_to_evaluate, rank_by_severity, table_maintained_since, write_table_health,
    };
    use crate::{
        CatalogState,
        tabular::{
            drop_tabular, mark_tabular_as_deleted,
            table::tests::{InitializedTable, initialize_table},
        },
        warehouse::test::initialize_warehouse,
    };

    fn json_object(value: Value) -> serde_json::Map<String, Value> {
        serde_json::from_value(value).unwrap()
    }

    struct Row {
        status: &'static str,
        max_severity: i16,
        /// Live data, delete and metadata bytes.
        sizes: Option<(i64, i64, i64)>,
        result: Value,
    }

    fn evaluated() -> Row {
        Row {
            status: "evaluated",
            max_severity: 2,
            sizes: Some((100, 0, 10)),
            result: json!({"failure-reason": null, "findings": []}),
        }
    }

    fn evaluation_failed() -> Row {
        Row {
            status: "evaluation-failed",
            max_severity: 2,
            sizes: None,
            result: json!({"failure-reason": {"reason": "encrypted"}, "findings": []}),
        }
    }

    async fn insert(
        pool: &sqlx::PgPool,
        warehouse_id: WarehouseId,
        table_id: Uuid,
        row: Row,
    ) -> Result<(), sqlx::Error> {
        sqlx::query(
            "INSERT INTO health_iceberg_table (warehouse_id, table_id, evaluation_version, \
             status, evaluated_at, next_not_before, max_severity, finding_count, result, \
             live_data_bytes, live_delete_bytes, live_metadata_bytes) \
             VALUES ($1, $2, 1, $3::health_status, now(), now(), $4, 0, $5, $6, $7, $8)",
        )
        .bind(*warehouse_id)
        .bind(table_id)
        .bind(row.status)
        .bind(row.max_severity)
        .bind(row.result)
        .bind(row.sizes.map(|sizes| sizes.0))
        .bind(row.sizes.map(|sizes| sizes.1))
        .bind(row.sizes.map(|sizes| sizes.2))
        .execute(pool)
        .await
        .map(|_| ())
    }

    /// Name of the constraint that `row` violates.
    async fn violated_constraint(
        pool: &sqlx::PgPool,
        warehouse_id: WarehouseId,
        table_id: Uuid,
        row: Row,
    ) -> String {
        let err = insert(pool, warehouse_id, table_id, row)
            .await
            .expect_err("the row must be rejected");
        err.as_database_error()
            .and_then(|e| e.constraint())
            .expect("a constraint violation")
            .to_string()
    }

    async fn row_count(pool: &sqlx::PgPool, table_id: Uuid) -> i64 {
        sqlx::query_scalar("SELECT count(*) FROM health_iceberg_table WHERE table_id = $1")
            .bind(table_id)
            .fetch_one(pool)
            .await
            .unwrap()
    }

    async fn setup(pool: &sqlx::PgPool) -> (CatalogState, WarehouseId, InitializedTable) {
        let state = CatalogState::from_pools(pool.clone(), pool.clone());
        let (_, warehouse_id) = initialize_warehouse(state.clone(), None, None, None, true).await;
        let table = initialize_table(warehouse_id, state.clone(), false, None, None, None).await;
        set_warehouse_switch(pool, warehouse_id, true).await;
        // The location the writes in these tests evaluated.
        sqlx::query("UPDATE tabular SET metadata_location = $1 WHERE tabular_id = $2")
            .bind(EVALUATED_LOCATION)
            .bind(*table.table_id)
            .execute(pool)
            .await
            .unwrap();
        (state, warehouse_id, table)
    }

    /// Store the warehouse's `table_health` queue config with the switch `enabled`.
    async fn set_warehouse_switch(pool: &sqlx::PgPool, warehouse_id: WarehouseId, enabled: bool) {
        sqlx::query(
            "INSERT INTO task_config (queue_name, project_id, warehouse_id, config) \
             SELECT 'table_health', project_id, warehouse_id, \
                    jsonb_build_object('enable-table-health', $2) \
             FROM warehouse WHERE warehouse_id = $1 \
             ON CONFLICT (queue_name, project_id, warehouse_id) DO UPDATE SET config = excluded.config",
        )
        .bind(*warehouse_id)
        .bind(enabled)
        .execute(pool)
        .await
        .unwrap();
    }

    /// A change since the evaluated snapshots is maintenance if it replaced files or removed an
    /// evaluated snapshot. An inactive warehouse doesn't change the answer.
    #[lakekeeper_storage_postgres::db_test]
    async fn a_replace_or_a_removed_snapshot_since_the_evaluation_is_maintenance(
        pool: sqlx::PgPool,
    ) {
        let (_, warehouse_id, table) = setup(&pool).await;
        sqlx::query("UPDATE warehouse SET status = 'inactive' WHERE warehouse_id = $1")
            .bind(*warehouse_id)
            .execute(&pool)
            .await
            .unwrap();
        let last_updated_ms: i64 =
            sqlx::query_scalar(r#"SELECT last_updated_ms FROM "table" WHERE table_id = $1"#)
                .bind(*table.table_id)
                .fetch_one(&pool)
                .await
                .unwrap();
        let updated_at = DateTime::from_timestamp_millis(last_updated_ms);
        assert!(updated_at.is_some());

        for (evaluated, current, expected) in [
            (vec![], vec![], None),
            (vec![1, 2], vec![(1, "append"), (2, "append")], None),
            (
                vec![1, 2],
                vec![(1, "append"), (2, "append"), (3, "append")],
                None,
            ),
            (
                vec![1, 2],
                vec![(1, "append"), (2, "append"), (3, "replace")],
                updated_at,
            ),
            (vec![1, 2], vec![(2, "append"), (3, "append")], updated_at),
            // A replace that was evaluated is not new.
            (vec![1, 2], vec![(1, "append"), (2, "replace")], None),
            (vec![], vec![(1, "replace")], updated_at),
            (vec![1], vec![], updated_at),
        ] {
            let mut transaction = pool.begin().await.unwrap();
            sqlx::query("DELETE FROM table_snapshot WHERE table_id = $1")
                .bind(*table.table_id)
                .execute(&mut *transaction)
                .await
                .unwrap();
            for (snapshot_id, operation) in &current {
                sqlx::query(
                    "INSERT INTO table_snapshot (warehouse_id, table_id, snapshot_id, \
                     sequence_number, manifest_list, summary, timestamp_ms) \
                     VALUES ($1, $2, $3, $3, '', jsonb_build_object('operation', $4::text), 0)",
                )
                .bind(*warehouse_id)
                .bind(*table.table_id)
                .bind(i64::from(*snapshot_id))
                .bind(operation)
                .execute(&mut *transaction)
                .await
                .unwrap();
            }
            let evaluated_snapshots = evaluated.iter().copied().collect();
            assert_eq!(
                table_maintained_since(
                    warehouse_id,
                    table.table_id,
                    &evaluated_snapshots,
                    &mut transaction,
                )
                .await
                .unwrap(),
                expected,
                "evaluated {evaluated:?}, now {current:?}"
            );
        }
    }

    /// Health off for the table: the warehouse switch keeps the stored row, the table property
    /// false deletes it. The property true wins over the warehouse switch.
    #[lakekeeper_storage_postgres::db_test]
    async fn a_table_where_health_is_off_stores_nothing(pool: sqlx::PgPool) {
        let (_, warehouse_id, table) = setup(&pool).await;
        let health = health_write(warehouse_id, table.table_id, 1, evaluated_with_finding());
        written(write(&pool, &health).await);
        let stored_before = stored(&pool, table.table_id).await;

        set_warehouse_switch(&pool, warehouse_id, false).await;
        assert_eq!(
            write(&pool, &health).await,
            TableHealthWriteOutcome::Skipped
        );
        assert_eq!(stored(&pool, table.table_id).await, stored_before);

        let set_property = |value: &'static str| {
            sqlx::query(
                "INSERT INTO table_properties (warehouse_id, table_id, key, value) \
                 VALUES ($1, $2, 'lakekeeper.health.enabled', $3) \
                 ON CONFLICT (warehouse_id, table_id, key) DO UPDATE SET value = excluded.value",
            )
            .bind(*warehouse_id)
            .bind(*table.table_id)
            .bind(value)
            .execute(&pool)
        };
        set_property("on").await.unwrap();
        written(write(&pool, &health).await);

        set_warehouse_switch(&pool, warehouse_id, true).await;
        set_property("false").await.unwrap();
        assert_eq!(
            write(&pool, &health).await,
            TableHealthWriteOutcome::Skipped
        );
        assert_eq!(row_count(&pool, *table.table_id).await, 0);
    }

    #[lakekeeper_storage_postgres::db_test]
    async fn checks_reject_inconsistent_rows(pool: sqlx::PgPool) {
        let (_, warehouse_id, table) = setup(&pool).await;
        let id = *table.table_id;

        let with_size = |sizes| Row {
            sizes,
            ..evaluated()
        };
        let unknown_severity = Row {
            max_severity: 4,
            ..evaluated()
        };
        let oversized_result = Row {
            result: json!({"findings": [], "padding": "x".repeat(1_048_576)}),
            ..evaluated()
        };

        for (row, constraint) in [
            (with_size(None), "health_iceberg_table_sizes_check"),
            (
                with_size(Some((-1, 0, 10))),
                "health_iceberg_table_sizes_check",
            ),
            (
                Row {
                    sizes: Some((0, 0, 10)),
                    ..evaluation_failed()
                },
                "health_iceberg_table_sizes_check",
            ),
            (unknown_severity, "health_iceberg_table_max_severity_check"),
            (oversized_result, "health_iceberg_table_result_check"),
        ] {
            assert_eq!(
                violated_constraint(&pool, warehouse_id, id, row).await,
                constraint
            );
        }
        assert_eq!(row_count(&pool, id).await, 0);
    }

    /// A soft-deleted table keeps its row. Dropping the table removes it, and the other table
    /// keeps its row.
    #[lakekeeper_storage_postgres::db_test]
    async fn a_hard_drop_removes_the_row(pool: sqlx::PgPool) {
        let (state, warehouse_id, table) = setup(&pool).await;
        let other = initialize_table(warehouse_id, state, false, None, None, None).await;
        for id in [*table.table_id, *other.table_id] {
            insert(&pool, warehouse_id, id, evaluated()).await.unwrap();
        }
        let tabular_id = TabularId::Table(table.table_id);

        let mut transaction = pool.begin().await.unwrap();
        mark_tabular_as_deleted(warehouse_id, tabular_id, false, None, &mut transaction)
            .await
            .unwrap();
        transaction.commit().await.unwrap();
        assert_eq!(row_count(&pool, *table.table_id).await, 1);

        let mut transaction = pool.begin().await.unwrap();
        drop_tabular(
            warehouse_id,
            tabular_id,
            false,
            None,
            None,
            &mut transaction,
        )
        .await
        .unwrap();
        transaction.commit().await.unwrap();
        assert_eq!(row_count(&pool, *table.table_id).await, 0);
        assert_eq!(row_count(&pool, *other.table_id).await, 1);
    }

    /// Sums past the largest bigint stop there.
    #[lakekeeper_storage_postgres::db_test]
    async fn the_totals_saturate_at_the_largest_bigint(pool: sqlx::PgPool) {
        let (state, warehouse_id, table) = setup(&pool).await;
        let other = initialize_table(warehouse_id, state, false, None, None, None).await;
        for id in [*table.table_id, *other.table_id] {
            let row = Row {
                sizes: Some((i64::MAX, 1, 2)),
                ..evaluated()
            };
            insert(&pool, warehouse_id, id, row).await.unwrap();
        }

        let totals = get_warehouse_health_totals(warehouse_id, &pool)
            .await
            .unwrap();

        assert_eq!(
            (
                totals.tables,
                totals.tables_evaluated,
                totals.live_data_bytes,
                totals.live_delete_bytes,
                totals.live_metadata_bytes
            ),
            (2, 2, i64::MAX, 2, 4)
        );
    }

    /// The pages of tables to evaluate start at the nil UUID and end after the largest one.
    #[lakekeeper_storage_postgres::db_test]
    async fn the_tables_to_evaluate_include_the_smallest_and_largest_ids(pool: sqlx::PgPool) {
        let state = CatalogState::from_pools(pool.clone(), pool.clone());
        let (_, warehouse_id) = initialize_warehouse(state.clone(), None, None, None, true).await;
        for id in [Uuid::nil(), Uuid::max()] {
            initialize_table(
                warehouse_id,
                state.clone(),
                false,
                None,
                Some(TableId::from(id)),
                None,
            )
            .await;
        }
        let page = |after: Option<Uuid>| {
            let pool = pool.clone();
            async move {
                let mut transaction = pool.begin().await.unwrap();
                list_tables_to_evaluate(warehouse_id, after.map(TableId::from), 1, &mut transaction)
                    .await
                    .unwrap()
                    .into_iter()
                    .map(|table| *table.table_id)
                    .collect::<Vec<_>>()
            }
        };

        assert_eq!(page(None).await, vec![Uuid::nil()]);
        assert_eq!(page(Some(Uuid::nil())).await, vec![Uuid::max()]);
        assert_eq!(page(Some(Uuid::max())).await, Vec::<Uuid>::new());
    }

    const EVALUATED_LOCATION: &str = "s3://bucket/t/metadata/00001.metadata.json";

    fn health_write(
        warehouse_id: WarehouseId,
        table_id: TableId,
        version: i32,
        outcome: EvaluationOutcome,
    ) -> TableHealthWrite {
        TableHealthWrite {
            warehouse_id,
            table_id,
            evaluation_version: version,
            next_run_delay: chrono::TimeDelta::hours(1),
            outcome,
            metadata_location: Location::from_str(EVALUATED_LOCATION).unwrap(),
            run_duration: Duration::from_millis(4100),
        }
    }

    fn evaluated_with_finding() -> EvaluationOutcome {
        EvaluationOutcome::Evaluated(Evaluation {
            sizes: Sizes {
                live_data_bytes: 100,
                live_delete_bytes: 20,
                live_metadata_bytes: 3,
            },
            findings: vec![Finding {
                details: FindingDetails::EqualityDeletes {
                    evidence: EqualityDeletesEvidence {
                        count: 150,
                        records: Some(1500),
                        bytes: 20,
                    },
                    thresholds: EqualityDeletesThresholds {
                        min_delete_files: 3,
                    },
                },
                severity: Severity::Warning,
                severity_basis: Some(SeverityBasis {
                    metric: SeverityMetric::MaxEqualityDeleteFilesPerDataFile,
                    value: 120,
                    warning: 100,
                    critical: 1_000,
                }),
            }],
            snapshot_id: Some(7),
            manifests_read: 2,
        })
    }

    async fn write(pool: &sqlx::PgPool, write: &TableHealthWrite) -> TableHealthWriteOutcome {
        let mut transaction = pool.begin().await.unwrap();
        let outcome = write_table_health(write, &mut transaction).await.unwrap();
        transaction.commit().await.unwrap();
        outcome
    }

    /// The next run of a result that was written, with the location unchanged.
    fn written(outcome: TableHealthWriteOutcome) -> NextRun {
        let TableHealthWriteOutcome::Written(next_run) = outcome else {
            panic!("not written: {outcome:?}");
        };
        assert!(!next_run.location_changed);
        next_run
    }

    /// The stored row: version, status, evaluated at, next not before, max severity, finding
    /// count, live data, delete and metadata bytes, result.
    type StoredRow = (
        i32,
        String,
        DateTime<Utc>,
        DateTime<Utc>,
        i16,
        i32,
        Option<i64>,
        Option<i64>,
        Option<i64>,
        Value,
    );

    async fn stored(pool: &sqlx::PgPool, table_id: TableId) -> StoredRow {
        sqlx::query_as(
            "SELECT evaluation_version, status::text, evaluated_at, next_not_before, \
             max_severity, finding_count, live_data_bytes, live_delete_bytes, \
             live_metadata_bytes, result \
             FROM health_iceberg_table WHERE table_id = $1",
        )
        .bind(*table_id)
        .fetch_one(pool)
        .await
        .unwrap()
    }

    #[lakekeeper_storage_postgres::db_test]
    async fn an_evaluated_table_is_stored(pool: sqlx::PgPool) {
        let (_, warehouse_id, table) = setup(&pool).await;

        let outcome = write(
            &pool,
            &health_write(warehouse_id, table.table_id, 1, evaluated_with_finding()),
        )
        .await;

        let next_run = written(outcome);
        assert_eq!(
            stored(&pool, table.table_id).await,
            (
                1,
                "evaluated".to_string(),
                next_run.not_before - chrono::TimeDelta::hours(1),
                next_run.not_before,
                2,
                1,
                Some(100),
                Some(20),
                Some(3),
                json!({
                    "failure-reason": null,
                    "findings": [{
                        "kind": "equality-deletes",
                        "severity": "warning",
                        "severity-basis": {
                            "metric": "max-equality-delete-files-per-data-file",
                            "value": 120,
                            "warning": 100,
                            "critical": 1000
                        },
                        "evidence": {"count": 150, "records": 1500, "bytes": 20},
                        "thresholds": {"min-delete-files": 3}
                    }],
                    "metadata-location": "s3://bucket/t/metadata/00001.metadata.json",
                    "snapshot-id": 7,
                    "run-duration-ms": 4100,
                    "manifests-read": 2
                }),
            )
        );
    }

    /// A failed evaluation replaces the stored result: the table has no sizes, and ranks as a
    /// warning.
    #[lakekeeper_storage_postgres::db_test]
    async fn a_failed_evaluation_replaces_the_stored_result(pool: sqlx::PgPool) {
        let (_, warehouse_id, table) = setup(&pool).await;
        write(
            &pool,
            &health_write(warehouse_id, table.table_id, 1, evaluated_with_finding()),
        )
        .await;

        let outcome = write(
            &pool,
            &health_write(
                warehouse_id,
                table.table_id,
                1,
                EvaluationOutcome::Failed(FailureReason::MissingFileSize {
                    path: "s3://bucket/t/data/a.parquet".to_string(),
                }),
            ),
        )
        .await;

        written(outcome);
        let (_, status, _, _, max_severity, finding_count, data, delete, metadata, result) =
            stored(&pool, table.table_id).await;
        assert_eq!(
            (
                status.as_str(),
                max_severity,
                finding_count,
                data,
                delete,
                metadata
            ),
            ("evaluation-failed", 2, 0, None, None, None)
        );
        assert_eq!(
            result,
            json!({
                "failure-reason": {
                    "reason": "missing-file-size",
                    "path": "s3://bucket/t/data/a.parquet"
                },
                "findings": [],
                "metadata-location": "s3://bucket/t/metadata/00001.metadata.json",
                "snapshot-id": null,
                "run-duration-ms": 4100,
                "manifests-read": null
            })
        );
    }

    /// An older evaluation version keeps a newer row, findings included. The same or a newer
    /// version replaces it.
    #[lakekeeper_storage_postgres::db_test]
    async fn an_older_version_keeps_a_newer_row(pool: sqlx::PgPool) {
        let (_, warehouse_id, table) = setup(&pool).await;
        let no_findings = || {
            EvaluationOutcome::Evaluated(Evaluation {
                sizes: Sizes::default(),
                findings: vec![],
                snapshot_id: None,
                manifests_read: 0,
            })
        };
        write(
            &pool,
            &health_write(warehouse_id, table.table_id, 2, evaluated_with_finding()),
        )
        .await;
        let newer = stored(&pool, table.table_id).await;

        let outcome = write(
            &pool,
            &health_write(warehouse_id, table.table_id, 1, no_findings()),
        )
        .await;
        assert!(matches!(
            outcome,
            TableHealthWriteOutcome::NewerExists(NextRun {
                location_changed: false,
                ..
            })
        ));
        assert_eq!(stored(&pool, table.table_id).await, newer);

        for version in [2, 3] {
            let outcome = write(
                &pool,
                &health_write(warehouse_id, table.table_id, version, no_findings()),
            )
            .await;
            written(outcome);
            let (stored_version, _, _, _, max_severity, finding_count, _, _, _, _) =
                stored(&pool, table.table_id).await;
            assert_eq!(
                (stored_version, max_severity, finding_count),
                (version, 0, 0)
            );
        }
    }

    /// A commit during the run: a result is stored, a missing file is not. A dropped table
    /// stores nothing.
    #[lakekeeper_storage_postgres::db_test]
    async fn a_changed_or_dropped_table(pool: sqlx::PgPool) {
        let (_, warehouse_id, table) = setup(&pool).await;
        let mut older = health_write(warehouse_id, table.table_id, 1, evaluated_with_finding());
        older.metadata_location =
            Location::from_str("s3://bucket/t/metadata/00000.metadata.json").unwrap();

        assert!(matches!(
            write(&pool, &older).await,
            TableHealthWriteOutcome::Written(NextRun {
                location_changed: true,
                ..
            })
        ));
        let stored_before = stored(&pool, table.table_id).await;

        older.outcome = EvaluationOutcome::Failed(FailureReason::MetadataMissing {
            path: "s3://bucket/t/metadata/00000.metadata.json".to_string(),
        });
        assert!(matches!(
            write(&pool, &older).await,
            TableHealthWriteOutcome::Raced(_)
        ));
        assert_eq!(stored(&pool, table.table_id).await, stored_before);

        let mut transaction = pool.begin().await.unwrap();
        drop_tabular(
            warehouse_id,
            TabularId::Table(table.table_id),
            false,
            None,
            None,
            &mut transaction,
        )
        .await
        .unwrap();
        transaction.commit().await.unwrap();
        assert_eq!(
            write(
                &pool,
                &health_write(warehouse_id, table.table_id, 1, evaluated_with_finding())
            )
            .await,
            TableHealthWriteOutcome::TableGone
        );
        assert_eq!(row_count(&pool, *table.table_id).await, 0);
    }

    /// Ids of the ranking, read page by page.
    async fn ranking(
        pool: &sqlx::PgPool,
        warehouse_id: WarehouseId,
        include_soft_deleted: bool,
    ) -> Vec<TableId> {
        let mut connection = pool.acquire().await.unwrap();
        let mut ids = vec![];
        let mut page_token = PageToken::NotSpecified;
        loop {
            let page = list_table_health(
                warehouse_id,
                TableHealthOrderBy::Severity,
                include_soft_deleted,
                PaginationQuery {
                    page_size: Some(2),
                    page_token: page_token.clone(),
                },
                &mut connection,
            )
            .await
            .unwrap();
            let Some(token) = page.next_token().map(ToString::to_string) else {
                return ids;
            };
            ids.extend(page.into_iter().map(|(id, _)| id));
            page_token = PageToken::Present(token);
        }
    }

    fn evaluated_row(max_severity: i16, live_data_bytes: i64) -> Row {
        Row {
            max_severity,
            sizes: Some((live_data_bytes, 1_000_000, 1_000_000)),
            ..evaluated()
        }
    }

    /// Highest severity first, then most live data bytes; a table whose evaluation failed ranks
    /// as a warning without bytes. The other sizes don't count. Every row comes once over pages
    /// of two. Soft-deleted tables only with `include_soft_deleted`.
    #[lakekeeper_storage_postgres::db_test]
    async fn the_ranking_pages_through_every_table_in_order(pool: sqlx::PgPool) {
        let (state, warehouse_id, healthy) = setup(&pool).await;
        let table = || initialize_table(warehouse_id, state.clone(), false, None, None, None);
        let (small_warning, failed_table, large_warning, deleted) =
            (table().await, table().await, table().await, table().await);
        let other_project = lakekeeper::ProjectId::from(Uuid::now_v7());
        let other_warehouse =
            initialize_warehouse(state.clone(), None, Some(&other_project), None, true)
                .await
                .1;
        let elsewhere =
            initialize_table(other_warehouse, state.clone(), false, None, None, None).await;
        for (warehouse, table, row) in [
            (warehouse_id, &healthy, evaluated_row(0, 100)),
            (warehouse_id, &small_warning, evaluated_row(2, 50)),
            (warehouse_id, &failed_table, evaluation_failed()),
            (warehouse_id, &large_warning, evaluated_row(2, 500)),
            (warehouse_id, &deleted, evaluated_row(0, 1000)),
            (other_warehouse, &elsewhere, evaluated_row(3, 1)),
        ] {
            insert(&pool, warehouse, *table.table_id, row)
                .await
                .unwrap();
        }
        let mut transaction = pool.begin().await.unwrap();
        mark_tabular_as_deleted(
            warehouse_id,
            TabularId::Table(deleted.table_id),
            false,
            None,
            &mut transaction,
        )
        .await
        .unwrap();
        transaction.commit().await.unwrap();

        let ids =
            |tables: &[&InitializedTable]| tables.iter().map(|t| t.table_id).collect::<Vec<_>>();
        assert_eq!(
            ranking(&pool, warehouse_id, false).await,
            ids(&[&large_warning, &small_warning, &failed_table, &healthy])
        );
        assert_eq!(
            ranking(&pool, warehouse_id, true).await,
            ids(&[
                &large_warning,
                &small_warning,
                &failed_table,
                &deleted,
                &healthy
            ])
        );
    }

    #[lakekeeper_storage_postgres::db_test]
    async fn a_ranking_row_carries_the_stored_values(pool: sqlx::PgPool) {
        let (state, warehouse_id, table) = setup(&pool).await;
        let other = initialize_table(warehouse_id, state, false, None, None, None).await;
        let next_run = written(
            write(
                &pool,
                &health_write(warehouse_id, table.table_id, 1, evaluated_with_finding()),
            )
            .await,
        );
        insert(&pool, warehouse_id, *other.table_id, evaluation_failed())
            .await
            .unwrap();

        let mut connection = pool.acquire().await.unwrap();
        let page = list_table_health(
            warehouse_id,
            TableHealthOrderBy::Severity,
            false,
            PaginationQuery {
                page_size: Some(10),
                page_token: PageToken::NotSpecified,
            },
            &mut connection,
        )
        .await
        .unwrap();
        let rows = page.into_iter().map(|(_, row)| row).collect::<Vec<_>>();
        assert_eq!(
            rows,
            vec![
                TableHealthSummary {
                    table_id: table.table_id,
                    namespace: table.namespace.clone().inner(),
                    name: table.table_ident.name.clone(),
                    status: TableHealthStatus::Evaluated,
                    failure_reason: None,
                    max_severity: Some(TableHealthFindingSeverity::Warning),
                    finding_count: 1,
                    live_data_bytes: Some(100),
                    live_delete_bytes: Some(20),
                    live_metadata_bytes: Some(3),
                    evaluated_at: next_run.not_before - chrono::TimeDelta::hours(1),
                    evaluation_version: 1,
                },
                TableHealthSummary {
                    table_id: other.table_id,
                    namespace: other.namespace.clone().inner(),
                    name: other.table_ident.name.clone(),
                    status: TableHealthStatus::EvaluationFailed,
                    failure_reason: Some(
                        serde_json::from_value(json!({"reason": "encrypted"})).unwrap()
                    ),
                    max_severity: None,
                    finding_count: 0,
                    live_data_bytes: None,
                    live_delete_bytes: None,
                    live_metadata_bytes: None,
                    evaluated_at: rows[1].evaluated_at,
                    evaluation_version: 1,
                },
            ]
        );
    }

    /// A token of another order, or one that isn't a token of the ranking, is a bad request.
    #[lakekeeper_storage_postgres::db_test]
    async fn a_page_token_of_another_order_is_rejected(pool: sqlx::PgPool) {
        let (_, warehouse_id, table) = setup(&pool).await;
        insert(&pool, warehouse_id, *table.table_id, evaluated())
            .await
            .unwrap();
        let other_order =
            base64::prelude::BASE64_URL_SAFE_NO_PAD.encode(format!("r&100&{}", table.table_id));

        for token in [other_order, "not-a-token".to_string()] {
            let mut connection = pool.acquire().await.unwrap();
            let error = list_table_health(
                warehouse_id,
                TableHealthOrderBy::Severity,
                false,
                PaginationQuery {
                    page_size: Some(1),
                    page_token: PageToken::Present(token),
                },
                &mut connection,
            )
            .await
            .unwrap_err();
            assert_eq!(error.error.code, 400);
        }
    }

    /// Plan of `query` with its arguments, with sequential and bitmap scans and sorts off. The
    /// test tables are empty, so the planner would read them whole and sort; this way it reads an
    /// index in order if one gives the order.
    async fn plan(
        pool: &sqlx::PgPool,
        mut query: impl sqlx::Execute<'_, sqlx::Postgres>,
    ) -> String {
        let arguments = query.take_arguments().unwrap().unwrap();
        let sql = query.sql();
        let mut transaction = pool.begin().await.unwrap();
        for setting in [
            "SET LOCAL enable_seqscan = off",
            "SET LOCAL enable_bitmapscan = off",
            "SET LOCAL enable_sort = off",
        ] {
            sqlx::query(setting)
                .execute(&mut *transaction)
                .await
                .unwrap();
        }
        // `sql` is the SQL of a query in this module.
        let rows: Vec<String> = sqlx::query_scalar_with(
            sqlx::AssertSqlSafe(format!("EXPLAIN {}", sql.as_str())),
            arguments,
        )
        .fetch_all(&mut *transaction)
        .await
        .unwrap();
        transaction.rollback().await.unwrap();
        rows.join("\n")
    }

    /// The ranking query can read its index in order, on the first page and after a token: the
    /// sort expressions match the index.
    #[lakekeeper_storage_postgres::db_test]
    async fn the_ranking_query_reads_its_index(pool: sqlx::PgPool) {
        let token = RankToken {
            max_severity: 2,
            live_data_bytes: 10,
            table_id: Uuid::from_u128(2),
        };
        for token in [None, Some(token)] {
            let query = rank_by_severity(WarehouseId::from(Uuid::from_u128(1)), false, token, 100);
            let plan = plan(&pool, query).await;
            assert!(
                plan.contains("Index Scan using health_iceberg_table_rank_severity"),
                "{plan}"
            );
            assert!(!plan.contains("Sort"), "{plan}");
        }
    }

    #[lakekeeper_storage_postgres::db_test]
    async fn the_detail_carries_the_stored_result(pool: sqlx::PgPool) {
        let (_, warehouse_id, table) = setup(&pool).await;
        assert_eq!(
            get_table_health(warehouse_id, table.table_id, &pool)
                .await
                .unwrap(),
            None
        );
        let next_run = written(
            write(
                &pool,
                &health_write(warehouse_id, table.table_id, 1, evaluated_with_finding()),
            )
            .await,
        );

        assert_eq!(
            get_table_health(warehouse_id, table.table_id, &pool)
                .await
                .unwrap(),
            Some(GetTableHealthResponse {
                table_id: table.table_id,
                namespace: table.namespace.clone().inner(),
                name: table.table_ident.name.clone(),
                status: TableHealthStatus::Evaluated,
                failure_reason: None,
                max_severity: Some(TableHealthFindingSeverity::Warning),
                finding_count: 1,
                live_data_bytes: Some(100),
                live_delete_bytes: Some(20),
                live_metadata_bytes: Some(3),
                evaluated_at: Some(next_run.not_before - chrono::TimeDelta::hours(1)),
                evaluation_version: Some(1),
                findings: vec![TableHealthFinding {
                    kind: "equality-deletes".to_string(),
                    severity: TableHealthFindingSeverity::Warning,
                    severity_basis: Some(TableHealthSeverityBasis {
                        metric: "max-equality-delete-files-per-data-file".to_string(),
                        value: 120,
                        warning: 100,
                        critical: 1_000,
                    }),
                    evidence: json_object(json!({"count": 150, "records": 1500, "bytes": 20})),
                    thresholds: json_object(json!({"min-delete-files": 3})),
                }],
                run_duration_ms: Some(4100),
                metadata_location: Some("s3://bucket/t/metadata/00001.metadata.json".to_string()),
                snapshot_id: Some(7),
                manifests_read: Some(2),
                next_not_before: Some(next_run.not_before),
                task: None,
            })
        );
    }

    /// A row written by a newer version, with a finding kind, a severity and a result key this
    /// version doesn't know, still loads.
    #[lakekeeper_storage_postgres::db_test]
    async fn a_row_with_unknown_names_loads(pool: sqlx::PgPool) {
        let (_, warehouse_id, table) = setup(&pool).await;
        insert(
            &pool,
            warehouse_id,
            *table.table_id,
            Row {
                status: "evaluated",
                max_severity: 3,
                sizes: Some((7, 0, 1)),
                result: json!({
                    "failure-reason": null,
                    "findings": [{
                        "kind": "future-finding",
                        "severity": "critical",
                        "evidence": {"x": 1},
                        "thresholds": {"y": 2}
                    }, {
                        "kind": "future-finding",
                        "severity": "future-severity",
                        "evidence": {},
                        "thresholds": {}
                    }],
                    "future-key": true
                }),
            },
        )
        .await
        .unwrap();

        let detail = get_table_health(warehouse_id, table.table_id, &pool)
            .await
            .unwrap()
            .unwrap();
        assert_eq!(
            (
                detail.live_data_bytes,
                detail.findings,
                detail.max_severity,
                detail.metadata_location
            ),
            (
                Some(7),
                vec![
                    TableHealthFinding {
                        kind: "future-finding".to_string(),
                        severity: TableHealthFindingSeverity::Critical,
                        severity_basis: None,
                        evidence: json_object(json!({"x": 1})),
                        thresholds: json_object(json!({"y": 2})),
                    },
                    TableHealthFinding {
                        kind: "future-finding".to_string(),
                        severity: TableHealthFindingSeverity::Unknown,
                        severity_basis: None,
                        evidence: json_object(json!({})),
                        thresholds: json_object(json!({})),
                    }
                ],
                Some(TableHealthFindingSeverity::Critical),
                None
            )
        );
    }

    /// A reason a newer version wrote reads back as it is stored, with all its keys, in the ranking
    /// and the detail.
    #[lakekeeper_storage_postgres::db_test]
    async fn an_unknown_reason_loads(pool: sqlx::PgPool) {
        let (_, warehouse_id, table) = setup(&pool).await;
        insert(
            &pool,
            warehouse_id,
            *table.table_id,
            Row {
                result: json!({
                    "failure-reason": {"reason": "future-reason", "path": "s3://b/f", "x": 1},
                    "findings": []
                }),
                ..evaluation_failed()
            },
        )
        .await
        .unwrap();
        let expected = Some(ApiReason {
            reason: "future-reason".to_string(),
            details: json!({"path": "s3://b/f", "x": 1})
                .as_object()
                .unwrap()
                .clone(),
        });

        let mut connection = pool.acquire().await.unwrap();
        let page = list_table_health(
            warehouse_id,
            TableHealthOrderBy::Severity,
            false,
            PaginationQuery {
                page_size: Some(10),
                page_token: PageToken::NotSpecified,
            },
            &mut connection,
        )
        .await
        .unwrap();
        let reasons = page
            .into_iter()
            .map(|(_, row)| row.failure_reason)
            .collect::<Vec<_>>();
        assert_eq!(reasons, vec![expected.clone()]);

        let detail = get_table_health(warehouse_id, table.table_id, &pool)
            .await
            .unwrap()
            .unwrap();
        assert_eq!(detail.failure_reason, expected);
    }

    /// Rows outlive the code that wrote them: every past layout of `result` is still read. Add a
    /// sample for each new layout.
    #[test]
    fn past_result_layouts_are_read() {
        // Evaluation version 1.
        let evaluated = json!({
            "failure-reason": null,
            "findings": [{
                "kind": "manifest-length-mismatch",
                "severity": "warning",
                "severity-basis": null,
                "evidence": {
                    "count": 1,
                    "examples": [{ "path": "s3://b/m.avro", "recorded": 7000, "actual": 7012 }],
                },
                "thresholds": {},
            }],
            "metadata-location": "s3://b/00001.metadata.json",
            "snapshot-id": 123,
            "run-duration-ms": 4100,
            "manifests-read": 12,
        });
        let failed = json!({
            "failure-reason": { "reason": "missing-file-size", "path": "s3://b/f.parquet" },
            "findings": [],
            "metadata-location": "s3://b/00002.metadata.json",
            "snapshot-id": null,
            "run-duration-ms": 20,
            "manifests-read": null,
        });
        assert_eq!(
            serde_json::from_value::<StoredResult>(evaluated).unwrap(),
            StoredResult {
                failure_reason: None,
                findings: vec![TableHealthFinding {
                    kind: "manifest-length-mismatch".to_string(),
                    severity: TableHealthFindingSeverity::Warning,
                    severity_basis: None,
                    evidence: json_object(json!({
                        "count": 1,
                        "examples": [{ "path": "s3://b/m.avro", "recorded": 7000, "actual": 7012 }],
                    })),
                    thresholds: json_object(json!({})),
                }],
                metadata_location: Some("s3://b/00001.metadata.json".to_string()),
                snapshot_id: Some(123),
                run_duration_ms: Some(4100),
                manifests_read: Some(12),
            }
        );
        assert_eq!(
            serde_json::from_value::<StoredResult>(failed).unwrap(),
            StoredResult {
                failure_reason: Some(
                    serde_json::from_value(
                        json!({"reason": "missing-file-size", "path": "s3://b/f.parquet"}),
                    )
                    .unwrap(),
                ),
                findings: vec![],
                metadata_location: Some("s3://b/00002.metadata.json".to_string()),
                snapshot_id: None,
                run_duration_ms: Some(20),
                manifests_read: None,
            }
        );
        let with_severity_basis = json!({
            "failure-reason": null,
            "findings": [{
                "kind": "equality-deletes",
                "severity": "critical",
                "severity-basis": {
                    "metric": "max-equality-delete-files-per-data-file",
                    "value": 1200,
                    "warning": 100,
                    "critical": 1000,
                },
                "evidence": { "count": 1200, "records": 5000, "bytes": 90000 },
                "thresholds": { "min-delete-files": 3 },
            }, {
                "kind": "manifest-length-mismatch",
                "severity": "warning",
                "severity-basis": null,
                "evidence": { "count": 1, "examples": [] },
            }],
            "metadata-location": "s3://b/00003.metadata.json",
            "snapshot-id": 124,
            "run-duration-ms": 4100,
            "manifests-read": 12,
        });
        assert_eq!(
            serde_json::from_value::<StoredResult>(with_severity_basis)
                .unwrap()
                .findings,
            vec![
                TableHealthFinding {
                    kind: "equality-deletes".to_string(),
                    severity: TableHealthFindingSeverity::Critical,
                    severity_basis: Some(TableHealthSeverityBasis {
                        metric: "max-equality-delete-files-per-data-file".to_string(),
                        value: 1200,
                        warning: 100,
                        critical: 1000,
                    }),
                    evidence: json_object(
                        json!({ "count": 1200, "records": 5000, "bytes": 90000 })
                    ),
                    thresholds: json_object(json!({ "min-delete-files": 3 })),
                },
                TableHealthFinding {
                    kind: "manifest-length-mismatch".to_string(),
                    severity: TableHealthFindingSeverity::Warning,
                    severity_basis: None,
                    evidence: json_object(json!({ "count": 1, "examples": [] })),
                    thresholds: json_object(json!({})),
                }
            ]
        );
    }
}
