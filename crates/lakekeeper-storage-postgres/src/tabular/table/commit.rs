use std::{
    collections::{HashMap, HashSet},
    str::FromStr as _,
};

use iceberg::spec::{TableMetadata, TableMetadataRef};
use itertools::Itertools;
use lakekeeper::{
    WarehouseId,
    server::tables::TableMetadataDiffs,
    service::{
        CommitTableTransactionError, ConcurrentUpdateError, ConversionError, InternalBackendErrors,
        InternalParseLocationError, TableCommit, TableId, TableInfo, TabularNotFound,
        TooManyUpdatesInCommit, UnexpectedTabularInResponse, ViewOrTableInfo,
    },
};
use lakekeeper_io::Location;
use sqlx::{FromRow, Postgres, Row, Transaction, postgres::PgRow};

use crate::{
    dbutils::DBErrorHandler,
    tabular::{
        FromTabularRowError, TabularRowCore,
        table::{
            DbTableFormatVersion, MAX_PARAMETERS, TableUpdateFlags,
            common::{self, expire_metadata_log_entries, remove_snapshot_log_entries},
        },
    },
};

impl From<FromTabularRowError> for CommitTableTransactionError {
    fn from(err: FromTabularRowError) -> Self {
        match err {
            FromTabularRowError::InternalParseLocationError(e) => e.into(),
            FromTabularRowError::InvalidNamespaceIdentifier(e) => e.into(),
        }
    }
}

pub(crate) async fn commit_table_transaction(
    warehouse_id: WarehouseId,
    commits: impl IntoIterator<Item = TableCommit> + Send,
    transaction: &mut Transaction<'_, Postgres>,
) -> Result<Vec<TableInfo>, CommitTableTransactionError> {
    let commits: Vec<TableCommit> = commits.into_iter().collect();
    // Validate commit count so that we do not exceed the maximum number of parameters in a single query
    validate_commit_count(&commits)?;
    let tabular_ids_in_commit = commits
        .iter()
        .map(|c| c.new_metadata.uuid())
        .collect::<HashSet<_>>();

    let results = commits
        .into_iter()
        .map(|c| {
            let TableCommit {
                new_metadata,
                new_metadata_location,
                previous_metadata_location,
                updates,
                diffs,
            } = c;
            let new_location = Location::from_str(new_metadata.location())
                .map_err(InternalParseLocationError::from)?;
            Ok((
                TableMetadataTransition {
                    warehouse_id,
                    previous_metadata_location,
                    new_metadata,
                    new_metadata_location,
                    new_location,
                },
                (updates, diffs),
            ))
        })
        .collect::<Result<Vec<_>, InternalParseLocationError>>();
    let (location_metadata_pairs, table_change_operations): (Vec<_>, Vec<_>) =
        results?.into_iter().unzip();

    lock_tables_for_commit(warehouse_id, &location_metadata_pairs, transaction).await?;

    // Perform changes in the DB to all sub-tables (schemas, snapshots, partitions etc.)
    for ((updates, diffs), TableMetadataTransition { new_metadata, .. }) in table_change_operations
        .into_iter()
        .zip(location_metadata_pairs.iter())
    {
        let updates = TableUpdateFlags::from(updates.as_slice());
        apply_metadata_changes(transaction, warehouse_id, updates, new_metadata, diffs).await?;
    }

    let new_metadata_lookup = location_metadata_pairs
        .iter()
        .map(|t| (t.new_metadata.uuid(), t.new_metadata.clone()))
        .collect::<HashMap<_, _>>();

    // Update tabular (metadata location, fs_location, fs_protocol) and top level table metadata
    // (format_version, last_column_id, last_sequence_number, last_updated_ms, last_partition_id)
    let (mut query_table_update, mut query_tabular_update) =
        build_table_and_tabular_update_queries(location_metadata_pairs)?;

    let updated_tables = query_table_update
        .build()
        .fetch_all(&mut **transaction)
        .await
        .map_err(|e| {
            e.into_catalog_backend_error()
                .append_detail("Error committing Table metadata updates")
        })?;
    let updated_tables_ids: HashSet<uuid::Uuid> =
        updated_tables.into_iter().map(|row| row.get(0)).collect();

    let updated_tabulars = query_tabular_update
        .build()
        .fetch_all(&mut **transaction)
        .await
        .map_err(|e| {
            e.into_catalog_backend_error()
                .append_detail("Error committing Table metadata location updates")
        })?;
    let table_infos = updated_tabulars
        .iter()
        .map(|row| table_info_from_updated_row(row, warehouse_id, &new_metadata_lookup))
        .collect::<Result<Vec<TableInfo>, CommitTableTransactionError>>()?;
    let updated_tabulars_ids = table_infos
        .iter()
        .map(|t| *t.tabular_id)
        .collect::<HashSet<_>>();

    verify_commit_completeness(
        warehouse_id,
        CommitVerificationData {
            tabular_ids_in_commit,
            updated_tables_ids,
            updated_tabulars_ids,
        },
    )?;

    Ok(table_infos)
}

/// The [`TableInfo`] of a row returned by the `tabular` update, with the properties of the
/// committed metadata.
fn table_info_from_updated_row(
    row: &PgRow,
    warehouse_id: WarehouseId,
    new_metadata_lookup: &HashMap<uuid::Uuid, TableMetadataRef>,
) -> Result<TableInfo, CommitTableTransactionError> {
    let mut table_or_view_info = TabularRowCore::from_row(row)
        .map_err(|e| {
            e.into_catalog_backend_error()
                .append_detail("Failed to build `TabularRowCore` after table commit")
        })?
        .try_into_table_or_view(warehouse_id)
        .map_err(CommitTableTransactionError::from)?;

    // Update properties from new metadata, as we don't return them from DB
    // for performance reasons
    let Some(properties) = new_metadata_lookup
        .get(&*table_or_view_info.tabular_id())
        .map(|m| m.properties().clone())
    else {
        return Err(CommitTableTransactionError::from(
            UnexpectedTabularInResponse::new().append_detail(format!(
                "Updated tabular id {} which was not part of the commit",
                table_or_view_info.tabular_id()
            )),
        ));
    };
    match &mut table_or_view_info {
        ViewOrTableInfo::Table(table_info) => {
            table_info.properties = properties;
        }
        ViewOrTableInfo::View(_view_info) => {
            // This commit is for tables only
            debug_assert!(false, "Commit should not return views");
        }
        ViewOrTableInfo::GenericTable(_) => {
            debug_assert!(false, "Commit should not return generic tables");
        }
    }

    let tabular_id = table_or_view_info.tabular_id();
    let Some(table_info) = table_or_view_info.into_table_info() else {
        return Err(UnexpectedTabularInResponse::new()
            .append_detail(format!(
                "Expected table commit to only return tables, found {tabular_id} among tabulars"
            ))
            .into());
    };

    Ok(table_info)
}

/// Locks the committed tables' `tabular` rows in id order and fails with
/// [`TabularNotFound`] if a table is missing or soft-dropped, or [`ConcurrentUpdateError`]
/// if its metadata location differs from the one the commit was built on.
///
/// Runs before any sub-table write, so commits to one table queue here and a stale commit
/// fails before its writes can collide with the winner's, on a unique key or by locking
/// the same rows in another order. Id order keeps commits to several tables from crossing.
/// `FOR NO KEY UPDATE` is the lock the final `tabular` update takes, so it does not block
/// foreign-key checks of rows that reference the table. While it is held, that update's
/// compare-and-set cannot fail and is a backstop.
async fn lock_tables_for_commit(
    warehouse_id: WarehouseId,
    transitions: &[TableMetadataTransition],
    transaction: &mut Transaction<'_, Postgres>,
) -> Result<(), CommitTableTransactionError> {
    let table_ids = transitions
        .iter()
        .map(|t| t.new_metadata.uuid())
        .collect::<Vec<_>>();
    let current_locations = sqlx::query!(
        r#"
        SELECT tabular_id, metadata_location
        FROM tabular
        WHERE warehouse_id = $1 AND tabular_id = ANY($2::uuid[]) AND typ = 'table'
            AND deleted_at IS NULL
        ORDER BY tabular_id
        FOR NO KEY UPDATE
        "#,
        *warehouse_id,
        &table_ids,
    )
    .fetch_all(&mut **transaction)
    .await
    .map_err(|e| {
        e.into_catalog_backend_error()
            .append_detail("Error locking tables for commit")
    })?
    .into_iter()
    .map(|row| (row.tabular_id, row.metadata_location))
    .collect::<HashMap<_, _>>();

    for transition in transitions {
        let table_id = TableId::from(transition.new_metadata.uuid());
        let current_location = current_locations
            .get(&*table_id)
            .ok_or_else(|| TabularNotFound::new(warehouse_id, table_id))?;
        let expected_location = transition
            .previous_metadata_location
            .as_ref()
            .map(Location::as_str);
        if current_location.as_deref() != expected_location {
            return Err(ConcurrentUpdateError::new(warehouse_id, table_id).into());
        }
    }
    Ok(())
}

struct TableMetadataTransition {
    warehouse_id: WarehouseId,
    previous_metadata_location: Option<Location>,
    new_metadata: TableMetadataRef,
    new_metadata_location: Location,
    new_location: Location,
}

struct CommitVerificationData {
    tabular_ids_in_commit: HashSet<uuid::Uuid>,
    updated_tables_ids: HashSet<uuid::Uuid>,
    updated_tabulars_ids: HashSet<uuid::Uuid>,
}

#[allow(clippy::too_many_lines)]
fn build_table_and_tabular_update_queries(
    location_metadata_pairs: Vec<TableMetadataTransition>,
) -> Result<(sqlx::QueryBuilder<Postgres>, sqlx::QueryBuilder<Postgres>), ConversionError> {
    let n_commits = location_metadata_pairs.len();
    let mut query_builder_table = sqlx::QueryBuilder::new(
        r#"
        UPDATE "table" as t
        SET table_format_version = c."table_format_version",
            last_column_id = c."last_column_id",
            last_sequence_number = c."last_sequence_number",
            last_updated_ms = c."last_updated_ms",
            last_partition_id = c."last_partition_id",
            next_row_id = c."next_row_id"
        FROM (VALUES
        "#,
    );

    let mut query_builder_tabular = sqlx::QueryBuilder::new(
        r#"
        WITH updated AS (
            UPDATE "tabular" as t
            SET "metadata_location" = c."new_metadata_location",
            "fs_location" = c."fs_location",
            "fs_protocol" = c."fs_protocol"
            FROM (VALUES
        "#,
    );
    for (
        i,
        TableMetadataTransition {
            warehouse_id,
            previous_metadata_location,
            new_metadata,
            new_metadata_location,
            new_location,
        },
    ) in location_metadata_pairs.into_iter().enumerate()
    {
        let fs_protocol = new_location.scheme();
        let fs_location = crate::tabular::fs_location_of(&new_location);

        let next_row_id = i64::try_from(new_metadata.next_row_id()).map_err(|e| {
            ConversionError::new_external(
                format!(
                    "Next row id is {} but must be between 0 and i64::MAX",
                    new_metadata.next_row_id()
                ),
                e,
            )
        })?;

        query_builder_table.push("(");
        query_builder_table.push_bind(*warehouse_id);
        query_builder_table.push(", ");
        query_builder_table.push_bind(new_metadata.uuid());
        query_builder_table.push(", ");
        query_builder_table.push_bind(DbTableFormatVersion::from(new_metadata.format_version()));
        query_builder_table.push(", ");
        query_builder_table.push_bind(new_metadata.last_column_id());
        query_builder_table.push(", ");
        query_builder_table.push_bind(new_metadata.last_sequence_number());
        query_builder_table.push(", ");
        query_builder_table.push_bind(new_metadata.last_updated_ms());
        query_builder_table.push(", ");
        query_builder_table.push_bind(new_metadata.last_partition_id());
        query_builder_table.push(", ");
        query_builder_table.push_bind(next_row_id);
        query_builder_table.push(")");

        query_builder_tabular.push("(");
        query_builder_tabular.push_bind(*warehouse_id);
        query_builder_tabular.push(", ");
        query_builder_tabular.push_bind(new_metadata.uuid());
        query_builder_tabular.push(", ");
        query_builder_tabular.push_bind(new_metadata_location.to_string());
        query_builder_tabular.push(", ");
        query_builder_tabular.push_bind(fs_location.to_string());
        query_builder_tabular.push(", ");
        query_builder_tabular.push_bind(fs_protocol.to_string());
        query_builder_tabular.push(", ");
        query_builder_tabular.push_bind(previous_metadata_location.map(|l| l.to_string()));
        query_builder_tabular.push(")");

        if i != n_commits - 1 {
            query_builder_table.push(", ");
            query_builder_tabular.push(", ");
        }
    }

    query_builder_table
        .push(") as c(warehouse_id, table_id, table_format_version, last_column_id, last_sequence_number, last_updated_ms, last_partition_id, next_row_id) WHERE c.warehouse_id = t.warehouse_id AND c.table_id = t.table_id");
    query_builder_tabular.push(
        ") as c(warehouse_id, table_id, new_metadata_location, fs_location, fs_protocol, old_metadata_location) WHERE c.warehouse_id = t.warehouse_id AND c.table_id = t.tabular_id AND t.typ = 'table' AND t.metadata_location IS NOT DISTINCT FROM c.old_metadata_location",
    );

    query_builder_table.push(" RETURNING t.table_id");
    // Returns the columns expected by `TabularRowCore`. Properties are not
    // read back here — callers overlay them from the in-memory metadata.
    query_builder_tabular.push(
        r#" RETURNING
                t.warehouse_id,
                t.tabular_id,
                t.namespace_id,
                t.name as tabular_name,
                t.typ as "typ: TabularType",
                t.metadata_location,
                t.updated_at,
                t.protected,
                t.fs_location,
                t.fs_protocol
        )
        SELECT
            u.*,
            w.version as warehouse_version,
            n.namespace_name,
            n.version as namespace_version
        FROM updated u
        INNER JOIN warehouse w ON u.warehouse_id = w.warehouse_id
        INNER JOIN namespace n ON n.namespace_id = u.namespace_id AND n.warehouse_id = u.warehouse_id
        "#,
    );

    Ok((query_builder_table, query_builder_tabular))
}

fn verify_commit_completeness(
    warehouse_id: WarehouseId,
    verification_data: CommitVerificationData,
) -> Result<(), CommitTableTransactionError> {
    let CommitVerificationData {
        tabular_ids_in_commit,
        updated_tables_ids,
        updated_tabulars_ids,
    } = verification_data;

    // Update for "table" table filters on `(warehouse_id, tabular_id)`, so that all tabular
    // IDs are guaranteed to be unique, as they are in the same warehouse.
    let missing_tables = tabular_ids_in_commit.difference(&updated_tables_ids);
    if let Some(missing_id) = missing_tables.into_iter().next() {
        return Err(
            TabularNotFound::new(warehouse_id, TableId::from(*missing_id))
                .append_detail("Missing update in `table`")
                .into(),
        );
    }

    // Update for `tabular` table filters on `(warehouse_id, table_id, metadata_location)`.
    let missing_updates = tabular_ids_in_commit.difference(&updated_tabulars_ids);
    if let Some(missing_id) = missing_updates.into_iter().next() {
        return Err(ConcurrentUpdateError::new(warehouse_id, TableId::from(*missing_id)).into());
    }
    Ok(())
}

fn validate_commit_count(commits: &[TableCommit]) -> Result<(), TooManyUpdatesInCommit> {
    // Per-commit bind counts
    const PER_COMMIT_TABLE_BINDS: usize = 8;
    const PER_COMMIT_TABULAR_BINDS: usize = 6;
    // Limit is dictated by the larger of the two queries; table is the bottleneck.
    let max_commits_table = MAX_PARAMETERS / PER_COMMIT_TABLE_BINDS;
    let max_commits_tabular = MAX_PARAMETERS / PER_COMMIT_TABULAR_BINDS;
    let max_commits = max_commits_table.min(max_commits_tabular);
    if commits.len() > max_commits {
        return Err(TooManyUpdatesInCommit::new());
    }
    Ok(())
}

/// Writes the schemas `new_metadata` adds or gives other content under their id, and sets its
/// current schema. Does the same for partition specs with the default spec, then for sort orders
/// with the default sort order.
async fn write_schemas_specs_and_sort_orders(
    transaction: &mut Transaction<'_, Postgres>,
    warehouse_id: WarehouseId,
    table_id: TableId,
    new_metadata: &TableMetadata,
    diffs: &TableMetadataDiffs,
) -> Result<(), InternalBackendErrors> {
    // no dependencies
    common::insert_schemas(
        diffs
            .added_schemas
            .iter()
            .filter_map(|s| new_metadata.schema_by_id(*s))
            .collect_vec()
            .into_iter(),
        transaction,
        warehouse_id,
        table_id,
    )
    .await?;

    // Must run after insert_schemas: a field that moves to an added schema keeps its
    // `tabular_field` row.
    common::replace_schemas(
        diffs
            .replaced_schemas
            .iter()
            .filter_map(|s| new_metadata.schema_by_id(*s))
            .collect_vec()
            .into_iter(),
        transaction,
        warehouse_id,
        table_id,
    )
    .await?;

    // must run after insert_schemas
    if let Some(schema_id) = diffs.new_current_schema_id {
        common::set_current_schema(schema_id, transaction, warehouse_id, table_id).await?;
    }

    // No dependencies technically, could depend on columns in schema, so run after set_current_schema
    common::insert_partition_specs(
        diffs
            .added_partition_specs
            .iter()
            .chain(&diffs.replaced_partition_specs)
            .filter_map(|s| new_metadata.partition_spec_by_id(*s))
            .collect_vec()
            .into_iter(),
        transaction,
        warehouse_id,
        table_id,
    )
    .await?;

    // Must run after insert_partition_specs
    if let Some(default_spec_id) = diffs.default_partition_spec_id {
        common::set_default_partition_spec(transaction, warehouse_id, table_id, default_spec_id)
            .await?;
    }

    // Should run after insert_schemas
    common::insert_sort_orders(
        diffs
            .added_sort_orders
            .iter()
            .chain(&diffs.replaced_sort_orders)
            .filter_map(|id| new_metadata.sort_order_by_id(*id))
            .collect_vec()
            .into_iter(),
        transaction,
        warehouse_id,
        table_id,
    )
    .await?;

    // Must run after insert_sort_orders
    if let Some(default_sort_order_id) = diffs.default_sort_order_id {
        common::set_default_sort_order(default_sort_order_id, transaction, warehouse_id, table_id)
            .await?;
    }

    Ok(())
}

#[allow(clippy::too_many_lines)]
async fn apply_metadata_changes(
    transaction: &mut Transaction<'_, Postgres>,
    warehouse_id: WarehouseId,
    table_updates: TableUpdateFlags,
    new_metadata: &TableMetadata,
    diffs: TableMetadataDiffs,
) -> Result<(), InternalBackendErrors> {
    let table_id = TableId::from(new_metadata.uuid());
    let TableUpdateFlags {
        snapshot_refs,
        properties,
    } = table_updates;
    write_schemas_specs_and_sort_orders(transaction, warehouse_id, table_id, new_metadata, &diffs)
        .await?;

    if !diffs.added_encryption_keys.is_empty() {
        common::insert_table_encryption_keys(
            warehouse_id,
            table_id,
            diffs
                .added_encryption_keys
                .iter()
                .filter_map(|k| new_metadata.encryption_key(k))
                .collect::<Vec<_>>()
                .into_iter(),
            transaction,
        )
        .await?;
    }

    // Must run after insert_schemas & after insert_encryption_keys
    if !diffs.added_snapshots.is_empty() {
        common::insert_snapshots(
            warehouse_id,
            table_id,
            diffs
                .added_snapshots
                .into_iter()
                .filter_map(|s| new_metadata.snapshot_by_id(s))
                .collect::<Vec<_>>()
                .into_iter(),
            transaction,
        )
        .await?;
    }

    // Must run after insert_snapshots
    if snapshot_refs {
        common::insert_snapshot_refs(warehouse_id, new_metadata, transaction).await?;
    }

    // Must run after insert_snapshots, technically not enforced
    if diffs.head_of_snapshot_log_changed
        && let Some(snap) = new_metadata.history().last()
    {
        common::insert_snapshot_log([snap].into_iter(), transaction, warehouse_id, table_id)
            .await?;
    }

    // no deps technically enforced
    if diffs.n_removed_snapshot_log > 0 {
        remove_snapshot_log_entries(
            diffs.n_removed_snapshot_log,
            transaction,
            warehouse_id,
            table_id,
        )
        .await?;
    }

    // no deps technically enforced
    if diffs.expired_metadata_logs > 0 {
        expire_metadata_log_entries(
            warehouse_id,
            table_id,
            diffs.expired_metadata_logs,
            transaction,
        )
        .await?;
    }
    // no deps technically enforced
    if diffs.added_metadata_log > 0 {
        common::insert_metadata_log(
            warehouse_id,
            table_id,
            new_metadata
                .metadata_log()
                .iter()
                .rev()
                .take(diffs.added_metadata_log)
                .rev()
                .cloned(),
            transaction,
        )
        .await?;
    }

    // Must run after insert_snapshots
    common::insert_partition_statistics(
        warehouse_id,
        table_id,
        diffs
            .added_partition_stats
            .iter()
            .chain(&diffs.replaced_partition_stats)
            .filter_map(|s| new_metadata.partition_statistics_for_snapshot(*s))
            .collect_vec()
            .into_iter(),
        transaction,
    )
    .await?;
    // Must run after insert_partition_statistics
    common::insert_table_statistics(
        warehouse_id,
        table_id,
        diffs
            .added_stats
            .iter()
            .chain(&diffs.replaced_stats)
            .filter_map(|s| new_metadata.statistics_for_snapshot(*s))
            .collect_vec()
            .into_iter(),
        transaction,
    )
    .await?;
    // Must run before remove_snapshots
    if !diffs.removed_stats.is_empty() {
        common::remove_table_statistics(warehouse_id, table_id, diffs.removed_stats, transaction)
            .await?;
    }
    // Must run before remove_snapshots
    if !diffs.removed_partition_stats.is_empty() {
        common::remove_partition_statistics(
            warehouse_id,
            table_id,
            diffs.removed_partition_stats,
            transaction,
        )
        .await?;
    }

    // Must run after insert_snapshots
    if !diffs.removed_snapshots.is_empty() {
        common::remove_snapshots(warehouse_id, table_id, diffs.removed_snapshots, transaction)
            .await?;
    }

    // Must run after set_default_partition_spec
    if !diffs.removed_partition_specs.is_empty() {
        common::remove_partition_specs(
            warehouse_id,
            table_id,
            diffs.removed_partition_specs,
            transaction,
        )
        .await?;
    }

    // Must run after set_default_sort_order
    if !diffs.removed_sort_orders.is_empty() {
        common::remove_sort_orders(
            warehouse_id,
            table_id,
            diffs.removed_sort_orders,
            transaction,
        )
        .await?;
    }

    // Must run after remove_snapshots, and remove_partition_specs and remove_sort_orders
    if !diffs.removed_schemas.is_empty() {
        common::remove_schemas(warehouse_id, table_id, diffs.removed_schemas, transaction).await?;
    }

    // Must run after remove_snapshots
    if !diffs.removed_encryption_keys.is_empty() {
        common::remove_table_encryption_keys(
            warehouse_id,
            table_id,
            &diffs.removed_encryption_keys,
            transaction,
        )
        .await?;
    }

    if properties {
        common::set_table_properties(
            warehouse_id,
            table_id,
            new_metadata.properties(),
            transaction,
        )
        .await?;
    }

    Ok(())
}

#[cfg(test)]
mod tests {
    use std::{collections::HashMap, sync::Arc};

    use iceberg::{
        NamespaceIdent,
        spec::{
            BlobMetadata, FormatVersion, NestedField, NullOrder, Operation, PartitionSpec,
            PartitionStatisticsFile, PrimitiveType, Schema, Snapshot, SnapshotReference,
            SnapshotRetention, SortDirection, SortField, SortOrder, StatisticsFile, Summary,
            TableMetadata, TableMetadataBuilder, Transform, Type, UnboundPartitionField,
            UnboundPartitionSpec,
        },
    };
    use lakekeeper::{
        api::iceberg::v1::tables::LoadTableFilters,
        server::tables::calculate_diffs,
        service::{CatalogTableOps, TableCreation, TableInfo},
    };
    use lakekeeper_io::Location;

    use super::*;
    use crate::{
        CatalogState, PostgresBackend,
        namespace::tests::initialize_namespace,
        tabular::{drop_tabular, mark_tabular_as_deleted},
        warehouse::test::initialize_warehouse,
    };

    const TEST_LOCATION: &str = "s3://bucket/test/location";

    fn schema() -> Schema {
        Schema::builder()
            .with_fields(vec![
                NestedField::required(1, "x", Type::Primitive(PrimitiveType::Long)).into(),
                NestedField::required(2, "y", Type::Primitive(PrimitiveType::Long)).into(),
                NestedField::required(3, "z", Type::Primitive(PrimitiveType::Long)).into(),
            ])
            .build()
            .unwrap()
    }

    fn sort_order() -> SortOrder {
        let schema = schema();
        SortOrder::builder()
            .with_order_id(1)
            .with_sort_field(SortField {
                source_id: 3,
                transform: Transform::Bucket(4),
                direction: SortDirection::Descending,
                null_order: NullOrder::First,
            })
            .build(&schema)
            .unwrap()
    }

    fn partition_spec() -> UnboundPartitionSpec {
        UnboundPartitionSpec::builder()
            .with_spec_id(0)
            .add_partition_field(
                UnboundPartitionField::builder()
                    .source_ids(vec![2])
                    .name("y")
                    .transform(Transform::Identity)
                    .build()
                    .unwrap(),
            )
            .unwrap()
            .build()
    }

    fn builder_without_changes(format_version: FormatVersion) -> TableMetadataBuilder {
        TableMetadataBuilder::new(
            schema(),
            partition_spec(),
            sort_order(),
            TEST_LOCATION.to_string(),
            format_version,
            HashMap::new(),
        )
        .unwrap()
        .build()
        .unwrap()
        .metadata
        .into_builder(Some(
            "s3://bucket/test/location/metadata/metadata1.json".to_string(),
        ))
    }

    async fn setup_table(pool: sqlx::PgPool) -> (TableInfo, TableMetadata) {
        let metadata = builder_without_changes(FormatVersion::V2)
            .build()
            .unwrap()
            .metadata;
        setup_table_holding(pool, metadata).await
    }

    /// Creates a table holding `metadata` at `metadata1.json`.
    async fn setup_table_holding(
        pool: sqlx::PgPool,
        metadata: TableMetadata,
    ) -> (TableInfo, TableMetadata) {
        let metadata_location =
            Location::from_str("s3://bucket/test/location/metadata/metadata1.json").unwrap();
        let (table_info, metadata) =
            create_test_table(pool, Some(&metadata_location), metadata).await;
        assert_eq!(table_info.metadata_location, Some(metadata_location));
        (table_info, metadata)
    }

    /// Creates a table holding `metadata` at `metadata_location`, or a staged table without one.
    async fn create_test_table(
        pool: sqlx::PgPool,
        metadata_location: Option<&Location>,
        metadata: TableMetadata,
    ) -> (TableInfo, TableMetadata) {
        let state = CatalogState::from_pools(pool.clone(), pool.clone());
        let (_, warehouse_id) = initialize_warehouse(state.clone(), None, None, None, true).await;
        let namespace_ident = NamespaceIdent::from_vec(vec!["test".to_string()]).unwrap();
        let namespace =
            initialize_namespace(state.clone(), warehouse_id, &namespace_ident, None).await;

        let table_creation = TableCreation {
            warehouse_id,
            namespace_id: namespace.namespace_id(),
            table_ident: &iceberg::TableIdent {
                namespace: namespace.requested_namespace_ident().clone(),
                name: format!("table_{}", uuid::Uuid::now_v7()),
            },
            metadata_location,
            table_metadata: &metadata,
        };

        let mut t = pool.begin().await.unwrap();
        let (table_info, _staged_table) = PostgresBackend::create_table(table_creation, &mut t)
            .await
            .unwrap();
        t.commit().await.unwrap();

        (table_info, metadata)
    }

    fn snapshot_1() -> Snapshot {
        Snapshot::builder()
            .with_snapshot_id(1)
            .with_timestamp_ms(chrono::Utc::now().timestamp_millis())
            .with_sequence_number(0)
            .with_schema_id(0)
            .with_manifest_list("/snap-1.avro")
            .with_summary(Summary {
                operation: Operation::Append,
                additional_properties: HashMap::from_iter(vec![(
                    "added-files-size".to_string(),
                    "6001".to_string(),
                )]),
            })
            .build()
    }

    #[lakekeeper_storage_postgres::db_test]
    async fn test_commit_returns_updated_table_info(pool: sqlx::PgPool) {
        let (previous_table_info, previous_metadata) = setup_table(pool.clone()).await;
        let previous_metadata_location = previous_table_info.metadata_location.clone().unwrap();
        let warehouse_id = previous_table_info.warehouse_id;

        let snapshot = snapshot_1();

        let new_metadata_build_result = previous_metadata
            .clone()
            .into_builder(previous_table_info.metadata_location.map(|l| l.to_string()))
            .add_snapshot(snapshot)
            .unwrap()
            .set_properties(HashMap::from_iter(vec![(
                "new_property".to_string(),
                "new_value".to_string(),
            )]))
            .unwrap()
            .build()
            .unwrap();
        let new_metadata = new_metadata_build_result.metadata;
        let updates = new_metadata_build_result.changes;
        let new_metadata_location =
            Location::from_str("s3://bucket/test/location/metadata/metadata2.json").unwrap();

        let commit = TableCommit {
            new_metadata: Arc::new(new_metadata.clone()),
            new_metadata_location: new_metadata_location.clone(),
            previous_metadata_location: Some(previous_metadata_location),
            updates: Arc::new(updates),
            diffs: calculate_diffs(&new_metadata, &previous_metadata, 1, 0),
        };

        let mut t = pool.begin().await.unwrap();
        let new_table_infos = commit_table_transaction(warehouse_id, vec![commit], &mut t)
            .await
            .unwrap();
        t.commit().await.unwrap();

        assert_eq!(new_table_infos.len(), 1);
        let new_table_info = &new_table_infos[0];
        assert_eq!(new_table_info.tabular_id, previous_table_info.tabular_id);
        assert_eq!(
            new_table_info.metadata_location,
            Some(new_metadata_location)
        );
        assert_eq!(new_table_info.location, previous_table_info.location);
        assert_eq!(
            new_table_info.warehouse_id,
            previous_table_info.warehouse_id
        );
        assert_eq!(
            new_table_info.properties.get("new_property"),
            Some(&"new_value".to_string())
        );

        let mut t = pool.begin().await.unwrap();
        let new_metadata_loaded = PostgresBackend::load_tables(
            warehouse_id,
            [TableId::from(new_metadata.uuid())],
            false,
            &LoadTableFilters::default(),
            &mut t,
        )
        .await
        .unwrap();
        t.commit().await.unwrap();
        assert_eq!(new_metadata_loaded.len(), 1);
        let new_metadata_loaded = &new_metadata_loaded[0];
        pretty_assertions::assert_eq!(new_metadata_loaded.table_metadata, new_metadata);
    }

    /// Regression test: removing the last/only table property must persist after reload.
    ///
    /// Previously, `set_table_properties` early-returned when the new property
    /// map was empty, so the DELETE from `table_properties` never ran and the
    /// stale row resurfaced on the next load.
    #[lakekeeper_storage_postgres::db_test]
    async fn test_remove_last_property_persists_after_reload(pool: sqlx::PgPool) {
        let (previous_table_info, previous_metadata) = setup_table(pool.clone()).await;
        let warehouse_id = previous_table_info.warehouse_id;
        let table_id = TableId::from(previous_metadata.uuid());

        // Step 1: set a single property on the table.
        let prev_loc = previous_table_info
            .metadata_location
            .clone()
            .unwrap()
            .to_string();
        let set_build = previous_metadata
            .clone()
            .into_builder(Some(prev_loc.clone()))
            .set_properties(HashMap::from_iter(vec![(
                "lakekeeper.history.expire.enabled".to_string(),
                "true".to_string(),
            )]))
            .unwrap()
            .build()
            .unwrap();
        let after_set_metadata = set_build.metadata;
        let new_loc_1 =
            Location::from_str("s3://bucket/test/location/metadata/metadata2.json").unwrap();
        let commit_1 = TableCommit {
            new_metadata: Arc::new(after_set_metadata.clone()),
            new_metadata_location: new_loc_1.clone(),
            previous_metadata_location: Some(
                previous_table_info.metadata_location.clone().unwrap(),
            ),
            updates: Arc::new(set_build.changes),
            diffs: calculate_diffs(&after_set_metadata, &previous_metadata, 1, 0),
        };
        let mut t = pool.begin().await.unwrap();
        commit_table_transaction(warehouse_id, vec![commit_1], &mut t)
            .await
            .unwrap();
        t.commit().await.unwrap();

        // Sanity-check: property is visible after reload.
        let mut t = pool.begin().await.unwrap();
        let loaded = PostgresBackend::load_tables(
            warehouse_id,
            [table_id],
            false,
            &LoadTableFilters::default(),
            &mut t,
        )
        .await
        .unwrap();
        t.commit().await.unwrap();
        assert_eq!(
            loaded[0]
                .table_metadata
                .properties()
                .get("lakekeeper.history.expire.enabled"),
            Some(&"true".to_string()),
            "property should be set after the first commit"
        );

        // Step 2: remove that one property; the new property map is empty.
        let remove_build = after_set_metadata
            .clone()
            .into_builder(Some(new_loc_1.to_string()))
            .remove_properties(&["lakekeeper.history.expire.enabled".to_string()])
            .unwrap()
            .build()
            .unwrap();
        let after_remove_metadata = remove_build.metadata;
        assert!(
            after_remove_metadata.properties().is_empty(),
            "test precondition: new metadata properties must be empty to trigger the bug path"
        );
        let new_loc_2 =
            Location::from_str("s3://bucket/test/location/metadata/metadata3.json").unwrap();
        let commit_2 = TableCommit {
            new_metadata: Arc::new(after_remove_metadata.clone()),
            new_metadata_location: new_loc_2,
            previous_metadata_location: Some(new_loc_1),
            updates: Arc::new(remove_build.changes),
            diffs: calculate_diffs(&after_remove_metadata, &after_set_metadata, 1, 0),
        };
        let mut t = pool.begin().await.unwrap();
        commit_table_transaction(warehouse_id, vec![commit_2], &mut t)
            .await
            .unwrap();
        t.commit().await.unwrap();

        // The real test: reload from Postgres and verify the row is gone.
        let mut t = pool.begin().await.unwrap();
        let loaded = PostgresBackend::load_tables(
            warehouse_id,
            [table_id],
            false,
            &LoadTableFilters::default(),
            &mut t,
        )
        .await
        .unwrap();
        t.commit().await.unwrap();
        assert!(
            loaded[0].table_metadata.properties().is_empty(),
            "property must be gone after reload, found: {:?}",
            loaded[0].table_metadata.properties(),
        );
    }

    /// Removing the last ref (`main`) must persist after reload: the table keeps its
    /// snapshot but has no refs and no current snapshot.
    #[lakekeeper_storage_postgres::db_test]
    async fn test_remove_last_ref_persists_after_reload(pool: sqlx::PgPool) {
        let (previous_table_info, previous_metadata) = setup_table(pool.clone()).await;
        let warehouse_id = previous_table_info.warehouse_id;
        let table_id = TableId::from(previous_metadata.uuid());

        // Step 1: add a snapshot on `main`, the table's only ref.
        let prev_loc = previous_table_info.metadata_location.clone().unwrap();
        let set_build = previous_metadata
            .clone()
            .into_builder(Some(prev_loc.to_string()))
            .set_branch_snapshot(snapshot_1(), "main")
            .unwrap()
            .build()
            .unwrap();
        let after_set_metadata = set_build.metadata;
        let new_loc_1 =
            Location::from_str("s3://bucket/test/location/metadata/metadata2.json").unwrap();
        let commit_1 = TableCommit {
            new_metadata: Arc::new(after_set_metadata.clone()),
            new_metadata_location: new_loc_1.clone(),
            previous_metadata_location: Some(prev_loc),
            updates: Arc::new(set_build.changes),
            diffs: calculate_diffs(&after_set_metadata, &previous_metadata, 1, 0),
        };
        let mut t = pool.begin().await.unwrap();
        commit_table_transaction(warehouse_id, vec![commit_1], &mut t)
            .await
            .unwrap();
        t.commit().await.unwrap();

        // Step 2: remove `main`; the new metadata has no refs.
        let remove_build = after_set_metadata
            .clone()
            .into_builder(Some(new_loc_1.to_string()))
            .remove_ref("main")
            .build()
            .unwrap();
        let after_remove_metadata = remove_build.metadata;
        assert!(
            after_remove_metadata.refs().is_empty(),
            "test precondition: new metadata refs must be empty"
        );
        let new_loc_2 =
            Location::from_str("s3://bucket/test/location/metadata/metadata3.json").unwrap();
        let commit_2 = TableCommit {
            new_metadata: Arc::new(after_remove_metadata.clone()),
            new_metadata_location: new_loc_2,
            previous_metadata_location: Some(new_loc_1),
            updates: Arc::new(remove_build.changes),
            diffs: calculate_diffs(&after_remove_metadata, &after_set_metadata, 1, 0),
        };
        let mut t = pool.begin().await.unwrap();
        commit_table_transaction(warehouse_id, vec![commit_2], &mut t)
            .await
            .unwrap();
        t.commit().await.unwrap();

        let mut t = pool.begin().await.unwrap();
        let loaded = PostgresBackend::load_tables(
            warehouse_id,
            [table_id],
            false,
            &LoadTableFilters::default(),
            &mut t,
        )
        .await
        .unwrap();
        t.commit().await.unwrap();
        let loaded = &loaded[0].table_metadata;
        assert_eq!(loaded.refs(), &HashMap::new());
        assert_eq!(loaded.current_snapshot_id(), None);
        assert_eq!(
            loaded
                .snapshots()
                .map(|s| s.snapshot_id())
                .collect::<Vec<_>>(),
            vec![1]
        );
    }

    /// `xmin` of each `table_refs` row of a table, by ref name. Every `UPDATE` writes a new
    /// row version with a new `xmin`, even if the values did not change.
    async fn table_ref_xmins(
        pool: &sqlx::PgPool,
        warehouse_id: WarehouseId,
        table_id: TableId,
    ) -> HashMap<String, String> {
        sqlx::query_as::<_, (String, String)>(
            "SELECT table_ref_name, xmin::text FROM table_refs
             WHERE warehouse_id = $1 AND table_id = $2",
        )
        .bind(*warehouse_id)
        .bind(*table_id)
        .fetch_all(pool)
        .await
        .unwrap()
        .into_iter()
        .collect()
    }

    /// A commit that moves one ref must not rewrite the rows of refs that did not change.
    #[lakekeeper_storage_postgres::db_test]
    async fn test_commit_rewrites_only_changed_refs(pool: sqlx::PgPool) {
        let (previous_table_info, previous_metadata) = setup_table(pool.clone()).await;
        let warehouse_id = previous_table_info.warehouse_id;
        let table_id = TableId::from(previous_metadata.uuid());

        // Step 1: `main`, branch `dev` and tag `v1`, all on snapshot 1.
        let prev_loc = previous_table_info.metadata_location.clone().unwrap();
        let set_build = previous_metadata
            .clone()
            .into_builder(Some(prev_loc.to_string()))
            .set_branch_snapshot(snapshot_1(), "main")
            .unwrap()
            .set_ref(
                "dev",
                SnapshotReference {
                    snapshot_id: 1,
                    retention: SnapshotRetention::branch(None, None, None),
                },
            )
            .unwrap()
            .set_ref(
                "v1",
                SnapshotReference {
                    snapshot_id: 1,
                    retention: SnapshotRetention::Tag {
                        max_ref_age_ms: None,
                    },
                },
            )
            .unwrap()
            .build()
            .unwrap();
        let after_set_metadata = set_build.metadata;
        let new_loc_1 =
            Location::from_str("s3://bucket/test/location/metadata/metadata2.json").unwrap();
        let commit_1 = TableCommit {
            new_metadata: Arc::new(after_set_metadata.clone()),
            new_metadata_location: new_loc_1.clone(),
            previous_metadata_location: Some(prev_loc),
            updates: Arc::new(set_build.changes),
            diffs: calculate_diffs(&after_set_metadata, &previous_metadata, 1, 0),
        };
        let mut t = pool.begin().await.unwrap();
        commit_table_transaction(warehouse_id, vec![commit_1], &mut t)
            .await
            .unwrap();
        t.commit().await.unwrap();

        let xmins_before = table_ref_xmins(&pool, warehouse_id, table_id).await;

        // Step 2: move only `main` to snapshot 2.
        let snapshot_2 = Snapshot::builder()
            .with_snapshot_id(2)
            .with_parent_snapshot_id(Some(1))
            .with_timestamp_ms(chrono::Utc::now().timestamp_millis())
            .with_sequence_number(1)
            .with_schema_id(0)
            .with_manifest_list("/snap-2.avro")
            .with_summary(Summary {
                operation: Operation::Append,
                additional_properties: HashMap::new(),
            })
            .build();
        let move_build = after_set_metadata
            .clone()
            .into_builder(Some(new_loc_1.to_string()))
            .set_branch_snapshot(snapshot_2, "main")
            .unwrap()
            .build()
            .unwrap();
        let after_move_metadata = move_build.metadata;
        let commit_2 = TableCommit {
            new_metadata: Arc::new(after_move_metadata.clone()),
            new_metadata_location: Location::from_str(
                "s3://bucket/test/location/metadata/metadata3.json",
            )
            .unwrap(),
            previous_metadata_location: Some(new_loc_1),
            updates: Arc::new(move_build.changes),
            diffs: calculate_diffs(&after_move_metadata, &after_set_metadata, 1, 0),
        };
        let mut t = pool.begin().await.unwrap();
        commit_table_transaction(warehouse_id, vec![commit_2], &mut t)
            .await
            .unwrap();
        t.commit().await.unwrap();

        let xmins_after = table_ref_xmins(&pool, warehouse_id, table_id).await;
        assert_ne!(xmins_after["main"], xmins_before["main"]);
        assert_eq!(xmins_after["dev"], xmins_before["dev"]);
        assert_eq!(xmins_after["v1"], xmins_before["v1"]);

        let mut t = pool.begin().await.unwrap();
        let loaded = PostgresBackend::load_tables(
            warehouse_id,
            [table_id],
            false,
            &LoadTableFilters::default(),
            &mut t,
        )
        .await
        .unwrap();
        t.commit().await.unwrap();
        pretty_assertions::assert_eq!(loaded[0].table_metadata.refs(), after_move_metadata.refs());
    }

    /// A commit that applies `change` to `base`, read from `base_location` (`None` for a
    /// staged table), and writes `file_name` in the table's metadata directory.
    fn commit_on(
        base: &TableMetadata,
        base_location: Option<&Location>,
        file_name: &str,
        change: impl FnOnce(TableMetadataBuilder) -> TableMetadataBuilder,
    ) -> TableCommit {
        let build = change(
            base.clone()
                .into_builder(base_location.map(ToString::to_string)),
        )
        .build()
        .unwrap();
        TableCommit {
            diffs: calculate_diffs(
                &build.metadata,
                base,
                usize::from(base_location.is_some()),
                0,
            ),
            new_metadata: Arc::new(build.metadata),
            new_metadata_location: Location::from_str(&format!(
                "{TEST_LOCATION}/metadata/{file_name}"
            ))
            .unwrap(),
            previous_metadata_location: base_location.cloned(),
            updates: Arc::new(build.changes),
        }
    }

    fn set_property(builder: TableMetadataBuilder) -> TableMetadataBuilder {
        builder
            .set_properties(HashMap::from([("k".to_string(), "v".to_string())]))
            .unwrap()
    }

    /// Concurrent commits to one table that change properties each rewrite the table's
    /// full property set. Exactly one wins; the others must fail with the retryable
    /// `ConcurrentUpdateError`, never deadlock on the property rows.
    #[lakekeeper_storage_postgres::db_test]
    async fn test_concurrent_property_commits_do_not_deadlock(pool: sqlx::PgPool) {
        const WRITERS: usize = 8;
        let (table_info, metadata) = setup_table(pool.clone()).await;
        let warehouse_id = table_info.warehouse_id;

        // Enough shared properties that two writers' row-lock orders almost always cross.
        let base = commit_on(
            &metadata,
            table_info.metadata_location.as_ref(),
            "metadata2.json",
            |b| {
                b.set_properties(
                    (0..50)
                        .map(|i| (format!("p{i}"), "v".to_string()))
                        .collect(),
                )
                .unwrap()
            },
        );
        let base_location = base.new_metadata_location.clone();
        let mut t = pool.begin().await.unwrap();
        commit_table_transaction(warehouse_id, vec![base], &mut t)
            .await
            .unwrap();
        t.commit().await.unwrap();

        // Each writer loads the table itself, as a request does: clones of one
        // `TableMetadata` share the property map's iteration order, so their lock orders
        // would never cross. Each writer also sets a property of its own.
        let mut commits = Vec::with_capacity(WRITERS);
        for i in 0..WRITERS {
            let mut t = pool.begin().await.unwrap();
            let loaded = PostgresBackend::load_tables(
                warehouse_id,
                [table_info.tabular_id],
                false,
                &LoadTableFilters::default(),
                &mut t,
            )
            .await
            .unwrap();
            t.commit().await.unwrap();
            commits.push(commit_on(
                &loaded[0].table_metadata,
                Some(&base_location),
                &format!("w{i}.json"),
                |b| {
                    b.set_properties(HashMap::from([(format!("k{i}"), "v".to_string())]))
                        .unwrap()
                },
            ));
        }
        let outcomes = futures::future::join_all(commits.into_iter().map(|commit| {
            let pool = pool.clone();
            async move {
                let mut t = pool.begin().await.unwrap();
                let result = commit_table_transaction(warehouse_id, vec![commit], &mut t).await;
                if result.is_ok() {
                    t.commit().await.unwrap();
                } else {
                    t.rollback().await.unwrap();
                }
                result
            }
        }))
        .await;

        let mut winners = 0;
        for outcome in outcomes {
            match outcome {
                Ok(_) => winners += 1,
                Err(CommitTableTransactionError::ConcurrentUpdateError(_)) => {}
                Err(e) => panic!("expected a win or a ConcurrentUpdateError, got {e:?}"),
            }
        }
        assert_eq!(winners, 1);
    }

    /// A commit built on metadata another commit has replaced fails with the retryable
    /// `ConcurrentUpdateError` before it writes anything, so its writes cannot collide
    /// with the winner's: here both commits add schema 1.
    #[lakekeeper_storage_postgres::db_test]
    async fn test_stale_commit_fails_with_concurrent_update_error(pool: sqlx::PgPool) {
        let (table_info, metadata) = setup_table(pool.clone()).await;
        let warehouse_id = table_info.warehouse_id;
        let location = table_info.metadata_location.clone().unwrap();
        let add_schema = |b: TableMetadataBuilder| {
            let mut fields = schema().as_struct().fields().to_vec();
            fields.push(NestedField::optional(4, "w", Type::Primitive(PrimitiveType::Long)).into());
            b.add_current_schema(Schema::builder().with_fields(fields).build().unwrap())
                .unwrap()
        };
        let winner = commit_on(&metadata, Some(&location), "metadata2.json", add_schema);
        let stale = commit_on(&metadata, Some(&location), "metadata3.json", add_schema);

        let mut t = pool.begin().await.unwrap();
        commit_table_transaction(warehouse_id, vec![winner], &mut t)
            .await
            .unwrap();
        t.commit().await.unwrap();

        let mut t = pool.begin().await.unwrap();
        let err = commit_table_transaction(warehouse_id, vec![stale], &mut t)
            .await
            .unwrap_err();
        assert!(
            matches!(err, CommitTableTransactionError::ConcurrentUpdateError(_)),
            "expected ConcurrentUpdateError, got {err:?}"
        );
    }

    /// A commit to a table dropped after the commit was built fails with `TabularNotFound`,
    /// not with the retryable `ConcurrentUpdateError`.
    #[lakekeeper_storage_postgres::db_test]
    async fn test_commit_to_dropped_table_fails_with_not_found(pool: sqlx::PgPool) {
        let (table_info, metadata) = setup_table(pool.clone()).await;
        let commit = commit_on(
            &metadata,
            table_info.metadata_location.as_ref(),
            "metadata2.json",
            set_property,
        );

        let mut t = pool.begin().await.unwrap();
        drop_tabular(
            table_info.warehouse_id,
            table_info.tabular_id.into(),
            false,
            None,
            None,
            &mut t,
        )
        .await
        .unwrap();
        t.commit().await.unwrap();

        let mut t = pool.begin().await.unwrap();
        let err = commit_table_transaction(table_info.warehouse_id, vec![commit], &mut t)
            .await
            .unwrap_err();
        assert!(
            matches!(err, CommitTableTransactionError::TabularNotFound(_)),
            "expected TabularNotFound, got {err:?}"
        );
    }

    /// A commit to a table soft-dropped after the commit was built fails with
    /// `TabularNotFound`, although a soft drop keeps the metadata location.
    #[lakekeeper_storage_postgres::db_test]
    async fn test_commit_to_soft_dropped_table_fails_with_not_found(pool: sqlx::PgPool) {
        let (table_info, metadata) = setup_table(pool.clone()).await;
        let commit = commit_on(
            &metadata,
            table_info.metadata_location.as_ref(),
            "metadata2.json",
            set_property,
        );

        let mut t = pool.begin().await.unwrap();
        mark_tabular_as_deleted(
            table_info.warehouse_id,
            table_info.tabular_id.into(),
            false,
            None,
            &mut t,
        )
        .await
        .unwrap();
        t.commit().await.unwrap();

        let mut t = pool.begin().await.unwrap();
        let err = commit_table_transaction(table_info.warehouse_id, vec![commit], &mut t)
            .await
            .unwrap_err();
        assert!(
            matches!(err, CommitTableTransactionError::TabularNotFound(_)),
            "expected TabularNotFound, got {err:?}"
        );
    }

    /// The first commit to a staged table, which has no metadata location yet, succeeds;
    /// a second commit built on the staged table fails with `ConcurrentUpdateError`.
    #[lakekeeper_storage_postgres::db_test]
    async fn test_staged_table_accepts_one_first_commit(pool: sqlx::PgPool) {
        let metadata = builder_without_changes(FormatVersion::V2)
            .build()
            .unwrap()
            .metadata;
        let (table_info, metadata) = create_test_table(pool.clone(), None, metadata).await;
        let warehouse_id = table_info.warehouse_id;
        let first = commit_on(&metadata, None, "metadata1.json", set_property);
        let second = commit_on(&metadata, None, "metadata2.json", set_property);

        let mut t = pool.begin().await.unwrap();
        commit_table_transaction(warehouse_id, vec![first], &mut t)
            .await
            .unwrap();
        t.commit().await.unwrap();

        let mut t = pool.begin().await.unwrap();
        let err = commit_table_transaction(warehouse_id, vec![second], &mut t)
            .await
            .unwrap_err();
        assert!(
            matches!(err, CommitTableTransactionError::ConcurrentUpdateError(_)),
            "expected ConcurrentUpdateError, got {err:?}"
        );
    }

    /// `metadata` with its JSON `field` set to `value`.
    fn with_json(metadata: &TableMetadata, field: &str, value: serde_json::Value) -> TableMetadata {
        let mut json = serde_json::to_value(metadata).unwrap();
        json[field] = value;
        serde_json::from_value(json).unwrap()
    }

    /// Unpartitioned and unsorted, so its schemas can change freely.
    fn unpartitioned_metadata() -> TableMetadata {
        TableMetadataBuilder::new(
            schema(),
            UnboundPartitionSpec::builder().build(),
            SortOrder::unsorted_order(),
            TEST_LOCATION.to_string(),
            FormatVersion::V2,
            HashMap::new(),
        )
        .unwrap()
        .build()
        .unwrap()
        .metadata
    }

    fn long_schema(schema_id: i32, fields: &[(i32, &str)]) -> Schema {
        Schema::builder()
            .with_schema_id(schema_id)
            .with_fields(fields.iter().map(|(id, name)| {
                NestedField::required(*id, *name, Type::Primitive(PrimitiveType::Long)).into()
            }))
            .build()
            .unwrap()
    }

    /// Commits `new` over `previous`, the metadata `table` holds, as a commit of metadata not
    /// built from `previous`, and returns what the table then loads.
    async fn commit_replacing(
        pool: &sqlx::PgPool,
        table: &TableInfo,
        previous: &TableMetadata,
        new: &TableMetadata,
    ) -> TableMetadata {
        let commit = TableCommit {
            diffs: calculate_diffs(new, previous, 0, 0),
            new_metadata: Arc::new(new.clone()),
            new_metadata_location: Location::from_str(&format!(
                "{TEST_LOCATION}/metadata/metadata2.json"
            ))
            .unwrap(),
            previous_metadata_location: table.metadata_location.clone(),
            updates: Arc::new(vec![]),
        };
        commit_and_load(pool, table.warehouse_id, commit).await
    }

    /// Commits `commit` and returns what the table then loads.
    async fn commit_and_load(
        pool: &sqlx::PgPool,
        warehouse_id: WarehouseId,
        commit: TableCommit,
    ) -> TableMetadata {
        let table_id = TableId::from(commit.new_metadata.uuid());
        let mut t = pool.begin().await.unwrap();
        commit_table_transaction(warehouse_id, vec![commit], &mut t)
            .await
            .unwrap();
        let loaded = PostgresBackend::load_tables(
            warehouse_id,
            [table_id],
            false,
            &LoadTableFilters::default(),
            &mut t,
        )
        .await
        .unwrap();
        t.commit().await.unwrap();
        loaded[0].table_metadata.clone()
    }

    /// Puts a column tag on each of `field_ids`.
    async fn tag_fields(pool: &sqlx::PgPool, table: &TableInfo, field_ids: &[i32]) {
        sqlx::query(
            "WITH d AS (
                 INSERT INTO tag_definition (project_id, name, scope, value_kind)
                 SELECT project_id, 'pii', '{column}', 'marker' FROM warehouse
                 WHERE warehouse_id = $1
                 RETURNING tag_definition_id)
             INSERT INTO tag (tag_definition_id, warehouse_id, tabular_id, field_id, source)
             SELECT d.tag_definition_id, $1, $2, f, 'manual' FROM d, UNNEST($3::INT[]) AS f",
        )
        .bind(*table.warehouse_id)
        .bind(*table.tabular_id)
        .bind(field_ids)
        .execute(pool)
        .await
        .unwrap();
    }

    /// The ids of the fields `table` has a row for in `relation`, ascending.
    async fn field_ids_in(pool: &sqlx::PgPool, relation: &str, table: &TableInfo) -> Vec<i32> {
        let query = format!(
            "SELECT field_id FROM {relation}
             WHERE warehouse_id = $1 AND tabular_id = $2 AND field_id IS NOT NULL
             ORDER BY field_id"
        );
        sqlx::query_scalar(sqlx::AssertSqlSafe(query))
            .bind(*table.warehouse_id)
            .bind(*table.tabular_id)
            .fetch_all(pool)
            .await
            .unwrap()
    }

    /// The fields that remain in a replaced schema keep their `tabular_field` row and their
    /// column tags. A field that leaves every schema loses both.
    #[lakekeeper_storage_postgres::db_test]
    async fn a_replaced_schema_keeps_the_spine_of_fields_that_remain(pool: sqlx::PgPool) {
        let live = with_json(
            &unpartitioned_metadata(),
            "schemas",
            serde_json::json!([long_schema(0, &[(1, "x"), (3, "z")])]),
        );
        let (table, live) = setup_table_holding(pool.clone(), live).await;
        tag_fields(&pool, &table, &[1, 3]).await;

        let new = with_json(
            &live,
            "schemas",
            serde_json::json!([long_schema(0, &[(1, "a"), (2, "b")])]),
        );
        let loaded = commit_replacing(&pool, &table, &live, &new).await;

        pretty_assertions::assert_eq!(loaded, new);
        assert_eq!(
            field_ids_in(&pool, "tabular_field", &table).await,
            vec![1, 2]
        );
        assert_eq!(field_ids_in(&pool, "tag", &table).await, vec![1]);
    }

    /// Field 3 moves from replaced schema 0 to replaced schema 1, and field 2 from replaced
    /// schema 0 to the added schema 2. Both keep their tags.
    #[lakekeeper_storage_postgres::db_test]
    async fn fields_moving_out_of_a_replaced_schema_keep_their_tags(pool: sqlx::PgPool) {
        let live = with_json(
            &unpartitioned_metadata(),
            "schemas",
            serde_json::json!([
                long_schema(0, &[(1, "x"), (2, "y"), (3, "z")]),
                long_schema(1, &[(1, "x")]),
            ]),
        );
        let (table, live) = setup_table_holding(pool.clone(), live).await;
        tag_fields(&pool, &table, &[2, 3]).await;

        let new = with_json(
            &live,
            "schemas",
            serde_json::json!([
                long_schema(0, &[(1, "x")]),
                long_schema(1, &[(1, "x"), (3, "z")]),
                long_schema(2, &[(1, "x"), (2, "y")]),
            ]),
        );
        let loaded = commit_replacing(&pool, &table, &live, &new).await;

        pretty_assertions::assert_eq!(loaded, new);
        assert_eq!(field_ids_in(&pool, "tag", &table).await, vec![2, 3]);
    }

    #[lakekeeper_storage_postgres::db_test]
    async fn a_replaced_spec_and_sort_order_take_the_new_json(pool: sqlx::PgPool) {
        let (table, live) = setup_table(pool.clone()).await;
        let spec = PartitionSpec::builder(schema())
            .with_spec_id(0)
            .add_partition_field("z", "z", Transform::Identity)
            .unwrap()
            .build()
            .unwrap();
        let sort_order = SortOrder::builder()
            .with_order_id(1)
            .with_sort_field(SortField {
                source_id: 2,
                transform: Transform::Identity,
                direction: SortDirection::Ascending,
                null_order: NullOrder::Last,
            })
            .build(&schema())
            .unwrap();
        let new = with_json(
            &with_json(&live, "partition-specs", serde_json::json!([spec])),
            "sort-orders",
            serde_json::json!([sort_order]),
        );

        let loaded = commit_replacing(&pool, &table, &live, &new).await;

        pretty_assertions::assert_eq!(loaded, new);
    }

    #[lakekeeper_storage_postgres::db_test]
    async fn a_replaced_schema_keeps_its_snapshots(pool: sqlx::PgPool) {
        let live = unpartitioned_metadata()
            .into_builder(None)
            .set_branch_snapshot(snapshot_1(), "main")
            .unwrap()
            .build()
            .unwrap()
            .metadata;
        let (table, live) = setup_table_holding(pool.clone(), live).await;

        // Snapshot 1 references schema 0.
        let new = with_json(
            &live,
            "schemas",
            serde_json::json!([long_schema(0, &[(1, "a")])]),
        );
        let loaded = commit_replacing(&pool, &table, &live, &new).await;

        pretty_assertions::assert_eq!(loaded, new);
    }

    fn identity_spec(source_id: i32, name: &str) -> UnboundPartitionSpec {
        UnboundPartitionSpec::builder()
            .add_partition_field(
                UnboundPartitionField::builder()
                    .source_ids(vec![source_id])
                    .name(name.to_string())
                    .transform(Transform::Identity)
                    .build()
                    .unwrap(),
            )
            .unwrap()
            .build()
    }

    /// A commit that removes partition spec 1 and adds another spec makes the builder give the
    /// new spec the freed id 1.
    #[lakekeeper_storage_postgres::db_test]
    async fn a_spec_id_freed_and_taken_in_one_commit_loads_the_new_spec(pool: sqlx::PgPool) {
        let (table, metadata) = setup_table(pool.clone()).await;
        let first = commit_on(
            &metadata,
            table.metadata_location.as_ref(),
            "metadata2.json",
            |b| b.add_partition_spec(identity_spec(3, "z")).unwrap(),
        );
        let (first_metadata, first_location) = (
            first.new_metadata.clone(),
            first.new_metadata_location.clone(),
        );
        commit_and_load(&pool, table.warehouse_id, first).await;

        let second = commit_on(
            &first_metadata,
            Some(&first_location),
            "metadata3.json",
            |b| {
                b.remove_partition_specs(&[1])
                    .unwrap()
                    .add_partition_spec(identity_spec(1, "x"))
                    .unwrap()
            },
        );
        let new_metadata = second.new_metadata.clone();
        assert_eq!(
            new_metadata.partition_spec_by_id(1).unwrap().fields()[0].source_id,
            1,
            "test precondition: the new spec must take id 1"
        );
        let loaded = commit_and_load(&pool, table.warehouse_id, second).await;

        pretty_assertions::assert_eq!(loaded, *new_metadata);
    }

    /// Statistics of snapshot 1 in the file `name` of `size` bytes. Every field depends on both.
    fn statistics_file(name: &str, size: i64) -> StatisticsFile {
        StatisticsFile {
            snapshot_id: 1,
            statistics_path: format!("{TEST_LOCATION}/metadata/{name}.stats"),
            file_size_in_bytes: size,
            file_footer_size_in_bytes: size / 10,
            key_metadata: Some(format!("{name}-key")),
            blob_metadata: vec![BlobMetadata {
                r#type: "apache-datasketches-theta-v1".to_string(),
                snapshot_id: 1,
                sequence_number: 0,
                fields: vec![1],
                properties: HashMap::from([("ndv".to_string(), size.to_string())]),
            }],
        }
    }

    /// Partition statistics of snapshot 1 in the file `name` of `size` bytes.
    fn partition_statistics_file(name: &str, size: i64) -> PartitionStatisticsFile {
        PartitionStatisticsFile {
            snapshot_id: 1,
            statistics_path: format!("{TEST_LOCATION}/metadata/{name}.parquet"),
            file_size_in_bytes: size,
        }
    }

    /// Statistics set for a snapshot that already has statistics take their place, as when an
    /// engine computes the statistics of a snapshot again.
    #[lakekeeper_storage_postgres::db_test]
    async fn statistics_set_again_for_a_snapshot_load_the_new_files(pool: sqlx::PgPool) {
        let (table, metadata) = setup_table(pool.clone()).await;
        let first = commit_on(
            &metadata,
            table.metadata_location.as_ref(),
            "metadata2.json",
            |b| {
                b.set_branch_snapshot(snapshot_1(), "main")
                    .unwrap()
                    .set_statistics(statistics_file("first", 100))
                    .set_partition_statistics(partition_statistics_file("first", 100))
            },
        );
        let (first_metadata, first_location) = (
            first.new_metadata.clone(),
            first.new_metadata_location.clone(),
        );
        let loaded = commit_and_load(&pool, table.warehouse_id, first).await;
        pretty_assertions::assert_eq!(loaded, *first_metadata);

        let second = commit_on(
            &first_metadata,
            Some(&first_location),
            "metadata3.json",
            |b| {
                b.set_statistics(statistics_file("second", 200))
                    .set_partition_statistics(partition_statistics_file("second", 200))
            },
        );
        let new_metadata = second.new_metadata.clone();
        let loaded = commit_and_load(&pool, table.warehouse_id, second).await;

        pretty_assertions::assert_eq!(loaded, *new_metadata);
    }
}
