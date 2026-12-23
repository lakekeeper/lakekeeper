use std::collections::HashSet;

use chrono::{DateTime, Utc};

use crate::{
    WarehouseId,
    api::{
        iceberg::v1::{PaginatedMapping, PaginationQuery},
        management::v1::table_health::{
            GetTableHealthResponse, GetTableHealthTotalsResponse, TableHealthOrderBy,
            TableHealthSummary,
        },
    },
    service::{
        CatalogStore, TableId, Transaction,
        table_health::{
            EarlierMeasurement, HealthCommitState, TableHealthWrite, TableHealthWriteOutcome,
            TableNeedingMeasurement, WarehouseToEnumerate,
        },
    },
};

/// Table health operations on the catalog store.
#[allow(async_fn_in_trait)]
pub trait CatalogTableHealthOps
where
    Self: CatalogStore,
{
    /// Store the result of a health run. First waits for a running commit to the table and holds
    /// off later ones until the transaction ends, so a commit and the run's finish can't miss
    /// each other. Call it before anything in the transaction touches the task row: a commit
    /// holds off the finish, then writes the task row.
    ///
    /// Replaces the table's stored result unless that comes from a newer measurement version
    /// ([`TableHealthWriteOutcome::NewerExists`]), the table is gone or staged
    /// ([`TableHealthWriteOutcome::TableGone`]), health is off for the table
    /// ([`TableHealthWriteOutcome::Skipped`]; its property turned off deletes the stored result),
    /// or a file was missing and the table's metadata location changed during the run
    /// ([`TableHealthWriteOutcome::Raced`]). Soft-deleted tables are stored.
    async fn write_table_health(
        write: &TableHealthWrite,
        transaction: <Self::Transaction as Transaction<Self::State>>::Transaction<'_>,
    ) -> super::Result<TableHealthWriteOutcome> {
        Self::write_table_health_impl(write, transaction).await
    }

    /// A page of the stored health of the Iceberg tables of a warehouse, in the given order.
    /// Tables without a result are not listed.
    async fn list_table_health(
        warehouse_id: WarehouseId,
        order_by: TableHealthOrderBy,
        include_soft_deleted: bool,
        pagination_query: PaginationQuery,
        transaction: <Self::Transaction as Transaction<Self::State>>::Transaction<'_>,
    ) -> super::Result<PaginatedMapping<TableId, TableHealthSummary>> {
        Self::list_table_health_impl(
            warehouse_id,
            order_by,
            include_soft_deleted,
            pagination_query,
            transaction,
        )
        .await
    }

    /// The stored health of a table. `None` if the table has no result. `task` is not set.
    async fn get_table_health(
        warehouse_id: WarehouseId,
        table_id: TableId,
        state: Self::State,
    ) -> super::Result<Option<GetTableHealthResponse>> {
        Self::get_table_health_impl(warehouse_id, table_id, state).await
    }

    /// Health totals of the Iceberg tables of a warehouse, soft-deleted tables included.
    async fn get_warehouse_health_totals(
        warehouse_id: WarehouseId,
        state: Self::State,
    ) -> super::Result<GetTableHealthTotalsResponse> {
        Self::get_warehouse_health_totals_impl(warehouse_id, state).await
    }

    /// The warehouse switch and the `next_not_before` of the given tables, in one read.
    async fn health_not_before(
        warehouse_id: WarehouseId,
        table_ids: &[TableId],
        transaction: <Self::Transaction as Transaction<Self::State>>::Transaction<'_>,
    ) -> super::Result<HealthCommitState> {
        Self::health_not_before_impl(warehouse_id, table_ids, transaction).await
    }

    /// The time of the table's last update, if the table was maintained since a measurement read
    /// `measured_snapshots`: a measured snapshot was removed, or a new snapshot replaces files.
    async fn table_maintained_since(
        warehouse_id: WarehouseId,
        table_id: TableId,
        measured_snapshots: &HashSet<i64>,
        transaction: <Self::Transaction as Transaction<Self::State>>::Transaction<'_>,
    ) -> super::Result<Option<DateTime<Utc>>> {
        Self::table_maintained_since_impl(warehouse_id, table_id, measured_snapshots, transaction)
            .await
    }

    /// Delete the stored health of the given tables.
    async fn delete_table_health(
        warehouse_id: WarehouseId,
        table_ids: &[TableId],
        transaction: <Self::Transaction as Transaction<Self::State>>::Transaction<'_>,
    ) -> super::Result<()> {
        Self::delete_table_health_impl(warehouse_id, table_ids, transaction).await
    }

    /// A page of the warehouse's Iceberg tables, soft-deleted ones included and staged ones
    /// left out, that have no stored result or one of a version older than `version`. Ordered by
    /// table id, starting after `after`.
    async fn list_tables_needing_measurement(
        warehouse_id: WarehouseId,
        version: i32,
        after: Option<TableId>,
        limit: i64,
        transaction: <Self::Transaction as Transaction<Self::State>>::Transaction<'_>,
    ) -> super::Result<Vec<TableNeedingMeasurement>> {
        Self::list_tables_needing_measurement_impl(warehouse_id, version, after, limit, transaction)
            .await
    }

    /// Record that the warehouse's tables were enumerated for `version`. A newer recorded
    /// version is kept.
    async fn set_health_enumerated(
        warehouse_id: WarehouseId,
        version: i32,
        transaction: <Self::Transaction as Transaction<Self::State>>::Transaction<'_>,
    ) -> super::Result<()> {
        Self::set_health_enumerated_impl(warehouse_id, version, transaction).await
    }

    /// The warehouses without a recorded enumeration of `version` or a newer one.
    async fn list_warehouses_to_enumerate(
        version: i32,
        transaction: <Self::Transaction as Transaction<Self::State>>::Transaction<'_>,
    ) -> super::Result<Vec<WarehouseToEnumerate>> {
        Self::list_warehouses_to_enumerate_impl(version, transaction).await
    }

    /// Move each table's waiting `table_health` measurement to its `due` time if it waits
    /// longer. A waiting retry of a failed run moves only if `retry` is set.
    async fn move_health_measurements_earlier(
        warehouse_id: WarehouseId,
        measurements: &[EarlierMeasurement],
        transaction: <Self::Transaction as Transaction<Self::State>>::Transaction<'_>,
    ) -> super::Result<()> {
        Self::move_health_measurements_earlier_impl(warehouse_id, measurements, transaction).await
    }
}

impl<T> CatalogTableHealthOps for T where T: CatalogStore {}
