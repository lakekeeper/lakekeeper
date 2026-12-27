use std::str::FromStr as _;

use iceberg::TableIdent;
use lakekeeper::{
    WarehouseId,
    service::{
        GenericTabularInfo, GetTabularInfoByLocationError, InternalParseLocationError, TableInfo,
        ViewInfo, ViewOrTableInfo,
        storage::{StorageProfile, join_location},
    },
};
use lakekeeper_io::Location;
use sqlx::types::Json;

use crate::{
    CatalogState,
    dbutils::DBErrorHandler,
    namespace::parse_namespace_identifier_from_vec,
    tabular::{TabularType, get_partial_fs_locations, prepare_properties},
};

#[allow(clippy::too_many_lines)]
pub(crate) async fn get_tabular_infos_by_s3_location(
    warehouse_id: WarehouseId,
    location: &Location,
    list_flags: lakekeeper::service::TabularListFlags,
    catalog_state: CatalogState,
) -> Result<Option<ViewOrTableInfo>, GetTabularInfoByLocationError> {
    let fs_location = super::fs_location_of(location);
    let partial_locations = get_partial_fs_locations(location)?;

    tracing::trace!(
        "Looking for tabular in warehouse {warehouse_id} at location {location} (partial locations: {partial_locations:?})",
    );

    // Location might also be a subpath of the table location.
    // We need to make sure that the location starts with the table location.
    let row = sqlx::query!(
        r#"
        WITH selected_tabulars AS (
            SELECT
                ti.tabular_id,
                ti.name as "table_name",
                ti.fs_location,
                ti.fs_protocol,
                ti.typ as "typ: TabularType",
                ti.namespace_id,
                ti.metadata_location,
                ti.protected,
                ti.updated_at,
                w.storage_profile as "storage_profile: Json<StorageProfile>",
                w."storage_secret_id",
                w.version as "warehouse_version",
                ns.namespace_name,
                ns.version as "namespace_version"
            FROM tabular ti
            INNER JOIN warehouse w ON w.warehouse_id = $1
            INNER JOIN namespace ns ON ns.namespace_id = ti.namespace_id AND ns.warehouse_id = $1
            WHERE ti.warehouse_id = $1
                AND ti.fs_location = ANY($2)
                AND LENGTH(ti.fs_location) <= $3
                AND w.status = 'active'
                AND (ns.deleted_at IS NULL OR ti.deleted_at IS NOT NULL)
                AND (ti.deleted_at IS NULL OR $4)
        ),
        selected_views AS (
            SELECT tabular_id FROM selected_tabulars WHERE "typ: TabularType" = 'view'
        ),
        selected_tables AS (
            SELECT tabular_id FROM selected_tabulars WHERE "typ: TabularType" = 'table'
        ),
        selected_generic_tables AS (
            SELECT tabular_id FROM selected_tabulars WHERE "typ: TabularType" = 'generic-table'
        )
        SELECT t.*,
               vp.view_properties_keys,
               vp.view_properties_values,
               tp.keys as table_properties_keys,
               tp.values as table_properties_values,
               gtp.keys as generic_table_properties_keys,
               gtp.values as generic_table_properties_values
        FROM selected_tabulars t
        LEFT JOIN (SELECT view_id,
                    ARRAY_AGG(key)   AS view_properties_keys,
                    ARRAY_AGG(value) AS view_properties_values
            FROM view_properties
            WHERE warehouse_id = $1 and view_id in (SELECT tabular_id FROM selected_views)
            GROUP BY view_id) vp ON t.tabular_id = vp.view_id
        LEFT JOIN (SELECT table_id,
                    ARRAY_AGG(key) as keys,
                    ARRAY_AGG(value) as values
                FROM table_properties
                WHERE warehouse_id = $1 AND table_id in (SELECT tabular_id FROM selected_tables)
                GROUP BY table_id) tp ON t.tabular_id = tp.table_id
        LEFT JOIN (SELECT generic_table_id,
                    ARRAY_AGG(key) as keys,
                    ARRAY_AGG(value) as values
                FROM generic_table_properties
                WHERE warehouse_id = $1 AND generic_table_id in (SELECT tabular_id FROM selected_generic_tables)
                GROUP BY generic_table_id) gtp ON t.tabular_id = gtp.generic_table_id
        "#,
        *warehouse_id,
        partial_locations.as_slice(),
        i32::try_from(fs_location.len()).unwrap_or(i32::MAX) + 1, // account for maybe trailing
        list_flags.include_deleted
    )
    .fetch_one(&catalog_state.read_pool())
    .await;

    let row = match row {
        Ok(row) => row,
        Err(sqlx::Error::RowNotFound) => {
            tracing::debug!("Tabular at location {} not found", location);
            return Ok(None);
        }
        Err(e) => {
            return Err(e.into_catalog_backend_error().into());
        }
    };

    if !list_flags.include_staged
        && row.metadata_location.is_none()
        && row.typ != TabularType::GenericTable
    {
        return Ok(None);
    }

    let namespace = parse_namespace_identifier_from_vec(
        &row.namespace_name,
        warehouse_id,
        Some(row.namespace_id),
    )?;
    let tabular_ident = TableIdent::new(namespace, row.table_name);
    let location = join_location(&row.fs_protocol, &row.fs_location)
        .map_err(InternalParseLocationError::from)?;
    let metadata_location = row
        .metadata_location
        .map(|s| Location::from_str(&s))
        .transpose()
        .map_err(InternalParseLocationError::from)?;

    let view_or_table_info = match row.typ {
        TabularType::View => ViewInfo {
            namespace_id: row.namespace_id.into(),
            canonical_ident: tabular_ident.clone(),
            requested_ident: tabular_ident,
            warehouse_id,
            tabular_id: row.tabular_id.into(),
            protected: row.protected,
            metadata_location,
            updated_at: row.updated_at,
            location,
            properties: prepare_properties(row.view_properties_keys, row.view_properties_values),
            warehouse_version: row.warehouse_version.into(),
            namespace_version: row.namespace_version.into(),
        }
        .into(),
        TabularType::Table => TableInfo {
            namespace_id: row.namespace_id.into(),
            canonical_ident: tabular_ident.clone(),
            requested_ident: tabular_ident,
            warehouse_id,
            tabular_id: row.tabular_id.into(),
            protected: row.protected,
            metadata_location,
            updated_at: row.updated_at,
            location,
            properties: prepare_properties(row.table_properties_keys, row.table_properties_values),
            warehouse_version: row.warehouse_version.into(),
            namespace_version: row.namespace_version.into(),
        }
        .into(),
        TabularType::GenericTable => GenericTabularInfo {
            namespace_id: row.namespace_id.into(),
            canonical_ident: tabular_ident.clone(),
            requested_ident: tabular_ident,
            warehouse_id,
            tabular_id: row.tabular_id.into(),
            protected: row.protected,
            metadata_location,
            updated_at: row.updated_at,
            location,
            properties: prepare_properties(
                row.generic_table_properties_keys,
                row.generic_table_properties_values,
            ),
            warehouse_version: row.warehouse_version.into(),
            namespace_version: row.namespace_version.into(),
        }
        .into(),
    };

    Ok(Some(view_or_table_info))
}

#[cfg(test)]
mod tests {
    use lakekeeper::service::TabularListFlags;
    use uuid::Uuid;

    use super::*;
    use crate::{
        CatalogState,
        namespace::tests::initialize_namespace,
        tabular::{CreateTabular, create_tabular},
        warehouse::test::initialize_warehouse,
    };

    async fn seed_batch(
        pool: &sqlx::PgPool,
        warehouse_id: WarehouseId,
        namespace_id: lakekeeper::service::NamespaceId,
        deleted_at: chrono::DateTime<chrono::Utc>,
    ) -> Uuid {
        let batch_id = Uuid::now_v7();
        let mut transaction = pool.begin().await.unwrap();
        sqlx::query(
            "INSERT INTO namespace_deletion_batch (batch_id, warehouse_id, root_namespace_id, \
                    root_parent_namespace_id, deleted_at, expires_at, purge, state) \
             VALUES ($1, $2, $3, NULL, $4, $5, false, 'pending')",
        )
        .bind(batch_id)
        .bind(*warehouse_id)
        .bind(*namespace_id)
        .bind(deleted_at)
        .bind(deleted_at + chrono::Duration::hours(1))
        .execute(&mut *transaction)
        .await
        .unwrap();
        transaction.commit().await.unwrap();
        batch_id
    }

    #[lakekeeper_storage_postgres::db_test]
    async fn test_location_lookup_excludes_deleted_namespace(pool: sqlx::PgPool) {
        let state = CatalogState::from_pools(pool.clone(), pool.clone());
        let (_, warehouse_id) = initialize_warehouse(state.clone(), None, None, None, true).await;
        let namespace = iceberg::NamespaceIdent::from_vec(vec!["location_ns".to_string()]).unwrap();
        let namespace_id = initialize_namespace(state.clone(), warehouse_id, &namespace, None)
            .await
            .namespace_id();

        let location: Location = "s3://bkt/location-ns/table".parse().unwrap();
        let metadata_location: Location = "s3://bkt/location-ns/table/metadata/v1.json"
            .parse()
            .unwrap();
        let table_id = Uuid::now_v7();
        let mut transaction = pool.begin().await.unwrap();
        create_tabular(
            CreateTabular {
                id: table_id,
                name: "location_table",
                namespace_id: *namespace_id,
                warehouse_id: *warehouse_id,
                typ: TabularType::Table,
                metadata_location: Some(&metadata_location),
                location: &location,
            },
            &mut transaction,
        )
        .await
        .unwrap();
        transaction.commit().await.unwrap();

        let lookup =
            |flags| get_tabular_infos_by_s3_location(warehouse_id, &location, flags, state.clone());
        assert!(
            lookup(TabularListFlags::active()).await.unwrap().is_some(),
            "baseline: live table under a live namespace is found"
        );
        assert!(
            lookup(TabularListFlags::all()).await.unwrap().is_some(),
            "baseline: live table under a live namespace is found with all flags"
        );

        let deleted_at = chrono::Utc::now();
        let batch_id = seed_batch(&pool, warehouse_id, namespace_id, deleted_at).await;
        sqlx::query(
            "UPDATE namespace SET deleted_at = $1, deletion_batch_id = $2 \
             WHERE warehouse_id = $3 AND namespace_id = $4",
        )
        .bind(deleted_at)
        .bind(batch_id)
        .bind(*warehouse_id)
        .bind(*namespace_id)
        .execute(&pool)
        .await
        .unwrap();

        assert!(
            lookup(TabularListFlags::active()).await.unwrap().is_none(),
            "live table under a deleted namespace must not be found with active flags"
        );
        assert!(
            lookup(TabularListFlags::all()).await.unwrap().is_none(),
            "live table under a deleted namespace must not be found with all flags"
        );

        sqlx::query(
            "UPDATE tabular SET deleted_at = $1, deletion_batch_id = $2 \
             WHERE warehouse_id = $3 AND tabular_id = $4",
        )
        .bind(deleted_at)
        .bind(batch_id)
        .bind(*warehouse_id)
        .bind(table_id)
        .execute(&pool)
        .await
        .unwrap();

        assert!(
            lookup(TabularListFlags::active()).await.unwrap().is_none(),
            "deleted table must not be found with active flags"
        );
        assert!(
            lookup(TabularListFlags::all()).await.unwrap().is_some(),
            "a deleted table in a deleted namespace is listed when include_deleted is set"
        );
    }
}
