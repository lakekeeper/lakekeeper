//! The steps of creating a table, shared by create table, register table and extensions.

use std::sync::Arc;

use http::StatusCode;
use iceberg::{TableIdent, spec::TableMetadata};
use lakekeeper_io::{Location, StorageBackend};

use crate::{
    api::{ErrorModel, Result},
    request_metadata::ArcRequestMetadata,
    server::{
        CompressionCodec,
        io::{cleanup_in_background, delete_files, write_file},
        tables::{
            create_table::ensure_format_version_allowed, parse_location, require_active_warehouse,
            validate_table_properties,
        },
        tabular::{claim_idempotency_key, require_empty_location},
    },
    service::{
        COMMIT_STATE_UNKNOWN_ERROR_TYPE, CatalogStore, CatalogTableOps, CatalogTabularOps,
        NamespaceId, ResolvedWarehouse, StagedTableId, TableCreation, TableId, TableInfo,
        TabularName, Transaction, WarehouseId,
        authz::{Authorizer, GrantResource, emit_bootstrap_grants_async, write_bootstrap_grants},
        events::EventDispatcher,
        idempotency::IdempotencyInfo,
        tasks::table_health_queue,
    },
};

/// The input of [`InsertedTable::insert`]: a table to create, its files, the table it replaces
/// and the request's idempotency key.
///
/// Before [`InsertedTable::insert`], the caller authorizes the creation, such as `CreateTable`
/// on the namespace, and the drop of the table the new table replaces, checks the table name
/// with [`validate_table_or_view_ident_creation`], and answers a replay of the idempotency key.
/// `insert` does not check the table name.
///
/// [`validate_table_or_view_ident_creation`]: crate::server::tables::validate_table_or_view_ident_creation
#[derive(Debug, typed_builder::TypedBuilder)]
pub struct NewTable<'a> {
    warehouse: &'a ResolvedWarehouse,
    namespace_id: NamespaceId,
    table_ident: &'a TableIdent,
    table_metadata: &'a TableMetadata,
    files: TableFiles<'a>,
    /// The id of the table at the new table's namespace and name that the new table replaces. It
    /// is dropped in the same transaction; its files stay. The insert fails if that table is
    /// protected, and with a conflict if it has another namespace or name when it is dropped.
    #[builder(default)]
    replaces: Option<TableId>,
    /// The request's idempotency key, claimed in the transaction.
    #[builder(default)]
    idempotency: Option<IdempotencyInfo>,
}

/// What creating a table does in storage.
#[derive(Debug, Clone, Copy)]
pub enum TableFiles<'a> {
    /// A new table in this storage. The table location must be empty. [`InsertedTable::commit`]
    /// writes the metadata file if there is one. Engines write the data files.
    Write {
        storage: &'a StorageBackend,
        /// Must lie inside the table location, at a name no other request uses: after a failed
        /// commit, its delete can end after the response. `None` for a staged table.
        metadata_location: Option<&'a Location>,
    },
    /// The table's files exist, such as those of a registered table. Creating the table reads
    /// and writes nothing in storage. [`InsertedTable::insert`] does not check the metadata
    /// location, so the caller checks that it lies in the warehouse's storage, as register does
    /// when it reads the file.
    Existing { metadata_location: &'a Location },
}

impl<'a> TableFiles<'a> {
    fn metadata_location(self) -> Option<&'a Location> {
        match self {
            Self::Write {
                metadata_location, ..
            } => metadata_location,
            Self::Existing { metadata_location } => Some(metadata_location),
        }
    }
}

/// A table inserted in an open write transaction. Nothing is written to storage or the
/// authorizer yet.
///
/// Until [`commit`](Self::commit) or drop, it holds the transaction, a pooled connection and row
/// locks. In between, the caller reads nothing from the catalog through the pool and keeps its
/// work short.
#[must_use = "dropping it rolls the transaction back and leaves nothing behind"]
pub struct InsertedTable<'a, C: CatalogStore> {
    new: NewTable<'a>,
    table: TableInfo,
    staged: Option<StagedTableId>,
    transaction: C::Transaction,
}

impl<C: CatalogStore> std::fmt::Debug for InsertedTable<'_, C> {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("InsertedTable")
            .field("table", &self.table)
            .finish_non_exhaustive()
    }
}

impl<'a, C: CatalogStore> InsertedTable<'a, C> {
    /// Checks the properties, that the warehouse is active and allows the table location and the
    /// format version, and, for [`TableFiles::Write`], that the metadata file lies inside the
    /// table location. Then opens a write transaction, drops the table `new` replaces, writes the
    /// new table, which removes a staged table at its name, and claims the idempotency key. For
    /// [`TableFiles::Write`], checks last that the table location is empty.
    pub async fn insert(catalog: C::State, new: NewTable<'a>) -> Result<Self> {
        validate_table_properties(new.table_metadata.properties().keys())?;
        let warehouse = new.warehouse;
        let warehouse_id = warehouse.warehouse_id;
        require_active_warehouse(warehouse.status)?;
        let location = parse_location(new.table_metadata.location(), StatusCode::BAD_REQUEST)?;
        warehouse
            .storage_profile
            .require_allowed_location(&location)?;
        // `commit` overwrites the metadata file and deletes it after a failure, so it must lie
        // in the table location, which is checked to be empty.
        if let TableFiles::Write {
            metadata_location: Some(metadata_location),
            ..
        } = new.files
            && !metadata_location.is_below(&location)
        {
            return Err(ErrorModel::bad_request(
                format!(
                    "Metadata location {metadata_location} is not inside the table location {location}."
                ),
                "InvalidLocation",
                None,
            )
            .into());
        }
        ensure_format_version_allowed(
            new.table_metadata.format_version(),
            &warehouse.allowed_format_versions,
        )?;

        let mut transaction = C::Transaction::begin_write(catalog).await?;
        if let Some(replaced) = new.replaces {
            // A protected table is not dropped, and the insert fails.
            let force = false;
            let expected_name = TabularName {
                namespace_id: new.namespace_id,
                name: &new.table_ident.name,
            };
            C::drop_tabular(
                warehouse_id,
                replaced,
                force,
                Some(expected_name),
                transaction.transaction(),
            )
            .await?;
        }
        let creation = TableCreation {
            warehouse_id,
            namespace_id: new.namespace_id,
            table_ident: new.table_ident,
            table_metadata: new.table_metadata,
            metadata_location: new.files.metadata_location(),
        };
        let (mut table, staged) = C::create_table(creation, transaction.transaction()).await?;
        // The store returns the namespace as stored; the response keeps the request's spelling.
        table.requested_ident = new.table_ident.clone();
        let transaction =
            claim_idempotency_key::<C>(transaction, warehouse_id, new.idempotency.as_ref()).await?;
        if let TableFiles::Write { storage, .. } = new.files {
            // After the write, so that a location another table holds fails as
            // `LocationAlreadyTaken`.
            require_empty_location(storage, &table.location).await?;
        }
        Ok(Self {
            new,
            table,
            staged,
            transaction,
        })
    }

    /// The table as the store holds it, named as the request names it.
    #[must_use]
    pub fn table(&self) -> &TableInfo {
        &self.table
    }

    /// The open transaction, for writes that belong to the new table, such as its tags. They are
    /// committed or rolled back with the table.
    pub fn transaction(&mut self) -> <C::Transaction as Transaction<C::State>>::Transaction<'_> {
        self.transaction.transaction()
    }

    /// Writes the metadata file for [`TableFiles::Write`], tells the authorizer, writes the
    /// bootstrap grants, schedules the health check and commits. The grants and the health check
    /// are in the transaction; the authorizer's `create_table` hook is not. If a step fails,
    /// removes the authorizer's record and the written metadata file again, unless the commit
    /// may have been applied. Once committed, removes the authorizer's records of the tables the
    /// new table replaced and announces the grants. It sends no created or registered event for
    /// the table: the create and register handlers send theirs.
    ///
    /// The actor of `request_metadata` receives the bootstrap grants of the new table. After a
    /// failure, the response waits for the deletion of the metadata file at most until the
    /// deadline of that request, and the deletion continues in the background.
    ///
    /// A table that takes the id of the table it replaces keeps that table's record in the
    /// authorizer, and the hook does not run for it.
    ///
    /// The returned table is named as the request names it.
    pub async fn commit<A: Authorizer>(
        self,
        authorizer: &A,
        events: &EventDispatcher,
        request_metadata: &ArcRequestMetadata,
    ) -> Result<TableInfo> {
        let Self {
            new,
            table,
            staged,
            mut transaction,
        } = self;
        let (warehouse_id, table_id) = (table.warehouse_id, table.tabular_id);
        let metadata = new.table_metadata;
        let metadata_file = match new.files {
            TableFiles::Write {
                storage,
                metadata_location,
            } => metadata_location.map(|location| (storage, location)),
            TableFiles::Existing { .. } => None,
        };
        let replaced: Vec<_> = new
            .replaces
            .into_iter()
            .chain(staged.map(|staged| staged.0))
            .collect();
        let authorizer_knows_table = replaced.contains(&table_id);
        let mut told_authorizer = false;
        let written: Result<_> = async {
            if let Some((storage, location)) = metadata_file {
                let codec = CompressionCodec::try_from_metadata(metadata)?;
                write_file(storage, location, metadata, codec).await?;
            }
            if !authorizer_knows_table {
                let namespace_id = table.namespace_id;
                authorizer
                    .create_table(request_metadata, warehouse_id, table_id, namespace_id)
                    .await?;
                told_authorizer = true;
            }
            // The grants reference a table no other transaction can see yet. A table that keeps
            // its id gets them too: the grants of the row it replaces are gone with that row.
            let grants = write_bootstrap_grants::<C, A>(
                authorizer,
                request_metadata,
                &GrantResource::Table {
                    warehouse_id,
                    table_id,
                },
                transaction.transaction(),
            )
            .await?;
            table_health_queue::schedule_table_evaluation::<C>(
                &new.warehouse.project_id,
                &table,
                false,
                &mut transaction,
            )
            .await?;
            Ok(grants)
        }
        .await;
        let committed = match written {
            Ok(grants) => transaction.commit().await.map(|()| grants),
            Err(e) => {
                // Removed while the transaction holds the table's row, so that a request with
                // the same table id cannot add its own record before this one is gone.
                if told_authorizer {
                    forget_table(authorizer, warehouse_id, table_id).await;
                    told_authorizer = false;
                }
                transaction
                    .rollback()
                    .await
                    .inspect_err(|e| {
                        tracing::warn!(%table_id, "Failed to roll back the transaction of a table that was not created: {e}");
                    })
                    .ok();
                Err(e)
            }
        };
        if let Err(e) = &committed {
            if e.error.r#type == COMMIT_STATE_UNKNOWN_ERROR_TYPE {
                tracing::warn!(%table_id, metadata_location = new.files.metadata_location().map(tracing::field::display), "The table may have been created, keeping its authorizer record and metadata file");
            } else {
                if told_authorizer {
                    forget_table(authorizer, warehouse_id, table_id).await;
                }
                // Also after a failed write, which may have left the file. The response waits for
                // the delete until the request deadline, so that a retry at the same location
                // finds it empty.
                if let Some((storage, location)) = metadata_file {
                    let (storage, location) = (storage.clone(), location.clone());
                    cleanup_in_background(request_metadata.received_at(), async move {
                        delete_files(&storage, [&location]).await;
                    })
                    .await;
                }
            }
        }
        let grants = committed?;

        for replaced in replaced
            .into_iter()
            .filter(|replaced| *replaced != table_id)
        {
            if let Err(e) = authorizer.delete_table(warehouse_id, replaced).await {
                tracing::warn!(%replaced, "Failed to remove the authorizer's record of a replaced table: {e}");
            }
        }
        emit_bootstrap_grants_async(events, Arc::clone(request_metadata), grants);
        Ok(table)
    }
}

/// Removes the authorizer's record of a table that was not created. Failures are logged.
async fn forget_table<A: Authorizer>(authorizer: &A, warehouse_id: WarehouseId, table_id: TableId) {
    if let Err(e) = authorizer.delete_table(warehouse_id, table_id).await {
        tracing::warn!(%table_id, "Failed to remove the authorizer's record of a table that was not created: {e}");
    }
}
