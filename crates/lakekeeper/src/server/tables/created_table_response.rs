use std::sync::Arc;

use iceberg::spec::TableMetadata;

use crate::{
    api::{
        RequestMetadata,
        iceberg::v1::{
            LoadTableResult, Result,
            tables::{DataAccessMode, SnapshotsQuery},
        },
    },
    request_metadata::ArcRequestMetadata,
    server::tables::{
        etag::{TableETag, TableResponseShape},
        load_response_config,
        load_table::storage_access_for,
    },
    service::{
        CatalogStore, State, TableInfo,
        authz::{
            AuthZCannotSeeTable, AuthZError, Authorizer, CatalogTableAction, CreatedTableAccess,
            RequireTableActionError, access_to_created_table,
        },
        events::APIEventContext,
        requested_objects::{NamespaceDecisionScope, TableDecisionScope, resolve_created_table},
        secrets::SecretStore,
        storage::{
            StorageCredential, StoragePermissions, TableConfig, VendEndpoint,
            credential_revalidate_after_ms,
        },
    },
};

/// A route that creates a table and answers with its metadata, storage config and credentials,
/// as a load of the table does. Its idempotent retry is answered by loading the table.
#[derive(Debug, Clone, Copy)]
pub(super) enum CreatingRoute {
    /// The response holds metadata built from the request, and the credentials a load of the
    /// table would give. A caller who may not see the table gets the metadata without
    /// credentials. An idempotent retry is answered by a load, which refuses such a caller.
    CreateTable,
    /// The response holds metadata from storage, so it is decided as a load decides it: a
    /// caller who may not see the table gets "not found".
    RegisterTable,
}

impl CreatingRoute {
    /// The REST operation, as a replay error names it.
    pub(super) fn operation_name(self) -> &'static str {
        match self {
            Self::CreateTable => "createTable",
            Self::RegisterTable => "registerTable",
        }
    }

    /// The route whose response the vended credentials are for.
    pub(super) fn vend_endpoint(self) -> VendEndpoint {
        match self {
            Self::CreateTable => VendEndpoint::CreateTable,
            Self::RegisterTable => VendEndpoint::RegisterTable,
        }
    }

    /// What the caller may do with the storage of `table`, which this route has just created.
    ///
    /// # Errors
    /// "Not found" for a register when the caller may not see the table, or the authorizer's
    /// error.
    async fn storage_permissions<A: Authorizer>(
        self,
        authorizer: &A,
        metadata: &RequestMetadata,
        table: &TableDecisionScope,
    ) -> Result<Option<StoragePermissions>, RequireTableActionError> {
        match (
            access_to_created_table(authorizer, metadata, table).await?,
            self,
        ) {
            (CreatedTableAccess::Visible(permissions), _) => Ok(permissions),
            (CreatedTableAccess::Hidden, Self::CreateTable) => Ok(None),
            (CreatedTableAccess::Hidden, Self::RegisterTable) => {
                let warehouse_id = table.warehouse().warehouse_id;
                let table_ident = table.tabular().requested_ident.clone();
                Err(AuthZCannotSeeTable::new_forbidden(warehouse_id, table_ident).into())
            }
        }
    }
}

/// A table that a create or a register has committed, and what its response is built from.
#[derive(typed_builder::TypedBuilder)]
pub(super) struct CreatedTable<'a, A: Authorizer + Clone, C: CatalogStore, S: SecretStore> {
    route: CreatingRoute,
    state: &'a State<A, C, S>,
    request_metadata: &'a ArcRequestMetadata,
    /// The namespace the table was created in, as the decision on the creation saw it.
    namespace: &'a NamespaceDecisionScope,
    /// The table [`InsertedTable::commit`] returned, named as the request names it.
    ///
    /// [`InsertedTable::commit`]: crate::service::InsertedTable::commit
    table: TableInfo,
    table_metadata: Arc<TableMetadata>,
    data_access: DataAccessMode,
    storage_secret: Option<&'a StorageCredential>,
}

/// The response to a create or a register: the table's metadata, and the storage config and
/// credentials that the route decides for the caller. The table is committed, so a failure here
/// leaves it created and returns the error.
pub(super) async fn created_table_result<A: Authorizer + Clone, C: CatalogStore, S: SecretStore>(
    created: CreatedTable<'_, A, C, S>,
) -> Result<LoadTableResult> {
    let CreatedTable {
        route,
        state,
        request_metadata,
        namespace,
        table,
        table_metadata,
        data_access,
        storage_secret,
    } = created;
    let (warehouse_id, table_ident) = (table.warehouse_id, table.requested_ident.clone());
    // A successful decision gets no authorization record: the request's own action is recorded,
    // and the vend record, when there is one, shows what was handed out. A failure, including a
    // register by a caller who may not see the table, fails the request and is recorded on the
    // table.
    let failed = |failure: AuthZError| {
        APIEventContext::for_table(
            Arc::clone(request_metadata),
            state.events.clone(),
            warehouse_id,
            table_ident.clone(),
            CatalogTableAction::GetMetadata,
        )
        .record_early_authorization_failure(failure)
    };
    let table = resolve_created_table(state, namespace, table)
        .await
        .map_err(|error| failed(error.into()))?;
    // Asked once the table is committed, so the authorizer sees the rights that creating it gave,
    // such as ownership.
    let storage_permissions = route
        .storage_permissions(&state.authz, request_metadata, &table)
        .await
        .map_err(|error| failed(error.into()))?;

    let warehouse = table.warehouse();
    let tabular = table.tabular();
    let storage_config = match storage_permissions {
        Some(permissions) => Some(
            warehouse
                .storage_profile
                .generate_table_config(
                    data_access,
                    storage_secret,
                    &tabular.location,
                    permissions,
                    request_metadata,
                    tabular,
                )
                .await?
                .release(route.vend_endpoint(), &state.events),
        ),
        None => None,
    };

    let storage_credentials = storage_config
        .as_ref()
        .and_then(|c| c.storage_credentials(&tabular.location));
    let credentials_revalidate_after_ms = storage_config
        .as_ref()
        .and_then(TableConfig::credentials_expiration_ms)
        .map(credential_revalidate_after_ms);
    // The full snapshot list of the metadata file, tagged with the storage access the config
    // was built for, so a later `loadTable` by the same caller matches it. A staged table has
    // no metadata file and no tag.
    let etag = tabular.metadata_location.as_ref().map(|metadata_location| {
        TableETag::new(
            warehouse.warehouse_id,
            metadata_location.as_str(),
            TableResponseShape::new(
                SnapshotsQuery::All,
                storage_access_for(storage_permissions, data_access, warehouse.version),
            ),
            credentials_revalidate_after_ms,
        )
        .into_etag()
    });

    Ok(LoadTableResult {
        metadata_location: tabular.metadata_location.as_ref().map(ToString::to_string),
        metadata: table_metadata,
        remote_signing_config: storage_config
            .as_ref()
            .and_then(|c| c.remote_signing.clone()),
        config: Some(load_response_config(
            storage_config.map(TableConfig::into_response_config),
        )),
        storage_credentials,
        labels: None,
        etag,
    })
}
