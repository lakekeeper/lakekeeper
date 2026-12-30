use std::sync::Arc;

use iceberg::spec::TableMetadata;

use crate::{
    api::iceberg::v1::{
        LoadTableResult, Result,
        tables::{DataAccessMode, SnapshotsQuery},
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
            AuthZError, Authorizer, CatalogNamespaceAction, CatalogTableAction, EventAction as _,
            RequireTableActionError, access_to_created_table,
        },
        events::APIEventContext,
        requested_objects::{NamespaceDecisionScope, resolve_created_table},
        secrets::SecretStore,
        storage::{StorageCredential, TableConfig, VendEndpoint, credential_revalidate_after_ms},
    },
};

/// A route that creates a table and answers with its metadata, and with the storage config and
/// credentials that a load of the table would give. Its idempotent retry is answered by loading
/// the table.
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
}

/// A table that a create or a register has committed, and what its response is built from.
#[derive(typed_builder::TypedBuilder)]
pub(super) struct CreatedTable<'a, A: Authorizer + Clone, C: CatalogStore, S: SecretStore> {
    route: CreatingRoute,
    state: &'a State<A, C, S>,
    request_metadata: &'a ArcRequestMetadata,
    /// The action that created the table, for the record of what the response shows.
    action: CatalogNamespaceAction,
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
        action,
        namespace,
        table,
        table_metadata,
        data_access,
        storage_secret,
    } = created;
    let event_ctx = APIEventContext::for_namespace(
        Arc::clone(request_metadata),
        state.events.clone(),
        table.warehouse_id,
        table.requested_ident.namespace.clone(),
        action,
    );
    // What the caller may do with the new table is decided once the table is committed, so that
    // the authorizer sees the rights that creating it gave, such as ownership. The record of the
    // creation is written before the table is created, so these decisions get a second one.
    let table = resolve_created_table(state, namespace, table)
        .await
        .map_err(|error| event_ctx.record_refused_response(AuthZError::from(error)))?;
    let deciding = event_ctx.deciding();
    let access = match access_to_created_table(&state.authz, &deciding, &table).await {
        // The response shows only what the request sent.
        Err(RequireTableActionError::AuthZCannotSeeTable(_))
            if matches!(route, CreatingRoute::CreateTable) =>
        {
            Ok(None)
        }
        Err(refusal @ RequireTableActionError::AuthZCannotSeeTable(_)) => {
            let can_see = CatalogTableAction::GetMetadata;
            deciding.had_no_effect_where(|logged| logged.action != can_see.action_descriptor());
            deciding.refused_by_extra(&can_see);
            Err(refusal)
        }
        access => access,
    };
    let storage_permissions = match access {
        Ok(permissions) => {
            event_ctx
                .record_decided(Ok::<_, AuthZError>(permissions))?
                .1
        }
        Err(refusal) => return Err(event_ctx.record_refused_response(refusal).into()),
    };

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
    // was built for, as a `loadTable` tags it. A staged table has no metadata file and no tag.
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
