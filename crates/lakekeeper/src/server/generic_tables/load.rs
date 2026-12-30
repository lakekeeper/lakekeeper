use std::sync::Arc;

use iceberg::TableIdent;

use crate::{
    api::{
        ApiContext,
        data::v1::generic_tables::{
            GenericTableData, GenericTableParameters, LoadGenericTableResponse,
        },
        iceberg::v1::DataAccessMode,
    },
    request_metadata::RequestMetadata,
    server::{maybe_get_secret, require_warehouse_id},
    service::{
        CachePolicy, CatalogGenericTableOps, CatalogStore, Result, SecretStore, State,
        TabularIdentBorrowed, TabularListFlags, Transaction,
        authz::{AuthZGenericTableOps as _, Authorizer, CatalogGenericTableAction},
        events::{APIEventContext, context::ResolvedGenericTable},
        requested_objects::{RequestedLoadChain, TargetTags, resolve_load_chain},
        storage::VendEndpoint,
    },
};

pub(super) async fn load_generic_table<C: CatalogStore, A: Authorizer + Clone, S: SecretStore>(
    parameters: GenericTableParameters,
    state: ApiContext<State<A, C, S>>,
    data_access: impl Into<DataAccessMode>,
    request_metadata: RequestMetadata,
) -> Result<LoadGenericTableResponse> {
    let data_access = data_access.into();

    let GenericTableParameters {
        prefix,
        namespace,
        table_name,
    } = parameters;
    let warehouse_id = require_warehouse_id(prefix.as_ref())?;

    let table_ident = TableIdent::new(namespace.clone(), table_name.clone());

    let request_metadata = Arc::new(request_metadata);
    let event_ctx = APIEventContext::for_generic_table(
        Arc::clone(&request_metadata),
        state.v1_state.events.clone(),
        warehouse_id,
        table_ident.clone(),
        CatalogGenericTableAction::GetMetadata,
    );

    // A load of a generic table names no `referenced-by` list: its chain is the target.
    let chain = RequestedLoadChain::new(
        &request_metadata,
        warehouse_id,
        TabularIdentBorrowed::GenericTable(&table_ident),
        None,
    )?;
    let chain = resolve_load_chain(
        &state.v1_state,
        CachePolicy::Use,
        &chain,
        TabularListFlags::active(),
        TargetTags::Skip,
    )
    .await;
    let authorizer = &state.v1_state.authz;
    let requested = event_ctx.action().clone();
    let decided = match chain {
        Ok(chain) => {
            authorizer
                .require_generic_table_load(&event_ctx.deciding(), chain, requested)
                .await
        }
        Err(error) => Err(error.into()),
    };
    let (event_ctx, (generic_table, storage_permissions)) = event_ctx.record_decided(decided)?;
    let (warehouse, _, gt_tabular) = generic_table.into_parts();

    // Load by the authz-resolved id, not by (namespace_id, name). Closes the
    // TOCTOU window where a concurrent rename + create-with-same-name between
    // authz and load would substitute a different row than the one the
    // caller's grant applied to.
    let mut t = C::Transaction::begin_read(state.v1_state.catalog.clone()).await?;
    let info =
        C::load_generic_table_by_id(warehouse_id, gt_tabular.tabular_id, t.transaction()).await?;
    t.commit().await?;

    let (config, storage_credentials) = if let Some(storage_permissions) = storage_permissions {
        let storage_secret =
            maybe_get_secret(warehouse.storage_secret_id, &state.v1_state.secrets).await?;
        let storage_secret_ref = storage_secret.as_deref();

        let table_config = warehouse
            .storage_profile
            .generate_table_config(
                data_access,
                storage_secret_ref,
                &info.location,
                storage_permissions,
                &request_metadata,
                &gt_tabular,
            )
            .await?
            .release(VendEndpoint::LoadGenericTable, &state.v1_state.events);

        let creds = table_config.storage_credentials(&info.location);

        (Some(table_config.into_response_config().into()), creds)
    } else {
        (None, None)
    };

    let info = Arc::new(info);
    let response = LoadGenericTableResponse {
        table: GenericTableData {
            name: info.name.clone(),
            format: info.format.clone(),
            base_location: info.location.to_string(),
            protected: info.protected,
            doc: info.doc.clone(),
            properties: info.properties.clone(),
            schema: info.schema.clone(),
            statistics: info.statistics.clone(),
        },
        config,
        storage_credentials,
    };

    let event_ctx = event_ctx.resolve(ResolvedGenericTable {
        warehouse,
        generic_table: info,
        storage_permissions,
    });
    event_ctx.emit_generic_table_loaded_async(data_access);

    Ok(response)
}
