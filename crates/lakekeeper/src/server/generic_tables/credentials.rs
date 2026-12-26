use std::sync::Arc;

use crate::{
    api::{
        ApiContext,
        data::v1::generic_tables::{
            GenericTableParameters, LoadGenericTableCredentialsRequest,
            LoadGenericTableCredentialsResponse,
        },
        iceberg::v1::{DataAccess, Result},
    },
    request_metadata::RequestMetadata,
    server::{maybe_get_secret, require_warehouse_id},
    service::{
        CachePolicy, CatalogStore, SecretStore, State, TabularIdentBorrowed, TabularListFlags,
        authz::{
            AuthZCannotSeeGenericTable, AuthZError, AuthZGenericTableOps as _, Authorized,
            Authorizer, CatalogGenericTableAction,
        },
        events::{APIEventContext, context::ResolvedNamespace},
        requested_objects::{RequestedLoadChain, TargetTags, resolve_load_chain},
        storage::VendEndpoint,
    },
};

pub(super) async fn load_generic_table_credentials<
    C: CatalogStore,
    A: Authorizer + Clone,
    S: SecretStore,
>(
    parameters: GenericTableParameters,
    request: LoadGenericTableCredentialsRequest,
    data_access: DataAccess,
    state: ApiContext<State<A, C, S>>,
    request_metadata: RequestMetadata,
) -> Result<LoadGenericTableCredentialsResponse> {
    let LoadGenericTableCredentialsRequest { referenced_by } = request;

    let GenericTableParameters {
        prefix,
        namespace,
        table_name,
    } = parameters;
    let warehouse_id = require_warehouse_id(prefix.as_ref())?;
    let table_ident = iceberg::TableIdent::new(namespace.clone(), table_name.clone());
    let chain = RequestedLoadChain::new(
        &request_metadata,
        warehouse_id,
        TabularIdentBorrowed::GenericTable(&table_ident),
        referenced_by.as_deref(),
    )?;

    let request_metadata = Arc::new(request_metadata);
    let event_ctx = APIEventContext::for_generic_table(
        Arc::clone(&request_metadata),
        state.v1_state.events.clone(),
        warehouse_id,
        table_ident.clone(),
        CatalogGenericTableAction::ReadData,
    );

    let authz_result = async {
        let flags = TabularListFlags::active();
        let chain = resolve_load_chain(
            &state.v1_state,
            CachePolicy::Use,
            &chain,
            flags,
            TargetTags::Skip,
        )
        .await?;
        let metadata = event_ctx.request_metadata();
        let (generic_table, storage_permissions) = state
            .v1_state
            .authz
            .require_generic_table_load(metadata, chain)
            .await?;
        let storage_permissions = storage_permissions.ok_or_else(|| {
            AuthZCannotSeeGenericTable::new_forbidden(warehouse_id, table_ident.clone())
        })?;
        Ok::<_, AuthZError>((generic_table.into_parts(), storage_permissions))
    }
    .await;

    let (event_ctx, ((warehouse, ns_hierarchy, gt_info), storage_permissions)) = event_ctx
        .record_authorization_result(authz_result.map(Authorized::decisions_not_carried))?;

    let _event_ctx = event_ctx.resolve(ResolvedNamespace {
        warehouse: warehouse.clone(),
        namespace: ns_hierarchy.namespace.clone(),
    });

    let storage_secret =
        maybe_get_secret(warehouse.storage_secret_id, &state.v1_state.secrets).await?;
    let storage_secret_ref = storage_secret.as_deref();

    let storage_config = warehouse
        .storage_profile
        .generate_table_config(
            data_access.into(),
            storage_secret_ref,
            &gt_info.location,
            storage_permissions,
            &request_metadata,
            &gt_info,
        )
        .await?
        .release(
            VendEndpoint::LoadGenericTableCredentials,
            &state.v1_state.events,
        );

    let storage_credentials = storage_config
        .storage_credentials(&gt_info.location)
        .unwrap_or_default();

    Ok(LoadGenericTableCredentialsResponse {
        storage_credentials,
    })
}
