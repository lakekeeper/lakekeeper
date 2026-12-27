mod create;
mod credentials;
mod drop;
mod list;
mod load;
mod rename;

use async_trait::async_trait;
use iceberg::TableIdent;
use iceberg_ext::catalog::rest::ErrorModel;

use crate::{
    api::{
        ApiContext,
        data::v1::generic_tables::{
            CreateGenericTableRequest, GenericTableParameters, GenericTableService,
            ListGenericTablesQuery, ListGenericTablesResponse, LoadGenericTableCredentialsRequest,
            LoadGenericTableCredentialsResponse, LoadGenericTableResponse,
            RenameGenericTableRequest,
        },
        iceberg::{
            types::{DropParams, Prefix},
            v1::{DataAccess, DataAccessMode, namespace::NamespaceParameters},
        },
    },
    audit::{
        AuditOperation, ResourceChangeContextRecord,
        identity::{actor_origin, emit_operation},
    },
    request_metadata::RequestMetadata,
    server::CatalogServer,
    service::{
        CachePolicy, CatalogBackendError, CatalogGenericTableOps, CatalogStore, GenericTableInfo,
        IcebergErrorResponse, LoadGenericTableError, Result, SecretStore, State, TabularListFlags,
        Transaction, WarehouseId,
        authz::{
            AuthZCannotSeeGenericTable, AuthZError, AuthZGenericTableOps, Authorizer,
            CatalogGenericTableAction, RequireGenericTableActionError,
        },
        events::{CatalogStoreReader, EventDispatcher},
        requested_objects::{
            GenericTableDecisionScope, WarehouseDecisionScope, resolve_generic_table_by_name,
        },
    },
};

/// Dispatch one completed generic table operation record with `context`, off the caller's path.
pub(crate) async fn emit_generic_table_operation<C: CatalogStore>(
    dispatcher: &EventDispatcher,
    catalog_state: C::State,
    request_metadata: &RequestMetadata,
    operation: AuditOperation,
    context: ResourceChangeContextRecord,
    message: &'static str,
) {
    let reader = CatalogStoreReader::<C>::new(catalog_state);
    let origin = actor_origin(request_metadata, Some(&reader), false).await;
    emit_operation(dispatcher, operation.as_wire(), origin, context, message);
}

/// Requires `action` on the active generic table `table` and loads its full record.
async fn require_generic_table_by_name<A: Authorizer, C: CatalogStore, S: SecretStore>(
    state: &State<A, C, S>,
    request_metadata: &RequestMetadata,
    warehouse_id: WarehouseId,
    table: &TableIdent,
    action: CatalogGenericTableAction,
) -> std::result::Result<(WarehouseDecisionScope, GenericTableInfo), AuthZError> {
    let generic_table = resolve_generic_table_by_name(
        state,
        CachePolicy::Use,
        warehouse_id,
        table,
        TabularListFlags::active(),
    )
    .await?;
    let generic_table = state
        .authz
        .require_generic_table_action(request_metadata, generic_table, action)
        .await?;
    let info = load_decided_generic_table::<C>(state.catalog.clone(), &generic_table).await?;
    Ok((generic_table.to_warehouse_scope(), info))
}

/// The full record of the generic table of `generic_table`, which a decision allowed.
async fn load_decided_generic_table<C: CatalogStore>(
    catalog_state: C::State,
    generic_table: &GenericTableDecisionScope,
) -> std::result::Result<GenericTableInfo, AuthZError> {
    let warehouse_id = generic_table.warehouse().warehouse_id;
    let mut t = C::Transaction::begin_read(catalog_state)
        .await
        .map_err(iceberg_err_to_authz)?;
    let info = match C::load_generic_table_by_id(
        warehouse_id,
        generic_table.tabular().tabular_id,
        t.transaction(),
    )
    .await
    {
        Ok(info) => info,
        // Dropped since the decision.
        Err(LoadGenericTableError::GenericTableNotFound(_)) => {
            return Err(AuthZCannotSeeGenericTable::new_not_found(
                warehouse_id,
                generic_table.requested().clone(),
            )
            .into());
        }
        Err(e) => return Err(iceberg_err_to_authz(e)),
    };
    t.commit().await.map_err(iceberg_err_to_authz)?;
    Ok(info)
}

/// Convert a catalog error into `AuthZError` via `CatalogBackendError`.
fn iceberg_err_to_authz(e: impl Into<IcebergErrorResponse>) -> AuthZError {
    let err_model = ErrorModel::from(e.into());
    AuthZError::RequireGenericTableActionError(RequireGenericTableActionError::CatalogBackendError(
        CatalogBackendError::new_unexpected(err_model),
    ))
}

#[async_trait]
impl<C: CatalogStore, A: Authorizer + Clone, S: SecretStore> GenericTableService<State<A, C, S>>
    for CatalogServer<C, A, S>
{
    async fn create_generic_table(
        parameters: NamespaceParameters,
        request: CreateGenericTableRequest,
        state: ApiContext<State<A, C, S>>,
        request_metadata: RequestMetadata,
    ) -> Result<LoadGenericTableResponse> {
        create::create_generic_table::<C, A, S>(parameters, request, state, request_metadata).await
    }

    async fn load_generic_table(
        parameters: GenericTableParameters,
        state: ApiContext<State<A, C, S>>,
        data_access: impl Into<DataAccessMode> + Send,
        request_metadata: RequestMetadata,
    ) -> Result<LoadGenericTableResponse> {
        load::load_generic_table::<C, A, S>(parameters, state, data_access, request_metadata).await
    }

    async fn load_generic_table_credentials(
        parameters: GenericTableParameters,
        request: LoadGenericTableCredentialsRequest,
        data_access: DataAccess,
        state: ApiContext<State<A, C, S>>,
        request_metadata: RequestMetadata,
    ) -> Result<LoadGenericTableCredentialsResponse> {
        credentials::load_generic_table_credentials::<C, A, S>(
            parameters,
            request,
            data_access,
            state,
            request_metadata,
        )
        .await
    }

    async fn list_generic_tables(
        parameters: NamespaceParameters,
        query: ListGenericTablesQuery,
        state: ApiContext<State<A, C, S>>,
        request_metadata: RequestMetadata,
    ) -> Result<ListGenericTablesResponse> {
        list::list_generic_tables::<C, A, S>(parameters, query, state, request_metadata).await
    }

    async fn drop_generic_table(
        parameters: GenericTableParameters,
        drop_params: DropParams,
        state: ApiContext<State<A, C, S>>,
        request_metadata: RequestMetadata,
    ) -> Result<()> {
        drop::drop_generic_table::<C, A, S>(parameters, drop_params, state, request_metadata).await
    }

    async fn rename_generic_table(
        prefix: Option<Prefix>,
        request: RenameGenericTableRequest,
        state: ApiContext<State<A, C, S>>,
        request_metadata: RequestMetadata,
    ) -> Result<()> {
        rename::rename_generic_table::<C, A, S>(prefix, request, state, request_metadata).await
    }
}
