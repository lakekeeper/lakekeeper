use std::sync::Arc;

use super::{ApiServer, ProtectionResponse};
use crate::{
    WarehouseId,
    api::{ApiContext, RequestMetadata, Result},
    service::{
        CachePolicy, CatalogStore, CatalogTabularOps, GenericTableId, GenericTabularInfo,
        SecretStore, State, TabularId, TabularListFlags, Transaction,
        authz::{
            AuthZError, AuthZGenericTableOps, Authorized, Authorizer, CatalogGenericTableAction,
        },
        events::APIEventContext,
        requested_objects::resolve_generic_table_by_id,
    },
};

impl<C: CatalogStore, A: Authorizer + Clone, S: SecretStore> GenericTableManagementService<C, A, S>
    for ApiServer<C, A, S>
{
}

#[async_trait::async_trait]
pub trait GenericTableManagementService<C: CatalogStore, A: Authorizer, S: SecretStore>
where
    Self: Send + Sync + 'static,
{
    async fn set_generic_table_protection(
        generic_table_id: GenericTableId,
        warehouse_id: WarehouseId,
        protected: bool,
        state: ApiContext<State<A, C, S>>,
        request_metadata: RequestMetadata,
    ) -> Result<ProtectionResponse> {
        // ------------------- AUTHZ -------------------
        let event_ctx = APIEventContext::for_generic_table(
            Arc::new(request_metadata),
            state.v1_state.events.clone(),
            warehouse_id,
            generic_table_id,
            CatalogGenericTableAction::SetProtection,
        );

        let authz_result = authorize_set_or_get(
            &state.v1_state,
            event_ctx.request_metadata(),
            warehouse_id,
            generic_table_id,
            event_ctx.action().clone(),
        )
        .await;
        let (_event_ctx, _info) = event_ctx
            .record_authorization_result(authz_result.map(Authorized::decisions_not_carried))?;

        // ------------------- BUSINESS LOGIC -------------------
        let mut t = C::Transaction::begin_write(state.v1_state.catalog).await?;
        let status = C::set_tabular_protected(
            warehouse_id,
            TabularId::GenericTable(generic_table_id),
            protected,
            t.transaction(),
        )
        .await?;
        t.commit().await?;
        Ok(ProtectionResponse {
            protected: status.protected(),
            updated_at: status.updated_at(),
        })
    }

    async fn get_generic_table_protection(
        generic_table_id: GenericTableId,
        warehouse_id: WarehouseId,
        state: ApiContext<State<A, C, S>>,
        request_metadata: RequestMetadata,
    ) -> Result<ProtectionResponse> {
        // ------------------- AUTHZ -------------------
        let event_ctx = APIEventContext::for_generic_table(
            Arc::new(request_metadata),
            state.v1_state.events.clone(),
            warehouse_id,
            generic_table_id,
            CatalogGenericTableAction::GetMetadata,
        );

        let authz_result = authorize_set_or_get(
            &state.v1_state,
            event_ctx.request_metadata(),
            warehouse_id,
            generic_table_id,
            event_ctx.action().clone(),
        )
        .await;
        let (_event_ctx, info) = event_ctx
            .record_authorization_result(authz_result.map(Authorized::decisions_not_carried))?;

        Ok(ProtectionResponse {
            protected: info.protected,
            updated_at: info.updated_at,
        })
    }
}

async fn authorize_set_or_get<A, C, S>(
    state: &State<A, C, S>,
    request_metadata: &RequestMetadata,
    warehouse_id: WarehouseId,
    generic_table_id: GenericTableId,
    action: CatalogGenericTableAction,
) -> std::result::Result<GenericTabularInfo, AuthZError>
where
    A: Authorizer + Clone,
    C: CatalogStore,
    S: SecretStore,
{
    let generic_table = resolve_generic_table_by_id(
        state,
        CachePolicy::Use,
        warehouse_id,
        generic_table_id,
        TabularListFlags::all(),
    )
    .await?;
    let (_warehouse, _namespace, info) = state
        .authz
        .require_generic_table_action(request_metadata, generic_table, action)
        .await?
        .into_parts();
    Ok(info)
}
