use std::sync::Arc;

use super::{ApiServer, ProtectionResponse};
use crate::{
    WarehouseId,
    api::{ApiContext, RequestMetadata, Result},
    service::{
        CachePolicy, CatalogStore, CatalogTabularOps, SecretStore, State, TableId, TabularId,
        TabularListFlags, Transaction,
        authz::{AuthZError, AuthZTableOps, Authorized, Authorizer, CatalogTableAction},
        events::APIEventContext,
        requested_objects::resolve_table_by_id,
    },
};

impl<C: CatalogStore, A: Authorizer + Clone, S: SecretStore> TableManagementService<C, A, S>
    for ApiServer<C, A, S>
{
}

#[async_trait::async_trait]
pub trait TableManagementService<C: CatalogStore, A: Authorizer, S: SecretStore>
where
    Self: Send + Sync + 'static,
{
    async fn set_table_protection(
        table_id: TableId,
        warehouse_id: WarehouseId,
        protected: bool,
        state: ApiContext<State<A, C, S>>,
        request_metadata: RequestMetadata,
    ) -> Result<ProtectionResponse> {
        // ------------------- AUTHZ -------------------
        let event_ctx = APIEventContext::for_table(
            Arc::new(request_metadata),
            state.v1_state.events.clone(),
            warehouse_id,
            table_id,
            CatalogTableAction::SetProtection,
        );

        let authz_result = async {
            let table = resolve_table_by_id(
                &state.v1_state,
                CachePolicy::Use,
                warehouse_id,
                table_id,
                TabularListFlags::all(),
            )
            .await?;
            state
                .v1_state
                .authz
                .require_table_action(
                    event_ctx.request_metadata(),
                    table,
                    event_ctx.action().clone(),
                )
                .await
                .map_err(AuthZError::from)
        }
        .await;
        let (_event_ctx, _table) = event_ctx
            .record_authorization_result(authz_result.map(Authorized::decisions_not_carried))?;
        // ------------------- BUSINESS LOGIC -------------------
        let mut t = C::Transaction::begin_write(state.v1_state.catalog).await?;
        let status = C::set_tabular_protected(
            warehouse_id,
            TabularId::Table(table_id),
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

    async fn get_table_protection(
        table_id: TableId,
        warehouse_id: WarehouseId,
        state: ApiContext<State<A, C, S>>,
        request_metadata: RequestMetadata,
    ) -> Result<ProtectionResponse> {
        // ------------------- AUTHZ -------------------
        let event_ctx = APIEventContext::for_table(
            Arc::new(request_metadata),
            state.v1_state.events.clone(),
            warehouse_id,
            table_id,
            CatalogTableAction::GetMetadata,
        );

        let authz_result = async {
            let table = resolve_table_by_id(
                &state.v1_state,
                CachePolicy::Use,
                warehouse_id,
                table_id,
                TabularListFlags::all(),
            )
            .await?;
            state
                .v1_state
                .authz
                .require_table_action(
                    event_ctx.request_metadata(),
                    table,
                    event_ctx.action().clone(),
                )
                .await
                .map_err(AuthZError::from)
        }
        .await;
        let (_event_ctx, table) = event_ctx
            .record_authorization_result(authz_result.map(Authorized::decisions_not_carried))?;
        let (_, _, table) = table.into_parts();

        Ok(ProtectionResponse {
            protected: table.protected,
            updated_at: table.updated_at,
        })
    }
}
