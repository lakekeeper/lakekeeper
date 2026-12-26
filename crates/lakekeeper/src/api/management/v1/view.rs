use std::sync::Arc;

use super::{ApiServer, ProtectionResponse};
use crate::{
    WarehouseId,
    api::{ApiContext, RequestMetadata, Result},
    service::{
        CachePolicy, CatalogStore, CatalogTabularOps, SecretStore, State, TabularId,
        TabularListFlags, Transaction, ViewId,
        authz::{AuthZError, AuthZViewOps, Authorized, Authorizer, CatalogViewAction},
        events::APIEventContext,
        requested_objects::resolve_view_by_id,
    },
};

impl<C: CatalogStore, A: Authorizer + Clone, S: SecretStore> ViewManagementService<C, A, S>
    for ApiServer<C, A, S>
{
}

#[async_trait::async_trait]
pub trait ViewManagementService<C: CatalogStore, A: Authorizer, S: SecretStore>
where
    Self: Send + Sync + 'static,
{
    async fn set_view_protection(
        view_id: ViewId,
        warehouse_id: WarehouseId,
        protected: bool,
        state: ApiContext<State<A, C, S>>,
        request_metadata: RequestMetadata,
    ) -> Result<ProtectionResponse> {
        // ------------------- AUTHZ -------------------
        let event_ctx = APIEventContext::for_view(
            Arc::new(request_metadata),
            state.v1_state.events.clone(),
            warehouse_id,
            view_id,
            CatalogViewAction::SetProtection,
        );

        let authz_result = async {
            let view = resolve_view_by_id(
                &state.v1_state,
                CachePolicy::Use,
                warehouse_id,
                view_id,
                TabularListFlags::all(),
            )
            .await?;
            state
                .v1_state
                .authz
                .require_view_action(
                    event_ctx.request_metadata(),
                    view,
                    event_ctx.action().clone(),
                )
                .await
                .map_err(AuthZError::from)
        }
        .await;
        let (_event_ctx, _view) = event_ctx
            .record_authorization_result(authz_result.map(Authorized::decisions_not_carried))?;

        // ------------------- BUSINESS LOGIC -------------------
        let mut t = C::Transaction::begin_write(state.v1_state.catalog).await?;
        let status = C::set_tabular_protected(
            warehouse_id,
            TabularId::View(view_id),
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

    async fn get_view_protection(
        view_id: ViewId,
        warehouse_id: WarehouseId,
        state: ApiContext<State<A, C, S>>,
        request_metadata: RequestMetadata,
    ) -> Result<ProtectionResponse> {
        // ------------------- AUTHZ -------------------
        let event_ctx = APIEventContext::for_view(
            Arc::new(request_metadata),
            state.v1_state.events.clone(),
            warehouse_id,
            view_id,
            CatalogViewAction::GetMetadata,
        );

        let authz_result = async {
            let view = resolve_view_by_id(
                &state.v1_state,
                CachePolicy::Use,
                warehouse_id,
                view_id,
                TabularListFlags::all(),
            )
            .await?;
            state
                .v1_state
                .authz
                .require_view_action(
                    event_ctx.request_metadata(),
                    view,
                    event_ctx.action().clone(),
                )
                .await
                .map_err(AuthZError::from)
        }
        .await;
        let (_event_ctx, view) = event_ctx
            .record_authorization_result(authz_result.map(Authorized::decisions_not_carried))?;
        let (_, _, view) = view.into_parts();

        Ok(ProtectionResponse {
            protected: view.protected,
            updated_at: view.updated_at,
        })
    }
}
