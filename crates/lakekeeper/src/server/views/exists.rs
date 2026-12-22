use std::sync::Arc;

use crate::{
    api::{ApiContext, iceberg::v1::ViewParameters},
    request_metadata::RequestMetadata,
    server::{require_warehouse_id, tables::validate_table_or_view_ident},
    service::{
        CatalogStore, Result, SecretStore, State,
        authz::{Authorized, Authorizer, CatalogViewAction},
        events::APIEventContext,
    },
};

pub async fn view_exists<C: CatalogStore, A: Authorizer + Clone, S: SecretStore>(
    parameters: ViewParameters,
    state: ApiContext<State<A, C, S>>,
    request_metadata: RequestMetadata,
) -> Result<()> {
    // ------------------- VALIDATIONS -------------------
    let ViewParameters { prefix, view } = parameters;
    let warehouse_id = require_warehouse_id(prefix.as_ref())?;
    validate_table_or_view_ident(&view)?;

    // ------------------- BUSINESS LOGIC -------------------
    let event_ctx = APIEventContext::for_view(
        Arc::new(request_metadata),
        state.v1_state.events.clone(),
        warehouse_id,
        view.clone(),
        CatalogViewAction::GetMetadata,
    );

    let authz_result = super::require_view_by_name(
        &state.v1_state,
        event_ctx.request_metadata(),
        warehouse_id,
        &view,
        event_ctx.action().clone(),
    )
    .await;
    event_ctx.record_authorization_result(authz_result.map(Authorized::decisions_not_carried))?;

    Ok(())
}
