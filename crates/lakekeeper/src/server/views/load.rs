use std::sync::Arc;

use iceberg_ext::catalog::rest::{ErrorModel, LoadViewResult};

use crate::{
    api::{
        ApiContext,
        iceberg::v1::{ViewParameters, views::LoadViewRequest},
    },
    request_metadata::RequestMetadata,
    server::{
        labels::build_labels_from_tags, require_warehouse_id, tables::validate_table_or_view_ident,
    },
    service::{
        AuthZViewInfo as _, CachePolicy, CatalogStore, CatalogViewOps, Result, SecretStore, State,
        TabularId, TabularIdentBorrowed, TabularListFlags, Transaction,
        authz::{AuthZViewOps as _, Authorized, Authorizer, CatalogViewAction},
        events::{APIEventContext, context::ResolvedView},
        requested_objects::{RequestedLoadChain, TargetTags, resolve_load_chain},
    },
};

pub async fn load_view<C: CatalogStore, A: Authorizer + Clone, S: SecretStore>(
    parameters: ViewParameters,
    request: LoadViewRequest,
    state: ApiContext<State<A, C, S>>,
    request_metadata: RequestMetadata,
) -> Result<LoadViewResult> {
    // ------------------- VALIDATIONS -------------------
    let ViewParameters { prefix, view } = parameters;
    let warehouse_id = require_warehouse_id(prefix.as_ref())?;
    match validate_table_or_view_ident(&view) {
        Ok(()) => {}
        Err(e) => {
            if e.error.r#type != *"NamespaceDepthExceeded" {
                return Err(e);
            }
        }
    }
    let chain = RequestedLoadChain::new(
        &request_metadata,
        warehouse_id,
        TabularIdentBorrowed::View(&view),
        request.referenced_by.as_deref(),
    )?;

    // ------------------- AUTHZ -------------------
    let request_metadata = Arc::new(request_metadata);
    let event_ctx = APIEventContext::for_view(
        Arc::clone(&request_metadata),
        state.v1_state.events.clone(),
        warehouse_id,
        view.clone(),
        CatalogViewAction::GetMetadata,
    );

    let authz_result = async {
        let flags = TabularListFlags::active();
        let chain = resolve_load_chain(
            &state.v1_state,
            CachePolicy::Use,
            &chain,
            flags,
            TargetTags::Read,
        )
        .await?;
        state
            .v1_state
            .authz
            .require_view_load(&request_metadata, chain)
            .await
    }
    .await;
    let (event_ctx, view_scope) = event_ctx
        .record_authorization_result(authz_result.map(Authorized::decisions_not_carried))?;
    let view_id = TabularId::View(view_scope.tabular().view_id());
    let labels = build_labels_from_tags(view_scope.tags(), view_scope.namespace(), view_id)
        .map_err(ErrorModel::from)?;
    let (warehouse, _, view_info) = view_scope.into_parts();
    let catalog_state = state.v1_state.catalog;

    let event_ctx = event_ctx.resolve(ResolvedView {
        warehouse,
        view: Arc::new(view_info),
    });

    let view_id = event_ctx.resolved().view.view_id();
    // ------------------- BUSINESS LOGIC -------------------
    let mut t = C::Transaction::begin_read(catalog_state).await?;
    let view = C::load_view(warehouse_id, view_id, false, t.transaction()).await?;
    t.commit().await?;

    let metadata_ref = view.metadata;
    let metadata_location_ref = Arc::new(view.metadata_location);

    event_ctx.emit_view_loaded_async(metadata_ref.clone(), metadata_location_ref.clone());

    let load_table_result = LoadViewResult {
        metadata_location: metadata_location_ref.to_string(),
        metadata: metadata_ref,
        // Views carry no storage access: engines load the tables behind a view with loadTable.
        config: None,
        labels,
    };

    Ok(load_table_result)
}
