use std::sync::Arc;

use futures::FutureExt;
use iceberg_ext::catalog::rest::ListTablesResponse;
use itertools::Itertools;

use crate::{
    api::{
        ApiContext, Result,
        iceberg::v1::{ListTablesQuery, NamespaceParameters},
    },
    request_metadata::RequestMetadata,
    server::{
        namespace::decide_listing_of_namespace,
        require_warehouse_id,
        tabular::{authorize_entities, fetch_entities},
    },
    service::{
        CatalogStore, CatalogTabularOps, SecretStore, State,
        authz::{AuthZViewOps, Authorizer, CatalogNamespaceAction, CatalogViewAction},
        events::APIEventContext,
    },
};

pub(crate) async fn list_views<C: CatalogStore, A: Authorizer + Clone, S: SecretStore>(
    parameters: NamespaceParameters,
    query: ListTablesQuery,
    state: ApiContext<State<A, C, S>>,
    request_metadata: RequestMetadata,
) -> Result<ListTablesResponse> {
    let return_uuids = query.return_uuids;
    // ------------------- VALIDATIONS -------------------
    let NamespaceParameters {
        namespace: provided_namespace,
        prefix,
    } = parameters;
    let warehouse_id = require_warehouse_id(prefix.as_ref())?;

    // ------------------- AUTHZ -------------------
    let event_ctx = APIEventContext::for_namespace(
        Arc::new(request_metadata),
        state.v1_state.events.clone(),
        warehouse_id,
        provided_namespace.clone(),
        CatalogNamespaceAction::ListViews,
    );

    let decided = decide_listing_of_namespace(
        &state.v1_state,
        &event_ctx.deciding(),
        warehouse_id,
        &provided_namespace,
        event_ctx.action().clone(),
    )
    .await;
    let v1_state = state.v1_state.clone();
    let authorizer = state.v1_state.authz;

    let (record, (namespace, can_list_everything)) = event_ctx.record_listing(decided)?;
    let record = Arc::new(record);
    let batch = namespace.to_batch();

    // ------------------- BUSINESS LOGIC -------------------
    let (_, namespace) = namespace.into_parts();
    let (view_infos, view_uuids, next_page_token) =
        crate::server::fetch_until_full_page::<_, _, _, C>(
            query.page_size,
            query.page_token,
            state.v1_state.catalog,
            fetch_entities!(list_views, namespace),
            authorize_entities!(
                View,
                batch,
                can_list_everything,
                v1_state,
                authorizer,
                record
            ),
        )
        .await?;

    let mut identifiers = Vec::with_capacity(view_infos.len());
    let mut protection_status = Vec::with_capacity(view_infos.len());
    for view_info in view_infos {
        identifiers.push(view_info.tabular.requested_ident);
        protection_status.push(view_info.tabular.protected);
    }

    Ok(ListTablesResponse {
        next_page_token,
        identifiers: Arc::new(identifiers),
        table_uuids: return_uuids.then_some(view_uuids.into_iter().map(|id| *id).collect()),
        protection_status: query.return_protection_status.then_some(protection_status),
    })
}
