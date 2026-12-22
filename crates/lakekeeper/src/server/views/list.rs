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
        namespace::require_namespace_by_name,
        require_warehouse_id,
        tabular::{authorize_entities, fetch_entities},
    },
    service::{
        CachePolicy, CatalogStore, CatalogTabularOps, SecretStore, State,
        authz::{
            AuthZViewOps, Authorized, Authorizer, AuthzNamespaceOps, CatalogNamespaceAction,
            CatalogViewAction,
        },
        events::{
            APIEventContext,
            context::{ResolvedNamespace, authz_to_error_no_audit},
        },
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

    let authz_result = require_namespace_by_name(
        &state.v1_state,
        event_ctx.request_metadata(),
        CachePolicy::Use,
        warehouse_id,
        &provided_namespace,
        CatalogNamespaceAction::ListViews,
    )
    .await
    .map(|namespace| (namespace.to_batch(), namespace));
    let v1_state = state.v1_state.clone();
    let authorizer = state.v1_state.authz;

    let (event_ctx, (batch, namespace)) = event_ctx
        .record_authorization_result(authz_result.map(Authorized::decisions_not_carried))?;

    let event_ctx = Arc::new(event_ctx.resolve(ResolvedNamespace {
        warehouse: namespace.warehouse().clone(),
        namespace: namespace.namespace().namespace.clone(),
    }));

    // ------------------- BUSINESS LOGIC -------------------
    let [can_list_everything] = authorizer
        .are_allowed_namespace_actions_arr(
            event_ctx.request_metadata(),
            None,
            &namespace,
            [CatalogNamespaceAction::ListEverything],
        )
        .await
        .map_err(authz_to_error_no_audit)?
        .into_inner();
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
                event_ctx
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
