use std::sync::Arc;

use futures::FutureExt;
use itertools::Itertools;

use crate::{
    api::{
        ApiContext, ErrorModel,
        data::v1::generic_tables::{
            GenericTableIdentifier, ListGenericTablesQuery, ListGenericTablesResponse,
        },
        iceberg::v1::{PageToken, PaginatedMapping, namespace::NamespaceParameters},
    },
    request_metadata::RequestMetadata,
    server::{UnfilteredPage, fetch_until_full_page, require_warehouse_id},
    service::{
        CachePolicy, CatalogGenericTableOps, CatalogStore, GenericTableId, GenericTableListEntry,
        Result, SecretStore, State, TabularId,
        authz::{
            AuthZError, AuthZGenericTableOps, Authorizer, AuthzNamespaceOps,
            CatalogGenericTableAction, CatalogNamespaceAction,
        },
        events::{
            APIEventContext,
            context::{ResolvedNamespace, authz_to_error_no_audit},
        },
        requested_objects::{
            ObjectBatchDecisionScope, resolve_listed_tabulars, resolve_namespace_by_name,
        },
    },
};

pub(super) async fn list_generic_tables<C: CatalogStore, A: Authorizer + Clone, S: SecretStore>(
    parameters: NamespaceParameters,
    query: ListGenericTablesQuery,
    state: ApiContext<State<A, C, S>>,
    request_metadata: RequestMetadata,
) -> Result<ListGenericTablesResponse> {
    let NamespaceParameters { namespace, prefix } = &parameters;
    let warehouse_id = require_warehouse_id(prefix.as_ref())?;
    let authorizer = &state.v1_state.authz;

    // ------------------- AUTHZ: namespace-level ListGenericTables -------------------
    let event_ctx = APIEventContext::for_namespace(
        Arc::new(request_metadata.clone()),
        state.v1_state.events.clone(),
        warehouse_id,
        namespace.clone(),
        CatalogNamespaceAction::ListGenericTables,
    );

    let (event_ctx, namespace_scope) = event_ctx.record_authorization_result(
        async {
            let namespace = resolve_namespace_by_name(
                &state.v1_state,
                CachePolicy::Use,
                warehouse_id,
                namespace,
            )
            .await?;
            let namespace = authorizer
                .require_namespace_action(
                    &request_metadata,
                    namespace,
                    CatalogNamespaceAction::ListGenericTables,
                )
                .await?;
            Ok::<_, AuthZError>(namespace)
        }
        .await,
    )?;
    let batch = namespace_scope.to_batch();

    let _event_ctx = event_ctx.resolve(ResolvedNamespace {
        warehouse: namespace_scope.warehouse().clone(),
        namespace: namespace_scope.namespace().namespace.clone(),
    });

    let namespace_id = namespace_scope.namespace().namespace.namespace_id();

    // ------------------- AUTHZ: per-entry IncludeInList filtering -------------------
    let [can_list_everything] = authorizer
        .are_allowed_namespace_actions_arr(
            &request_metadata,
            None,
            &namespace_scope,
            [CatalogNamespaceAction::ListEverything],
        )
        .await
        .map_err(authz_to_error_no_audit)?
        .into_inner();

    // A missing or empty token starts at the first page, with the default page size.
    let page_token = query
        .page_token
        .map_or(PageToken::Empty, PageToken::new_present);

    let v1_state = state.v1_state.clone();
    let (entries, _, next_page_token) = fetch_until_full_page::<_, _, _, C>(
        query.page_size,
        page_token,
        state.v1_state.catalog,
        |page_size, page_token, t: &mut _| {
            let namespace = namespace.clone();
            async move {
                Ok(C::list_generic_tables(
                    warehouse_id,
                    namespace_id,
                    &namespace,
                    Some(page_size),
                    page_token.as_deref(),
                    t.transaction(),
                )
                .await?)
            }
            .boxed()
        },
        |page_size, page| {
            authorize_page(
                &v1_state,
                &request_metadata,
                &batch,
                can_list_everything,
                page_size,
                page,
            )
            .boxed()
        },
    )
    .await?;

    let identifiers = entries
        .into_iter()
        .map(|entry| GenericTableIdentifier {
            namespace: namespace.clone().inner(),
            name: entry.name,
            format: Some(entry.format),
            id: Some(entry.generic_table_id),
        })
        .collect();

    Ok(ListGenericTablesResponse {
        identifiers,
        next_page_token,
    })
}

/// Marks the entries of one page that the caller may see in the listing, with the tags of the
/// page's entries.
async fn authorize_page<A: Authorizer + Clone, C: CatalogStore, S: SecretStore>(
    state: &State<A, C, S>,
    request_metadata: &RequestMetadata,
    batch: &ObjectBatchDecisionScope,
    can_list_everything: bool,
    page_size: i64,
    page: PaginatedMapping<GenericTableId, GenericTableListEntry>,
) -> Result<UnfilteredPage<GenericTableListEntry, GenericTableId>> {
    let (ids, entries, tokens): (Vec<_>, Vec<_>, Vec<_>) =
        page.into_iter_with_page_tokens().multiunzip();
    let masks = if can_list_everything {
        vec![true; entries.len()]
    } else {
        let listed: Vec<TabularId> = ids.iter().copied().map(TabularId::GenericTable).collect();
        let batch = resolve_listed_tabulars(state, batch, listed)
            .await
            .map_err(ErrorModel::from)?;
        state
            .authz
            .are_allowed_generic_table_actions_in_batch(
                request_metadata,
                &batch,
                &entries,
                CatalogGenericTableAction::IncludeInList,
            )
            .await
            .map_err(authz_to_error_no_audit)?
            .into_inner()
    };
    Ok(UnfilteredPage::new(
        entries,
        ids,
        tokens,
        masks,
        page_size
            .clamp(0, i64::MAX)
            .try_into()
            .expect("we clamped it"),
    ))
}
