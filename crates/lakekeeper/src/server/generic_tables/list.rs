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
    server::{
        UnfilteredPage, fetch_until_full_page, namespace::decide_listing_of_namespace,
        require_warehouse_id,
    },
    service::{
        CatalogGenericTableOps, CatalogStore, GenericTableId, GenericTableListEntry, Result,
        SecretStore, State, TabularId,
        authz::{
            AuthZGenericTableOps, Authorizer, CatalogGenericTableAction, CatalogNamespaceAction,
        },
        events::{
            APIEventContext,
            context::{ListingRecord, Unresolved, UserProvidedNamespace},
        },
        requested_objects::{ObjectBatchDecisionScope, resolve_listed_tabulars},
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

    // ------------------- AUTHZ: namespace-level ListGenericTables -------------------
    let event_ctx = APIEventContext::for_namespace(
        Arc::new(request_metadata),
        state.v1_state.events.clone(),
        warehouse_id,
        namespace.clone(),
        CatalogNamespaceAction::ListGenericTables,
    );

    let decided = decide_listing_of_namespace(
        &state.v1_state,
        &event_ctx.deciding(),
        warehouse_id,
        namespace,
        event_ctx.action().clone(),
    )
    .await;
    let (record, (namespace_scope, can_list_everything)) = event_ctx.record_listing(decided)?;
    let batch = namespace_scope.to_batch();

    let namespace_id = namespace_scope.namespace().namespace.namespace_id();

    // ------------------- AUTHZ: per-entry IncludeInList filtering -------------------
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
            async move {
                Ok(C::list_generic_tables(
                    warehouse_id,
                    namespace_id,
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
                &record,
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
    record: &ListingRecord<UserProvidedNamespace, Unresolved, CatalogNamespaceAction>,
    batch: &ObjectBatchDecisionScope,
    can_list_everything: bool,
    page_size: i64,
    page: PaginatedMapping<GenericTableId, GenericTableListEntry>,
) -> Result<UnfilteredPage<GenericTableListEntry, GenericTableId>> {
    let deciding = record.deciding().listed().step();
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
                &deciding,
                &batch,
                &entries,
                CatalogGenericTableAction::IncludeInList,
            )
            .await
            .map_err(|error| record.record_failure(error))?
            .into_allowed()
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
        deciding.listed_page(),
    ))
}
