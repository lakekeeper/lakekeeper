use iceberg::NamespaceIdent;
use itertools::Itertools;

use super::require_namespace_by_name;
use crate::{
    WarehouseId,
    api::{ErrorModel, RequestMetadata, Result},
    server::UnfilteredPage,
    service::{
        CachePolicy, CatalogListNamespacesResponse, CatalogStore, NamespaceId, NamespaceWithParent,
        SecretStore, State, WarehouseStatus,
        authz::{
            AuthZError, Authorizer, AuthzNamespaceOps, AuthzWarehouseOps, CatalogNamespaceAction,
            CatalogWarehouseAction, ObjectBelowWarehouse,
        },
        events::context::authz_to_error_no_audit,
        requested_objects::{
            WarehouseDecisionScope, resolve_namespace_page, resolve_warehouse_by_id,
        },
    },
};

pub(super) async fn authorize_namespace_list<
    A: Authorizer + Clone,
    C: CatalogStore,
    S: SecretStore,
>(
    state: &State<A, C, S>,
    request_metadata: &RequestMetadata,
    warehouse_id: WarehouseId,
    parent: Option<&NamespaceIdent>,
) -> Result<(bool, WarehouseDecisionScope), AuthZError> {
    let authorizer = &state.authz;
    let warehouse = resolve_warehouse_by_id(
        state,
        CachePolicy::Use,
        WarehouseStatus::active(),
        warehouse_id,
    )
    .await?;
    // With a parent, the parent is the deepest object the request names.
    let below = parent.map(|parent| ObjectBelowWarehouse::Namespace(parent.into()));
    let (warehouse, [can_list_everything]) = authorizer
        .require_warehouse_actions_and_decide(
            request_metadata,
            warehouse,
            below,
            &[CatalogWarehouseAction::ListNamespaces],
            [CatalogWarehouseAction::ListEverything],
        )
        .await?;

    let Some(parent_ident) = parent else {
        return Ok((can_list_everything, warehouse));
    };
    let parent_namespace = require_namespace_by_name(
        state,
        request_metadata,
        CachePolicy::Use,
        warehouse_id,
        parent_ident,
        CatalogNamespaceAction::ListNamespaces,
    )
    .await?;
    // `namespace:can_list_everything` is asked only without `warehouse:can_list_everything`.
    let can_list_everything = can_list_everything || {
        let [allowed] = authorizer
            .are_allowed_namespace_actions_arr(
                request_metadata,
                None,
                &parent_namespace,
                [CatalogNamespaceAction::ListEverything],
            )
            .await?
            .into_inner();
        allowed
    };
    Ok((can_list_everything, parent_namespace.to_warehouse_scope()))
}

/// Marks the namespaces of one page that the caller may see in the listing.
pub(super) async fn authorize_namespace_page<
    A: Authorizer + Clone,
    C: CatalogStore,
    S: SecretStore,
>(
    state: &State<A, C, S>,
    request_metadata: &RequestMetadata,
    warehouse: &WarehouseDecisionScope,
    can_list_everything: bool,
    page_size: i64,
    list_namespaces: CatalogListNamespacesResponse,
) -> Result<UnfilteredPage<NamespaceWithParent, NamespaceId>> {
    // list_namespaces gives us a HashMap<Id, Ident> and a Vec<(Id, Token)>, in order
    // to do sane pagination, we need to rely on the order of the Vec<(Id, Token)> to
    // return the correct next page token which is why we do these unholy things here.
    let parent_namespaces = list_namespaces.parent_namespaces;
    let (ids, responses, tokens): (Vec<_>, Vec<_>, Vec<_>) = list_namespaces
        .namespaces
        .into_iter_with_page_tokens()
        .multiunzip();

    let masks = if can_list_everything {
        // No need to check individual permissions if everything in namespace can
        // be listed.
        vec![true; ids.len()]
    } else {
        let batch = resolve_namespace_page(state, warehouse, parent_namespaces, &responses)
            .await
            .map_err(ErrorModel::from)?;
        state
            .authz
            .are_allowed_namespace_actions_in_batch(
                request_metadata,
                &batch,
                &responses,
                CatalogNamespaceAction::IncludeInList,
            )
            .await
            .map_err(authz_to_error_no_audit)?
            .into_allowed()
    };

    let (next_namespaces, next_ids, next_page_tokens, mask): (Vec<_>, Vec<_>, Vec<_>, Vec<bool>) =
        masks
            .into_iter()
            .zip(responses)
            .zip(tokens)
            .map(|((allowed, namespace), token)| {
                let namespace_id = namespace.namespace_id();
                (namespace, namespace_id, token, allowed)
            })
            .multiunzip();

    Ok(UnfilteredPage::new(
        next_namespaces,
        next_ids,
        next_page_tokens,
        mask,
        page_size
            .clamp(0, i64::MAX)
            .try_into()
            .expect("We clamped it"),
    ))
}
