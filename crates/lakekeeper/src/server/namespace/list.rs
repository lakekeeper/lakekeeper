use iceberg::NamespaceIdent;

use crate::{
    WarehouseId,
    api::RequestMetadata,
    service::{
        CachePolicy, CatalogStore, SecretStore, State, WarehouseStatus,
        authz::{
            AuthZError, Authorizer, AuthzNamespaceOps, AuthzWarehouseOps, CatalogNamespaceAction,
            CatalogWarehouseAction, ObjectBelowWarehouse,
        },
        requested_objects::{
            WarehouseDecisionScope, resolve_namespace_by_name, resolve_warehouse_by_id,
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
    let action = CatalogWarehouseAction::ListNamespaces;
    // With a parent, the parent is the deepest object the request names.
    let warehouse = match parent {
        Some(parent) => {
            authorizer
                .require_warehouse_actions_below(
                    request_metadata,
                    warehouse,
                    ObjectBelowWarehouse::Namespace(parent.into()),
                    &[action],
                )
                .await?
        }
        None => {
            authorizer
                .require_warehouse_action(request_metadata, warehouse, action)
                .await?
        }
    };
    let [can_list_everything] = authorizer
        .are_allowed_warehouse_actions_arr(
            request_metadata,
            None,
            &warehouse,
            [CatalogWarehouseAction::ListEverything],
        )
        .await?
        .into_inner();

    let Some(parent_ident) = parent else {
        return Ok((can_list_everything, warehouse));
    };
    let parent_namespace =
        resolve_namespace_by_name(state, CachePolicy::Use, warehouse_id, parent_ident).await?;
    let parent_namespace = authorizer
        .require_namespace_action(
            request_metadata,
            parent_namespace,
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
