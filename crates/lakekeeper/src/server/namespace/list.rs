use iceberg::NamespaceIdent;

use crate::{
    WarehouseId,
    api::RequestMetadata,
    service::{
        ArcResolvedWarehouse, CachePolicy, CatalogNamespaceOps, CatalogStore, NamespaceHierarchy,
        SecretStore, State, WarehouseStatus,
        authz::{
            AuthZError, Authorizer, AuthzNamespaceOps, AuthzWarehouseOps, CatalogNamespaceAction,
            CatalogWarehouseAction,
        },
        requested_objects::resolve_warehouse_by_id,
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
) -> Result<(bool, ArcResolvedWarehouse, Option<NamespaceHierarchy>), AuthZError> {
    let authorizer = &state.authz;
    let catalog_state = state.catalog.clone();
    let warehouse = resolve_warehouse_by_id(
        state,
        CachePolicy::Use,
        WarehouseStatus::active(),
        warehouse_id,
    )
    .await?;
    let warehouse = authorizer
        .require_warehouse_action(
            request_metadata,
            warehouse,
            CatalogWarehouseAction::ListNamespaces,
        )
        .await?;
    let [can_list_everything] = authorizer
        .are_allowed_warehouse_actions_arr(
            request_metadata,
            None,
            &warehouse,
            [CatalogWarehouseAction::ListEverything],
        )
        .await?
        .into_inner();
    let warehouse = warehouse.into_warehouse();

    let mut can_list_everything = can_list_everything;
    let (warehouse, parent_namespace) = if let Some(parent_ident) = parent {
        let parent_namespace =
            C::get_namespace(warehouse_id, parent_ident.clone(), catalog_state.clone()).await;

        let parent_namespace = authorizer
            .require_namespace_action(
                request_metadata,
                &warehouse,
                parent_ident,
                parent_namespace,
                CatalogNamespaceAction::ListNamespaces,
            )
            .await?;
        // Rely on short-circuit of `||` to query `namespace:can_list_everything` only if not
        // `warehouse:can_list_everything`.
        can_list_everything = can_list_everything
            || authorizer
                .is_allowed_namespace_action(
                    request_metadata,
                    None,
                    &warehouse,
                    &parent_namespace.parents,
                    &parent_namespace.namespace,
                    CatalogNamespaceAction::ListEverything,
                )
                .await?
                .into_inner();

        (warehouse, Some(parent_namespace))
    } else {
        (warehouse, None)
    };

    Ok((can_list_everything, warehouse, parent_namespace))
}
