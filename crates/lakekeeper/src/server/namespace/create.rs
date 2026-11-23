use std::{collections::BTreeMap, sync::Arc};

use iceberg::NamespaceIdent;

use crate::{
    WarehouseId,
    api::RequestMetadata,
    service::{
        ArcResolvedWarehouse, CachePolicy, CatalogNamespaceOps, CatalogStore, CatalogWarehouseOps,
        NamespaceHierarchy, SecretStore, State, WarehouseStatus,
        authz::{
            AuthZError, Authorizer, AuthzNamespaceOps, AuthzWarehouseOps, CatalogNamespaceAction,
            CatalogWarehouseAction,
        },
        requested_objects::resolve_warehouse_by_id,
    },
};

pub(super) async fn authorize_namespace_create<
    A: Authorizer + Clone,
    C: CatalogStore,
    S: SecretStore,
>(
    state: &State<A, C, S>,
    request_metadata: &RequestMetadata,
    warehouse_id: WarehouseId,
    new_namespace: &NamespaceIdent,
    properties: Arc<BTreeMap<String, String>>,
) -> Result<(ArcResolvedWarehouse, Option<NamespaceHierarchy>), AuthZError> {
    let authorizer = &state.authz;
    let catalog_state = state.catalog.clone();
    let name = new_namespace.as_ref().last().cloned().unwrap_or_default();

    Ok(if let Some(parent) = new_namespace.parent() {
        let warehouse = C::get_active_warehouse_by_id(warehouse_id, catalog_state.clone()).await;
        let warehouse = authorizer.require_warehouse_presence(warehouse_id, warehouse)?;
        let parent_namespace =
            C::get_namespace(warehouse_id, parent.clone(), catalog_state.clone()).await;
        let parent_namespace = authorizer
            .require_namespace_action(
                request_metadata,
                &warehouse,
                parent.clone(),
                parent_namespace,
                CatalogNamespaceAction::CreateNamespace {
                    name: Some(name),
                    properties,
                },
            )
            .await?;
        (warehouse, Some(parent_namespace))
    } else {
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
                CatalogWarehouseAction::CreateNamespace {
                    name: Some(name),
                    properties,
                },
            )
            .await?;
        (warehouse.into_warehouse(), None)
    })
}
