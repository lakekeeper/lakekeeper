use std::{collections::BTreeMap, sync::Arc};

use iceberg::NamespaceIdent;

use super::require_namespace_by_name;
use crate::{
    WarehouseId,
    service::{
        ArcResolvedWarehouse, CachePolicy, CatalogStore, NamespaceHierarchy, SecretStore, State,
        WarehouseStatus,
        authz::{
            AuthZError, Authorizer, AuthzWarehouseOps, CatalogNamespaceAction,
            CatalogWarehouseAction, DecidingRequest,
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
    deciding: &DecidingRequest<'_>,
    warehouse_id: WarehouseId,
    new_namespace: &NamespaceIdent,
    properties: Arc<BTreeMap<String, String>>,
) -> Result<(ArcResolvedWarehouse, Option<NamespaceHierarchy>), AuthZError> {
    let name = new_namespace.as_ref().last().cloned().unwrap_or_default();

    if let Some(parent) = new_namespace.parent() {
        let action = CatalogNamespaceAction::CreateNamespace {
            name: Some(name),
            properties,
        };
        return require_namespace_by_name(
            state,
            deciding,
            CachePolicy::Use,
            warehouse_id,
            &parent,
            action,
        )
        .await
        .map(|parent| {
            let (warehouse, parent) = parent.into_parts();
            (warehouse, Some(parent))
        });
    }
    let action = CatalogWarehouseAction::CreateNamespace {
        name: Some(name),
        properties,
    };
    let status = WarehouseStatus::active();
    match resolve_warehouse_by_id(state, CachePolicy::Use, status, warehouse_id).await {
        Ok(warehouse) => state
            .authz
            .require_warehouse_action(deciding, warehouse, action)
            .await
            .map(|warehouse| (warehouse.into_warehouse(), None))
            .map_err(AuthZError::from),
        Err(error) => Err(error.into()),
    }
}
