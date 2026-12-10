use std::{collections::BTreeMap, sync::Arc};

use iceberg::NamespaceIdent;

use super::require_namespace_by_name;
use crate::{
    WarehouseId,
    api::RequestMetadata,
    service::{
        ArcResolvedWarehouse, CachePolicy, CatalogStore, NamespaceHierarchy, SecretStore, State,
        WarehouseStatus,
        authz::{
            AuthZError, Authorizer, AuthzWarehouseOps, CatalogNamespaceAction,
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
    let name = new_namespace.as_ref().last().cloned().unwrap_or_default();

    Ok(if let Some(parent) = new_namespace.parent() {
        let (warehouse, parent_namespace) = require_namespace_by_name(
            state,
            request_metadata,
            CachePolicy::Use,
            warehouse_id,
            &parent,
            CatalogNamespaceAction::CreateNamespace {
                name: Some(name),
                properties,
            },
        )
        .await?
        .into_parts();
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
