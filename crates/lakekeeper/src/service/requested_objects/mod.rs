//! The objects a request names, loaded before the authorizer decides on them.
//!
//! The `resolve_…` functions load what a round of a request names and return it as an
//! [`AwaitingAuthorization`] that only the decision methods open. A missing object is a
//! fact that the decision answers; only a failing store is an error. They never ask for a
//! decision.
//!
//! The loading rules:
//!
//! - The route passes the `CachePolicy` of a warehouse.
//! - They run inside the block whose result the record call records, so a failing store is
//!   recorded.
//! - They never run inside an open transaction.

mod awaiting_authorization;
mod decision_scope;

use iceberg_ext::catalog::rest::ErrorModel;

#[cfg(test)]
pub(crate) use self::decision_scope::test_objects;
pub use self::{
    awaiting_authorization::{
        AwaitingAuthorization, FoundOrMissing, MissingObject, MissingObjectLevel,
    },
    decision_scope::{
        DecisionScope, ListedWarehousesDecisionScope, NamespaceDecisionScope,
        WarehouseDecisionScope,
    },
};
use crate::{
    WarehouseId,
    service::{
        ArcResolvedWarehouse, CachePolicy, CatalogGetNamespaceError, CatalogGetWarehouseByIdError,
        CatalogNamespaceOps, CatalogStore, CatalogWarehouseOps, NamespaceId, NamespaceIdent,
        NamespaceIdentOrId, SecretStore, State, WarehouseStatus, authz::Authorizer,
        events::impl_authorization_failure_source,
    },
};

/// A failing store while resolving the objects of a request. A missing object is not one.
#[derive(Debug, derive_more::From)]
pub enum ResolveRequestedObjectsError {
    GetWarehouse(CatalogGetWarehouseByIdError),
    GetNamespace(CatalogGetNamespaceError),
}

impl From<ResolveRequestedObjectsError> for ErrorModel {
    fn from(err: ResolveRequestedObjectsError) -> Self {
        match err {
            ResolveRequestedObjectsError::GetWarehouse(e) => e.into(),
            ResolveRequestedObjectsError::GetNamespace(e) => e.into(),
        }
    }
}

impl_authorization_failure_source!(ResolveRequestedObjectsError => InternalCatalogError);

/// The warehouse `warehouse_id`, in one of the statuses of `status_filter`: the routes that
/// manage a warehouse pass `WarehouseStatus::active_and_inactive()`, so that an inactive
/// warehouse can be read, activated or deleted.
///
/// # Errors
/// The store's error if it cannot read the warehouse.
pub async fn resolve_warehouse_by_id<A: Authorizer + Clone, C: CatalogStore, S: SecretStore>(
    state: &State<A, C, S>,
    cache_policy: CachePolicy,
    status_filter: &[WarehouseStatus],
    warehouse_id: WarehouseId,
) -> Result<AwaitingAuthorization<WarehouseDecisionScope>, ResolveRequestedObjectsError> {
    let warehouse = C::get_warehouse_by_id_cache_aware(
        warehouse_id,
        status_filter,
        cache_policy,
        state.catalog.clone(),
    )
    .await?;
    Ok(match warehouse {
        Some(warehouse) => WarehouseDecisionScope::new(warehouse).into(),
        None => AwaitingAuthorization::missing(
            MissingObjectLevel::Warehouse,
            warehouse_id,
            warehouse_id,
        ),
    })
}

/// The namespace `namespace` of the active warehouse `warehouse_id`, with its parents. The
/// warehouse and the namespace load at the same time, both with `cache_policy`.
///
/// # Errors
/// The store's error if it cannot read the warehouse or the namespace.
pub async fn resolve_namespace_by_name<A: Authorizer + Clone, C: CatalogStore, S: SecretStore>(
    state: &State<A, C, S>,
    cache_policy: CachePolicy,
    warehouse_id: WarehouseId,
    namespace: &NamespaceIdent,
) -> Result<AwaitingAuthorization<NamespaceDecisionScope>, ResolveRequestedObjectsError> {
    resolve_namespace(state, cache_policy, warehouse_id, namespace.clone().into()).await
}

/// The namespace `namespace_id` of the active warehouse `warehouse_id`, with its parents.
/// The warehouse and the namespace load at the same time, both with `cache_policy`.
///
/// # Errors
/// The store's error if it cannot read the warehouse or the namespace.
pub async fn resolve_namespace_by_id<A: Authorizer + Clone, C: CatalogStore, S: SecretStore>(
    state: &State<A, C, S>,
    cache_policy: CachePolicy,
    warehouse_id: WarehouseId,
    namespace_id: NamespaceId,
) -> Result<AwaitingAuthorization<NamespaceDecisionScope>, ResolveRequestedObjectsError> {
    resolve_namespace(state, cache_policy, warehouse_id, namespace_id.into()).await
}

async fn resolve_namespace<A: Authorizer + Clone, C: CatalogStore, S: SecretStore>(
    state: &State<A, C, S>,
    cache_policy: CachePolicy,
    warehouse_id: WarehouseId,
    requested: NamespaceIdentOrId,
) -> Result<AwaitingAuthorization<NamespaceDecisionScope>, ResolveRequestedObjectsError> {
    let (warehouse, namespace) = tokio::join!(
        C::get_warehouse_by_id_cache_aware(
            warehouse_id,
            WarehouseStatus::active(),
            cache_policy,
            state.catalog.clone(),
        ),
        C::get_namespace_cache_aware(
            warehouse_id,
            requested.clone(),
            cache_policy,
            state.catalog.clone(),
        ),
    );
    let Some(warehouse) = warehouse? else {
        return Ok(AwaitingAuthorization::missing(
            MissingObjectLevel::Warehouse,
            warehouse_id,
            requested,
        ));
    };
    let Some(namespace) = namespace? else {
        return Ok(AwaitingAuthorization::missing(
            MissingObjectLevel::Namespace,
            warehouse_id,
            requested,
        ));
    };
    Ok(NamespaceDecisionScope::new(warehouse, namespace, requested).into())
}

/// The warehouses a listing returned, for a decision on each.
#[must_use]
pub fn resolve_listed_warehouses(
    warehouses: Vec<ArcResolvedWarehouse>,
) -> ListedWarehousesDecisionScope {
    ListedWarehousesDecisionScope::new(warehouses)
}
