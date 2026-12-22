//! The warehouse a request names by name, such as the warehouse of `getConfig`. What the read
//! finds picks the record that decides on it, so this resolve runs before the record, and
//! carries a failing read into the record it picks.

use super::{AwaitingAuthorization, ResolveRequestedObjectsError, WarehouseDecisionScope};
use crate::{
    WarehouseId,
    service::{
        ArcProjectId, CatalogStore, CatalogWarehouseOps, SecretStore, State, TagTarget,
        WarehouseStatus, authz::Authorizer, requested_objects::read_decision_tags,
    },
};

/// What a lookup by name found, by the record that decides on it.
#[derive(Debug)]
pub enum WarehouseByName {
    /// The record that names the warehouse by `warehouse_id`. A read that fails after the
    /// warehouse was found, such as its tag read, belongs to it.
    Found {
        warehouse_id: WarehouseId,
        warehouse:
            Result<AwaitingAuthorization<WarehouseDecisionScope>, ResolveRequestedObjectsError>,
    },
    /// The record by project and name: no active warehouse has the name.
    Missing,
}

/// The active warehouse named `name` in the project `project_id`.
///
/// # Errors
/// The store's error if it cannot read the name.
pub async fn resolve_warehouse_by_name<A, C, S>(
    state: &State<A, C, S>,
    project_id: &ArcProjectId,
    name: &str,
) -> Result<WarehouseByName, ResolveRequestedObjectsError>
where
    A: Authorizer + Clone,
    C: CatalogStore,
    S: SecretStore,
{
    let warehouse = C::get_warehouse_by_name(
        name,
        project_id,
        WarehouseStatus::active(),
        state.catalog.clone(),
    )
    .await?;
    let Some(warehouse) = warehouse else {
        return Ok(WarehouseByName::Missing);
    };
    let warehouse_id = warehouse.warehouse_id;
    let warehouse = async {
        let tags = read_decision_tags(state, None, [TagTarget::Warehouse(warehouse_id)]).await?;
        Ok(WarehouseDecisionScope::new(warehouse)
            .with_tags(tags)
            .into())
    }
    .await;
    Ok(WarehouseByName::Found {
        warehouse_id,
        warehouse,
    })
}
