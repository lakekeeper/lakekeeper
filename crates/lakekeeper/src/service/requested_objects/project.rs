//! The projects a request names, loaded before the authorizer decides on them.
//!
//! A project that is not in the catalog is a fact that the decision answers; only a failing
//! store is an error.

use std::collections::HashSet;

use super::ResolveRequestedObjectsError;
use crate::{
    ProjectId,
    service::{ArcProjectId, CatalogStore, ReadTransaction, SecretStore, State, authz::Authorizer},
};

/// The projects of `project_ids` that are in the catalog.
///
/// A missing project is absent from the returned set, not an error. The catalog is read
/// directly, not through a cache, so a project deleted since the last cache refresh is
/// missing.
///
/// The caller runs this outside any open transaction: the function opens and commits its own
/// read transaction. The read transaction uses the read pool, so a project created recently
/// is missing while a read replica lags behind the primary.
///
/// # Errors
/// The store's error if it cannot read the projects.
pub(crate) async fn resolve_projects<A, C, S>(
    state: &State<A, C, S>,
    project_ids: HashSet<ProjectId>,
) -> Result<HashSet<ArcProjectId>, ResolveRequestedObjectsError>
where
    A: Authorizer + Clone,
    C: CatalogStore,
    S: SecretStore,
{
    if project_ids.is_empty() {
        return Ok(HashSet::new());
    }
    let mut t = ReadTransaction::<C>::begin(state.catalog.clone())
        .await
        .map_err(|e| ResolveRequestedObjectsError::GetProject(e.into()))?;
    let projects = C::list_projects(Some(project_ids), t.transaction())
        .await
        .map_err(|e| ResolveRequestedObjectsError::GetProject(e.into()))?;
    t.commit()
        .await
        .map_err(|e| ResolveRequestedObjectsError::GetProject(e.into()))?;
    Ok(projects
        .into_iter()
        .map(|project| project.project_id)
        .collect())
}
