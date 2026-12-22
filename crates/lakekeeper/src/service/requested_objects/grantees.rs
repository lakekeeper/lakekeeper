//! The grantees of the grant routes: the roles a grant write gives a privilege to or takes
//! one from, and the role whose grants a subtree listing or revoke filters by.
//!
//! No decision is about a grantee as an object, so each route answers for an unknown grantee
//! itself. The decision on a grant write reads each grantee role's identity and attributes.

use std::collections::HashMap;

use super::{ResolveRequestedObjectsError, read_role_in_project};
use crate::service::{
    ArcProjectId, ArcRole, CachePolicy, CatalogRoleOps as _, CatalogStore, RoleId, SecretStore,
    State, authz::Authorizer,
};

/// The grantee roles of a grant write, keyed by id. They load across projects, because a
/// server grant has no project to scope to, and without the cache, because the write stores a
/// grant for each role found: another instance may have deleted a role this instance still
/// caches. An id no project holds is absent, and the decision asks about that grant without a
/// grantee. A grant write refuses a written role that is absent after the decision, and below
/// the server one of another project too.
///
/// # Errors
/// The store's error if it cannot read the roles.
pub async fn resolve_grantee_roles<A: Authorizer + Clone, C: CatalogStore, S: SecretStore>(
    state: &State<A, C, S>,
    role_ids: &[RoleId],
) -> Result<HashMap<RoleId, ArcRole>, ResolveRequestedObjectsError> {
    Ok(C::get_roles_by_ids_across_projects_skip_cache(role_ids, state.catalog.clone()).await?)
}

/// The role principal of a subtree listing or revoke, in the request's project `project_id`.
/// `None` if the project holds no such role, a role of another project included: a role of
/// another project holds no grant in the subtree. Read without the cache, because the answer
/// decides the call.
///
/// # Errors
/// The store's error if it cannot read the role.
pub async fn resolve_grantee_in_project<A: Authorizer + Clone, C: CatalogStore, S: SecretStore>(
    state: &State<A, C, S>,
    project_id: &ArcProjectId,
    role_id: RoleId,
) -> Result<Option<ArcRole>, ResolveRequestedObjectsError> {
    read_role_in_project(state, CachePolicy::Skip, project_id, role_id).await
}
