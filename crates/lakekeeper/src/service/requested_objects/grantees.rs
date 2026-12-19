//! The grantees of a grant decision: the roles a grant write gives a privilege to or takes
//! one from.
//!
//! The decision on a grant reads each grantee role's identity and attributes. No decision is
//! about a grantee as an object, so each route answers for an unknown grantee itself.

use std::collections::HashMap;

use super::ResolveRequestedObjectsError;
use crate::service::{
    ArcRole, CatalogRoleOps as _, CatalogStore, RoleId, SecretStore, State, authz::Authorizer,
};

/// The grantee roles of a grant write, keyed by id. They load across projects, through the
/// role cache, because a server grant has no project to scope to. An id no project holds is
/// absent, and the decision asks about that grant without a grantee. A write refuses a
/// written role that is absent or belongs to another project after the decision.
///
/// # Errors
/// The store's error if it cannot read the roles.
pub async fn resolve_grantee_roles<A: Authorizer + Clone, C: CatalogStore, S: SecretStore>(
    state: &State<A, C, S>,
    role_ids: &[RoleId],
) -> Result<HashMap<RoleId, ArcRole>, ResolveRequestedObjectsError> {
    Ok(C::get_roles_by_ids_across_projects(role_ids, state.catalog.clone()).await?)
}
