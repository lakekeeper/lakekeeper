//! The for-user of a decision: the user or role whose rights a decision checks, when the
//! request names one other than the caller.
//!
//! No decision is about the for-user as an object, so its resolves answer an unknown role
//! themselves.

use std::collections::HashMap;

use iceberg_ext::catalog::rest::ErrorModel;

use super::ResolveRequestedObjectsError;
use crate::{
    api::management::v1::check::UserOrRole as APIUserOrRole,
    service::{
        ArcRole, CachePolicy, CatalogRoleOps as _, CatalogStore, GetRoleAcrossProjectsError,
        ListRolesError, RoleId, RoleIdNotFound, SecretStore, State,
        authz::{Authorizer, RoleAssignee, UserOrRole},
        events::{AuthorizationFailureReason, AuthorizationFailureSource},
    },
};

/// A for-user role the request named that cannot be loaded.
#[derive(Debug)]
pub enum ResolveForUserError {
    /// No project holds the role: 404 `RoleIdNotFound`, recorded as `invalid_request_data`.
    UnknownRole(RoleIdNotFound),
    /// The store failed to read the role, recorded as `internal_catalog_error`.
    Store(ResolveRequestedObjectsError),
}

impl AuthorizationFailureSource for ResolveForUserError {
    fn to_failure_reason(&self) -> AuthorizationFailureReason {
        match self {
            Self::UnknownRole(_) => AuthorizationFailureReason::InvalidRequestData,
            Self::Store(e) => e.to_failure_reason(),
        }
    }

    fn into_error_model(self) -> ErrorModel {
        match self {
            Self::UnknownRole(e) => e.into(),
            Self::Store(e) => e.into_error_model(),
        }
    }
}

/// The for-user a request names; `None` decides for the caller. A role loads across
/// projects, through the role cache.
///
/// # Errors
/// [`ResolveForUserError::UnknownRole`] if no project holds the role, and
/// [`ResolveForUserError::Store`] if the store cannot read it.
pub async fn resolve_for_user<A: Authorizer + Clone, C: CatalogStore, S: SecretStore>(
    state: &State<A, C, S>,
    for_user: Option<APIUserOrRole>,
) -> Result<Option<UserOrRole>, ResolveForUserError> {
    let assignee = match for_user {
        None => return Ok(None),
        Some(APIUserOrRole::User(user_id)) => return Ok(Some(UserOrRole::User(user_id))),
        Some(APIUserOrRole::Role(assignee)) => assignee,
    };
    let role = C::get_role_by_id_across_projects_cache_aware(
        assignee.role_id(),
        CachePolicy::Use,
        state.catalog.clone(),
    )
    .await?;
    Ok(Some(UserOrRole::Role(RoleAssignee::from_role(role))))
}

/// The for-user roles of a batch check, keyed by id. They load through
/// [`CatalogRoleOps::get_roles_by_ids_across_projects`](crate::service::CatalogRoleOps::get_roles_by_ids_across_projects),
/// which finds every role whatever `pagination_size_max` is.
///
/// # Errors
/// [`ResolveForUserError::UnknownRole`] for the smallest id no project holds, and
/// [`ResolveForUserError::Store`] if the store cannot read the roles.
pub async fn resolve_for_user_roles<A: Authorizer + Clone, C: CatalogStore, S: SecretStore>(
    state: &State<A, C, S>,
    role_ids: &[RoleId],
) -> Result<HashMap<RoleId, ArcRole>, ResolveForUserError> {
    let roles = C::get_roles_by_ids_across_projects(role_ids, state.catalog.clone())
        .await
        .map_err(|e| ResolveForUserError::Store(e.into()))?;
    match role_ids.iter().filter(|id| !roles.contains_key(id)).min() {
        // Through the store's error, so the 404 body matches that of `resolve_for_user`.
        Some(unknown) => {
            Err(GetRoleAcrossProjectsError::from(RoleIdNotFound::new(*unknown)).into())
        }
        None => Ok(roles),
    }
}

impl From<GetRoleAcrossProjectsError> for ResolveForUserError {
    fn from(error: GetRoleAcrossProjectsError) -> Self {
        match error {
            GetRoleAcrossProjectsError::RoleIdNotFound(e) => Self::UnknownRole(e),
            // The variants, not `From`: it would add a stack line the store's error holds already.
            GetRoleAcrossProjectsError::CatalogBackendError(e) => {
                Self::Store(ListRolesError::CatalogBackendError(e).into())
            }
            GetRoleAcrossProjectsError::InvalidPaginationToken(e) => {
                Self::Store(ListRolesError::InvalidPaginationToken(e).into())
            }
        }
    }
}
