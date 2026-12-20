use iceberg_ext::catalog::rest::ErrorModel;

use crate::{
    api::RequestMetadata,
    service::{
        ArcProjectId, Role, RoleId, RoleIdNotFound, RoleIdNotFoundInProject,
        authz::{
            AuthorizationBackendUnavailable, AuthorizationCountMismatch, AuthorizationDecision,
            AuthorizationInternalError, Authorizer, AuthzBadRequest,
            BackendUnavailableOrCountMismatch, CannotInspectPermissions, CatalogRoleAction,
            IsAllowedActionError, MustUse, UserOrRole,
            access_check::{AccessCheckFacts, ActingPrincipal, are_allowed_actions},
        },
        events::{
            AuthorizationFailureReason, AuthorizationFailureSource,
            delegate_authorization_failure_source,
        },
        requested_objects::{AwaitingAuthorization, MissingRole, RoleDecisionScope},
    },
};

pub trait RoleAction
where
    Self: std::fmt::Display
        + std::fmt::Debug
        + Send
        + Sync
        + 'static
        + Clone
        + From<CatalogRoleAction>
        + PartialEq,
{
}

impl RoleAction for CatalogRoleAction {}

// --------------------------- Errors ---------------------------

/// "Not found" for a role, named as the request named it.
#[derive(Debug, PartialEq, Eq)]
pub struct AuthZCannotSeeRole {
    role: MissingRole,
    /// Whether the resource was confirmed not to exist (for audit logging)
    /// HTTP response is deliberately ambiguous, but audit log should be concrete
    internal_resource_not_found: bool,
}
impl AuthZCannotSeeRole {
    /// A missing role, recorded as `resource_not_found`.
    #[must_use]
    pub(in crate::service) fn new_missing(role: MissingRole) -> Self {
        Self {
            role,
            internal_resource_not_found: true,
        }
    }

    /// The role `role_id` of the project `project_id`, which the principal may not see. It
    /// answers like a missing role, recorded as `cannot_see_resource`.
    #[must_use]
    pub(in crate::service) fn new_hidden(project_id: ArcProjectId, role_id: RoleId) -> Self {
        Self {
            role: MissingRole::InProject {
                project_id,
                role_id,
            },
            internal_resource_not_found: false,
        }
    }
}
impl AuthorizationFailureSource for AuthZCannotSeeRole {
    fn into_error_model(self) -> ErrorModel {
        match self.role {
            MissingRole::InProject {
                project_id,
                role_id,
            } => RoleIdNotFoundInProject::new(role_id, project_id)
                .append_detail("Role not found or access denied")
                .into(),
            MissingRole::AcrossProjects { role_id } => RoleIdNotFound::new(role_id).into(),
        }
    }
    fn to_failure_reason(&self) -> AuthorizationFailureReason {
        if self.internal_resource_not_found {
            AuthorizationFailureReason::ResourceNotFound
        } else {
            AuthorizationFailureReason::CannotSeeResource
        }
    }
}

#[derive(Debug, PartialEq, Eq)]
pub struct AuthZRoleActionForbidden {
    role_id: RoleId,
    action: String,
}
impl AuthZRoleActionForbidden {
    #[must_use]
    pub fn new(role_id: RoleId, action: &impl RoleAction) -> Self {
        Self {
            role_id,
            action: action.to_string(),
        }
    }
}
impl AuthorizationFailureSource for AuthZRoleActionForbidden {
    fn into_error_model(self) -> ErrorModel {
        let AuthZRoleActionForbidden { role_id, action } = self;
        ErrorModel::forbidden(
            format!("Role action `{action}` forbidden on role `{role_id}`"),
            "RoleActionForbidden",
            None,
        )
    }
    fn to_failure_reason(&self) -> AuthorizationFailureReason {
        AuthorizationFailureReason::ActionForbidden
    }
}

// --------------------------- Return Error types ---------------------------
#[derive(Debug, derive_more::From)]
pub enum RequireRoleActionError {
    AuthZRoleActionForbidden(AuthZRoleActionForbidden),
    AuthorizationBackendUnavailable(AuthorizationBackendUnavailable),
    CannotInspectPermissions(CannotInspectPermissions),
    AuthorizationCountMismatch(AuthorizationCountMismatch),
    AuthorizationInternalError(AuthorizationInternalError),
    AuthorizerValidationFailed(AuthzBadRequest),
    // Hide the existence of the role
    AuthZCannotSeeRole(AuthZCannotSeeRole),
}
impl From<BackendUnavailableOrCountMismatch> for RequireRoleActionError {
    fn from(err: BackendUnavailableOrCountMismatch) -> Self {
        match err {
            BackendUnavailableOrCountMismatch::AuthorizationBackendUnavailable(e) => e.into(),
            BackendUnavailableOrCountMismatch::AuthorizationCountMismatch(e) => e.into(),
        }
    }
}
impl From<IsAllowedActionError> for RequireRoleActionError {
    fn from(err: IsAllowedActionError) -> Self {
        match err {
            IsAllowedActionError::AuthorizationBackendUnavailable(e) => e.into(),
            IsAllowedActionError::CannotInspectPermissions(e) => e.into(),
            IsAllowedActionError::BadRequest(e) => e.into(),
            IsAllowedActionError::CountMismatch(e) => e.into(),
            IsAllowedActionError::InternalError(e) => e.into(),
        }
    }
}
delegate_authorization_failure_source!(RequireRoleActionError => {
    AuthZRoleActionForbidden,
    AuthorizationBackendUnavailable,
    CannotInspectPermissions,
    AuthorizationCountMismatch,
    AuthorizationInternalError,
    AuthZCannotSeeRole,
    AuthorizerValidationFailed
});

#[async_trait::async_trait]
pub trait AuthZRoleOps: Authorizer {
    /// "Not found" for a missing role; nothing for a found one.
    fn require_role_presence(
        &self,
        role: AwaitingAuthorization<RoleDecisionScope>,
    ) -> Result<(), RequireRoleActionError> {
        role.open_or(AuthZCannotSeeRole::new_missing)?;
        Ok(())
    }

    async fn is_allowed_role_action(
        &self,
        metadata: &RequestMetadata,
        for_user: Option<&UserOrRole>,
        role: &RoleDecisionScope,
        action: impl Into<Self::RoleAction> + Send + Clone + Sync,
    ) -> Result<MustUse<bool>, IsAllowedActionError> {
        let decisions = self
            .are_allowed_role_actions_vec(metadata, for_user, &[(role, action)])
            .await?
            .into_allowed();
        let [decision] = decisions[..] else {
            unreachable!("a batch of one action has one decision");
        };
        Ok(decision.into())
    }

    async fn are_allowed_role_actions_vec<A: Into<Self::RoleAction> + Send + Clone + Sync>(
        &self,
        metadata: &RequestMetadata,
        for_user: Option<&UserOrRole>,
        roles_with_actions: &[(&RoleDecisionScope, A)],
    ) -> Result<MustUse<Vec<AuthorizationDecision>>, IsAllowedActionError> {
        let actions: Vec<((&Role, Self::RoleAction), _)> = roles_with_actions
            .iter()
            .map(|(role, action)| {
                (
                    (&**role.role(), action.clone().into()),
                    AccessCheckFacts::CONTROL_PLANE,
                )
            })
            .collect();
        are_allowed_actions(
            metadata,
            None,
            ActingPrincipal::for_user(for_user),
            "role",
            actions,
            |undecided, principal| {
                Box::pin(async move {
                    self.are_allowed_role_actions_impl(
                        metadata,
                        principal.user.as_ref(),
                        &undecided,
                    )
                    .await
                })
            },
        )
        .await
        .map(MustUse::from)
    }

    async fn require_role_action(
        &self,
        metadata: &RequestMetadata,
        role: AwaitingAuthorization<RoleDecisionScope>,
        action: impl Into<Self::RoleAction> + Send,
    ) -> Result<RoleDecisionScope, RequireRoleActionError> {
        let role = role.open_or(AuthZCannotSeeRole::new_missing)?;
        let action = action.into();
        if self
            .is_allowed_role_action(metadata, None, &role, action.clone())
            .await?
            .into_inner()
        {
            Ok(role)
        } else {
            Err(AuthZRoleActionForbidden::new(role.role().id, &action).into())
        }
    }
}

impl<T> AuthZRoleOps for T where T: Authorizer {}
