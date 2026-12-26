use std::collections::HashSet;

use iceberg_ext::catalog::rest::ErrorModel;

use crate::{
    ProjectId,
    api::RequestMetadata,
    service::{
        ArcProjectId,
        authz::{
            AuthorizationBackendUnavailable, AuthorizationCountMismatch, AuthorizationDecision,
            AuthorizationInternalError, Authorizer, AuthzBackendErrorOrBadRequest, AuthzBadRequest,
            BackendUnavailableOrCountMismatch, CannotInspectPermissions, CatalogProjectAction,
            IsAllowedActionError, MustUse, UserOrRole,
            access_check::{AccessCheckFacts, ActingPrincipal, are_allowed_actions},
        },
        events::{
            AuthorizationFailureReason, AuthorizationFailureSource,
            delegate_authorization_failure_source,
        },
    },
};
pub trait ProjectAction
where
    Self: std::fmt::Display
        + std::fmt::Debug
        + Send
        + Sync
        + 'static
        + Clone
        + From<CatalogProjectAction>
        + Eq
        + PartialEq,
{
}

impl ProjectAction for CatalogProjectAction {}

#[derive(Debug, Clone, PartialEq, Eq)]
pub enum ListProjectsResponse {
    /// List of projects that the user is allowed to see.
    Projects(HashSet<ProjectId>),
    /// The user is allowed to see all projects.
    All,
    /// Unsupported by the authorization backend.
    Unsupported,
}

// --------------------------- Errors ---------------------------
#[derive(Debug, PartialEq, Eq)]
pub struct AuthZCannotSeeProject {
    project_id: ArcProjectId,
}
impl AuthZCannotSeeProject {
    #[must_use]
    pub fn new_not_found(project_id: ArcProjectId) -> Self {
        Self { project_id }
    }
}
impl AuthorizationFailureSource for AuthZCannotSeeProject {
    fn into_error_model(self) -> ErrorModel {
        let AuthZCannotSeeProject { project_id } = self;
        ErrorModel::not_found(
            format!("Project with id {project_id} not found."),
            "ProjectNotFound",
            None,
        )
    }
    fn to_failure_reason(&self) -> AuthorizationFailureReason {
        AuthorizationFailureReason::ResourceNotFound
    }
}

#[derive(Debug, PartialEq, Eq)]
pub struct AuthZProjectActionForbidden {
    project_id: ArcProjectId,
    action: String,
}
impl AuthZProjectActionForbidden {
    #[must_use]
    pub fn new(project_id: ArcProjectId, action: &impl ProjectAction) -> Self {
        Self {
            project_id,
            action: action.to_string(),
        }
    }
}
impl AuthorizationFailureSource for AuthZProjectActionForbidden {
    fn into_error_model(self) -> ErrorModel {
        let AuthZProjectActionForbidden { project_id, action } = self;
        ErrorModel::forbidden(
            format!("Project action `{action}` forbidden on project `{project_id}`"),
            "ProjectActionForbidden",
            None,
        )
    }
    fn to_failure_reason(&self) -> AuthorizationFailureReason {
        AuthorizationFailureReason::ActionForbidden
    }
}

// --------------------------- Return Error types ---------------------------
#[derive(Debug, derive_more::From)]
pub enum RequireProjectActionError {
    AuthZProjectActionForbidden(AuthZProjectActionForbidden),
    AuthZCannotSeeProject(AuthZCannotSeeProject),
    AuthorizationBackendUnavailable(AuthorizationBackendUnavailable),
    CannotInspectPermissions(CannotInspectPermissions),
    AuthorizationCountMismatch(AuthorizationCountMismatch),
    AuthorizationInternalError(AuthorizationInternalError),
    AuthorizerValidationFailed(AuthzBadRequest),
}
impl From<BackendUnavailableOrCountMismatch> for RequireProjectActionError {
    fn from(err: BackendUnavailableOrCountMismatch) -> Self {
        match err {
            BackendUnavailableOrCountMismatch::AuthorizationBackendUnavailable(e) => e.into(),
            BackendUnavailableOrCountMismatch::AuthorizationCountMismatch(e) => e.into(),
        }
    }
}
impl From<IsAllowedActionError> for RequireProjectActionError {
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
delegate_authorization_failure_source!(RequireProjectActionError => {
    AuthZProjectActionForbidden,
    AuthZCannotSeeProject,
    AuthorizationBackendUnavailable,
    CannotInspectPermissions,
    AuthorizationCountMismatch,
    AuthorizationInternalError,
    AuthorizerValidationFailed
});

#[async_trait::async_trait]
pub trait AuthZProjectOps: Authorizer {
    async fn list_projects(
        &self,
        metadata: &RequestMetadata,
    ) -> Result<ListProjectsResponse, AuthzBackendErrorOrBadRequest> {
        if metadata.bypasses_control_plane_authz(None) {
            Ok(ListProjectsResponse::All)
        } else {
            self.list_projects_impl(metadata).await
        }
    }

    async fn are_allowed_project_actions_vec<A: Into<Self::ProjectAction> + Send + Clone + Sync>(
        &self,
        metadata: &RequestMetadata,
        for_user: Option<&UserOrRole>,
        projects_with_actions: &[(&ArcProjectId, A)],
    ) -> Result<MustUse<Vec<AuthorizationDecision>>, IsAllowedActionError> {
        let actions: Vec<((&ArcProjectId, Self::ProjectAction), _)> = projects_with_actions
            .iter()
            .map(|(project_id, action)| {
                (
                    (*project_id, action.clone().into()),
                    AccessCheckFacts::CONTROL_PLANE,
                )
            })
            .collect();
        are_allowed_actions(
            metadata,
            None,
            ActingPrincipal::for_user(for_user),
            "project",
            actions,
            |undecided, principal| {
                Box::pin(async move {
                    self.are_allowed_project_actions_impl(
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

    async fn are_projects_included_in_list(
        &self,
        metadata: &RequestMetadata,
        projects: &[&ArcProjectId],
    ) -> Result<MustUse<Vec<AuthorizationDecision>>, IsAllowedActionError> {
        let actions = projects
            .iter()
            .map(|project_id| (*project_id, AccessCheckFacts::CONTROL_PLANE))
            .collect();
        are_allowed_actions(
            metadata,
            None,
            ActingPrincipal::caller(),
            "project",
            actions,
            |undecided, _| {
                Box::pin(async move {
                    self.are_projects_included_in_list_impl(metadata, &undecided)
                        .await
                })
            },
        )
        .await
        .map(MustUse::from)
    }

    async fn is_allowed_project_action(
        &self,
        metadata: &RequestMetadata,
        for_user: Option<&UserOrRole>,
        project_id: &ArcProjectId,
        action: impl Into<Self::ProjectAction> + Send + Sync + Clone,
    ) -> Result<MustUse<bool>, IsAllowedActionError> {
        let decisions = self
            .are_allowed_project_actions_vec(metadata, for_user, &[(project_id, action)])
            .await?
            .into_allowed();
        let [decision] = decisions[..] else {
            unreachable!("a batch of one action has one decision");
        };
        Ok(decision.into())
    }

    async fn require_project_action(
        &self,
        metadata: &RequestMetadata,
        project_id: &ArcProjectId,
        action: impl Into<Self::ProjectAction> + Send + Sync + Clone,
    ) -> Result<(), RequireProjectActionError> {
        let action = action.into();
        if self
            .is_allowed_project_action(metadata, None, project_id, action.clone())
            .await?
            .into_inner()
        {
            Ok(())
        } else {
            Err(AuthZProjectActionForbidden::new(project_id.clone(), &action).into())
        }
    }
}

impl<T> AuthZProjectOps for T where T: Authorizer {}

#[cfg(test)]
mod tests {
    use std::sync::Arc;

    use super::*;
    use crate::service::events::AuthorizationFailureReason;

    #[test]
    fn auth_z_cannot_see_project_is_a_resource_not_found() {
        let project_id = Arc::new(ProjectId::new_random());
        let err = AuthZCannotSeeProject::new_not_found(project_id.clone());

        assert_eq!(
            err.to_failure_reason(),
            AuthorizationFailureReason::ResourceNotFound
        );
        assert_eq!(err.failure_entity_type(), None);

        let model = err.into_error_model();
        assert_eq!(model.code, 404);
        assert_eq!(model.r#type, "ProjectNotFound");
        assert_eq!(
            model.message,
            format!("Project with id {project_id} not found.")
        );
    }
}
