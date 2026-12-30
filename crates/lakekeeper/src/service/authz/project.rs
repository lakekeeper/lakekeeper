use std::collections::HashSet;

use iceberg_ext::catalog::rest::ErrorModel;

use crate::{
    ProjectId,
    service::{
        ArcProjectId,
        authz::{
            AskedAction, AuthorizationBackendUnavailable, AuthorizationCountMismatch,
            AuthorizationDecision, AuthorizationInternalError, Authorizer,
            AuthzBackendErrorOrBadRequest, AuthzBadRequest, BackendUnavailableOrCountMismatch,
            CannotInspectPermissions, CatalogProjectAction, DecidingRequest, IsAllowedActionError,
            MustUse, UserOrRole,
            access_check::{
                AccessCheckFacts, ActingPrincipal, ActionToDecide, ObjectKind, are_allowed_actions,
            },
            guard::require_answer,
        },
        events::{
            AuthorizationFailureReason, AuthorizationFailureSource,
            context::{EntityDescriptor, EntityField, EntityType},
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
        deciding: &DecidingRequest<'_>,
    ) -> Result<ListProjectsResponse, AuthzBackendErrorOrBadRequest> {
        if deciding.bypasses_control_plane_authz(None) {
            Ok(ListProjectsResponse::All)
        } else {
            self.list_projects_impl(deciding).await
        }
    }

    async fn are_allowed_project_actions_vec<
        A: Into<AskedAction<Self::ProjectAction>> + Send + Clone + Sync,
    >(
        &self,
        deciding: &DecidingRequest<'_>,
        for_user: Option<&UserOrRole>,
        projects_with_actions: &[(&ArcProjectId, A)],
    ) -> Result<MustUse<Vec<AuthorizationDecision>>, IsAllowedActionError> {
        let actions: Vec<ActionToDecide<&ArcProjectId, Self::ProjectAction>> =
            projects_with_actions
                .iter()
                .map(|(project_id, action)| {
                    let asked: AskedAction<Self::ProjectAction> = action.clone().into();
                    let question = deciding.question(&asked, || project_entity(project_id));
                    ActionToDecide {
                        object: *project_id,
                        action: asked.action,
                        facts: AccessCheckFacts::CONTROL_PLANE,
                        question,
                    }
                })
                .collect();
        are_allowed_actions(
            deciding,
            None,
            ActingPrincipal::for_user(for_user),
            ObjectKind {
                name: "project",
                id: |project_id: &&ArcProjectId| project_id.to_string(),
            },
            actions,
            |undecided, principal| {
                Box::pin(async move {
                    self.are_allowed_project_actions_impl(
                        deciding,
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
        deciding: &DecidingRequest<'_>,
        projects: &[&ArcProjectId],
    ) -> Result<MustUse<Vec<AuthorizationDecision>>, IsAllowedActionError> {
        let include =
            AskedAction::<CatalogProjectAction>::from(CatalogProjectAction::IncludeInList);
        let actions = projects
            .iter()
            .map(|project_id| ActionToDecide {
                object: *project_id,
                action: (),
                facts: AccessCheckFacts::CONTROL_PLANE,
                question: deciding.question(&include, || project_entity(project_id)),
            })
            .collect();
        are_allowed_actions(
            deciding,
            None,
            ActingPrincipal::caller(),
            ObjectKind {
                name: "project",
                id: |project_id: &&ArcProjectId| project_id.to_string(),
            },
            actions,
            |undecided, _| {
                let projects: Vec<_> = undecided.into_iter().map(|(project, _)| project).collect();
                Box::pin(async move {
                    self.are_projects_included_in_list_impl(deciding, &projects)
                        .await
                })
            },
        )
        .await
        .map(MustUse::from)
    }

    async fn is_allowed_project_action(
        &self,
        deciding: &DecidingRequest<'_>,
        for_user: Option<&UserOrRole>,
        project_id: &ArcProjectId,
        action: impl Into<AskedAction<Self::ProjectAction>> + Send + Sync + Clone,
    ) -> Result<MustUse<bool>, IsAllowedActionError> {
        let decisions = self
            .are_allowed_project_actions_vec(deciding, for_user, &[(project_id, action)])
            .await?
            .into_allowed();
        let [decision] = decisions[..] else {
            unreachable!("a batch of one action has one decision");
        };
        Ok(decision.into())
    }

    async fn require_project_action(
        &self,
        deciding: &DecidingRequest<'_>,
        project_id: &ArcProjectId,
        action: impl Into<AskedAction<Self::ProjectAction>> + Send,
    ) -> Result<(), RequireProjectActionError> {
        let asked: AskedAction<Self::ProjectAction> = action.into();
        let action = asked.action.clone();
        let decisions = self
            .are_allowed_project_actions_vec(deciding, None, &[(project_id, asked)])
            .await;
        require_answer(decisions, || {
            AuthZProjectActionForbidden::new(project_id.clone(), &action).into()
        })
    }
}

impl<T> AuthZProjectOps for T where T: Authorizer {}

/// The entity a record names for a project.
pub(crate) fn project_entity(project_id: &ProjectId) -> EntityDescriptor {
    EntityDescriptor::new(EntityType::Project).field(EntityField::ProjectId, project_id)
}
