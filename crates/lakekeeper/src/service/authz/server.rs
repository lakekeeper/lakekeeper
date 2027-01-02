use iceberg_ext::catalog::rest::ErrorModel;

use crate::{
    api::RequestMetadata,
    service::{
        Actor, ServerId,
        authz::{
            AuthorizationBackendUnavailable, AuthorizationCountMismatch, AuthorizationDecision,
            AuthorizationInternalError, Authorizer, AuthzBackendErrorOrBadRequest, AuthzBadRequest,
            BackendUnavailableOrCountMismatch, CannotInspectPermissions, CatalogServerAction,
            IsAllowedActionError, MustUse, UserOrRole,
            access_check::{
                AccessCheckFacts, ActingPrincipal, ObjectKind, are_allowed_actions_on_objects,
            },
        },
        events::{
            AuthorizationFailureReason, AuthorizationFailureSource, context::UserProvidedRole,
            delegate_authorization_failure_source,
        },
    },
};
pub trait ServerAction
where
    Self: std::fmt::Display
        + std::fmt::Debug
        + Send
        + Sync
        + 'static
        + Clone
        + From<CatalogServerAction>
        + Eq
        + PartialEq,
{
}

impl ServerAction for CatalogServerAction {}

// --------------------------- Errors ---------------------------

#[derive(Debug, PartialEq, Eq)]
pub struct AuthZServerActionForbidden {
    server_id: ServerId,
    action: String,
}
impl AuthZServerActionForbidden {
    #[must_use]
    pub fn new(server_id: ServerId, action: &impl ServerAction) -> Self {
        Self {
            server_id,
            action: action.to_string(),
        }
    }
}
impl AuthorizationFailureSource for AuthZServerActionForbidden {
    fn into_error_model(self) -> ErrorModel {
        let AuthZServerActionForbidden { server_id, action } = self;
        ErrorModel::forbidden(
            format!("Server action `{action}` forbidden on server `{server_id}`"),
            "ServerActionForbidden",
            None,
        )
    }

    fn to_failure_reason(&self) -> AuthorizationFailureReason {
        AuthorizationFailureReason::ActionForbidden
    }
}

// --------------------------- Assume Role Errors ---------------------------
#[derive(Debug, PartialEq, Eq)]
pub struct AssumeRoleForbidden {
    pub(crate) role: UserProvidedRole,
}
impl AssumeRoleForbidden {
    #[must_use]
    pub fn new(role: UserProvidedRole) -> Self {
        Self { role }
    }
}
impl AuthorizationFailureSource for AssumeRoleForbidden {
    fn into_error_model(self) -> ErrorModel {
        let AssumeRoleForbidden { role } = self;
        ErrorModel::forbidden(
            format!("Assume {role} forbidden"),
            "AssumeRoleForbidden",
            None,
        )
    }

    fn to_failure_reason(&self) -> AuthorizationFailureReason {
        AuthorizationFailureReason::ActionForbidden
    }
}
#[derive(Debug, derive_more::From)]
pub enum CheckActorError {
    AuthorizationBackendUnavailable(AuthorizationBackendUnavailable),
    AssumeRoleForbidden(AssumeRoleForbidden),
    BadRequest(AuthzBadRequest),
    AuthorizationInternalError(AuthorizationInternalError),
}

impl From<AuthzBackendErrorOrBadRequest> for CheckActorError {
    fn from(err: AuthzBackendErrorOrBadRequest) -> Self {
        match err {
            AuthzBackendErrorOrBadRequest::BackendUnavailable(e) => e.into(),
            AuthzBackendErrorOrBadRequest::BadRequest(e) => e.into(),
            AuthzBackendErrorOrBadRequest::InternalError(e) => e.into(),
        }
    }
}

delegate_authorization_failure_source!(CheckActorError => {
    AuthorizationBackendUnavailable,
    AssumeRoleForbidden,
    BadRequest,
    AuthorizationInternalError
});

// --------------------------- Return Error types ---------------------------
#[derive(Debug, derive_more::From)]
pub enum RequireServerActionError {
    AuthZServerActionForbidden(AuthZServerActionForbidden),
    AuthorizationBackendUnavailable(AuthorizationBackendUnavailable),
    CannotInspectPermissions(CannotInspectPermissions),
    AuthorizationCountMismatch(AuthorizationCountMismatch),
    AuthorizationInternalError(AuthorizationInternalError),
    BadRequest(AuthzBadRequest),
}
impl From<AuthzBackendErrorOrBadRequest> for RequireServerActionError {
    fn from(err: AuthzBackendErrorOrBadRequest) -> Self {
        match err {
            AuthzBackendErrorOrBadRequest::BackendUnavailable(e) => e.into(),
            AuthzBackendErrorOrBadRequest::BadRequest(e) => e.into(),
            AuthzBackendErrorOrBadRequest::InternalError(e) => e.into(),
        }
    }
}
impl From<BackendUnavailableOrCountMismatch> for RequireServerActionError {
    fn from(err: BackendUnavailableOrCountMismatch) -> Self {
        match err {
            BackendUnavailableOrCountMismatch::AuthorizationBackendUnavailable(e) => e.into(),
            BackendUnavailableOrCountMismatch::AuthorizationCountMismatch(e) => e.into(),
        }
    }
}
impl From<IsAllowedActionError> for RequireServerActionError {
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
delegate_authorization_failure_source!(RequireServerActionError => {
    AuthZServerActionForbidden,
    AuthorizationBackendUnavailable,
    CannotInspectPermissions,
    AuthorizationCountMismatch,
    AuthorizationInternalError,
    BadRequest
});

// --------------------------- Server Ops ---------------------------

#[async_trait::async_trait]
pub trait AuthZServerOps: Authorizer {
    async fn is_allowed_server_action(
        &self,
        metadata: &RequestMetadata,
        for_user: Option<&UserOrRole>,
        action: impl Into<Self::ServerAction> + Send + Sync + Clone,
    ) -> Result<MustUse<bool>, IsAllowedActionError> {
        let decisions = self
            .are_allowed_server_actions_vec(metadata, for_user, &[action])
            .await?
            .into_allowed();
        let [decision] = decisions[..] else {
            unreachable!("a batch of one action has one decision");
        };
        Ok(decision.into())
    }

    async fn are_allowed_server_actions_vec<A: Into<Self::ServerAction> + Send + Sync + Clone>(
        &self,
        metadata: &RequestMetadata,
        for_user: Option<&UserOrRole>,
        actions: &[A],
    ) -> Result<MustUse<Vec<AuthorizationDecision>>, IsAllowedActionError> {
        let actions: Vec<(((), Self::ServerAction), _)> = actions
            .iter()
            .map(|action| (((), action.clone().into()), AccessCheckFacts::CONTROL_PLANE))
            .collect();
        let kind = ObjectKind {
            name: "server",
            id: |(): &()| self.server_id().to_string(),
        };
        are_allowed_actions_on_objects(
            metadata,
            None,
            ActingPrincipal::for_user(for_user),
            kind,
            actions,
            |questions, principal| {
                let questions: Vec<_> = questions
                    .into_iter()
                    .map(|((), question)| question)
                    .collect();
                Box::pin(async move {
                    self.are_allowed_server_actions_impl(
                        metadata,
                        principal.user.as_ref(),
                        &questions,
                    )
                    .await
                })
            },
        )
        .await
        .map(MustUse::from)
    }

    async fn require_server_action(
        &self,
        metadata: &RequestMetadata,
        for_user: Option<&UserOrRole>,
        action: impl Into<Self::ServerAction> + Send + Sync + Clone,
    ) -> Result<(), RequireServerActionError> {
        let action = action.into();
        if self
            .is_allowed_server_action(metadata, for_user, action.clone())
            .await?
            .into_inner()
        {
            Ok(())
        } else {
            Err(AuthZServerActionForbidden::new(self.server_id(), &action).into())
        }
    }

    /// Whether the request may act as `actor`, and the decision on the role that `actor`
    /// assumes, for the audit record. The decision is `None` for an actor without a role, and
    /// if the authorizer returned an error.
    async fn check_actor(
        &self,
        actor: &Actor,
        request_metadata: &RequestMetadata,
    ) -> (Option<AuthorizationDecision>, Result<(), CheckActorError>) {
        match actor {
            Actor::Principal(_) | Actor::Anonymous => (None, Ok(())),
            Actor::Role {
                principal,
                assumed_role,
            } => {
                let decision = match self
                    .check_assume_role_impl(principal, assumed_role, request_metadata)
                    .await
                {
                    Ok(decision) => decision,
                    Err(error) => return (None, Err(error.into())),
                };
                let result = if decision.allowed {
                    Ok(())
                } else {
                    Err(AssumeRoleForbidden::new(UserProvidedRole::Ident {
                        project_id: assumed_role.project_id().clone(),
                        ident: assumed_role.ident_arc(),
                    })
                    .into())
                };
                (Some(decision), result)
            }
        }
    }

    async fn can_search_users(
        &self,
        metadata: &RequestMetadata,
    ) -> Result<MustUse<bool>, AuthzBackendErrorOrBadRequest> {
        if metadata.bypasses_control_plane_authz(None) {
            Ok(true)
        } else {
            self.can_search_users_impl(metadata).await
        }
        .map(MustUse::from)
    }

    async fn require_search_users(
        &self,
        metadata: &RequestMetadata,
    ) -> Result<(), RequireServerActionError> {
        let can_search = self.can_search_users(metadata).await?;

        if can_search.into_inner() {
            Ok(())
        } else {
            Err(AuthZServerActionForbidden {
                server_id: self.server_id(),
                action: "search_users".to_string(),
            }
            .into())
        }
    }
}

impl<T> AuthZServerOps for T where T: Authorizer {}
