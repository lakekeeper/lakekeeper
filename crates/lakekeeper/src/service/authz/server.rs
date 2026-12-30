use iceberg_ext::catalog::rest::ErrorModel;

use crate::service::{
    Actor, ServerId,
    authz::{
        AskedAction, AuthorizationBackendUnavailable, AuthorizationCountMismatch,
        AuthorizationDecision, AuthorizationInternalError, Authorizer,
        AuthzBackendErrorOrBadRequest, AuthzBadRequest, BackendUnavailableOrCountMismatch,
        CannotInspectPermissions, CatalogServerAction, DecidingRequest, IsAllowedActionError,
        MustUse, UserOrRole,
        access_check::{
            AccessCheckFacts, ActingPrincipal, ActionToDecide, ObjectKind, are_allowed_actions,
        },
        guard::require_answer,
        role::role_entity,
    },
    events::{
        AuthorizationFailureReason, AuthorizationFailureSource,
        context::{
            AuthnAction, EntityDescriptor, EntityField, EntityType, ManagementAction,
            UserProvidedRole,
        },
        delegate_authorization_failure_source,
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
        deciding: &DecidingRequest<'_>,
        for_user: Option<&UserOrRole>,
        action: impl Into<AskedAction<Self::ServerAction>> + Send + Sync + Clone,
    ) -> Result<MustUse<bool>, IsAllowedActionError> {
        let decisions = self
            .are_allowed_server_actions_vec(deciding, for_user, &[action])
            .await?
            .into_allowed();
        let [decision] = decisions[..] else {
            unreachable!("a batch of one action has one decision");
        };
        Ok(decision.into())
    }

    async fn are_allowed_server_actions_vec<
        A: Into<AskedAction<Self::ServerAction>> + Send + Sync + Clone,
    >(
        &self,
        deciding: &DecidingRequest<'_>,
        for_user: Option<&UserOrRole>,
        actions: &[A],
    ) -> Result<MustUse<Vec<AuthorizationDecision>>, IsAllowedActionError> {
        let actions: Vec<ActionToDecide<(), Self::ServerAction>> = actions
            .iter()
            .map(|action| {
                let asked: AskedAction<Self::ServerAction> = action.clone().into();
                let question = deciding.question(&asked, || server_entity(self.server_id()));
                ActionToDecide {
                    object: (),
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
                name: "server",
                id: |(): &()| self.server_id().to_string(),
            },
            actions,
            |undecided, principal| {
                let questions: Vec<_> = undecided.into_iter().map(|((), asked)| asked).collect();
                Box::pin(async move {
                    self.are_allowed_server_actions_impl(
                        deciding,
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

    /// Requires `action` on the server, for `for_user`, or for the caller if `None`.
    async fn require_server_action(
        &self,
        deciding: &DecidingRequest<'_>,
        for_user: Option<&UserOrRole>,
        action: impl Into<AskedAction<Self::ServerAction>> + Send,
    ) -> Result<(), RequireServerActionError> {
        let asked: AskedAction<Self::ServerAction> = action.into();
        let action = asked.action.clone();
        let decisions = self
            .are_allowed_server_actions_vec(deciding, for_user, &[asked])
            .await;
        require_answer(decisions, || {
            AuthZServerActionForbidden::new(self.server_id(), &action).into()
        })
    }

    async fn check_actor(
        &self,
        deciding: &DecidingRequest<'_>,
        actor: &Actor,
    ) -> Result<(), CheckActorError> {
        match actor {
            Actor::Principal(_user_id) => Ok(()),
            Actor::Anonymous => Ok(()),
            Actor::Role {
                principal,
                assumed_role,
            } => {
                let asked = AskedAction::named((), AuthnAction::AssumeRole.descriptor());
                let question = deciding.question(&asked, || role_entity(assumed_role.id));
                let decision = self
                    .check_assume_role_impl(principal, assumed_role, deciding)
                    .await;
                let answer = decision.as_ref().ok().map(std::slice::from_ref);
                deciding.answered(vec![question], None, answer);

                if decision?.allowed {
                    Ok(())
                } else {
                    Err(AssumeRoleForbidden::new(UserProvidedRole::Ident {
                        project_id: assumed_role.project_id().clone(),
                        ident: assumed_role.ident_arc(),
                    })
                    .into())
                }
            }
        }
    }

    async fn require_search_users(
        &self,
        deciding: &DecidingRequest<'_>,
    ) -> Result<(), RequireServerActionError> {
        let asked = AskedAction::named((), ManagementAction::SearchUsers.descriptor());
        let question = deciding.question(&asked, || server_entity(self.server_id()));
        let can_search = if deciding.bypasses_control_plane_authz(None) {
            Ok(true)
        } else {
            self.can_search_users_impl(deciding).await
        };
        let decision = can_search.as_ref().ok().copied();
        let decision = decision.map(AuthorizationDecision::from);
        deciding.answered(
            vec![question],
            None,
            decision.as_ref().map(std::slice::from_ref),
        );
        if can_search? {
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

/// The server as an entry of a record names it.
pub(crate) fn server_entity(server_id: ServerId) -> EntityDescriptor {
    EntityDescriptor::new(EntityType::Server).field(EntityField::ServerId, &server_id)
}
