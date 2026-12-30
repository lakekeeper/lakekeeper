use iceberg_ext::catalog::rest::ErrorModel;

use crate::service::{
    UserId,
    authz::{
        AskedAction, AuthorizationBackendUnavailable, AuthorizationCountMismatch,
        AuthorizationDecision, AuthorizationInternalError, Authorizer, AuthzBadRequest,
        BackendUnavailableOrCountMismatch, CannotInspectPermissions, CatalogUserAction,
        DecidingRequest, IsAllowedActionError, MustUse, UserOrRole,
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
};

pub trait UserAction
where
    Self: std::fmt::Display + Send + Sync + Copy + From<CatalogUserAction> + PartialEq,
{
}

impl UserAction for CatalogUserAction {}

// --------------------------- Errors ---------------------------

#[derive(Debug, PartialEq, Eq)]
pub struct AuthZUserActionForbidden {
    action: String,
}
impl AuthZUserActionForbidden {
    #[must_use]
    pub fn new(action: impl UserAction) -> Self {
        Self {
            action: action.to_string(),
        }
    }
}
impl AuthorizationFailureSource for AuthZUserActionForbidden {
    fn into_error_model(self) -> ErrorModel {
        let AuthZUserActionForbidden { action } = self;
        ErrorModel::forbidden(
            format!("Action `{action}` forbidden"),
            "UserActionForbidden",
            None,
        )
    }

    fn to_failure_reason(&self) -> AuthorizationFailureReason {
        AuthorizationFailureReason::ActionForbidden
    }
}

// --------------------------- Return Error types ---------------------------
#[derive(Debug, derive_more::From)]
pub enum RequireUserActionError {
    AuthZUserActionForbidden(AuthZUserActionForbidden),
    AuthorizationBackendUnavailable(AuthorizationBackendUnavailable),
    CannotInspectPermissions(CannotInspectPermissions),
    AuthorizationCountMismatch(AuthorizationCountMismatch),
    AuthorizationInternalError(AuthorizationInternalError),
    AuthorizerValidationFailed(AuthzBadRequest),
}
impl From<BackendUnavailableOrCountMismatch> for RequireUserActionError {
    fn from(err: BackendUnavailableOrCountMismatch) -> Self {
        match err {
            BackendUnavailableOrCountMismatch::AuthorizationBackendUnavailable(e) => e.into(),
            BackendUnavailableOrCountMismatch::AuthorizationCountMismatch(e) => e.into(),
        }
    }
}
impl From<IsAllowedActionError> for RequireUserActionError {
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
delegate_authorization_failure_source!(RequireUserActionError => {
    AuthZUserActionForbidden,
    AuthorizationBackendUnavailable,
    CannotInspectPermissions,
    AuthorizationCountMismatch,
    AuthorizationInternalError,
    AuthorizerValidationFailed,
});

#[async_trait::async_trait]
pub trait AuthZUserOps: Authorizer {
    async fn is_allowed_user_action(
        &self,
        deciding: &DecidingRequest<'_>,
        for_user: Option<&UserOrRole>,
        user_id: &UserId,
        action: impl Into<AskedAction<Self::UserAction>> + Send,
    ) -> Result<MustUse<bool>, IsAllowedActionError> {
        let decisions = self
            .are_allowed_user_actions_vec(deciding, for_user, &[(user_id, action.into())])
            .await?
            .into_allowed();
        let [decision] = decisions[..] else {
            unreachable!("a batch of one action has one decision");
        };
        Ok(decision.into())
    }

    async fn are_allowed_user_actions_vec<
        A: Into<AskedAction<Self::UserAction>> + Send + Clone + Sync,
    >(
        &self,
        deciding: &DecidingRequest<'_>,
        for_user: Option<&UserOrRole>,
        users_with_actions: &[(&UserId, A)],
    ) -> Result<MustUse<Vec<AuthorizationDecision>>, IsAllowedActionError> {
        let actions: Vec<ActionToDecide<&UserId, Self::UserAction>> = users_with_actions
            .iter()
            .map(|(user_id, action)| {
                let asked: AskedAction<Self::UserAction> = action.clone().into();
                let question = deciding.question(&asked, || user_entity(user_id));
                ActionToDecide {
                    object: *user_id,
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
                name: "user",
                id: |user_id: &&UserId| user_id.to_string(),
            },
            actions,
            |undecided, principal| {
                Box::pin(async move {
                    self.are_allowed_user_actions_impl(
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

    async fn require_user_action(
        &self,
        deciding: &DecidingRequest<'_>,
        user_id: &UserId,
        action: impl Into<AskedAction<Self::UserAction>> + Send,
    ) -> Result<(), RequireUserActionError> {
        let asked: AskedAction<Self::UserAction> = action.into();
        let action = asked.action;
        let decisions = self
            .are_allowed_user_actions_vec(deciding, None, &[(user_id, asked)])
            .await;
        require_answer(decisions, || AuthZUserActionForbidden::new(action).into())
    }
}

impl<T> AuthZUserOps for T where T: Authorizer {}

/// The entity a record names for a user.
pub(crate) fn user_entity(user_id: &UserId) -> EntityDescriptor {
    EntityDescriptor::new(EntityType::User).field(EntityField::UserId, user_id)
}
