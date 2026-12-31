use iceberg_ext::catalog::rest::ErrorModel;

use crate::{
    api::RequestMetadata,
    service::{
        UserId,
        authz::{
            AuthorizationBackendUnavailable, AuthorizationCountMismatch, AuthorizationDecision,
            AuthorizationInternalError, Authorizer, AuthzBadRequest,
            BackendUnavailableOrCountMismatch, CannotInspectPermissions, CatalogUserAction,
            IsAllowedActionError, MustUse, UserOrRole,
            access_check::{
                AccessCheckFacts, ActingPrincipal, ObjectKind, are_allowed_actions_on_objects,
            },
        },
        events::{
            AuthorizationFailureReason, AuthorizationFailureSource,
            delegate_authorization_failure_source,
        },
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
        metadata: &RequestMetadata,
        for_user: Option<&UserOrRole>,
        user_id: &UserId,
        action: impl Into<Self::UserAction> + Send,
    ) -> Result<MustUse<bool>, IsAllowedActionError> {
        let decisions = self
            .are_allowed_user_actions_vec(metadata, for_user, &[(user_id, action.into())])
            .await?
            .into_allowed();
        let [decision] = decisions[..] else {
            unreachable!("a batch of one action has one decision");
        };
        Ok(decision.into())
    }

    async fn are_allowed_user_actions_vec<A: Into<Self::UserAction> + Send + Copy + Sync>(
        &self,
        metadata: &RequestMetadata,
        for_user: Option<&UserOrRole>,
        users_with_actions: &[(&UserId, A)],
    ) -> Result<MustUse<Vec<AuthorizationDecision>>, IsAllowedActionError> {
        let actions: Vec<((&UserId, Self::UserAction), _)> = users_with_actions
            .iter()
            .map(|(user_id, action)| {
                (
                    (*user_id, (*action).into()),
                    AccessCheckFacts::CONTROL_PLANE,
                )
            })
            .collect();
        let kind = ObjectKind {
            name: "user",
            id: |user_id: &&UserId| user_id.to_string(),
        };
        are_allowed_actions_on_objects(
            metadata,
            None,
            ActingPrincipal::for_user(for_user),
            kind,
            actions,
            |questions, principal| {
                Box::pin(async move {
                    self.are_allowed_user_actions_impl(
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

    async fn require_user_action(
        &self,
        metadata: &RequestMetadata,
        user_id: &UserId,
        action: impl Into<Self::UserAction> + Send,
    ) -> Result<(), RequireUserActionError> {
        let action = action.into();
        if self
            .is_allowed_user_action(metadata, None, user_id, action)
            .await?
            .into_inner()
        {
            Ok(())
        } else {
            Err(AuthZUserActionForbidden::new(action).into())
        }
    }
}

impl<T> AuthZUserOps for T where T: Authorizer {}
