use iceberg_ext::catalog::rest::ErrorModel;

use crate::service::{
    CatalogBackendError, TagDefinition, TagDefinitionId, TagDefinitionIdNotFound,
    authz::{
        AskedAction, AuthorizationBackendUnavailable, AuthorizationCountMismatch,
        AuthorizationDecision, AuthorizationInternalError, Authorizer, AuthzBadRequest,
        BackendUnavailableOrCountMismatch, CannotInspectPermissions, CatalogTagAction,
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

pub trait TagAction
where
    Self: std::fmt::Display
        + std::fmt::Debug
        + Send
        + Sync
        + 'static
        + Clone
        + From<CatalogTagAction>
        + PartialEq,
{
}

impl TagAction for CatalogTagAction {}

// --------------------------- Errors ---------------------------

#[derive(Debug, PartialEq, Eq)]
pub struct AuthZCannotSeeTag {
    tag_definition_id: TagDefinitionId,
    /// Whether the resource was confirmed not to exist (for audit logging).
    /// The HTTP response is deliberately ambiguous, but the audit log is concrete.
    internal_resource_not_found: bool,
    internal_server_stack: Vec<String>,
}
impl AuthZCannotSeeTag {
    #[must_use]
    pub fn new(
        tag_definition_id: TagDefinitionId,
        resource_not_found: bool,
        error_stack: Vec<String>,
    ) -> Self {
        Self {
            tag_definition_id,
            internal_resource_not_found: resource_not_found,
            internal_server_stack: error_stack,
        }
    }
    #[must_use]
    pub fn new_not_found(tag_definition_id: TagDefinitionId) -> Self {
        Self::new(tag_definition_id, true, vec![])
    }
    #[must_use]
    pub fn new_forbidden(tag_definition_id: TagDefinitionId) -> Self {
        Self::new(tag_definition_id, false, vec![])
    }
}
impl AuthorizationFailureSource for AuthZCannotSeeTag {
    fn into_error_model(self) -> ErrorModel {
        let AuthZCannotSeeTag {
            tag_definition_id,
            internal_resource_not_found: _,
            internal_server_stack,
        } = self;
        TagDefinitionIdNotFound::new(tag_definition_id)
            .append_detail("Tag not found or access denied")
            .append_details(internal_server_stack)
            .into()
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
pub struct AuthZTagActionForbidden {
    tag_definition_id: TagDefinitionId,
    action: String,
}
impl AuthZTagActionForbidden {
    #[must_use]
    pub fn new(tag_definition_id: TagDefinitionId, action: &impl TagAction) -> Self {
        Self {
            tag_definition_id,
            action: action.to_string(),
        }
    }
}
impl AuthorizationFailureSource for AuthZTagActionForbidden {
    fn into_error_model(self) -> ErrorModel {
        let AuthZTagActionForbidden {
            tag_definition_id,
            action,
        } = self;
        ErrorModel::forbidden(
            format!("Tag action `{action}` forbidden on tag definition `{tag_definition_id}`"),
            "TagActionForbidden",
            None,
        )
    }
    fn to_failure_reason(&self) -> AuthorizationFailureReason {
        AuthorizationFailureReason::ActionForbidden
    }
}

// --------------------------- Return Error type ---------------------------
#[derive(Debug, derive_more::From)]
pub enum RequireTagActionError {
    AuthZTagActionForbidden(AuthZTagActionForbidden),
    AuthorizationBackendUnavailable(AuthorizationBackendUnavailable),
    CannotInspectPermissions(CannotInspectPermissions),
    AuthorizationCountMismatch(AuthorizationCountMismatch),
    AuthorizationInternalError(AuthorizationInternalError),
    AuthorizerValidationFailed(AuthzBadRequest),
    // Hide the existence of the tag definition.
    AuthZCannotSeeTag(AuthZCannotSeeTag),
    // Propagated directly.
    CatalogBackendError(CatalogBackendError),
}
impl From<BackendUnavailableOrCountMismatch> for RequireTagActionError {
    fn from(err: BackendUnavailableOrCountMismatch) -> Self {
        match err {
            BackendUnavailableOrCountMismatch::AuthorizationBackendUnavailable(e) => e.into(),
            BackendUnavailableOrCountMismatch::AuthorizationCountMismatch(e) => e.into(),
        }
    }
}
impl From<IsAllowedActionError> for RequireTagActionError {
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
delegate_authorization_failure_source!(RequireTagActionError => {
    AuthZTagActionForbidden,
    AuthorizationBackendUnavailable,
    CannotInspectPermissions,
    AuthorizationCountMismatch,
    AuthorizationInternalError,
    AuthZCannotSeeTag,
    CatalogBackendError,
    AuthorizerValidationFailed
});

#[async_trait::async_trait]
pub trait AuthZTagOps: Authorizer {
    /// Fold the catalog get-result into the loaded definition, hiding non-existence
    /// (and cross-project absence) behind a not-found.
    fn require_tag_presence(
        &self,
        tag_definition_id: TagDefinitionId,
        tag: Result<Option<TagDefinition>, CatalogBackendError>,
    ) -> Result<TagDefinition, RequireTagActionError> {
        let tag = tag?;
        tag.ok_or_else(|| AuthZCannotSeeTag::new_not_found(tag_definition_id).into())
    }

    async fn is_allowed_tag_action(
        &self,
        deciding: &DecidingRequest<'_>,
        for_user: Option<&UserOrRole>,
        tag: &TagDefinition,
        action: impl Into<AskedAction<Self::TagAction>> + Send + Clone + Sync,
    ) -> Result<MustUse<bool>, IsAllowedActionError> {
        let [decision] = self
            .are_allowed_tag_actions_arr(deciding, for_user, &[(tag, action)])
            .await?
            .into_inner();
        Ok(decision.into())
    }

    async fn are_allowed_tag_actions_vec<
        A: Into<AskedAction<Self::TagAction>> + Send + Clone + Sync,
    >(
        &self,
        deciding: &DecidingRequest<'_>,
        for_user: Option<&UserOrRole>,
        tags_with_actions: &[(&TagDefinition, A)],
    ) -> Result<MustUse<Vec<AuthorizationDecision>>, IsAllowedActionError> {
        let actions: Vec<ActionToDecide<&TagDefinition, Self::TagAction>> = tags_with_actions
            .iter()
            .map(|(tag, action)| {
                let asked: AskedAction<Self::TagAction> = action.clone().into();
                let question = deciding.question(&asked, || tag_entity(tag.tag_definition_id));
                ActionToDecide {
                    object: *tag,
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
                name: "tag",
                id: |tag: &&TagDefinition| tag.tag_definition_id.to_string(),
            },
            actions,
            |undecided, principal| {
                Box::pin(async move {
                    self.are_allowed_tag_actions_impl(deciding, principal.user.as_ref(), &undecided)
                        .await
                })
            },
        )
        .await
        .map(MustUse::from)
    }

    async fn are_allowed_tag_actions_arr<
        const N: usize,
        A: Into<AskedAction<Self::TagAction>> + Send + Clone + Sync,
    >(
        &self,
        deciding: &DecidingRequest<'_>,
        for_user: Option<&UserOrRole>,
        tags_with_actions: &[(&TagDefinition, A); N],
    ) -> Result<MustUse<[bool; N]>, IsAllowedActionError> {
        let result = self
            .are_allowed_tag_actions_vec(deciding, for_user, tags_with_actions)
            .await?
            .into_allowed();
        let n_returned = result.len();
        let arr: [bool; N] = result
            .try_into()
            .map_err(|_| AuthorizationCountMismatch::new(N, n_returned, "tag"))?;
        Ok(MustUse::from(arr))
    }

    /// Fold presence, then authorize `action` on the loaded definition.
    async fn require_tag_action(
        &self,
        deciding: &DecidingRequest<'_>,
        tag_definition_id: TagDefinitionId,
        tag: Result<Option<TagDefinition>, CatalogBackendError>,
        action: impl Into<AskedAction<Self::TagAction>> + Send,
    ) -> Result<TagDefinition, RequireTagActionError> {
        let tag = match self.require_tag_presence(tag_definition_id, tag) {
            Ok(tag) => tag,
            Err(error) => return Err(error),
        };
        let asked: AskedAction<Self::TagAction> = action.into();
        let action = asked.action.clone();
        let decisions = self
            .are_allowed_tag_actions_vec(deciding, None, &[(&tag, asked)])
            .await;
        require_answer(decisions, || {
            AuthZTagActionForbidden::new(tag.tag_definition_id, &action).into()
        })
        .map(|()| tag)
    }
}

impl<T> AuthZTagOps for T where T: Authorizer {}

/// The entity a record names for a tag.
pub(crate) fn tag_entity(tag_definition_id: TagDefinitionId) -> EntityDescriptor {
    EntityDescriptor::new(EntityType::Tag).field(EntityField::TagDefinitionId, &tag_definition_id)
}
