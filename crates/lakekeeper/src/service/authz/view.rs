use std::collections::HashMap;

use iceberg_ext::catalog::rest::ErrorModel;

use crate::{
    WarehouseId,
    api::RequestMetadata,
    service::{
        AuthZViewInfo, CatalogBackendError, GetTabularInfoError, InternalParseLocationError,
        InvalidNamespaceIdentifier, NamespaceHierarchy, NamespaceId, NamespaceWithParent,
        ResolvedWarehouse, SerializationError, TabularNotFound, UnexpectedTabularInResponse,
        ViewIdentOrId, ViewInfo,
        authz::{
            ActionOnView, AuthZError, AuthorizationBackendUnavailable, AuthorizationCountMismatch,
            AuthorizationDecision, AuthorizationInternalError, Authorizer, AuthzBadRequest,
            BackendUnavailableOrCountMismatch, CannotInspectPermissions, CatalogViewAction,
            IsAllowedActionError, MustUse, UserOrRole,
            access_check::ActingPrincipal,
            load_chain::decide_load_chain,
            tabular::{
                ViewKind, are_allowed_actions_in_batch, are_allowed_tabular_actions,
                require_actions_on_tabular,
            },
        },
        events::{
            AuthorizationFailureReason, AuthorizationFailureSource, context::EntityType,
            delegate_authorization_failure_source,
        },
        requested_objects::{
            AwaitingAuthorization, LoadChain, MissingObject, ObjectBatchDecisionScope,
            ViewDecisionScope,
        },
    },
};

pub trait ViewAction
where
    Self: std::fmt::Display
        + std::fmt::Debug
        + Send
        + Sync
        + 'static
        + Clone
        + PartialEq
        + Eq
        + From<CatalogViewAction>,
{
    /// Whether this action executes the view (producing rows) as opposed to
    /// inspecting its metadata or performing a catalog operation on it.
    /// Mirrors [`super::table::TableAction::is_data_plane`] for tables and
    /// lets policies that treat the data and control planes differently
    /// react accordingly (for example, the [`InstanceAdminAuthorizer`]
    /// bypass carve-out).
    ///
    /// [`InstanceAdminAuthorizer`]: crate::service::authz::instance_admin::InstanceAdminAuthorizer
    fn is_data_plane(&self) -> bool;

    /// Whether this action reads the view's grants, which also makes the view visible.
    fn reads_grants(&self) -> bool {
        *self == CatalogViewAction::ReadGrants.into()
    }
}

impl ViewAction for CatalogViewAction {
    fn is_data_plane(&self) -> bool {
        matches!(self, Self::Select)
    }
}

// ------------------ Cannot See Error ------------------
#[derive(Debug, PartialEq, Eq)]
pub struct AuthZCannotSeeView {
    warehouse_id: WarehouseId,
    view: ViewIdentOrId,
    /// Whether the resource was confirmed not to exist (for audit logging)
    /// HTTP response is deliberately ambiguous, but audit log should be concrete
    internal_resource_not_found: bool,
    /// Set when the view was accessed via a DEFINER referenced-by chain
    is_delegated_execution: Option<bool>,
    /// The type of the missing parent, if the view itself was not reached.
    failure_entity_type: Option<EntityType>,
}
impl AuthZCannotSeeView {
    #[must_use]
    pub fn new(
        warehouse_id: WarehouseId,
        view: impl Into<ViewIdentOrId>,
        resource_not_found: bool,
    ) -> Self {
        Self {
            warehouse_id,
            view: view.into(),
            internal_resource_not_found: resource_not_found,
            is_delegated_execution: None,
            failure_entity_type: None,
        }
    }

    #[must_use]
    pub fn new_not_found(warehouse_id: WarehouseId, view: impl Into<ViewIdentOrId>) -> Self {
        Self::new(warehouse_id, view, true)
    }

    #[must_use]
    pub fn new_forbidden(warehouse_id: WarehouseId, view: impl Into<ViewIdentOrId>) -> Self {
        Self::new(warehouse_id, view, false)
    }

    #[must_use]
    pub fn with_delegated_execution(mut self, is_delegated: bool) -> Self {
        self.is_delegated_execution = Some(is_delegated);
        self
    }

    /// "Not found" for a view that is missing, or whose warehouse or namespace is
    /// missing. The record names the missing parent.
    #[must_use]
    pub fn new_missing(missing: MissingObject<ViewIdentOrId>) -> Self {
        let failure_entity_type = missing.missing_parent();
        let resource_not_found = !missing.is_hidden();
        Self {
            failure_entity_type,
            ..Self::new(
                missing.warehouse_id(),
                missing.into_requested(),
                resource_not_found,
            )
        }
    }
}
impl AuthorizationFailureSource for AuthZCannotSeeView {
    fn into_error_model(self) -> ErrorModel {
        let AuthZCannotSeeView {
            warehouse_id,
            view,
            internal_resource_not_found: _,
            is_delegated_execution,
            failure_entity_type: _,
        } = self;
        let mut err = TabularNotFound::new(warehouse_id, view);
        if is_delegated_execution == Some(true) {
            err = err
                .append_detail("Access denied during delegated execution via DEFINER view chain");
        }
        err.into()
    }

    fn failure_entity_type(&self) -> Option<EntityType> {
        self.failure_entity_type
    }

    fn to_failure_reason(&self) -> AuthorizationFailureReason {
        if self.internal_resource_not_found {
            AuthorizationFailureReason::ResourceNotFound
        } else {
            AuthorizationFailureReason::CannotSeeResource
        }
    }
}
// ------------------ Action Forbidden Error ------------------
#[derive(Debug, PartialEq, Eq)]
pub struct AuthZViewActionForbidden {
    warehouse_id: WarehouseId,
    view: ViewIdentOrId,
    action: String,
}
impl AuthZViewActionForbidden {
    #[must_use]
    pub fn new(
        warehouse_id: WarehouseId,
        view: impl Into<ViewIdentOrId>,
        action: &impl ViewAction,
    ) -> Self {
        Self {
            warehouse_id,
            view: view.into(),
            action: action.to_string(),
        }
    }
}
impl AuthorizationFailureSource for AuthZViewActionForbidden {
    fn into_error_model(self) -> ErrorModel {
        let AuthZViewActionForbidden {
            warehouse_id,
            view,
            action,
        } = self;
        ErrorModel::forbidden(
            format!(
                "View action `{action}` forbidden on view {view} in warehouse `{warehouse_id}`"
            ),
            "ViewActionForbidden",
            None,
        )
    }
    fn to_failure_reason(&self) -> AuthorizationFailureReason {
        AuthorizationFailureReason::ActionForbidden
    }
}

#[derive(Debug, derive_more::From)]
pub enum RequireViewActionError {
    AuthZViewActionForbidden(AuthZViewActionForbidden),
    AuthorizationBackendUnavailable(AuthorizationBackendUnavailable),
    AuthorizationCountMismatch(AuthorizationCountMismatch),
    AuthorizationInternalError(AuthorizationInternalError),
    CannotInspectPermissions(CannotInspectPermissions),
    AuthorizerValidationFailed(AuthzBadRequest),
    // Hide the existence of the view
    AuthZCannotSeeView(AuthZCannotSeeView),
    // Propagated directly
    CatalogBackendError(CatalogBackendError),
    InvalidNamespaceIdentifier(InvalidNamespaceIdentifier),
    SerializationError(SerializationError),
    UnexpectedTabularInResponse(UnexpectedTabularInResponse),
    InternalParseLocationError(InternalParseLocationError),
}

impl From<BackendUnavailableOrCountMismatch> for RequireViewActionError {
    fn from(err: BackendUnavailableOrCountMismatch) -> Self {
        match err {
            BackendUnavailableOrCountMismatch::AuthorizationBackendUnavailable(e) => e.into(),
            BackendUnavailableOrCountMismatch::AuthorizationCountMismatch(e) => e.into(),
        }
    }
}
impl From<IsAllowedActionError> for RequireViewActionError {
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
impl From<GetTabularInfoError> for RequireViewActionError {
    fn from(err: GetTabularInfoError) -> Self {
        match err {
            GetTabularInfoError::CatalogBackendError(e) => e.into(),
            GetTabularInfoError::InvalidNamespaceIdentifier(e) => e.into(),
            GetTabularInfoError::SerializationError(e) => e.into(),
            GetTabularInfoError::UnexpectedTabularInResponse(e) => e.into(),
            GetTabularInfoError::InternalParseLocationError(e) => e.into(),
        }
    }
}
delegate_authorization_failure_source!(RequireViewActionError => {
    AuthZViewActionForbidden,
    AuthorizationBackendUnavailable,
    AuthorizationCountMismatch,
    AuthorizationInternalError,
    CannotInspectPermissions,
    AuthZCannotSeeView,
    CatalogBackendError,
    InvalidNamespaceIdentifier,
    SerializationError,
    UnexpectedTabularInResponse,
    InternalParseLocationError,
    AuthorizerValidationFailed
});

#[async_trait::async_trait]
pub trait AuthZViewOps: Authorizer {
    /// Decides a load of a view through `chain`: the view's scope. The first refused view of
    /// the chain answers "view not found"; a missing entry, or a view the principal cannot
    /// see, answers "not found".
    async fn require_view_load(
        &self,
        metadata: &RequestMetadata,
        chain: AwaitingAuthorization<LoadChain>,
    ) -> Result<ViewDecisionScope, AuthZError> {
        decide_load_chain::<ViewKind, Self, ViewInfo>(self, metadata, chain)
            .await
            .map(|(view, ())| view)
    }

    /// Decides, for the caller, `action` on each of `views`, all of them in the warehouse of
    /// `batch`, such as the views of a page of a listing: one call of the authorizer. A view
    /// whose namespace is not in `batch` is refused.
    async fn are_allowed_view_actions_in_batch<T: AuthZViewInfo>(
        &self,
        metadata: &RequestMetadata,
        batch: &ObjectBatchDecisionScope,
        views: &[T],
        action: impl Into<Self::ViewAction> + Send,
    ) -> Result<MustUse<Vec<bool>>, IsAllowedActionError> {
        let action = action.into();
        let views: Vec<_> = views.iter().map(|view| (view, action.clone())).collect();
        are_allowed_actions_in_batch::<ViewKind, Self, T>(self, metadata, batch, &views)
            .await
            .map(MustUse::from)
    }

    /// Requires `action` on the view, and in the same call whether the caller can see it. A
    /// refusal names the view as the request named it.
    async fn require_view_action(
        &self,
        metadata: &RequestMetadata,
        view: AwaitingAuthorization<ViewDecisionScope>,
        action: impl Into<Self::ViewAction> + Send,
    ) -> Result<ViewDecisionScope, RequireViewActionError> {
        require_actions_on_tabular::<ViewKind, Self, ViewInfo>(
            self,
            metadata,
            view,
            &[action.into()],
        )
        .await
    }

    async fn is_allowed_view_action(
        &self,
        metadata: &RequestMetadata,
        for_user: Option<&UserOrRole>,
        warehouse: &ResolvedWarehouse,
        namespace: &NamespaceHierarchy,
        view: &impl AuthZViewInfo,
        action: impl Into<Self::ViewAction> + Send,
    ) -> Result<MustUse<bool>, IsAllowedActionError> {
        let action = ActionOnView {
            info: view,
            action: action.into(),
            user: for_user,
            is_delegated_execution: false,
        };
        let decisions = self
            .are_allowed_view_actions_vec(
                metadata,
                warehouse,
                &namespace.parents_by_id(),
                &[(&namespace.namespace, action)],
            )
            .await?
            .into_allowed();
        let [decision] = decisions[..] else {
            unreachable!("a batch of one action has one decision");
        };
        Ok(decision.into())
    }

    async fn are_allowed_view_actions_vec<A: ViewAction + Into<Self::ViewAction> + Send + Sync>(
        &self,
        metadata: &RequestMetadata,
        warehouse: &ResolvedWarehouse,
        parent_namespaces: &HashMap<NamespaceId, NamespaceWithParent>,
        actions: &[(
            &NamespaceWithParent,
            ActionOnView<'_, '_, impl AuthZViewInfo, A>,
        )],
    ) -> Result<MustUse<Vec<AuthorizationDecision>>, IsAllowedActionError> {
        let actions = actions
            .iter()
            .map(|(namespace, action)| {
                let principal = ActingPrincipal {
                    user: action.user.cloned(),
                    is_delegated_execution: action.is_delegated_execution,
                };
                (
                    *namespace,
                    action.info,
                    action.action.clone().into(),
                    principal,
                )
            })
            .collect();
        are_allowed_tabular_actions::<ViewKind, Self, _>(
            self,
            metadata,
            warehouse,
            parent_namespaces,
            actions,
        )
        .await
        .map(MustUse::from)
    }
}

impl<T> AuthZViewOps for T where T: Authorizer {}

/// Whether the caller, or `owner` checked as the view of `view` will run, as in a DEFINER
/// chain, may switch the view's security mode.
///
/// # Errors
/// The authorizer's error.
pub(crate) async fn may_change_security_mode<A: Authorizer>(
    authorizer: &A,
    metadata: &RequestMetadata,
    view: &ViewDecisionScope,
    owner: Option<&UserOrRole>,
) -> Result<bool, IsAllowedActionError> {
    let principal = ActingPrincipal {
        user: owner.cloned(),
        is_delegated_execution: owner.is_some(),
    };
    let decisions = are_allowed_tabular_actions::<ViewKind, A, ViewInfo>(
        authorizer,
        metadata,
        view.warehouse(),
        &view.parent_namespaces(),
        vec![(
            &view.namespace().namespace,
            view.tabular(),
            CatalogViewAction::ChangeSecurityMode.into(),
            principal,
        )],
    )
    .await?;
    let [decision] = &decisions[..] else {
        unreachable!("a batch of one action has one decision");
    };
    Ok(decision.allowed)
}
