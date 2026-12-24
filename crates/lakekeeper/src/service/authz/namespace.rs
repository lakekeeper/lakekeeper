use std::{collections::HashMap, sync::Arc};

use http::StatusCode;
use iceberg_ext::catalog::rest::ErrorModel;

use crate::{
    WarehouseId,
    api::RequestMetadata,
    service::{
        AuthZNamespaceInfo, CatalogBackendError, CatalogGetNamespaceError,
        InvalidNamespaceIdentifier, NamespaceId, NamespaceIdentOrId, NamespaceNotFound,
        NamespaceWithParent, ResolvedWarehouse, SerializationError,
        authz::{
            AuthZError, AuthorizationBackendUnavailable, AuthorizationCountMismatch,
            AuthorizationDecision, AuthorizationInternalError, Authorizer, AuthzBadRequest,
            AuthzWarehouseOps, BackendUnavailableOrCountMismatch, CannotInspectPermissions,
            CatalogNamespaceAction, CatalogWarehouseAction, IsAllowedActionError, MustUse,
            UserOrRole,
            access_check::{AccessCheckFacts, ActingPrincipal, are_allowed_actions},
            decided_together,
            hiding_rules::{ObjectAccessOutcome, ReadsGrants, conclude_require, require_asks},
        },
        events::{
            AuthorizationFailureReason, AuthorizationFailureSource, DecidedAuthorization,
            context::EntityType, delegate_authorization_failure_source,
        },
        requested_objects::{
            AwaitingAuthorization, FoundOrMissing, MissingObject, NamespaceDecisionScope,
            ObjectBatchDecisionScope, TagsOfRequestedObjects, namespace_tag_targets,
            require_decision_tags,
        },
    },
};

/// The action a principal needs to see a namespace.
pub(super) const CAN_SEE_PERMISSION: CatalogNamespaceAction = CatalogNamespaceAction::GetMetadata;

pub trait NamespaceAction
where
    Self: std::fmt::Display
        + std::fmt::Debug
        + Send
        + Sync
        + 'static
        + Clone
        + PartialEq
        + Eq
        + From<CatalogNamespaceAction>
        + ReadsGrants,
{
}

impl NamespaceAction for CatalogNamespaceAction {}

impl ReadsGrants for CatalogNamespaceAction {
    fn reads_grants(&self) -> bool {
        matches!(self, Self::ReadGrants | Self::ReadSubtreeGrants { .. })
    }
}

#[derive(Debug, PartialEq, Eq)]
pub struct AuthZCannotSeeNamespace {
    warehouse_id: WarehouseId,
    namespace: NamespaceIdentOrId,
    /// Whether the resource was confirmed not to exist (for audit logging)
    /// HTTP response is deliberately ambiguous, but audit log should be concrete
    internal_resource_not_found: bool,
    internal_error_stack: Vec<String>,
    /// The type of the entity above the namespace that failed, if the namespace did not.
    failure_entity_type: Option<EntityType>,
}
impl AuthZCannotSeeNamespace {
    #[must_use]
    pub fn new(
        warehouse_id: WarehouseId,
        namespace: impl Into<NamespaceIdentOrId>,
        resource_not_found: bool,
        error_stack: Vec<String>,
    ) -> Self {
        Self {
            warehouse_id,
            namespace: namespace.into(),
            internal_resource_not_found: resource_not_found,
            internal_error_stack: error_stack,
            failure_entity_type: None,
        }
    }

    #[must_use]
    pub fn new_not_found(
        warehouse_id: WarehouseId,
        namespace: impl Into<NamespaceIdentOrId>,
    ) -> Self {
        Self::new(warehouse_id, namespace, true, vec![])
    }

    /// "Not found" for a namespace that is missing, or whose warehouse is missing. The
    /// record names the missing warehouse.
    #[must_use]
    pub fn new_missing(missing: MissingObject<NamespaceIdentOrId>) -> Self {
        let failure_entity_type = missing.missing_parent();
        let resource_not_found = !missing.is_hidden();
        Self {
            failure_entity_type,
            ..Self::new(
                missing.warehouse_id(),
                missing.into_requested(),
                resource_not_found,
                vec![],
            )
        }
    }

    #[must_use]
    pub fn new_forbidden(
        warehouse_id: WarehouseId,
        namespace: impl Into<NamespaceIdentOrId>,
    ) -> Self {
        Self::new(warehouse_id, namespace, false, vec![])
    }
}
impl From<NamespaceNotFound> for AuthZCannotSeeNamespace {
    fn from(err: NamespaceNotFound) -> Self {
        let NamespaceNotFound {
            warehouse_id,
            namespace,
            stack,
        } = err;
        AuthZCannotSeeNamespace {
            warehouse_id,
            namespace,
            internal_resource_not_found: true, // Resource confirmed not to exist
            internal_error_stack: stack,
            failure_entity_type: None,
        }
    }
}
impl AuthorizationFailureSource for AuthZCannotSeeNamespace {
    fn to_failure_reason(&self) -> AuthorizationFailureReason {
        if self.internal_resource_not_found {
            AuthorizationFailureReason::ResourceNotFound
        } else {
            AuthorizationFailureReason::CannotSeeResource
        }
    }

    fn failure_entity_type(&self) -> Option<EntityType> {
        self.failure_entity_type
    }

    fn into_error_model(self) -> ErrorModel {
        let AuthZCannotSeeNamespace {
            warehouse_id,
            namespace,
            internal_resource_not_found: _,
            internal_error_stack: internal_server_stack,
            failure_entity_type: _,
        } = self;
        NamespaceNotFound::new(warehouse_id, namespace)
            .append_detail("Namespace not found or access denied")
            .append_details(internal_server_stack)
            .into()
    }
}

#[derive(Debug, PartialEq, Eq)]
pub struct AuthZCannotSeeAnonymousNamespace {
    warehouse_id: WarehouseId,
    /// Whether the resource was confirmed not to exist (for audit logging)
    /// HTTP response is deliberately ambiguous, but audit log should be concrete
    internal_resource_not_found: bool,
    internal_error_stack: Vec<String>,
}
impl AuthZCannotSeeAnonymousNamespace {
    #[must_use]
    pub fn new(
        warehouse_id: WarehouseId,
        resource_not_found: bool,
        error_stack: Vec<String>,
    ) -> Self {
        Self {
            warehouse_id,
            internal_resource_not_found: resource_not_found,
            internal_error_stack: error_stack,
        }
    }
    #[must_use]
    pub fn new_not_found(warehouse_id: WarehouseId) -> Self {
        Self::new(warehouse_id, true, vec![])
    }

    #[must_use]
    pub fn new_forbidden(warehouse_id: WarehouseId) -> Self {
        Self::new(warehouse_id, false, vec![])
    }
}
impl AuthorizationFailureSource for AuthZCannotSeeAnonymousNamespace {
    fn to_failure_reason(&self) -> AuthorizationFailureReason {
        if self.internal_resource_not_found {
            AuthorizationFailureReason::ResourceNotFound
        } else {
            AuthorizationFailureReason::CannotSeeResource
        }
    }

    fn into_error_model(self) -> ErrorModel {
        let AuthZCannotSeeAnonymousNamespace {
            internal_resource_not_found: _,
            internal_error_stack: internal_server_stack,
            ..
        } = self;
        ErrorModel::builder()
            .r#type("NoSuchNamespaceException")
            .code(StatusCode::NOT_FOUND.as_u16())
            .message("Namespace not found or access denied")
            .stack(internal_server_stack)
            .build()
    }
}

/// The caller may not act on the namespace named by its id alone. The message names the
/// namespace id and the context-free action name, and nothing else.
#[derive(Debug, PartialEq, Eq)]
pub struct AuthZNamespaceActionForbiddenById {
    namespace_id: NamespaceId,
    action: String,
}
impl AuthZNamespaceActionForbiddenById {
    #[must_use]
    pub fn new(namespace_id: NamespaceId, action: &CatalogNamespaceAction) -> Self {
        Self {
            namespace_id,
            action: action.as_str().to_string(),
        }
    }
}
impl AuthorizationFailureSource for AuthZNamespaceActionForbiddenById {
    fn to_failure_reason(&self) -> AuthorizationFailureReason {
        AuthorizationFailureReason::ActionForbidden
    }
    fn into_error_model(self) -> ErrorModel {
        let AuthZNamespaceActionForbiddenById {
            namespace_id,
            action,
        } = self;
        ErrorModel::forbidden(
            format!("Namespace action `{action}` forbidden on namespace `{namespace_id}`"),
            "NamespaceActionForbidden",
            None,
        )
    }
}

#[derive(Debug, PartialEq, Eq)]
pub struct AuthZNamespaceActionForbidden {
    warehouse_id: WarehouseId,
    namespace: NamespaceIdentOrId,
    action: String,
}
impl AuthZNamespaceActionForbidden {
    #[must_use]
    pub fn new(
        warehouse_id: WarehouseId,
        namespace: impl Into<NamespaceIdentOrId>,
        action: &impl NamespaceAction,
    ) -> Self {
        Self {
            warehouse_id,
            namespace: namespace.into(),
            action: action.to_string(),
        }
    }
}

impl AuthorizationFailureSource for AuthZNamespaceActionForbidden {
    fn to_failure_reason(&self) -> AuthorizationFailureReason {
        AuthorizationFailureReason::ActionForbidden
    }
    fn into_error_model(self) -> ErrorModel {
        let AuthZNamespaceActionForbidden {
            warehouse_id,
            namespace,
            action,
        } = self;
        ErrorModel::forbidden(
            format!(
                "Namespace action `{action}` forbidden on namespace with {namespace} in warehouse `{warehouse_id}`"
            ),
            "NamespaceActionForbidden",
            None,
        )
    }
}

#[derive(Debug, derive_more::From)]
pub enum RequireNamespaceActionError {
    AuthZNamespaceActionForbidden(AuthZNamespaceActionForbidden),
    AuthorizationBackendUnavailable(AuthorizationBackendUnavailable),
    AuthorizationCountMismatch(AuthorizationCountMismatch),
    AuthorizationInternalError(AuthorizationInternalError),
    CannotInspectPermissions(CannotInspectPermissions),
    AuthorizerValidationFailed(AuthzBadRequest),
    // Hide the existence of the namespace
    AuthZCannotSeeNamespace(AuthZCannotSeeNamespace),
    AuthZCannotSeeAnonymousNamespace(AuthZCannotSeeAnonymousNamespace),
    // Propagated directly
    CatalogBackendError(CatalogBackendError),
    InvalidNamespaceIdentifier(InvalidNamespaceIdentifier),
    SerializationError(SerializationError),
}
impl From<IsAllowedActionError> for RequireNamespaceActionError {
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
impl From<BackendUnavailableOrCountMismatch> for RequireNamespaceActionError {
    fn from(err: BackendUnavailableOrCountMismatch) -> Self {
        match err {
            BackendUnavailableOrCountMismatch::AuthorizationBackendUnavailable(e) => e.into(),
            BackendUnavailableOrCountMismatch::AuthorizationCountMismatch(e) => e.into(),
        }
    }
}
impl From<CatalogGetNamespaceError> for RequireNamespaceActionError {
    fn from(err: CatalogGetNamespaceError) -> Self {
        match err {
            CatalogGetNamespaceError::CatalogBackendError(e) => e.into(),
            CatalogGetNamespaceError::InvalidNamespaceIdentifier(e) => e.into(),
            CatalogGetNamespaceError::SerializationError(e) => e.into(),
        }
    }
}
delegate_authorization_failure_source!(RequireNamespaceActionError => {
    AuthZCannotSeeNamespace,
    AuthZCannotSeeAnonymousNamespace,
    AuthZNamespaceActionForbidden,
    AuthorizationBackendUnavailable,
    AuthorizerValidationFailed,
    CannotInspectPermissions,
    AuthorizationCountMismatch,
    AuthorizationInternalError,
    CatalogBackendError,
    InvalidNamespaceIdentifier,
    SerializationError,
});

#[async_trait::async_trait]
pub trait AuthzNamespaceOps: Authorizer {
    async fn require_namespace_action(
        &self,
        metadata: &RequestMetadata,
        namespace: AwaitingAuthorization<NamespaceDecisionScope>,
        action: impl Into<Self::NamespaceAction> + Send,
    ) -> Result<NamespaceDecisionScope, RequireNamespaceActionError> {
        let action: Self::NamespaceAction = action.into();
        self.require_namespace_actions(metadata, namespace, &[action])
            .await
    }

    /// Requires every one of `actions` on the namespace, and in the same call whether the
    /// caller can see it. A refusal names the first refused action in the order given, and
    /// names the namespace as the request named it.
    async fn require_namespace_actions<A: Into<Self::NamespaceAction> + Clone + Send + Sync>(
        &self,
        metadata: &RequestMetadata,
        namespace: AwaitingAuthorization<NamespaceDecisionScope>,
        actions: &[A],
    ) -> Result<NamespaceDecisionScope, RequireNamespaceActionError> {
        let scope = namespace.open_or(AuthZCannotSeeNamespace::new_missing)?;
        let actions: Vec<Self::NamespaceAction> = actions.iter().cloned().map(Into::into).collect();
        let can_see: Self::NamespaceAction = CAN_SEE_PERMISSION.into();
        let can_see_is_required = actions.contains(&can_see);
        let asked = require_asks(&can_see, &actions);
        let namespace = &scope.namespace().namespace;
        let checks: Vec<(&NamespaceWithParent, Self::NamespaceAction)> = asked
            .iter()
            .map(|action| (namespace, action.clone()))
            .collect();
        let allowed = are_allowed_actions_on_namespaces(
            self,
            metadata,
            None,
            scope.warehouse(),
            &scope.parent_namespaces(),
            &checks,
            scope.tags(),
        )
        .await?
        .into_allowed();
        let warehouse_id = scope.warehouse().warehouse_id;
        match conclude_require(asked.into_iter().zip(allowed), can_see_is_required) {
            ObjectAccessOutcome::Allowed => Ok(scope),
            ObjectAccessOutcome::Forbidden(action) => Err(AuthZNamespaceActionForbidden::new(
                warehouse_id,
                scope.requested().clone(),
                &action,
            )
            .into()),
            ObjectAccessOutcome::Hidden => Err(AuthZCannotSeeNamespace::new_forbidden(
                warehouse_id,
                scope.requested().clone(),
            )
            .into()),
        }
    }

    /// Decides each of `actions` on the namespace for `for_user`, or for the caller if `None`,
    /// and requires none of them.
    async fn are_allowed_namespace_actions_arr<
        const N: usize,
        A: Into<Self::NamespaceAction> + Send,
    >(
        &self,
        metadata: &RequestMetadata,
        for_user: Option<&UserOrRole>,
        namespace: &NamespaceDecisionScope,
        actions: [A; N],
    ) -> Result<MustUse<[bool; N]>, IsAllowedActionError> {
        let info = &namespace.namespace().namespace;
        let checks: Vec<(&NamespaceWithParent, Self::NamespaceAction)> = actions
            .into_iter()
            .map(|action| (info, action.into()))
            .collect();
        let allowed = are_allowed_actions_on_namespaces(
            self,
            metadata,
            for_user,
            namespace.warehouse(),
            &namespace.parent_namespaces(),
            &checks,
            namespace.tags(),
        )
        .await?
        .into_allowed();
        let n_returned = allowed.len();
        let allowed: [bool; N] = allowed
            .try_into()
            .map_err(|_| AuthorizationCountMismatch::new(N, n_returned, "namespace"))?;
        Ok(MustUse::from(allowed))
    }

    /// Decides, for the caller, `action` on each of `namespaces`, all of them in the warehouse
    /// of `batch`, such as the namespaces of a page of a listing: one call of the authorizer. A
    /// namespace that is not in `batch` is refused.
    async fn are_allowed_namespace_actions_in_batch<T: AuthZNamespaceInfo>(
        &self,
        metadata: &RequestMetadata,
        batch: &ObjectBatchDecisionScope,
        namespaces: &[T],
        action: impl Into<Self::NamespaceAction> + Send,
    ) -> Result<MustUse<Vec<AuthorizationDecision>>, IsAllowedActionError> {
        let action: Self::NamespaceAction = action.into();
        let in_batch = |namespace: &T| batch.namespaces().contains_key(&namespace.namespace_id());
        let checks: Vec<(&T, Self::NamespaceAction)> = namespaces
            .iter()
            .filter(|namespace| in_batch(namespace))
            .map(|namespace| (namespace, action.clone()))
            .collect();
        let mut decided = are_allowed_actions_on_namespaces(
            self,
            metadata,
            None,
            batch.warehouse(),
            batch.namespaces(),
            &checks,
            batch.tags(),
        )
        .await?
        .into_inner()
        .into_iter();
        let decisions: Vec<AuthorizationDecision> = namespaces
            .iter()
            .map(|namespace| {
                let decision = in_batch(namespace).then(|| decided.next()).flatten();
                decision.unwrap_or_else(AuthorizationDecision::deny)
            })
            .collect();
        Ok(MustUse::from(decisions))
    }
}

impl<T> AuthzNamespaceOps for T where T: Authorizer {}

/// The authorizer's decision on each action of `actions` on its namespace, all of them in
/// `warehouse`, for `for_user`, or for the caller if `None`, in order. Handlers decide on
/// decision scopes, through the methods of [`AuthzNamespaceOps`].
pub(super) async fn are_allowed_actions_on_namespaces<
    Z: Authorizer,
    A: Into<Z::NamespaceAction> + Send + Clone + Sync,
>(
    authorizer: &Z,
    metadata: &RequestMetadata,
    for_user: Option<&UserOrRole>,
    warehouse: &ResolvedWarehouse,
    parent_namespaces: &HashMap<NamespaceId, NamespaceWithParent>,
    actions: &[(&impl AuthZNamespaceInfo, A)],
    tags: &TagsOfRequestedObjects,
) -> Result<MustUse<Vec<AuthorizationDecision>>, IsAllowedActionError> {
    let actions: Vec<((_, Z::NamespaceAction), _)> = actions
        .iter()
        .map(|(namespace, action)| {
            let facts = AccessCheckFacts {
                warehouse_id: Some(namespace.warehouse_id()),
                data_plane: false,
            };
            ((*namespace, action.clone().into()), facts)
        })
        .collect();
    are_allowed_actions(
        metadata,
        Some(warehouse.warehouse_id),
        ActingPrincipal::for_user(for_user),
        "namespace",
        actions,
        |undecided, principal| {
            Box::pin(async move {
                let targets = undecided.iter().flat_map(|(namespace, _)| {
                    namespace_tag_targets(warehouse.warehouse_id, *namespace, parent_namespaces)
                });
                require_decision_tags(authorizer, tags, targets)?;
                authorizer
                    .are_allowed_namespace_actions_impl(
                        metadata,
                        principal.user.as_ref(),
                        warehouse,
                        parent_namespaces,
                        &undecided,
                        tags,
                    )
                    .await
            })
        },
    )
    .await
    .map(MustUse::from)
}

/// Whether the caller may list everything in the namespace of `namespace`, for a listing that
/// a request narrows to that namespace. "Not found" for a missing namespace, or one the caller
/// may not see, is the outer error; the authorizer's error is the inner one.
pub(crate) async fn may_list_everything_in<A: Authorizer>(
    authorizer: &A,
    metadata: &RequestMetadata,
    namespace: AwaitingAuthorization<NamespaceDecisionScope>,
) -> Result<Result<bool, IsAllowedActionError>, AuthZCannotSeeNamespace> {
    let namespace = namespace.open_or(AuthZCannotSeeNamespace::new_missing)?;
    let allowed = authorizer
        .are_allowed_namespace_actions_arr(
            metadata,
            None,
            &namespace,
            [
                CatalogNamespaceAction::GetMetadata,
                CatalogNamespaceAction::ListEverything,
            ],
        )
        .await;
    let [can_see, can_list_everything] = match allowed {
        Ok(allowed) => allowed.into_inner(),
        Err(error) => return Ok(Err(error)),
    };
    if !can_see {
        let warehouse_id = namespace.warehouse().warehouse_id;
        let requested = namespace.requested().clone();
        return Err(AuthZCannotSeeNamespace::new_forbidden(
            warehouse_id,
            requested,
        ));
    }
    Ok(Ok(can_list_everything))
}

/// Decides the move of `namespace` under the name `name` into `parent`, or into the warehouse
/// root if `None`. Two calls of the authorizer run at the same time: `Move` on the namespace,
/// and `CreateNamespace` and `AcceptMovedNamespace` where it arrives.
///
/// Two checks at the destination, not one. `CreateNamespace` answers "may a child be added
/// here", the same question `create_namespace` asks. `AcceptMovedNamespace` answers "may a
/// namespace arrive here with its contents and their direct grants". An authorizer may require
/// grant authority for it; otherwise a namespace could be filled and granted under a permissive
/// parent and then moved into a `managed_access` subtree. The warehouse root gets the same two
/// checks, as `create_namespace` does: a `managed_access` warehouse is a destination whose
/// grants are meant to be controlled centrally too.
///
/// The `Move` it decides on has the parent's stored path and `name` as its destination.
/// `AcceptMovedNamespace` names the namespace's stored path. The errors answer as
/// [`decided_together`] orders them, the moved namespace first. A 403 prints the action with
/// its paths, so this order keeps it from printing the stored path of an end the caller may
/// not see.
///
/// A missing namespace answers before anything is asked. With a missing parent, only whether
/// the caller may see the namespace is asked, so that a namespace the caller may not see still
/// answers first. Neither decides on a `Move`: the `Err` is recorded under the action the
/// request named.
///
/// Returns the namespace, and the destination the move was decided on.
pub(crate) async fn require_namespace_move<A: Authorizer>(
    authorizer: &A,
    metadata: &RequestMetadata,
    namespace: AwaitingAuthorization<NamespaceDecisionScope>,
    parent: Option<AwaitingAuthorization<NamespaceDecisionScope>>,
    name: &str,
    force: bool,
) -> Result<
    DecidedAuthorization<
        CatalogNamespaceAction,
        (NamespaceDecisionScope, DecidedNamespaceDestination),
        AuthZError,
    >,
    AuthZError,
> {
    let namespace = namespace
        .open_or(AuthZCannotSeeNamespace::new_missing)
        .map_err(RequireNamespaceActionError::from)?;
    let parent = match parent.map(AwaitingAuthorization::open_for_decision) {
        None => None,
        Some(FoundOrMissing::Found(parent)) => Some(parent),
        Some(FoundOrMissing::Missing(missing)) => {
            let seen = authorizer
                .require_namespace_action(metadata, namespace.into(), CAN_SEE_PERMISSION)
                .await;
            let error = match seen {
                Ok(_) => AuthZCannotSeeNamespace::new_missing(missing).into(),
                Err(hidden) => hidden,
            };
            return Err(error.into());
        }
    };

    let parent_id = parent
        .as_ref()
        .map(|parent| parent.namespace().namespace_id());
    let mut destination = parent.as_ref().map_or_else(Vec::new, |parent| {
        parent.namespace().canonical_ident().as_ref().clone()
    });
    destination.push(name.to_string());
    let destination = Arc::new(destination);
    let decided_destination = DecidedNamespaceDestination {
        parent_id,
        path: Arc::clone(&destination),
    };
    let action = CatalogNamespaceAction::Move { destination, force };
    let source = Arc::new(namespace.namespace().canonical_ident().as_ref().clone());

    let arrival = async {
        if let Some(parent) = parent {
            let actions = [
                CatalogNamespaceAction::CreateNamespace {
                    name: Some(name.to_string()),
                    properties: Arc::default(),
                },
                CatalogNamespaceAction::AcceptMovedNamespace { source },
            ];
            let arrived = authorizer
                .require_namespace_actions(metadata, parent.into(), &actions)
                .await;
            return arrived.map(drop).map_err(AuthZError::from);
        }
        let actions = [
            CatalogWarehouseAction::CreateNamespace {
                name: Some(name.to_string()),
                properties: Arc::default(),
            },
            CatalogWarehouseAction::AcceptMovedNamespace { source },
        ];
        let warehouse = namespace.to_warehouse_scope().into();
        let arrived = authorizer
            .require_warehouse_actions(metadata, warehouse, &actions)
            .await;
        arrived.map(drop).map_err(AuthZError::from)
    };
    let (moved, arrived) = tokio::join!(
        authorizer.require_namespace_action(metadata, namespace.clone().into(), action.clone()),
        arrival,
    );
    let result = decided_together(moved.map_err(AuthZError::from), arrived)
        .map(|(namespace, ())| (namespace, decided_destination));
    Ok(DecidedAuthorization::new(action, result))
}

/// The destination a namespace move was decided on.
#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) struct DecidedNamespaceDestination {
    /// The destination's parent, `None` for the warehouse root.
    pub(crate) parent_id: Option<NamespaceId>,
    /// The destination's path: the parent's stored path and the new name.
    pub(crate) path: Arc<Vec<String>>,
}

#[cfg(test)]
mod tests {
    use std::sync::atomic::{AtomicUsize, Ordering};

    use AuthorizationFailureReason::{ActionForbidden, CannotSeeResource, ResourceNotFound};

    use super::*;
    use crate::service::{
        NamespaceHierarchy, NamespaceIdent, TagTarget, TagWithName, TagsToRead, UserId,
        authz::tests::HidingAuthorizer,
        requested_objects::{WarehouseDecisionScope, test_objects::answer},
    };

    fn caller() -> RequestMetadata {
        RequestMetadata::test_user(UserId::new_unchecked("test", "caller"))
    }

    #[tokio::test]
    async fn test_require_on_a_namespace_answers_for_each_outcome() {
        let warehouse_id = WarehouseId::new_random();
        let namespace_id = NamespaceId::new_random();
        let scope = || {
            NamespaceDecisionScope::new(
                Arc::new(ResolvedWarehouse::new_with_id(warehouse_id)),
                NamespaceHierarchy::new_with_id(warehouse_id, namespace_id),
                NamespaceIdentOrId::Id(namespace_id),
            )
        };

        // (case, hidden, blocked action, action, the answer; `None` if allowed)
        let cases = [
            (
                "allowed",
                false,
                None,
                CatalogNamespaceAction::ListTables,
                None,
            ),
            (
                "hidden",
                true,
                None,
                CatalogNamespaceAction::ListTables,
                Some((404, "NoSuchNamespaceException", CannotSeeResource)),
            ),
            (
                "an action refused",
                false,
                Some("namespace:ListTables"),
                CatalogNamespaceAction::ListTables,
                Some((403, "NamespaceActionForbidden", ActionForbidden)),
            ),
            (
                "a grant read makes the namespace visible",
                false,
                Some("namespace:GetMetadata"),
                CatalogNamespaceAction::ReadGrants,
                None,
            ),
        ];
        for (case, hidden, blocked, action, expected) in cases {
            let authz = HidingAuthorizer::new();
            if hidden {
                authz.hide(&format!("namespace:{namespace_id}"));
            }
            if let Some(blocked) = blocked {
                authz.block_action(blocked);
            }
            let result = authz
                .require_namespace_action(&caller(), scope().into(), action)
                .await;
            let expected = expected.map(|(code, typ, reason)| (code, typ.to_string(), reason));
            assert_eq!(result.err().map(answer), expected, "case: {case}");
        }

        // A missing warehouse answers like a missing namespace; the record names the warehouse.
        let missing = [
            (
                AwaitingAuthorization::missing(warehouse_id, namespace_id.into()),
                None,
            ),
            (
                AwaitingAuthorization::missing_parent(
                    EntityType::Warehouse,
                    warehouse_id,
                    namespace_id.into(),
                ),
                Some(EntityType::Warehouse),
            ),
        ];
        for (missing, failure_entity_type) in missing {
            let error = HidingAuthorizer::new()
                .require_namespace_action(&caller(), missing, CatalogNamespaceAction::ListTables)
                .await
                .unwrap_err();
            assert_eq!(error.failure_entity_type(), failure_entity_type);
            assert_eq!(
                answer(error),
                (
                    404,
                    "NoSuchNamespaceException".to_string(),
                    ResourceNotFound
                ),
                "{failure_entity_type:?}"
            );
        }
    }

    /// A grant read makes a namespace visible for a caller who requires only that. It does
    /// not stand in for `GetMetadata` that the caller requires itself.
    #[tokio::test]
    async fn test_a_grant_read_does_not_stand_in_for_a_required_get_metadata() {
        let warehouse_id = WarehouseId::new_random();
        let namespace_id = NamespaceId::new_random();
        let scope = || {
            NamespaceDecisionScope::new(
                Arc::new(ResolvedWarehouse::new_with_id(warehouse_id)),
                NamespaceHierarchy::new_with_id(warehouse_id, namespace_id),
                NamespaceIdentOrId::Id(namespace_id),
            )
        };
        let authz = HidingAuthorizer::new();
        authz.block_action_exact("namespace:GetMetadata");
        let hidden = (
            404,
            "NoSuchNamespaceException".to_string(),
            CannotSeeResource,
        );
        let (get_metadata, read_grants) = (
            CatalogNamespaceAction::GetMetadata,
            CatalogNamespaceAction::ReadGrants,
        );

        // (the actions the caller requires, the answer; `None` if allowed)
        let cases = [
            (vec![read_grants.clone()], None),
            (
                vec![get_metadata.clone(), read_grants.clone()],
                Some(hidden.clone()),
            ),
            (vec![read_grants, get_metadata], Some(hidden)),
        ];
        for (actions, expected) in cases {
            let result = authz
                .require_namespace_actions(&caller(), scope().into(), &actions)
                .await;
            assert_eq!(result.err().map(answer), expected, "actions: {actions:?}");
        }
    }

    #[tokio::test]
    async fn test_a_batch_refuses_a_namespace_it_does_not_hold() {
        let warehouse_id = WarehouseId::new_random();
        let warehouse =
            WarehouseDecisionScope::new(Arc::new(ResolvedWarehouse::new_with_id(warehouse_id)));
        let namespace =
            |()| NamespaceHierarchy::new_with_id(warehouse_id, NamespaceId::new_random()).namespace;
        let [visible, outside, hidden] = [(); 3].map(namespace);
        let page =
            [&visible, &hidden].map(|namespace| (namespace.namespace_id(), namespace.clone()));
        let batch = ObjectBatchDecisionScope::new(
            warehouse.warehouse().clone(),
            page.into_iter().collect(),
            Vec::new(),
        );
        let authz = HidingAuthorizer::new();
        authz.hide(&format!("namespace:{}", hidden.namespace_id()));

        let allowed = authz
            .are_allowed_namespace_actions_in_batch(
                &caller(),
                &batch,
                &[visible, outside, hidden],
                CatalogNamespaceAction::IncludeInList,
            )
            .await
            .unwrap()
            .into_allowed();

        assert_eq!(allowed, vec![true, false, false]);
    }

    /// A move answers for a missing namespace before it asks anything. With a missing
    /// destination parent it asks only whether the caller may see the namespace, in one call
    /// of the authorizer: a namespace the caller may not see answers, else the parent's "not
    /// found". No `Move` is asked.
    #[tokio::test]
    async fn test_a_move_answers_for_a_missing_end() {
        let warehouse_id = WarehouseId::new_random();
        let namespace_id = NamespaceId::new_random();
        let namespace = || {
            NamespaceDecisionScope::new(
                Arc::new(ResolvedWarehouse::new_with_id(warehouse_id)),
                NamespaceHierarchy::new_with_id(warehouse_id, namespace_id),
                NamespaceIdentOrId::Id(namespace_id),
            )
        };
        let missing = |requested| AwaitingAuthorization::missing(warehouse_id, requested);
        let parent_missing = || {
            let parent = NamespaceIdent::new("dst".to_string());
            missing(NamespaceIdentOrId::Name(parent))
        };
        let not_found = |reason| Some((404, "NoSuchNamespaceException".to_string(), reason));
        let calls = Arc::new(AtomicUsize::new(0));
        let counted = calls.clone();
        let authz = HidingAuthorizer::new().with_check_hook(move || {
            counted.fetch_add(1, Ordering::Relaxed);
            Box::pin(async {})
        });

        let moved_missing = missing(NamespaceIdentOrId::Id(namespace_id));
        let result =
            require_namespace_move(&authz, &caller(), moved_missing, None, "moved", false).await;
        assert_eq!(result.err().map(answer), not_found(ResourceNotFound));
        assert_eq!(calls.swap(0, Ordering::Relaxed), 0);

        let result = require_namespace_move(
            &authz,
            &caller(),
            namespace().into(),
            Some(parent_missing()),
            "moved",
            false,
        )
        .await;
        assert_eq!(result.err().map(answer), not_found(ResourceNotFound));
        assert_eq!(calls.swap(0, Ordering::Relaxed), 1);

        authz.hide(&format!("namespace:{namespace_id}"));
        let result = require_namespace_move(
            &authz,
            &caller(),
            namespace().into(),
            Some(parent_missing()),
            "moved",
            false,
        )
        .await;
        assert_eq!(result.err().map(answer), not_found(CannotSeeResource));
        assert_eq!(calls.swap(0, Ordering::Relaxed), 1);
    }

    /// A refusal names the namespace as the request named it, so an answer never tells the
    /// name of a namespace the caller named by id.
    #[tokio::test]
    async fn test_a_refusal_names_the_namespace_as_requested() {
        let warehouse_id = WarehouseId::new_random();
        let namespace_id = NamespaceId::new_random();
        let scope = NamespaceDecisionScope::new(
            Arc::new(ResolvedWarehouse::new_with_id(warehouse_id)),
            NamespaceHierarchy::new_with_id(warehouse_id, namespace_id),
            NamespaceIdentOrId::Id(namespace_id),
        );
        let authz = HidingAuthorizer::new();
        authz.block_action("namespace:ListTables");

        let error = authz
            .require_namespace_action(&caller(), scope.into(), CatalogNamespaceAction::ListTables)
            .await
            .unwrap_err();

        assert_eq!(
            error.into_error_model().message,
            format!(
                "Namespace action `list_tables` forbidden on namespace with id '{namespace_id}' in warehouse `{warehouse_id}`"
            )
        );
    }

    /// An authorizer that decides on tags receives those of the warehouse and the namespace:
    /// a tag on the warehouse reaches the namespace decision, and the warehouse scope of the
    /// round shares them. A decision on an object whose tags were not read fails.
    #[tokio::test]
    async fn test_a_warehouse_tag_reaches_the_namespace_decision() {
        let warehouse_id = WarehouseId::new_random();
        let namespace_id = NamespaceId::new_random();
        let warehouse = TagTarget::Warehouse(warehouse_id);
        let namespace = TagTarget::Namespace {
            warehouse_id,
            namespace_id,
        };
        let deny = TagWithName::new_for_tests(warehouse, "deny", None);
        let scope = |targets: &[TagTarget], rows: Vec<TagWithName>| {
            let reads: Vec<TagsToRead> = targets.iter().copied().map(TagsToRead::Target).collect();
            NamespaceDecisionScope::new(
                Arc::new(ResolvedWarehouse::new_with_id(warehouse_id)),
                NamespaceHierarchy::new_with_id(warehouse_id, namespace_id),
                NamespaceIdentOrId::Id(namespace_id),
            )
            .with_tags(Arc::new(TagsOfRequestedObjects::from_rows(&reads, rows)))
        };
        let authz = HidingAuthorizer::new();
        authz.deny_when_tag("deny");
        let metadata = caller();
        let decide = |scope: NamespaceDecisionScope| {
            let (authz, metadata) = (authz.clone(), metadata.clone());
            async move {
                let action = [CatalogNamespaceAction::ListTables];
                let on_namespace = authz
                    .are_allowed_namespace_actions_arr(&metadata, None, &scope, action)
                    .await?
                    .into_inner();
                let on_warehouse = authz
                    .are_allowed_warehouse_actions_arr(
                        &metadata,
                        None,
                        &scope.to_warehouse_scope(),
                        [CatalogWarehouseAction::Use],
                    )
                    .await?
                    .into_inner();
                Ok::<_, IsAllowedActionError>((on_namespace, on_warehouse))
            }
        };

        let untagged = scope(&[warehouse, namespace], Vec::new());
        assert_eq!(decide(untagged).await.unwrap(), ([true], [true]));

        let tagged = scope(&[warehouse, namespace], vec![deny]);
        assert_eq!(decide(tagged).await.unwrap(), ([false], [false]));

        let without_warehouse = scope(&[namespace], Vec::new());
        let error = decide(without_warehouse).await.unwrap_err();
        assert_eq!(
            answer(AuthZError::from(error)),
            (
                500,
                "AuthorizationInternalError".to_string(),
                AuthorizationFailureReason::InternalAuthorizationError
            )
        );
    }
}
