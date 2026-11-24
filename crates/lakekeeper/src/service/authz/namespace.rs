use std::collections::HashMap;

use http::StatusCode;
use iceberg_ext::catalog::rest::ErrorModel;

use crate::{
    WarehouseId,
    api::RequestMetadata,
    service::{
        AuthZNamespaceInfo, CatalogBackendError, CatalogGetNamespaceError,
        InvalidNamespaceIdentifier, NamespaceHierarchy, NamespaceId, NamespaceIdentOrId,
        NamespaceNotFound, NamespaceWithParent, ResolvedWarehouse, SerializationError,
        authz::{
            AuthorizationBackendUnavailable, AuthorizationCountMismatch, AuthorizationDecision,
            AuthorizationInternalError, Authorizer, AuthzBadRequest,
            BackendUnavailableOrCountMismatch, CannotInspectPermissions, CatalogNamespaceAction,
            IsAllowedActionError, MustUse, UserOrRole,
            access_check::{AccessCheckFacts, ActingPrincipal, are_allowed_actions},
            hiding_rules::{ObjectAccessOutcome, conclude_require, require_asks},
        },
        events::{
            AuthorizationFailureReason, AuthorizationFailureSource, context::EntityType,
            delegate_authorization_failure_source,
        },
        requested_objects::{
            AwaitingAuthorization, FoundOrMissing, MissingObject, NamespaceDecisionScope,
        },
    },
};

const CAN_SEE_PERMISSION: CatalogNamespaceAction = CatalogNamespaceAction::GetMetadata;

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
        + From<CatalogNamespaceAction>,
{
    /// Whether this action reads the namespace's grants, which also makes the namespace
    /// visible; see the warehouse twin.
    fn reads_grants(&self) -> bool;
}

impl NamespaceAction for CatalogNamespaceAction {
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

    /// The same refusal, about the entity of `entity_type` above the namespace: the answer
    /// names the namespace, and the record names the entity that failed.
    #[must_use]
    pub fn with_failure_entity_type(self, entity_type: EntityType) -> Self {
        Self {
            failure_entity_type: Some(entity_type),
            ..self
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
    fn require_namespace_presence(
        &self,
        warehouse_id: WarehouseId,
        user_provided_namespace: impl Into<NamespaceIdentOrId> + Send,
        namespace: Result<Option<NamespaceHierarchy>, CatalogGetNamespaceError>,
    ) -> Result<NamespaceHierarchy, RequireNamespaceActionError> {
        let namespace = namespace?;
        let user_provided_namespace = user_provided_namespace.into();
        let cant_see_err =
            AuthZCannotSeeNamespace::new_not_found(warehouse_id, user_provided_namespace).into();
        let Some(namespace) = namespace else {
            return Err(cant_see_err);
        };
        Ok(namespace)
    }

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
        let scope = match namespace.open_for_decision() {
            FoundOrMissing::Found(scope) => scope,
            FoundOrMissing::Missing(missing) => {
                return Err(AuthZCannotSeeNamespace::new_missing(missing).into());
            }
        };
        let actions: Vec<Self::NamespaceAction> = actions.iter().cloned().map(Into::into).collect();
        let asked = require_asks(&CAN_SEE_PERMISSION.into(), &actions);
        let namespace = &scope.namespace().namespace;
        let checks: Vec<(&NamespaceWithParent, Self::NamespaceAction)> = asked
            .iter()
            .map(|action| (namespace, action.clone()))
            .collect();
        let allowed = self
            .are_allowed_namespace_actions_vec(
                metadata,
                None,
                scope.warehouse(),
                &scope.parent_namespaces(),
                &checks,
            )
            .await?
            .into_allowed();
        let warehouse_id = scope.warehouse().warehouse_id;
        match conclude_require(
            asked.into_iter().zip(allowed),
            NamespaceAction::reads_grants,
        ) {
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

    async fn is_allowed_namespace_action(
        &self,
        metadata: &RequestMetadata,
        for_user: Option<&UserOrRole>,
        warehouse: &ResolvedWarehouse,
        parent_namespaces: &[NamespaceWithParent],
        namespace: &impl AuthZNamespaceInfo,
        action: impl Into<Self::NamespaceAction> + Send + Sync + Clone,
    ) -> Result<MustUse<bool>, IsAllowedActionError> {
        let namespace_parents_map = parent_namespaces
            .iter()
            .map(|ns| (ns.namespace_id(), ns.clone()))
            .collect();
        let decisions = self
            .are_allowed_namespace_actions_vec(
                metadata,
                for_user,
                warehouse,
                &namespace_parents_map,
                &[(namespace, action)],
            )
            .await?
            .into_allowed();
        let [decision] = decisions[..] else {
            unreachable!("a batch of one action has one decision");
        };
        Ok(MustUse::from(decision))
    }

    async fn are_allowed_namespace_actions_vec<
        A: Into<Self::NamespaceAction> + Send + Clone + Sync,
    >(
        &self,
        metadata: &RequestMetadata,
        for_user: Option<&UserOrRole>,
        warehouse: &ResolvedWarehouse,
        parent_namespaces: &HashMap<NamespaceId, NamespaceWithParent>,
        actions: &[(&impl AuthZNamespaceInfo, A)],
    ) -> Result<MustUse<Vec<AuthorizationDecision>>, IsAllowedActionError> {
        let actions: Vec<((_, Self::NamespaceAction), _)> = actions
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
                    self.are_allowed_namespace_actions_impl(
                        metadata,
                        principal.user.as_ref(),
                        warehouse,
                        parent_namespaces,
                        &undecided,
                    )
                    .await
                })
            },
        )
        .await
        .map(MustUse::from)
    }
}

impl<T> AuthzNamespaceOps for T where T: Authorizer {}

#[cfg(test)]
mod tests {
    use std::sync::Arc;

    use AuthorizationFailureReason::{ActionForbidden, CannotSeeResource, ResourceNotFound};

    use super::*;
    use crate::{
        WarehouseId,
        service::{
            UserId, authz::tests::HidingAuthorizer, requested_objects::test_objects::answer,
        },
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
}
