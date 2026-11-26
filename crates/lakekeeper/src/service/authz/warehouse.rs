use iceberg_ext::catalog::rest::ErrorModel;

use crate::{
    WarehouseId,
    api::RequestMetadata,
    service::{
        ArcResolvedWarehouse, CatalogBackendError, CatalogGetWarehouseByIdError,
        DatabaseIntegrityError, NamespaceIdentOrId, ResolvedWarehouse, TabularIdentOrId, TagTarget,
        WarehouseIdNotFound,
        authz::{
            AuthZCannotSeeNamespace, AuthZError, AuthorizationBackendUnavailable,
            AuthorizationCountMismatch, AuthorizationDecision, AuthorizationInternalError,
            Authorizer, AuthzBadRequest, BackendUnavailableOrCountMismatch,
            CannotInspectPermissions, CatalogWarehouseAction, IsAllowedActionError, MustUse,
            RefusalAnsweredAsNotFound, UserOrRole,
            access_check::{AccessCheckFacts, ActingPrincipal, are_allowed_actions},
            hiding_rules::{ObjectAccessOutcome, conclude_require, require_asks},
            tabular::missing_tabular_answer,
        },
        events::{
            AuthorizationFailureReason, AuthorizationFailureSource, context::EntityType,
            delegate_authorization_failure_source,
        },
        requested_objects::{
            AwaitingAuthorization, ListedWarehousesDecisionScope, MissingObject,
            TagsOfRequestedObjects, WarehouseDecisionScope, require_decision_tags,
        },
        tasks::TaskId,
    },
};

const CAN_SEE_PERMISSION: CatalogWarehouseAction = CatalogWarehouseAction::Use;

pub trait WarehouseAction
where
    Self: std::fmt::Display
        + std::fmt::Debug
        + Send
        + Sync
        + 'static
        + Clone
        + From<CatalogWarehouseAction>
        + Eq
        + PartialEq,
{
    /// Whether this action reads the warehouse's grants, which also makes the warehouse
    /// visible.
    ///
    /// A method because the subtree actions carry a per-request payload: no single
    /// constructed value equals every form of them.
    fn reads_grants(&self) -> bool;
}

impl WarehouseAction for CatalogWarehouseAction {
    fn reads_grants(&self) -> bool {
        matches!(self, Self::ReadGrants | Self::ReadSubtreeGrants { .. })
    }
}

/// The object a request names below its warehouse. A decision on the warehouse for the request
/// answers like this object when the warehouse is missing or the caller cannot use it.
#[derive(Debug, Clone)]
pub enum ObjectBelowWarehouse {
    Namespace(NamespaceIdentOrId),
    Tabular(TabularIdentOrId),
    Task(TaskId),
}

// --------------------------- Errors ---------------------------
#[derive(Debug, PartialEq, Eq)]
pub struct AuthZCannotListAllTasks {
    warehouse_id: WarehouseId,
}
impl AuthZCannotListAllTasks {
    #[must_use]
    pub fn new(warehouse_id: WarehouseId) -> Self {
        Self { warehouse_id }
    }
}
impl AuthorizationFailureSource for AuthZCannotListAllTasks {
    fn into_error_model(self) -> ErrorModel {
        let AuthZCannotListAllTasks { warehouse_id } = self;
        ErrorModel::forbidden(
            format!(
                "Not authorized to see all tasks in Warehouse with id {warehouse_id}. Add the `entity` filter to query tasks for specific entities."
            ),
            "WarehouseListTasksForbidden",
            None,
        )
    }
    fn to_failure_reason(&self) -> AuthorizationFailureReason {
        AuthorizationFailureReason::ActionForbidden
    }
}

#[derive(Debug, PartialEq, Eq)]
pub struct AuthZCannotUseWarehouseId {
    warehouse_id: WarehouseId,
    resource_not_found: bool,
}
impl AuthZCannotUseWarehouseId {
    #[must_use]
    fn new(warehouse_id: WarehouseId, resource_not_found: bool) -> Self {
        Self {
            warehouse_id,
            resource_not_found,
        }
    }

    #[must_use]
    pub fn new_not_found(warehouse_id: WarehouseId) -> Self {
        Self {
            warehouse_id,
            resource_not_found: true,
        }
    }

    /// The caller may not see the warehouse. It answers like a missing one.
    #[must_use]
    pub fn new_hidden(warehouse_id: WarehouseId) -> Self {
        Self {
            warehouse_id,
            resource_not_found: false,
        }
    }

    /// "Not found" for a warehouse that is missing, or that the request may not reach.
    #[must_use]
    pub fn new_missing(missing: &MissingObject<WarehouseId>) -> Self {
        Self::new(missing.warehouse_id(), !missing.is_hidden())
    }
}
impl AuthorizationFailureSource for AuthZCannotUseWarehouseId {
    fn into_error_model(self) -> ErrorModel {
        let AuthZCannotUseWarehouseId {
            warehouse_id,
            resource_not_found: _, // Hidden in ErrorModel, present in FailureReason
        } = self;
        WarehouseIdNotFound::new(warehouse_id)
            .append_detail("Warehouse not found or access denied")
            .into()
    }
    fn to_failure_reason(&self) -> AuthorizationFailureReason {
        if self.resource_not_found {
            AuthorizationFailureReason::ResourceNotFound
        } else {
            AuthorizationFailureReason::CannotSeeResource
        }
    }
}

#[derive(Debug, PartialEq, Eq)]
pub struct AuthZWarehouseActionForbidden {
    warehouse_id: WarehouseId,
    action: String,
    reason: Option<&'static str>,
}
impl AuthZWarehouseActionForbidden {
    #[must_use]
    pub fn new(warehouse_id: WarehouseId, action: &impl WarehouseAction) -> Self {
        Self {
            warehouse_id,
            action: action.to_string(),
            reason: None,
        }
    }

    /// Says why the call needs the action, for a caller who did not ask for it directly.
    #[must_use]
    pub(crate) fn with_reason(mut self, reason: &'static str) -> Self {
        self.reason = Some(reason);
        self
    }
}
impl AuthorizationFailureSource for AuthZWarehouseActionForbidden {
    fn into_error_model(self) -> ErrorModel {
        let AuthZWarehouseActionForbidden {
            warehouse_id,
            action,
            reason,
        } = self;
        let mut message =
            format!("Warehouse action `{action}` forbidden on warehouse `{warehouse_id}`");
        if let Some(reason) = reason {
            message.push_str(". ");
            message.push_str(reason);
        }
        ErrorModel::forbidden(message, "WarehouseActionForbidden", None)
    }
    fn to_failure_reason(&self) -> AuthorizationFailureReason {
        AuthorizationFailureReason::ActionForbidden
    }
}

#[derive(Debug, PartialEq, derive_more::From)]
pub enum AuthZRequireWarehouseUseError {
    CannotUseWarehouseId(AuthZCannotUseWarehouseId),
    AuthorizationBackendUnavailable(AuthorizationBackendUnavailable),
}
delegate_authorization_failure_source!(AuthZRequireWarehouseUseError => {
    CannotUseWarehouseId,
    AuthorizationBackendUnavailable,
});

#[derive(Debug, derive_more::From)]
pub enum RequireWarehouseActionError {
    AuthZWarehouseActionForbidden(AuthZWarehouseActionForbidden),
    AuthorizationBackendUnavailable(AuthorizationBackendUnavailable),
    AuthorizationCountMismatch(AuthorizationCountMismatch),
    AuthorizationInternalError(AuthorizationInternalError),
    CannotInspectPermissions(CannotInspectPermissions),
    AuthZCannotListAllTasks(AuthZCannotListAllTasks),
    AuthorizerValidationFailed(AuthzBadRequest),
    // Hide the existence of the namespace
    AuthZCannotUseWarehouseId(AuthZCannotUseWarehouseId),
    // Propagated directly
    CatalogBackendError(CatalogBackendError),
    DatabaseIntegrityError(DatabaseIntegrityError),
}

impl RequireWarehouseActionError {
    /// `true` if the failure is "the caller cannot see this warehouse" (existent or
    /// not), as opposed to a forbidden action on a warehouse the caller *can* see.
    /// Name-keyed endpoints use this to mask the failure as a generic not-found so a
    /// name lookup can't become an existence/UUID oracle. Kept next to the variants so
    /// the predicate can't drift if the enum changes.
    #[must_use]
    pub fn is_warehouse_hidden(&self) -> bool {
        matches!(self, Self::AuthZCannotUseWarehouseId(_))
    }
}

impl From<BackendUnavailableOrCountMismatch> for RequireWarehouseActionError {
    fn from(err: BackendUnavailableOrCountMismatch) -> Self {
        match err {
            BackendUnavailableOrCountMismatch::AuthorizationBackendUnavailable(e) => e.into(),
            BackendUnavailableOrCountMismatch::AuthorizationCountMismatch(e) => e.into(),
        }
    }
}
impl From<IsAllowedActionError> for RequireWarehouseActionError {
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
delegate_authorization_failure_source!(RequireWarehouseActionError => {
    AuthZWarehouseActionForbidden,
    AuthorizationBackendUnavailable,
    AuthorizationCountMismatch,
    AuthorizationInternalError,
    CannotInspectPermissions,
    AuthZCannotUseWarehouseId,
    CatalogBackendError,
    DatabaseIntegrityError,
    AuthZCannotListAllTasks,
    AuthorizerValidationFailed
});

impl From<CatalogGetWarehouseByIdError> for RequireWarehouseActionError {
    fn from(err: CatalogGetWarehouseByIdError) -> Self {
        match err {
            CatalogGetWarehouseByIdError::CatalogBackendError(e) => e.into(),
            CatalogGetWarehouseByIdError::DatabaseIntegrityError(e) => e.into(),
        }
    }
}

#[async_trait::async_trait]
pub trait AuthzWarehouseOps: Authorizer {
    fn require_warehouse_presence(
        &self,
        user_provided_warehouse: WarehouseId,
        warehouse: Result<Option<ArcResolvedWarehouse>, CatalogGetWarehouseByIdError>,
    ) -> Result<ArcResolvedWarehouse, RequireWarehouseActionError> {
        let warehouse = warehouse?;
        let warehouse_not_found = warehouse.is_none();
        warehouse.ok_or_else(|| {
            AuthZCannotUseWarehouseId::new(user_provided_warehouse, warehouse_not_found).into()
        })
    }

    async fn require_warehouse_action(
        &self,
        metadata: &RequestMetadata,
        warehouse: AwaitingAuthorization<WarehouseDecisionScope>,
        action: impl Into<Self::WarehouseAction> + Send,
    ) -> Result<WarehouseDecisionScope, RequireWarehouseActionError> {
        let action: Self::WarehouseAction = action.into();
        self.require_warehouse_actions(metadata, warehouse, &[action])
            .await
    }

    /// Requires every one of `actions` on the warehouse, and in the same call whether the
    /// caller can use it. A refusal names the first refused action in the order given.
    async fn require_warehouse_actions<A: Into<Self::WarehouseAction> + Clone + Send + Sync>(
        &self,
        metadata: &RequestMetadata,
        warehouse: AwaitingAuthorization<WarehouseDecisionScope>,
        actions: &[A],
    ) -> Result<WarehouseDecisionScope, RequireWarehouseActionError> {
        let scope =
            warehouse.open_or(|missing| AuthZCannotUseWarehouseId::new_missing(&missing))?;
        let actions: Vec<Self::WarehouseAction> = actions.iter().cloned().map(Into::into).collect();
        let asked = require_asks(&CAN_SEE_PERMISSION.into(), &actions);
        let allowed = self
            .are_allowed_warehouse_actions_vec(metadata, None, &scope, &asked)
            .await?
            .into_inner();
        let warehouse_id = scope.warehouse().warehouse_id;
        match conclude_require(
            asked.into_iter().zip(allowed),
            WarehouseAction::reads_grants,
        ) {
            ObjectAccessOutcome::Allowed => Ok(scope),
            ObjectAccessOutcome::Forbidden(action) => {
                Err(AuthZWarehouseActionForbidden::new(warehouse_id, &action).into())
            }
            ObjectAccessOutcome::Hidden => {
                Err(AuthZCannotUseWarehouseId::new_hidden(warehouse_id).into())
            }
        }
    }

    /// Requires every one of `actions` on the warehouse of a request that names `below` in
    /// it, as [`Self::require_warehouse_actions`] does. A missing warehouse, or one the caller
    /// cannot use, answers like `below`, the deepest object the request names; the warehouse is
    /// the entity that failed.
    async fn require_warehouse_actions_below<
        A: Into<Self::WarehouseAction> + Clone + Send + Sync,
    >(
        &self,
        metadata: &RequestMetadata,
        warehouse: AwaitingAuthorization<WarehouseDecisionScope>,
        below: ObjectBelowWarehouse,
        actions: &[A],
    ) -> Result<WarehouseDecisionScope, AuthZError> {
        self.require_warehouse_actions(metadata, warehouse, actions)
            .await
            .map_err(|refusal| match refusal {
                RequireWarehouseActionError::AuthZCannotUseWarehouseId(warehouse) => {
                    let reason = warehouse.to_failure_reason();
                    let (warehouse_id, hidden) =
                        (warehouse.warehouse_id, !warehouse.resource_not_found);
                    match below {
                        ObjectBelowWarehouse::Namespace(namespace) => {
                            let missing =
                                MissingObject::below_warehouse(warehouse_id, namespace, hidden);
                            AuthZCannotSeeNamespace::new_missing(missing).into()
                        }
                        ObjectBelowWarehouse::Tabular(tabular) => missing_tabular_answer(
                            MissingObject::below_warehouse(warehouse_id, tabular, hidden),
                        ),
                        ObjectBelowWarehouse::Task(task_id) => {
                            let warehouse = EntityType::Warehouse;
                            RefusalAnsweredAsNotFound::task_not_found(task_id, reason, warehouse)
                                .into()
                        }
                    }
                }
                refusal => refusal.into(),
            })
    }

    /// Decides each of `actions` on the warehouse for `for_user`, or for the caller if
    /// `None`, and requires none of them.
    async fn are_allowed_warehouse_actions_arr<
        const N: usize,
        A: Into<Self::WarehouseAction> + Send,
    >(
        &self,
        metadata: &RequestMetadata,
        for_user: Option<&UserOrRole>,
        warehouse: &WarehouseDecisionScope,
        actions: [A; N],
    ) -> Result<MustUse<[bool; N]>, IsAllowedActionError> {
        let actions = actions.map(Into::into);
        let result = self
            .are_allowed_warehouse_actions_vec(metadata, for_user, warehouse, &actions)
            .await?
            .into_inner();
        let n_returned = result.len();
        let arr: [bool; N] = result
            .try_into()
            .map_err(|_| AuthorizationCountMismatch::new(N, n_returned, "warehouse"))?;
        Ok(MustUse::from(arr))
    }

    /// Decides each of `actions` on the warehouse for `for_user`, or for the caller if
    /// `None`, in order, and requires none of them. For a number of actions known only at
    /// run time; [`Self::are_allowed_warehouse_actions_arr`] answers a fixed number.
    async fn are_allowed_warehouse_actions_vec<
        A: Into<Self::WarehouseAction> + Clone + Send + Sync,
    >(
        &self,
        metadata: &RequestMetadata,
        for_user: Option<&UserOrRole>,
        warehouse: &WarehouseDecisionScope,
        actions: &[A],
    ) -> Result<MustUse<Vec<bool>>, IsAllowedActionError> {
        let checks: Vec<(&ResolvedWarehouse, Self::WarehouseAction)> = actions
            .iter()
            .map(|action| (warehouse.warehouse().as_ref(), action.clone().into()))
            .collect();
        let allowed =
            are_allowed_actions_on_warehouses(self, metadata, for_user, &checks, warehouse.tags())
                .await?
                .into_allowed();
        Ok(MustUse::from(allowed))
    }

    /// Decides `action` on each warehouse a listing returned, in the listing's order, for
    /// `for_user`, or for the caller if `None`.
    async fn are_allowed_warehouse_actions(
        &self,
        metadata: &RequestMetadata,
        for_user: Option<&UserOrRole>,
        warehouses: &ListedWarehousesDecisionScope,
        action: impl Into<Self::WarehouseAction> + Send,
    ) -> Result<MustUse<Vec<bool>>, IsAllowedActionError> {
        let action: Self::WarehouseAction = action.into();
        let checks: Vec<(&ResolvedWarehouse, Self::WarehouseAction)> = warehouses
            .warehouses()
            .iter()
            .map(|warehouse| (warehouse.as_ref(), action.clone()))
            .collect();
        let allowed =
            are_allowed_actions_on_warehouses(self, metadata, for_user, &checks, warehouses.tags())
                .await?
                .into_allowed();
        Ok(MustUse::from(allowed))
    }
}

impl<T> AuthzWarehouseOps for T where T: Authorizer {}

/// The authorizer's decision on each action of `warehouses_with_actions`, for `for_user`, or
/// for the caller if `None`, in order. Handlers decide on decision scopes, through the methods
/// of [`AuthzWarehouseOps`].
pub(super) async fn are_allowed_actions_on_warehouses<
    Z: Authorizer,
    A: Into<Z::WarehouseAction> + Clone + Send + Sync,
>(
    authorizer: &Z,
    metadata: &RequestMetadata,
    for_user: Option<&UserOrRole>,
    warehouses_with_actions: &[(&ResolvedWarehouse, A)],
    tags: &TagsOfRequestedObjects,
) -> Result<MustUse<Vec<AuthorizationDecision>>, IsAllowedActionError> {
    let actions: Vec<((&ResolvedWarehouse, Z::WarehouseAction), _)> = warehouses_with_actions
        .iter()
        .map(|(warehouse, action)| {
            (
                (*warehouse, action.clone().into()),
                AccessCheckFacts::CONTROL_PLANE,
            )
        })
        .collect();
    are_allowed_actions(
        metadata,
        None,
        ActingPrincipal::for_user(for_user),
        "warehouse",
        actions,
        |undecided, principal| {
            Box::pin(async move {
                let targets = undecided
                    .iter()
                    .map(|(warehouse, _)| TagTarget::Warehouse(warehouse.warehouse_id));
                require_decision_tags(authorizer, tags, targets)?;
                authorizer
                    .are_allowed_warehouse_actions_impl(
                        metadata,
                        principal.user.as_ref(),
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

/// Requires `ModifySoftDeletion` on `warehouse`, for a call that skips its soft-deletion
/// window: only who may configure the window may skip it.
pub(crate) async fn require_soft_deletion_skip<A: Authorizer>(
    authorizer: &A,
    request_metadata: &RequestMetadata,
    warehouse: &WarehouseDecisionScope,
) -> Result<(), RequireWarehouseActionError> {
    let [allowed] = authorizer
        .are_allowed_warehouse_actions_arr(
            request_metadata,
            None,
            warehouse,
            [CatalogWarehouseAction::ModifySoftDeletion],
        )
        .await?
        .into_inner();
    if allowed {
        Ok(())
    } else {
        Err(soft_deletion_skip_forbidden(warehouse.warehouse().warehouse_id).into())
    }
}

/// Refusal of [`require_soft_deletion_skip`].
pub(crate) fn soft_deletion_skip_forbidden(
    warehouse_id: WarehouseId,
) -> AuthZWarehouseActionForbidden {
    AuthZWarehouseActionForbidden::new(warehouse_id, &CatalogWarehouseAction::ModifySoftDeletion)
        .with_reason(
            "This call would delete tables, views or generic tables before their soft-deletion period ends, and that needs this action.",
        )
}

/// Requires `RegisterTable` on `warehouse` for a new generic table at a location that already
/// holds files: the generic table brings those files into the catalog, as registering a table does.
pub(crate) async fn require_file_takeover<A: Authorizer>(
    authorizer: &A,
    request_metadata: &RequestMetadata,
    warehouse: &WarehouseDecisionScope,
) -> Result<(), RequireWarehouseActionError> {
    let [allowed] = authorizer
        .are_allowed_warehouse_actions_arr(
            request_metadata,
            None,
            warehouse,
            [CatalogWarehouseAction::RegisterTable],
        )
        .await?
        .into_inner();
    if allowed {
        Ok(())
    } else {
        Err(file_takeover_forbidden(warehouse.warehouse().warehouse_id).into())
    }
}

/// Refusal of [`require_file_takeover`].
pub(crate) fn file_takeover_forbidden(warehouse_id: WarehouseId) -> AuthZWarehouseActionForbidden {
    AuthZWarehouseActionForbidden::new(warehouse_id, &CatalogWarehouseAction::RegisterTable)
        .with_reason(
            "The location already holds files. Creating a generic table there brings them into the catalog, and that needs this action.",
        )
}

#[cfg(test)]
mod tests {
    use std::sync::Arc;

    use AuthorizationFailureReason::{ActionForbidden, CannotSeeResource, ResourceNotFound};

    use super::*;
    use crate::service::{
        UserId, authz::tests::HidingAuthorizer, requested_objects::test_objects::answer,
    };

    fn caller() -> RequestMetadata {
        RequestMetadata::test_user(UserId::new_unchecked("test", "caller"))
    }

    fn scope(warehouse_id: WarehouseId) -> WarehouseDecisionScope {
        WarehouseDecisionScope::new(Arc::new(ResolvedWarehouse::new_with_id(warehouse_id)))
    }

    #[tokio::test]
    async fn test_require_on_a_warehouse_answers_for_each_outcome() {
        let warehouse_id = WarehouseId::new_random();

        // (case, hidden, blocked action, action, the answer; `None` if allowed)
        let cases = [
            (
                "allowed",
                false,
                None,
                CatalogWarehouseAction::UpdateStorage,
                None,
            ),
            (
                "`Use` refused",
                true,
                None,
                CatalogWarehouseAction::UpdateStorage,
                Some((404, "NoSuchWarehouseException", CannotSeeResource)),
            ),
            (
                "an action refused",
                false,
                Some("warehouse:UpdateStorage"),
                CatalogWarehouseAction::UpdateStorage,
                Some((403, "WarehouseActionForbidden", ActionForbidden)),
            ),
            (
                "a grant read makes the warehouse visible",
                false,
                Some("warehouse:Use"),
                CatalogWarehouseAction::ReadGrants,
                None,
            ),
        ];
        for (case, hidden, blocked, action, expected) in cases {
            let authz = HidingAuthorizer::new();
            if hidden {
                authz.hide(&format!("warehouse:{warehouse_id}"));
            }
            if let Some(blocked) = blocked {
                authz.block_action(blocked);
            }
            let result = authz
                .require_warehouse_action(&caller(), scope(warehouse_id).into(), action)
                .await;
            let expected = expected.map(|(code, typ, reason)| (code, typ.to_string(), reason));
            assert_eq!(result.err().map(answer), expected, "case: {case}");
        }

        let missing = AwaitingAuthorization::missing(warehouse_id, warehouse_id);
        let error = HidingAuthorizer::new()
            .require_warehouse_action(&caller(), missing, CatalogWarehouseAction::UpdateStorage)
            .await
            .unwrap_err();
        assert_eq!(
            answer(error),
            (
                404,
                "NoSuchWarehouseException".to_string(),
                ResourceNotFound
            )
        );
    }

    #[tokio::test]
    async fn test_a_decision_is_for_the_principal_asked_about() {
        let warehouse_id = WarehouseId::new_random();
        let warehouse =
            WarehouseDecisionScope::new(Arc::new(ResolvedWarehouse::new_with_id(warehouse_id)));
        let other = UserOrRole::User(UserId::new_unchecked("test", "other"));
        let authz = HidingAuthorizer::new();
        authz.hide_for_user(&other, &format!("warehouse:{warehouse_id}"));

        let mut allowed = Vec::new();
        for for_user in [None, Some(&other)] {
            let [decision] = authz
                .are_allowed_warehouse_actions_arr(
                    &caller(),
                    for_user,
                    &warehouse,
                    [CatalogWarehouseAction::GetMetadata],
                )
                .await
                .unwrap()
                .into_inner();
            allowed.push(decision);
        }

        assert_eq!(allowed, [true, false]);
    }

    #[tokio::test]
    async fn test_a_listing_is_decided_per_warehouse_in_its_order() {
        let warehouses: Vec<_> = (0..3)
            .map(|_| Arc::new(ResolvedWarehouse::new_with_id(WarehouseId::new_random())))
            .collect();
        let authz = HidingAuthorizer::new();
        authz.hide(&format!("warehouse:{}", warehouses[1].warehouse_id));
        let listed = ListedWarehousesDecisionScope::new(warehouses);

        let allowed = authz
            .are_allowed_warehouse_actions(
                &caller(),
                None,
                &listed,
                CatalogWarehouseAction::IncludeInList,
            )
            .await
            .unwrap();

        assert_eq!(allowed.into_inner(), [true, false, true]);
    }
}
