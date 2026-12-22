use iceberg_ext::catalog::rest::ErrorModel;

use crate::{
    WarehouseId,
    api::RequestMetadata,
    service::{
        ArcResolvedWarehouse, CatalogBackendError, CatalogGetWarehouseByIdError,
        DatabaseIntegrityError, NamespaceIdentOrId, ResolvedWarehouse, TabularIdentOrId, TagTarget,
        WarehouseIdNotFound, WarehouseNameNotFound,
        authz::{
            AuthZCannotSeeNamespace, AuthZError, AuthorizationBackendUnavailable,
            AuthorizationCountMismatch, AuthorizationDecision, AuthorizationInternalError,
            Authorizer, AuthzBadRequest, BackendUnavailableOrCountMismatch,
            CannotInspectPermissions, CatalogWarehouseAction, IsAllowedActionError, MustUse,
            RefusalAnsweredAsNotFound, UserOrRole,
            access_check::{AccessCheckFacts, ActingPrincipal, are_allowed_actions},
            hiding_rules::{ObjectAccessOutcome, ReadsGrants, conclude_require, require_asks},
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
        + PartialEq
        + ReadsGrants,
{
}

impl WarehouseAction for CatalogWarehouseAction {}

impl ReadsGrants for CatalogWarehouseAction {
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

    /// Requires `action` on a warehouse the request named by `name`, as
    /// [`Self::require_warehouse_action`] does. A warehouse the caller cannot see answers like
    /// no warehouse of that name; the record keeps the reason.
    async fn require_warehouse_action_by_name(
        &self,
        metadata: &RequestMetadata,
        warehouse: AwaitingAuthorization<WarehouseDecisionScope>,
        name: &str,
        action: impl Into<Self::WarehouseAction> + Send,
    ) -> Result<WarehouseDecisionScope, AuthZError> {
        self.require_warehouse_action(metadata, warehouse, action)
            .await
            .map_err(|refusal| answer_by_name(name, refusal.into()))
    }

    /// Requires every one of `actions` on the warehouse, and in the same call whether the
    /// caller can use it. A refusal names the first refused action in the order given.
    async fn require_warehouse_actions<A: Into<Self::WarehouseAction> + Clone + Send + Sync>(
        &self,
        metadata: &RequestMetadata,
        warehouse: AwaitingAuthorization<WarehouseDecisionScope>,
        actions: &[A],
    ) -> Result<WarehouseDecisionScope, RequireWarehouseActionError> {
        let required = actions.iter().cloned().map(Into::into).collect();
        let (scope, []) =
            require_and_decide_on_warehouse(self, metadata, warehouse, required, []).await?;
        Ok(scope)
    }

    /// Requires every one of `required` on the warehouse, as
    /// [`Self::require_warehouse_actions`] does, and decides each of `optional` in the same
    /// call of the authorizer, without requiring it. With `below`, the deepest object the
    /// request names in the warehouse, a missing warehouse, or one the caller cannot use,
    /// answers like that object; the warehouse is the entity that failed.
    async fn require_warehouse_actions_and_decide<
        const N: usize,
        A: Into<Self::WarehouseAction> + Clone + Send + Sync,
    >(
        &self,
        metadata: &RequestMetadata,
        warehouse: AwaitingAuthorization<WarehouseDecisionScope>,
        below: Option<ObjectBelowWarehouse>,
        required: &[A],
        optional: [A; N],
    ) -> Result<(WarehouseDecisionScope, [bool; N]), AuthZError> {
        let required = required.iter().cloned().map(Into::into).collect();
        let optional = optional.map(Into::into);
        require_and_decide_on_warehouse(self, metadata, warehouse, required, optional)
            .await
            .map_err(|refusal| match below {
                Some(below) => answer_like_object_below(refusal, below),
                None => refusal.into(),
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
            .into_allowed();
        let n_returned = result.len();
        let arr: [bool; N] = result
            .try_into()
            .map_err(|_| AuthorizationCountMismatch::new(N, n_returned, "warehouse"))?;
        Ok(MustUse::from(arr))
    }

    /// Decides each of `actions` on the warehouse for `for_user`, or for the caller if
    /// `None`, in order, and requires none of them. Each decision carries the factors that
    /// determined it. For a number of actions known only at run time;
    /// [`Self::are_allowed_warehouse_actions_arr`] answers a fixed number.
    async fn are_allowed_warehouse_actions_vec<
        A: Into<Self::WarehouseAction> + Clone + Send + Sync,
    >(
        &self,
        metadata: &RequestMetadata,
        for_user: Option<&UserOrRole>,
        warehouse: &WarehouseDecisionScope,
        actions: &[A],
    ) -> Result<MustUse<Vec<AuthorizationDecision>>, IsAllowedActionError> {
        let checks: Vec<(&ResolvedWarehouse, Self::WarehouseAction)> = actions
            .iter()
            .map(|action| (warehouse.warehouse().as_ref(), action.clone().into()))
            .collect();
        are_allowed_actions_on_warehouses(self, metadata, for_user, &checks, warehouse.tags()).await
    }

    /// Decides `action` on each warehouse a listing returned, in the listing's order, for
    /// `for_user`, or for the caller if `None`.
    async fn are_allowed_warehouse_actions(
        &self,
        metadata: &RequestMetadata,
        for_user: Option<&UserOrRole>,
        warehouses: &ListedWarehousesDecisionScope,
        action: impl Into<Self::WarehouseAction> + Send,
    ) -> Result<MustUse<Vec<AuthorizationDecision>>, IsAllowedActionError> {
        let action: Self::WarehouseAction = action.into();
        let checks: Vec<(&ResolvedWarehouse, Self::WarehouseAction)> = warehouses
            .warehouses()
            .iter()
            .map(|warehouse| (warehouse.as_ref(), action.clone()))
            .collect();
        are_allowed_actions_on_warehouses(self, metadata, for_user, &checks, warehouses.tags())
            .await
    }
}

impl<T> AuthzWarehouseOps for T where T: Authorizer {}

/// Requires every one of `required` on the warehouse, and that the caller can use it, and
/// decides each of `optional`, all in one call of the authorizer. A refusal names the first
/// refused action of `required` in the order given.
async fn require_and_decide_on_warehouse<Z: Authorizer, const N: usize>(
    authorizer: &Z,
    metadata: &RequestMetadata,
    warehouse: AwaitingAuthorization<WarehouseDecisionScope>,
    required: Vec<Z::WarehouseAction>,
    optional: [Z::WarehouseAction; N],
) -> Result<(WarehouseDecisionScope, [bool; N]), RequireWarehouseActionError> {
    let scope = warehouse.open_or(|missing| AuthZCannotUseWarehouseId::new_missing(&missing))?;
    let can_see: Z::WarehouseAction = CAN_SEE_PERMISSION.into();
    let can_see_is_required = required.contains(&can_see);
    let required = require_asks(&can_see, &required);
    let asked: Vec<Z::WarehouseAction> = required.iter().chain(&optional).cloned().collect();
    let mut allowed = authorizer
        .are_allowed_warehouse_actions_vec(metadata, None, &scope, &asked)
        .await?
        .into_allowed();
    let optional_allowed = allowed.split_off(required.len().min(allowed.len()));
    let n_returned = optional_allowed.len();
    let optional_allowed: [bool; N] = optional_allowed
        .try_into()
        .map_err(|_| AuthorizationCountMismatch::new(N, n_returned, "warehouse"))?;
    let warehouse_id = scope.warehouse().warehouse_id;
    match conclude_require(required.into_iter().zip(allowed), can_see_is_required) {
        ObjectAccessOutcome::Allowed => Ok((scope, optional_allowed)),
        ObjectAccessOutcome::Forbidden(action) => {
            Err(AuthZWarehouseActionForbidden::new(warehouse_id, &action).into())
        }
        ObjectAccessOutcome::Hidden => {
            Err(AuthZCannotUseWarehouseId::new_hidden(warehouse_id).into())
        }
    }
}

/// `refusal` of a warehouse the request named by `name`, answered like no warehouse of that name
/// when the warehouse is missing or hidden from the caller, so that the answer tells neither
/// that it exists nor its id. The record keeps the reason.
fn answer_by_name(name: &str, refusal: AuthZError) -> AuthZError {
    match refusal.to_failure_reason() {
        reason @ (AuthorizationFailureReason::ResourceNotFound
        | AuthorizationFailureReason::CannotSeeResource) => {
            let answer = WarehouseNameNotFound::new(name);
            RefusalAnsweredAsNotFound::new(answer, reason, refusal.failure_entity_type()).into()
        }
        _ => refusal,
    }
}

/// `refusal`, answered like `below`, the deepest object the request names, if the warehouse
/// is missing or the caller cannot use it; the warehouse is the entity that failed.
fn answer_like_object_below(
    refusal: RequireWarehouseActionError,
    below: ObjectBelowWarehouse,
) -> AuthZError {
    let RequireWarehouseActionError::AuthZCannotUseWarehouseId(warehouse) = refusal else {
        return refusal.into();
    };
    let reason = warehouse.to_failure_reason();
    let (warehouse_id, hidden) = (warehouse.warehouse_id, !warehouse.resource_not_found);
    match below {
        ObjectBelowWarehouse::Namespace(namespace) => {
            let missing = MissingObject::below_warehouse(warehouse_id, namespace, hidden);
            AuthZCannotSeeNamespace::new_missing(missing).into()
        }
        ObjectBelowWarehouse::Tabular(tabular) => missing_tabular_answer(
            MissingObject::below_warehouse(warehouse_id, tabular, hidden),
        ),
        ObjectBelowWarehouse::Task(task_id) => {
            RefusalAnsweredAsNotFound::task_not_found(task_id, reason, EntityType::Warehouse).into()
        }
    }
}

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
    use std::sync::{
        Arc,
        atomic::{AtomicUsize, Ordering},
    };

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

    /// The required and the optional actions on a warehouse go to the authorizer in one call.
    /// A refused optional action refuses nothing; a refused required action, or a warehouse
    /// the caller cannot use, answers as a `require` does.
    #[tokio::test]
    async fn test_required_and_optional_actions_are_decided_in_one_call() {
        let warehouse_id = WarehouseId::new_random();
        let task_id = TaskId::from(uuid::Uuid::now_v7());
        let optional = [
            CatalogWarehouseAction::ListEverything,
            CatalogWarehouseAction::ListNamespaces,
        ];

        // (case, hidden, blocked action, the object below, the answer)
        let cases = [
            ("allowed", false, None, None, Ok([true, true])),
            (
                "an optional action refused",
                false,
                Some("warehouse:ListEverything"),
                None,
                Ok([false, true]),
            ),
            (
                "the required action refused",
                false,
                Some("warehouse:UpdateStorage"),
                None,
                Err((403, "WarehouseActionForbidden", ActionForbidden)),
            ),
            (
                "`Use` refused",
                true,
                None,
                None,
                Err((404, "NoSuchWarehouseException", CannotSeeResource)),
            ),
            (
                "`Use` refused in a request that names a task",
                true,
                None,
                Some(ObjectBelowWarehouse::Task(task_id)),
                Err((404, "TaskNotFoundError", CannotSeeResource)),
            ),
        ];
        for (case, hidden, blocked, below, expected) in cases {
            let calls = Arc::new(AtomicUsize::new(0));
            let counted = calls.clone();
            let authz = HidingAuthorizer::new().with_check_hook(move || {
                counted.fetch_add(1, Ordering::Relaxed);
                Box::pin(async {})
            });
            if hidden {
                authz.hide(&format!("warehouse:{warehouse_id}"));
            }
            if let Some(blocked) = blocked {
                authz.block_action(blocked);
            }

            let result = authz
                .require_warehouse_actions_and_decide(
                    &caller(),
                    scope(warehouse_id).into(),
                    below,
                    &[CatalogWarehouseAction::UpdateStorage],
                    optional.clone(),
                )
                .await;

            let expected = expected.map_err(|(code, typ, reason)| (code, typ.to_string(), reason));
            let result = result.map(|(_, optional)| optional).map_err(answer);
            assert_eq!(result, expected, "case: {case}");
            assert_eq!(calls.load(Ordering::Relaxed), 1, "case: {case}");
        }
    }

    /// A grant read makes a warehouse visible for a caller who requires only that. It does
    /// not stand in for `Use` that the caller requires itself.
    #[tokio::test]
    async fn test_a_grant_read_does_not_stand_in_for_a_required_use() {
        let warehouse_id = WarehouseId::new_random();
        let authz = HidingAuthorizer::new();
        authz.block_action_exact("warehouse:Use");
        let hidden = (
            404,
            "NoSuchWarehouseException".to_string(),
            CannotSeeResource,
        );
        let (use_warehouse, read_grants) = (
            CatalogWarehouseAction::Use,
            CatalogWarehouseAction::ReadGrants,
        );

        // (the actions the caller requires, the answer; `None` if allowed)
        let cases = [
            (vec![read_grants.clone()], None),
            (
                vec![use_warehouse.clone(), read_grants.clone()],
                Some(hidden.clone()),
            ),
            (vec![read_grants, use_warehouse], Some(hidden)),
        ];
        for (actions, expected) in cases {
            let required = authz
                .require_warehouse_actions(&caller(), scope(warehouse_id).into(), &actions)
                .await;
            assert_eq!(required.err().map(answer), expected, "actions: {actions:?}");
            let decided = authz
                .require_warehouse_actions_and_decide(
                    &caller(),
                    scope(warehouse_id).into(),
                    None,
                    &actions,
                    [],
                )
                .await;
            assert_eq!(decided.err().map(answer), expected, "actions: {actions:?}");
        }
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

        assert_eq!(allowed.into_allowed(), [true, false, true]);
    }
}
