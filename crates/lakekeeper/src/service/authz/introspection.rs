//! Action introspection: the actions a principal may take on one object.
//!
//! [`allowed_actions`] is written once. What differs per kind of object is in
//! [`IntrospectedScope`], implemented by the decision scope of each kind that a decision
//! takes tags for: a warehouse, a namespace, a table, a view and a generic table.

use std::future::Future;

use crate::service::{
    GenericTableIdentOrId, GenericTabularInfo, NamespaceIdentOrId, TableIdentOrId, TableInfo,
    ViewIdentOrId, ViewInfo, WarehouseId,
    authz::{
        AskedAction, AuthZCannotSeeGenericTable, AuthZCannotSeeNamespace, AuthZCannotSeeTable,
        AuthZCannotSeeView, AuthZCannotUseWarehouseId, AuthZError, AuthorizationDecision,
        Authorizer, AuthzWarehouseOps, CatalogGenericTableAction, CatalogNamespaceAction,
        CatalogTableAction, CatalogViewAction, CatalogWarehouseAction, DecidingRequest,
        EventAction, IsAllowedActionError, UserOrRole,
        access_check::ActingPrincipal,
        namespace::{are_allowed_actions_on_namespaces, namespace_entity},
        tabular::{GenericTableKind, TableKind, ViewKind, decide_actions_on_scope},
        warehouse::warehouse_entity,
    },
    events::context::{
        EntityDescriptor, UserProvidedGenericTable, UserProvidedTable, UserProvidedView,
    },
    requested_objects::{
        AwaitingAuthorization, DecisionScope, GenericTableDecisionScope, MissingObject,
        NamespaceDecisionScope, TableDecisionScope, ViewDecisionScope, WarehouseDecisionScope,
    },
};

/// The decision scope of an object whose actions a principal can introspect.
pub(crate) trait IntrospectedScope: DecisionScope + Send + Sync {
    /// The actions on the object.
    type Action: Clone + PartialEq + EventAction + Send + Sync;

    /// Every action that an introspection of the object reports, with `authorizer`.
    fn actions<A: Authorizer>(authorizer: &A) -> Vec<Self::Action>;
    /// The action that tells whether the principal can see the object.
    fn can_see() -> Self::Action;
    /// The object as an entry of a record names it.
    fn entity(&self) -> EntityDescriptor;
    /// "Not found" for a missing object, or one whose parent is missing.
    fn missing(missing: MissingObject<Self::Requested>) -> AuthZError;
    /// "Not found" for an object the principal cannot see.
    fn hidden(&self) -> AuthZError;
    /// The authorizer's decision on each of `actions` on the object, for `principal`, or for
    /// the caller if `None`, in order.
    fn decide<'a, A: Authorizer>(
        &'a self,
        authorizer: &'a A,
        deciding: &'a DecidingRequest<'a>,
        principal: Option<&'a UserOrRole>,
        actions: &'a [Self::Action],
    ) -> impl Future<Output = Result<Vec<AuthorizationDecision>, IsAllowedActionError>> + Send + 'a;
}

/// `actions` as an introspection asks them: each answer only shapes the answer of the request.
pub(crate) fn as_response<A, T: EventAction + Into<A> + Clone>(
    actions: &[T],
) -> Vec<AskedAction<A>> {
    actions
        .iter()
        .map(|action| AskedAction::from(action.clone()).extra())
        .collect()
}

/// The actions `principal`, or the caller if `None`, may take on the object of `scope`, in
/// one call of the authorizer. A missing object, and one the principal cannot see, answer
/// "not found".
pub(crate) async fn allowed_actions<S: IntrospectedScope, A: Authorizer>(
    authorizer: &A,
    deciding: &DecidingRequest<'_>,
    scope: AwaitingAuthorization<S>,
    principal: Option<&UserOrRole>,
) -> Result<Vec<S::Action>, AuthZError> {
    let scope = scope.open_or(S::missing)?;
    let actions = S::actions(authorizer);
    let decisions = scope
        .decide(authorizer, deciding, principal, &actions)
        .await;
    Introspection {
        can_see: Some((S::can_see(), scope.hidden())),
    }
    .answered(deciding, actions, decisions)
}

/// The question which actions a principal may take on one object.
pub(crate) struct Introspection<Action> {
    /// The action that tells whether the principal can see the object, with the refusal of one
    /// it cannot see. `None` for an object every principal can see.
    pub(crate) can_see: Option<(Action, AuthZError)>,
}

impl<Action: PartialEq + EventAction> Introspection<Action> {
    /// The allowed ones of `actions`, from their `decisions`, in order.
    ///
    /// Each action is logged with its answer by the check that decided it. A refused "can see"
    /// refuses the request.
    pub(crate) fn answered(
        self,
        deciding: &DecidingRequest<'_>,
        actions: Vec<Action>,
        decisions: Result<Vec<AuthorizationDecision>, IsAllowedActionError>,
    ) -> Result<Vec<Action>, AuthZError> {
        let allowed: Vec<Action> = actions
            .into_iter()
            .zip(decisions?)
            .filter_map(|(action, decision)| decision.allowed.then_some(action))
            .collect();
        match self.can_see {
            Some((can_see, hidden)) if !allowed.contains(&can_see) => {
                deciding.had_no_effect_where(|logged| {
                    logged.action != can_see.action_descriptor() && logged.allowed.is_some()
                });
                deciding.refused_by_extra(&can_see);
                Err(hidden)
            }
            _ => Ok(allowed),
        }
    }
}

/// Whether `authorizer` reports its subtree actions. They gate routes that answer 501 where
/// the authorizer owns its grants, so reporting them allowed there would promise an
/// operation that refuses.
fn reports_subtree_actions<A: Authorizer>(authorizer: &A) -> bool {
    authorizer.grants().is_none()
}

impl IntrospectedScope for WarehouseDecisionScope {
    type Action = CatalogWarehouseAction;

    fn actions<A: Authorizer>(authorizer: &A) -> Vec<CatalogWarehouseAction> {
        let subtree = reports_subtree_actions(authorizer);
        CatalogWarehouseAction::variants()
            .iter()
            .filter(|action| {
                subtree
                    || !matches!(
                        action,
                        CatalogWarehouseAction::ReadSubtreeGrants { .. }
                            | CatalogWarehouseAction::RevokeSubtreeGrants { .. }
                    )
            })
            .cloned()
            .collect()
    }

    fn can_see() -> CatalogWarehouseAction {
        CatalogWarehouseAction::IncludeInList
    }

    fn entity(&self) -> EntityDescriptor {
        warehouse_entity(self.warehouse().warehouse_id)
    }

    fn missing(missing: MissingObject<WarehouseId>) -> AuthZError {
        AuthZCannotUseWarehouseId::new_missing(&missing).into()
    }

    fn hidden(&self) -> AuthZError {
        AuthZCannotUseWarehouseId::new_hidden(self.warehouse().warehouse_id).into()
    }

    async fn decide<'a, A: Authorizer>(
        &'a self,
        authorizer: &'a A,
        deciding: &'a DecidingRequest<'a>,
        principal: Option<&'a UserOrRole>,
        actions: &'a [CatalogWarehouseAction],
    ) -> Result<Vec<AuthorizationDecision>, IsAllowedActionError> {
        Ok(authorizer
            .are_allowed_warehouse_actions_vec(deciding, principal, self, &as_response(actions))
            .await?
            .into_inner())
    }
}

impl IntrospectedScope for NamespaceDecisionScope {
    type Action = CatalogNamespaceAction;

    fn actions<A: Authorizer>(authorizer: &A) -> Vec<CatalogNamespaceAction> {
        let subtree = reports_subtree_actions(authorizer);
        CatalogNamespaceAction::variants()
            .iter()
            .filter(|action| {
                subtree
                    || !matches!(
                        action,
                        CatalogNamespaceAction::ReadSubtreeGrants { .. }
                            | CatalogNamespaceAction::RevokeSubtreeGrants { .. }
                    )
            })
            .cloned()
            .collect()
    }

    fn can_see() -> CatalogNamespaceAction {
        CatalogNamespaceAction::IncludeInList
    }

    fn entity(&self) -> EntityDescriptor {
        namespace_entity(self.warehouse().warehouse_id, self.requested())
    }

    fn missing(missing: MissingObject<NamespaceIdentOrId>) -> AuthZError {
        AuthZCannotSeeNamespace::new_missing(missing).into()
    }

    fn hidden(&self) -> AuthZError {
        AuthZCannotSeeNamespace::new_forbidden(
            self.warehouse().warehouse_id,
            self.requested().clone(),
        )
        .into()
    }

    async fn decide<'a, A: Authorizer>(
        &'a self,
        authorizer: &'a A,
        deciding: &'a DecidingRequest<'a>,
        principal: Option<&'a UserOrRole>,
        actions: &'a [CatalogNamespaceAction],
    ) -> Result<Vec<AuthorizationDecision>, IsAllowedActionError> {
        let namespace = &self.namespace().namespace;
        let checks: Vec<(_, AskedAction<A::NamespaceAction>)> = as_response(actions)
            .into_iter()
            .map(|asked| (namespace, asked))
            .collect();
        let deciding = &deciding.on_object_named_unless_set(self.entity());
        Ok(are_allowed_actions_on_namespaces(
            authorizer,
            deciding,
            principal,
            self.warehouse(),
            &self.parent_namespaces(),
            &checks,
            self.tags(),
        )
        .await?
        .into_inner())
    }
}

impl IntrospectedScope for TableDecisionScope {
    type Action = CatalogTableAction;

    fn actions<A: Authorizer>(_authorizer: &A) -> Vec<CatalogTableAction> {
        CatalogTableAction::variants().to_vec()
    }

    fn can_see() -> CatalogTableAction {
        CatalogTableAction::IncludeInList
    }

    fn entity(&self) -> EntityDescriptor {
        UserProvidedTable {
            warehouse_id: self.warehouse().warehouse_id,
            table: self.requested().clone(),
        }
        .descriptor()
    }

    fn missing(missing: MissingObject<TableIdentOrId>) -> AuthZError {
        AuthZCannotSeeTable::new_missing(missing).into()
    }

    fn hidden(&self) -> AuthZError {
        AuthZCannotSeeTable::new_forbidden(self.warehouse().warehouse_id, self.requested().clone())
            .into()
    }

    async fn decide<'a, A: Authorizer>(
        &'a self,
        authorizer: &'a A,
        deciding: &'a DecidingRequest<'a>,
        principal: Option<&'a UserOrRole>,
        actions: &'a [CatalogTableAction],
    ) -> Result<Vec<AuthorizationDecision>, IsAllowedActionError> {
        let actions = as_response(actions);
        let principal = ActingPrincipal::for_user(principal);
        decide_actions_on_scope::<TableKind, A, TableInfo>(
            authorizer, deciding, self, &principal, &actions,
        )
        .await
    }
}

impl IntrospectedScope for ViewDecisionScope {
    type Action = CatalogViewAction;

    fn actions<A: Authorizer>(_authorizer: &A) -> Vec<CatalogViewAction> {
        CatalogViewAction::variants().to_vec()
    }

    fn can_see() -> CatalogViewAction {
        CatalogViewAction::IncludeInList
    }

    fn entity(&self) -> EntityDescriptor {
        UserProvidedView {
            warehouse_id: self.warehouse().warehouse_id,
            view: self.requested().clone(),
        }
        .descriptor()
    }

    fn missing(missing: MissingObject<ViewIdentOrId>) -> AuthZError {
        AuthZCannotSeeView::new_missing(missing).into()
    }

    fn hidden(&self) -> AuthZError {
        AuthZCannotSeeView::new_forbidden(self.warehouse().warehouse_id, self.requested().clone())
            .into()
    }

    async fn decide<'a, A: Authorizer>(
        &'a self,
        authorizer: &'a A,
        deciding: &'a DecidingRequest<'a>,
        principal: Option<&'a UserOrRole>,
        actions: &'a [CatalogViewAction],
    ) -> Result<Vec<AuthorizationDecision>, IsAllowedActionError> {
        let actions = as_response(actions);
        let principal = ActingPrincipal::for_user(principal);
        decide_actions_on_scope::<ViewKind, A, ViewInfo>(
            authorizer, deciding, self, &principal, &actions,
        )
        .await
    }
}

impl IntrospectedScope for GenericTableDecisionScope {
    type Action = CatalogGenericTableAction;

    fn actions<A: Authorizer>(_authorizer: &A) -> Vec<CatalogGenericTableAction> {
        CatalogGenericTableAction::variants().to_vec()
    }

    fn can_see() -> CatalogGenericTableAction {
        CatalogGenericTableAction::IncludeInList
    }

    fn entity(&self) -> EntityDescriptor {
        UserProvidedGenericTable {
            warehouse_id: self.warehouse().warehouse_id,
            generic_table: self.requested().clone(),
        }
        .descriptor()
    }

    fn missing(missing: MissingObject<GenericTableIdentOrId>) -> AuthZError {
        AuthZCannotSeeGenericTable::new_missing(missing).into()
    }

    fn hidden(&self) -> AuthZError {
        AuthZCannotSeeGenericTable::new_forbidden(
            self.warehouse().warehouse_id,
            self.requested().clone(),
        )
        .into()
    }

    async fn decide<'a, A: Authorizer>(
        &'a self,
        authorizer: &'a A,
        deciding: &'a DecidingRequest<'a>,
        principal: Option<&'a UserOrRole>,
        actions: &'a [CatalogGenericTableAction],
    ) -> Result<Vec<AuthorizationDecision>, IsAllowedActionError> {
        let actions = as_response(actions);
        let principal = ActingPrincipal::for_user(principal);
        decide_actions_on_scope::<GenericTableKind, A, GenericTabularInfo>(
            authorizer, deciding, self, &principal, &actions,
        )
        .await
    }
}
