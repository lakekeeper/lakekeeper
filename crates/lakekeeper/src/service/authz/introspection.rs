//! Action introspection: the actions a principal may take on one object.
//!
//! [`allowed_actions`] is written once. What differs per kind of object is in
//! [`IntrospectedScope`], implemented by the decision scope of each kind that a decision
//! takes tags for: a warehouse, a namespace, a table, a view and a generic table.

use std::future::Future;

use crate::{
    api::RequestMetadata,
    service::{
        GenericTableIdentOrId, NamespaceIdentOrId, TableIdentOrId, ViewIdentOrId, WarehouseId,
        authz::{
            ActionOnGenericTable, ActionOnTable, ActionOnView, AuthZCannotSeeGenericTable,
            AuthZCannotSeeNamespace, AuthZCannotSeeTable, AuthZCannotSeeView,
            AuthZCannotUseWarehouseId, AuthZError, AuthZGenericTableOps, AuthZTableOps,
            AuthZViewOps, Authorizer, AuthzNamespaceOps, AuthzWarehouseOps,
            CatalogGenericTableAction, CatalogNamespaceAction, CatalogTableAction,
            CatalogViewAction, CatalogWarehouseAction, IsAllowedActionError, UserOrRole,
        },
        requested_objects::{
            AwaitingAuthorization, DecisionScope, GenericTableDecisionScope, MissingObject,
            NamespaceDecisionScope, TableDecisionScope, ViewDecisionScope, WarehouseDecisionScope,
        },
    },
};

/// The decision scope of an object whose actions a principal can introspect.
pub(crate) trait IntrospectedScope: DecisionScope + Send + Sync {
    /// The actions on the object.
    type Action: Clone + PartialEq + Send + Sync;

    /// Every action that an introspection of the object reports, with `authorizer`.
    fn actions<A: Authorizer>(authorizer: &A) -> Vec<Self::Action>;
    /// The action that tells whether the principal can see the object.
    fn can_see() -> Self::Action;
    /// "Not found" for a missing object, or one whose parent is missing.
    fn missing(missing: MissingObject<Self::Requested>) -> AuthZError;
    /// "Not found" for an object the principal cannot see.
    fn hidden(&self) -> AuthZError;
    /// The authorizer's answer to each of `actions` on the object, for `principal`, or for
    /// the caller if `None`, in order.
    fn decide<'a, A: Authorizer>(
        &'a self,
        authorizer: &'a A,
        metadata: &'a RequestMetadata,
        principal: Option<&'a UserOrRole>,
        actions: &'a [Self::Action],
    ) -> impl Future<Output = Result<Vec<bool>, IsAllowedActionError>> + Send + 'a;
}

/// The actions `principal`, or the caller if `None`, may take on the object of `scope`, in
/// one call of the authorizer. A missing object, and one the principal cannot see, answer
/// "not found".
///
/// # Errors
/// "Not found" as above, or the authorizer's error.
pub(crate) async fn allowed_actions<S: IntrospectedScope, A: Authorizer>(
    authorizer: &A,
    metadata: &RequestMetadata,
    scope: AwaitingAuthorization<S>,
    principal: Option<&UserOrRole>,
) -> Result<Vec<S::Action>, AuthZError> {
    let scope = scope.open_or(S::missing)?;
    let actions = S::actions(authorizer);
    let allowed = scope
        .decide(authorizer, metadata, principal, &actions)
        .await?;
    let allowed: Vec<S::Action> = actions
        .into_iter()
        .zip(allowed)
        .filter_map(|(action, allowed)| allowed.then_some(action))
        .collect();
    if allowed.contains(&S::can_see()) {
        Ok(allowed)
    } else {
        Err(scope.hidden())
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

    fn missing(missing: MissingObject<WarehouseId>) -> AuthZError {
        AuthZCannotUseWarehouseId::new_missing(&missing).into()
    }

    fn hidden(&self) -> AuthZError {
        AuthZCannotUseWarehouseId::new_hidden(self.warehouse().warehouse_id).into()
    }

    async fn decide<'a, A: Authorizer>(
        &'a self,
        authorizer: &'a A,
        metadata: &'a RequestMetadata,
        principal: Option<&'a UserOrRole>,
        actions: &'a [CatalogWarehouseAction],
    ) -> Result<Vec<bool>, IsAllowedActionError> {
        let checks: Vec<_> = actions
            .iter()
            .map(|action| (&**self.warehouse(), action.clone()))
            .collect();
        Ok(authorizer
            .are_allowed_warehouse_actions_vec(metadata, principal, &checks)
            .await?
            .into_allowed())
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
        metadata: &'a RequestMetadata,
        principal: Option<&'a UserOrRole>,
        actions: &'a [CatalogNamespaceAction],
    ) -> Result<Vec<bool>, IsAllowedActionError> {
        let namespace = &self.namespace().namespace;
        let checks: Vec<_> = actions
            .iter()
            .map(|action| (namespace, action.clone()))
            .collect();
        Ok(authorizer
            .are_allowed_namespace_actions_vec(
                metadata,
                principal,
                self.warehouse(),
                &self.parent_namespaces(),
                &checks,
            )
            .await?
            .into_allowed())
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
        metadata: &'a RequestMetadata,
        principal: Option<&'a UserOrRole>,
        actions: &'a [CatalogTableAction],
    ) -> Result<Vec<bool>, IsAllowedActionError> {
        let namespace = &self.namespace().namespace;
        let checks: Vec<_> = actions
            .iter()
            .map(|action| {
                let check = ActionOnTable {
                    info: self.tabular(),
                    action: action.clone(),
                    user: principal,
                    is_delegated_execution: false,
                };
                (namespace, check)
            })
            .collect();
        Ok(authorizer
            .are_allowed_table_actions_vec(
                metadata,
                self.warehouse(),
                &self.parent_namespaces(),
                &checks,
            )
            .await?
            .into_allowed())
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
        metadata: &'a RequestMetadata,
        principal: Option<&'a UserOrRole>,
        actions: &'a [CatalogViewAction],
    ) -> Result<Vec<bool>, IsAllowedActionError> {
        let namespace = &self.namespace().namespace;
        let checks: Vec<_> = actions
            .iter()
            .map(|action| {
                let check = ActionOnView {
                    info: self.tabular(),
                    action: action.clone(),
                    user: principal,
                    is_delegated_execution: false,
                };
                (namespace, check)
            })
            .collect();
        Ok(authorizer
            .are_allowed_view_actions_vec(
                metadata,
                self.warehouse(),
                &self.parent_namespaces(),
                &checks,
            )
            .await?
            .into_allowed())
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
        metadata: &'a RequestMetadata,
        principal: Option<&'a UserOrRole>,
        actions: &'a [CatalogGenericTableAction],
    ) -> Result<Vec<bool>, IsAllowedActionError> {
        let namespace = &self.namespace().namespace;
        let checks: Vec<_> = actions
            .iter()
            .map(|action| {
                let check = ActionOnGenericTable {
                    info: self.tabular(),
                    action: action.clone(),
                    user: principal,
                    is_delegated_execution: false,
                };
                (namespace, check)
            })
            .collect();
        Ok(authorizer
            .are_allowed_generic_table_actions_vec(
                metadata,
                self.warehouse(),
                &self.parent_namespaces(),
                &checks,
            )
            .await?
            .into_allowed())
    }
}
