//! The decisions that tables, views and generic tables share.
//!
//! `require` and the call of the authorizer are written once, here. What differs per kind is
//! in [`TabularKind`], with one implementation each for [`TableKind`], [`ViewKind`] and
//! [`GenericTableKind`]. The helper traits that handlers and Plus call (`AuthZTableOps` and
//! its siblings) pass their calls on to these functions.

use std::collections::HashMap;

use crate::{
    WarehouseId,
    api::RequestMetadata,
    service::{
        AuthZGenericTableInfo, AuthZTableInfo, AuthZViewInfo, GenericTableIdentOrId, NamespaceId,
        NamespaceWithParent, ResolvedWarehouse, TableIdentOrId, ViewIdentOrId,
        authz::{
            ActionOnGenericTable, ActionOnTable, ActionOnView, AuthZCannotSeeGenericTable,
            AuthZCannotSeeTable, AuthZCannotSeeView, AuthZGenericTableActionForbidden,
            AuthZTableActionForbidden, AuthZViewActionForbidden, AuthorizationDecision, Authorizer,
            CatalogGenericTableAction, CatalogTableAction, CatalogViewAction, GenericTableAction,
            IsAllowedActionError, RequireGenericTableActionError, RequireTableActionError,
            RequireViewActionError, TableAction, ViewAction,
            access_check::{
                AccessCheckFacts, ActingPrincipal, AuthorizerDecisions, are_allowed_actions,
            },
            hiding_rules::{ObjectAccessOutcome, conclude_require, require_asks},
        },
        requested_objects::{
            AwaitingAuthorization, FoundOrMissing, MissingObject, TabularDecisionScope,
        },
    },
};

/// What the decisions on one kind of tabular need to know about the kind, for the tabulars
/// that `I` describes.
pub(super) trait TabularKind<A: Authorizer, I> {
    /// The authorizer's action on this kind.
    type Action: Clone + PartialEq + Send + Sync;
    /// How a request names a tabular of this kind.
    type Requested: Clone + std::fmt::Debug + Send + Sync;
    /// The error of a `require` on this kind.
    type RequireError: From<IsAllowedActionError>;
    /// The kind, as a count mismatch names it.
    const NAME: &'static str;

    /// The action that tells whether the caller can see a tabular of this kind.
    fn can_see() -> Self::Action;
    /// Whether `action` reads the grants on the tabular. Such an action also makes the
    /// tabular visible.
    fn reads_grants(action: &Self::Action) -> bool;
    /// Whether `action` reads or writes data.
    fn is_data_plane(action: &Self::Action) -> bool;
    fn warehouse_id(info: &I) -> WarehouseId;
    /// "Not found" for a tabular that is missing, or whose warehouse or namespace is
    /// missing.
    fn not_found(missing: MissingObject<Self::Requested>) -> Self::RequireError;
    /// "Not found" for a tabular the principal cannot see. `is_delegated_execution` is set
    /// for the owner of a DEFINER view.
    fn hidden(
        warehouse_id: WarehouseId,
        requested: Self::Requested,
        is_delegated_execution: bool,
    ) -> Self::RequireError;
    /// "Forbidden" for `action` on a tabular the caller can see.
    fn forbidden(
        warehouse_id: WarehouseId,
        requested: Self::Requested,
        action: &Self::Action,
    ) -> Self::RequireError;
    /// The authorizer's decisions on `actions`, each for `principal`, in order.
    fn ask_authorizer<'a>(
        authorizer: &'a A,
        metadata: &'a RequestMetadata,
        warehouse: &'a ResolvedWarehouse,
        parent_namespaces: &'a HashMap<NamespaceId, NamespaceWithParent>,
        actions: Vec<(&'a NamespaceWithParent, &'a I, Self::Action)>,
        principal: ActingPrincipal,
    ) -> AuthorizerDecisions<'a>;
}

/// Tables, as a [`TabularKind`].
pub(super) struct TableKind;

/// Views, as a [`TabularKind`].
pub(super) struct ViewKind;

/// Generic tables, as a [`TabularKind`].
pub(super) struct GenericTableKind;

impl<A: Authorizer, I: AuthZTableInfo + Sync> TabularKind<A, I> for TableKind {
    type Action = A::TableAction;
    type Requested = TableIdentOrId;
    type RequireError = RequireTableActionError;
    const NAME: &'static str = "table";

    fn can_see() -> A::TableAction {
        CatalogTableAction::GetMetadata.into()
    }

    fn reads_grants(action: &A::TableAction) -> bool {
        action.reads_grants()
    }

    fn is_data_plane(action: &A::TableAction) -> bool {
        action.is_data_plane()
    }

    fn warehouse_id(info: &I) -> WarehouseId {
        info.warehouse_id()
    }

    fn not_found(missing: MissingObject<TableIdentOrId>) -> RequireTableActionError {
        AuthZCannotSeeTable::new_missing(missing).into()
    }

    fn hidden(
        warehouse_id: WarehouseId,
        requested: TableIdentOrId,
        is_delegated_execution: bool,
    ) -> RequireTableActionError {
        AuthZCannotSeeTable::new_forbidden(warehouse_id, requested)
            .with_delegated_execution(is_delegated_execution)
            .into()
    }

    fn forbidden(
        warehouse_id: WarehouseId,
        requested: TableIdentOrId,
        action: &A::TableAction,
    ) -> RequireTableActionError {
        AuthZTableActionForbidden::new(warehouse_id, requested, action).into()
    }

    fn ask_authorizer<'a>(
        authorizer: &'a A,
        metadata: &'a RequestMetadata,
        warehouse: &'a ResolvedWarehouse,
        parent_namespaces: &'a HashMap<NamespaceId, NamespaceWithParent>,
        actions: Vec<(&'a NamespaceWithParent, &'a I, A::TableAction)>,
        principal: ActingPrincipal,
    ) -> AuthorizerDecisions<'a> {
        Box::pin(async move {
            let actions: Vec<_> = actions
                .into_iter()
                .map(|(namespace, info, action)| {
                    let action = ActionOnTable {
                        info,
                        action,
                        user: principal.user.as_ref(),
                        is_delegated_execution: principal.is_delegated_execution,
                    };
                    (namespace, action)
                })
                .collect();
            authorizer
                .are_allowed_table_actions_impl(metadata, warehouse, parent_namespaces, &actions)
                .await
        })
    }
}

impl<A: Authorizer, I: AuthZViewInfo + Sync> TabularKind<A, I> for ViewKind {
    type Action = A::ViewAction;
    type Requested = ViewIdentOrId;
    type RequireError = RequireViewActionError;
    const NAME: &'static str = "view";

    fn can_see() -> A::ViewAction {
        CatalogViewAction::GetMetadata.into()
    }

    fn reads_grants(action: &A::ViewAction) -> bool {
        action.reads_grants()
    }

    fn is_data_plane(action: &A::ViewAction) -> bool {
        action.is_data_plane()
    }

    fn warehouse_id(info: &I) -> WarehouseId {
        info.warehouse_id()
    }

    fn not_found(missing: MissingObject<ViewIdentOrId>) -> RequireViewActionError {
        AuthZCannotSeeView::new_missing(missing).into()
    }

    fn hidden(
        warehouse_id: WarehouseId,
        requested: ViewIdentOrId,
        is_delegated_execution: bool,
    ) -> RequireViewActionError {
        AuthZCannotSeeView::new_forbidden(warehouse_id, requested)
            .with_delegated_execution(is_delegated_execution)
            .into()
    }

    fn forbidden(
        warehouse_id: WarehouseId,
        requested: ViewIdentOrId,
        action: &A::ViewAction,
    ) -> RequireViewActionError {
        AuthZViewActionForbidden::new(warehouse_id, requested, action).into()
    }

    fn ask_authorizer<'a>(
        authorizer: &'a A,
        metadata: &'a RequestMetadata,
        warehouse: &'a ResolvedWarehouse,
        parent_namespaces: &'a HashMap<NamespaceId, NamespaceWithParent>,
        actions: Vec<(&'a NamespaceWithParent, &'a I, A::ViewAction)>,
        principal: ActingPrincipal,
    ) -> AuthorizerDecisions<'a> {
        Box::pin(async move {
            let actions: Vec<_> = actions
                .into_iter()
                .map(|(namespace, info, action)| {
                    let action = ActionOnView {
                        info,
                        action,
                        user: principal.user.as_ref(),
                        is_delegated_execution: principal.is_delegated_execution,
                    };
                    (namespace, action)
                })
                .collect();
            authorizer
                .are_allowed_view_actions_impl(metadata, warehouse, parent_namespaces, &actions)
                .await
        })
    }
}

impl<A: Authorizer, I: AuthZGenericTableInfo + Sync> TabularKind<A, I> for GenericTableKind {
    type Action = A::GenericTableAction;
    type Requested = GenericTableIdentOrId;
    type RequireError = RequireGenericTableActionError;
    const NAME: &'static str = "generic_table";

    fn can_see() -> A::GenericTableAction {
        CatalogGenericTableAction::GetMetadata.into()
    }

    fn reads_grants(action: &A::GenericTableAction) -> bool {
        action.reads_grants()
    }

    fn is_data_plane(action: &A::GenericTableAction) -> bool {
        action.is_data_plane()
    }

    fn warehouse_id(info: &I) -> WarehouseId {
        info.warehouse_id()
    }

    fn not_found(missing: MissingObject<GenericTableIdentOrId>) -> RequireGenericTableActionError {
        AuthZCannotSeeGenericTable::new_missing(missing).into()
    }

    fn hidden(
        warehouse_id: WarehouseId,
        requested: GenericTableIdentOrId,
        is_delegated_execution: bool,
    ) -> RequireGenericTableActionError {
        AuthZCannotSeeGenericTable::new_forbidden(warehouse_id, requested)
            .with_delegated_execution(is_delegated_execution)
            .into()
    }

    fn forbidden(
        warehouse_id: WarehouseId,
        requested: GenericTableIdentOrId,
        action: &A::GenericTableAction,
    ) -> RequireGenericTableActionError {
        AuthZGenericTableActionForbidden::new(warehouse_id, requested, action).into()
    }

    fn ask_authorizer<'a>(
        authorizer: &'a A,
        metadata: &'a RequestMetadata,
        warehouse: &'a ResolvedWarehouse,
        parent_namespaces: &'a HashMap<NamespaceId, NamespaceWithParent>,
        actions: Vec<(&'a NamespaceWithParent, &'a I, A::GenericTableAction)>,
        principal: ActingPrincipal,
    ) -> AuthorizerDecisions<'a> {
        Box::pin(async move {
            let actions: Vec<_> = actions
                .into_iter()
                .map(|(namespace, info, action)| {
                    let action = ActionOnGenericTable {
                        info,
                        action,
                        user: principal.user.as_ref(),
                        is_delegated_execution: principal.is_delegated_execution,
                    };
                    (namespace, action)
                })
                .collect();
            authorizer
                .are_allowed_generic_table_actions_impl(
                    metadata,
                    warehouse,
                    parent_namespaces,
                    &actions,
                )
                .await
        })
    }
}

/// Requires every one of `actions` on the tabular of `tabular`, of kind `K`, and in the same
/// call whether the caller can see it. A refusal names the first refused action in the order
/// given, and names the tabular as the request named it.
pub(super) async fn require_actions_on_tabular<K, A, I>(
    authorizer: &A,
    metadata: &RequestMetadata,
    tabular: AwaitingAuthorization<TabularDecisionScope<I, K::Requested>>,
    actions: &[K::Action],
) -> Result<TabularDecisionScope<I, K::Requested>, K::RequireError>
where
    K: TabularKind<A, I>,
    A: Authorizer,
    I: Sync,
{
    let scope = match tabular.open_for_decision() {
        FoundOrMissing::Found(scope) => scope,
        FoundOrMissing::Missing(missing) => return Err(K::not_found(missing)),
    };
    let asked = require_asks(&K::can_see(), actions);
    let namespace = &scope.namespace().namespace;
    let checks = asked
        .iter()
        .map(|action| {
            let principal = ActingPrincipal::caller();
            (namespace, scope.tabular(), action.clone(), principal)
        })
        .collect();
    let decisions = are_allowed_tabular_actions::<K, A, I>(
        authorizer,
        metadata,
        scope.warehouse(),
        &scope.parent_namespaces(),
        checks,
    )
    .await?;
    let allowed = decisions.into_iter().map(|decision| decision.allowed);
    let warehouse_id = scope.warehouse().warehouse_id;
    match conclude_require(asked.into_iter().zip(allowed), K::reads_grants) {
        ObjectAccessOutcome::Allowed => Ok(scope),
        ObjectAccessOutcome::Forbidden(action) => Err(K::forbidden(
            warehouse_id,
            scope.requested().clone(),
            &action,
        )),
        ObjectAccessOutcome::Hidden => {
            Err(K::hidden(warehouse_id, scope.requested().clone(), false))
        }
    }
}

/// Decides each action on its tabular of kind `K` for the principal it names, in order. One
/// access check runs per run of actions for the same principal. The parents of every
/// namespace are in `parent_namespaces`.
pub(super) async fn are_allowed_tabular_actions<K, A, I>(
    authorizer: &A,
    metadata: &RequestMetadata,
    warehouse: &ResolvedWarehouse,
    parent_namespaces: &HashMap<NamespaceId, NamespaceWithParent>,
    actions: Vec<(&NamespaceWithParent, &I, K::Action, ActingPrincipal)>,
) -> Result<Vec<AuthorizationDecision>, IsAllowedActionError>
where
    K: TabularKind<A, I>,
    A: Authorizer,
    I: Sync,
{
    #[cfg(debug_assertions)]
    {
        let namespaces: Vec<&NamespaceWithParent> = actions.iter().map(|(ns, ..)| *ns).collect();
        super::table::validate_namespace_hierarchy(&namespaces, parent_namespaces);
    }

    let mut decisions = Vec::with_capacity(actions.len());
    for run in actions.chunk_by(|(.., a), (.., b)| a == b) {
        let principal = run[0].3.clone();
        let run = run
            .iter()
            .map(|(namespace, info, action, _)| {
                let facts = AccessCheckFacts {
                    warehouse_id: Some(K::warehouse_id(info)),
                    data_plane: K::is_data_plane(action),
                };
                ((*namespace, *info, action.clone()), facts)
            })
            .collect();
        let run_decisions = are_allowed_actions(
            metadata,
            Some(warehouse.warehouse_id),
            principal,
            K::NAME,
            run,
            |undecided, principal| {
                K::ask_authorizer(
                    authorizer,
                    metadata,
                    warehouse,
                    parent_namespaces,
                    undecided,
                    principal,
                )
            },
        )
        .await?;
        decisions.extend(run_decisions);
    }
    Ok(decisions)
}

#[cfg(test)]
mod tests {
    use std::{collections::HashMap, str::FromStr as _, sync::Arc};

    use AuthorizationFailureReason::{ActionForbidden, CannotSeeResource, ResourceNotFound};
    use iceberg::TableIdent;

    use super::*;
    use crate::service::{
        GenericTableId, Location, NamespaceHierarchy, TableId, TabularInfo, UserId, ViewId,
        authz::{
            AuthZGenericTableOps as _, AuthZTableOps as _, AuthZViewOps as _,
            tests::HidingAuthorizer,
        },
        events::{
            AuthorizationFailureReason, AuthorizationFailureSource as _, context::EntityType,
        },
        requested_objects::test_objects::answer,
    };

    fn caller() -> RequestMetadata {
        RequestMetadata::test_user(UserId::new_unchecked("test", "caller"))
    }

    /// A tabular `t` in a namespace of its own, named as `requested`.
    fn scope_of<T: std::fmt::Debug + PartialEq + Copy, I>(
        warehouse_id: WarehouseId,
        tabular_id: T,
        requested: I,
    ) -> TabularDecisionScope<TabularInfo<T>, I> {
        let namespace = NamespaceHierarchy::new_with_id(warehouse_id, NamespaceId::new_random());
        let tabular = TabularInfo {
            warehouse_id,
            namespace_id: namespace.namespace_id(),
            namespace_version: 0.into(),
            warehouse_version: 0.into(),
            tabular_ident: TableIdent::new(namespace.namespace_ident().clone(), "t".to_string()),
            tabular_id,
            location: Location::from_str("s3://bucket/t").unwrap(),
            metadata_location: None,
            protected: false,
            properties: HashMap::new(),
            updated_at: None,
        };
        let warehouse = Arc::new(ResolvedWarehouse::new_with_id(warehouse_id));
        TabularDecisionScope::new(warehouse, namespace, tabular, requested)
    }

    #[tokio::test]
    async fn test_require_on_a_table_answers_for_each_outcome() {
        let warehouse_id = WarehouseId::new_random();
        let table_id = TableId::new_random();
        let scope = || scope_of(warehouse_id, table_id, TableIdentOrId::from(table_id));

        // (case, hidden, blocked action, action, the answer; `None` if allowed)
        let cases = [
            ("allowed", false, None, CatalogTableAction::Rename, None),
            (
                "hidden",
                true,
                None,
                CatalogTableAction::Rename,
                Some((404, "NoSuchTableException", CannotSeeResource)),
            ),
            (
                "an action refused",
                false,
                Some("table:Rename"),
                CatalogTableAction::Rename,
                Some((403, "TableActionForbidden", ActionForbidden)),
            ),
            (
                "a grant read makes the table visible",
                false,
                Some("table:GetMetadata"),
                CatalogTableAction::ReadGrants,
                None,
            ),
        ];
        for (case, hidden, blocked, action, expected) in cases {
            let authz = HidingAuthorizer::new();
            if hidden {
                authz.hide(&format!("table:{warehouse_id}/{table_id}"));
            }
            if let Some(blocked) = blocked {
                authz.block_action(blocked);
            }
            let result = authz
                .require_table_action(&caller(), scope().into(), action)
                .await;
            let expected = expected.map(|(code, typ, reason)| (code, typ.to_string(), reason));
            assert_eq!(result.err().map(answer), expected, "case: {case}");
        }
    }

    /// A missing warehouse or namespace answers like a missing table; the record names the
    /// missing parent.
    #[tokio::test]
    async fn test_a_missing_parent_answers_like_a_missing_table() {
        let warehouse_id = WarehouseId::new_random();
        let requested = TableIdentOrId::from(TableId::new_random());
        let missing = [
            (
                AwaitingAuthorization::missing(warehouse_id, requested.clone()),
                None,
            ),
            (
                AwaitingAuthorization::missing_parent(
                    EntityType::Namespace,
                    warehouse_id,
                    requested.clone(),
                ),
                Some(EntityType::Namespace),
            ),
            (
                AwaitingAuthorization::missing_parent(
                    EntityType::Warehouse,
                    warehouse_id,
                    requested,
                ),
                Some(EntityType::Warehouse),
            ),
        ];
        for (missing, failure_entity_type) in missing {
            let error = HidingAuthorizer::new()
                .require_table_action(&caller(), missing, CatalogTableAction::Rename)
                .await
                .unwrap_err();
            assert_eq!(error.failure_entity_type(), failure_entity_type);
            assert_eq!(
                answer(error),
                (404, "NoSuchTableException".to_string(), ResourceNotFound),
                "{failure_entity_type:?}"
            );
        }
    }

    /// A refusal names the table as the request named it, so an answer never tells the name
    /// of a table the caller named by id.
    #[tokio::test]
    async fn test_a_refusal_names_the_table_as_requested() {
        let warehouse_id = WarehouseId::new_random();
        let table_id = TableId::new_random();
        let authz = HidingAuthorizer::new();
        authz.block_action("table:Rename");

        let error = authz
            .require_table_action(
                &caller(),
                scope_of(warehouse_id, table_id, TableIdentOrId::from(table_id)).into(),
                CatalogTableAction::Rename,
            )
            .await
            .unwrap_err();

        assert_eq!(
            error.into_error_model().message,
            format!(
                "Table action `rename` forbidden on table ID '{table_id}' in warehouse `{warehouse_id}`"
            )
        );
    }

    #[tokio::test]
    async fn test_require_on_a_view_or_generic_table_answers_with_its_kinds_errors() {
        let warehouse_id = WarehouseId::new_random();
        let view_id = ViewId::new_random();
        let generic_table_id = GenericTableId::new_random();
        let view = || scope_of(warehouse_id, view_id, ViewIdentOrId::from(view_id));
        let generic_table = || {
            scope_of(
                warehouse_id,
                generic_table_id,
                GenericTableIdentOrId::from(generic_table_id),
            )
        };

        let authz = HidingAuthorizer::new();
        authz.hide(&format!("view:{warehouse_id}/{view_id}"));
        authz.hide(&format!("generic_table:{warehouse_id}/{generic_table_id}"));
        let hidden_view = authz
            .require_view_action(&caller(), view().into(), CatalogViewAction::Rename)
            .await
            .unwrap_err();
        let hidden_generic_table = authz
            .require_generic_table_action(
                &caller(),
                generic_table().into(),
                CatalogGenericTableAction::Rename,
            )
            .await
            .unwrap_err();
        assert_eq!(
            answer(hidden_view),
            (404, "NoSuchViewException".to_string(), CannotSeeResource)
        );
        assert_eq!(
            answer(hidden_generic_table),
            (
                404,
                "NoSuchGenericTableException".to_string(),
                CannotSeeResource
            )
        );

        let authz = HidingAuthorizer::new();
        authz.block_action("view:Rename");
        authz.block_action("generic_table:Rename");
        let refused_view = authz
            .require_view_action(&caller(), view().into(), CatalogViewAction::Rename)
            .await
            .unwrap_err();
        let refused_generic_table = authz
            .require_generic_table_action(
                &caller(),
                generic_table().into(),
                CatalogGenericTableAction::Rename,
            )
            .await
            .unwrap_err();
        assert_eq!(
            answer(refused_view),
            (403, "ViewActionForbidden".to_string(), ActionForbidden)
        );
        assert_eq!(
            answer(refused_generic_table),
            (
                403,
                "GenericTableActionForbidden".to_string(),
                ActionForbidden
            )
        );
    }

    #[tokio::test]
    async fn test_a_missing_view_or_generic_table_answers_with_its_kinds_errors() {
        let warehouse_id = WarehouseId::new_random();
        let view_id = ViewId::new_random();
        let generic_table_id = GenericTableId::new_random();
        let missing_view = HidingAuthorizer::new()
            .require_view_action(
                &caller(),
                AwaitingAuthorization::missing_parent(
                    EntityType::Namespace,
                    warehouse_id,
                    ViewIdentOrId::from(view_id),
                ),
                CatalogViewAction::Rename,
            )
            .await
            .unwrap_err();
        assert_eq!(
            missing_view.failure_entity_type(),
            Some(EntityType::Namespace)
        );
        assert_eq!(
            answer(missing_view),
            (404, "NoSuchViewException".to_string(), ResourceNotFound)
        );
        let missing_generic_table = HidingAuthorizer::new()
            .require_generic_table_action(
                &caller(),
                AwaitingAuthorization::missing(
                    warehouse_id,
                    GenericTableIdentOrId::from(generic_table_id),
                ),
                CatalogGenericTableAction::Rename,
            )
            .await
            .unwrap_err();
        assert_eq!(missing_generic_table.failure_entity_type(), None);
        assert_eq!(
            answer(missing_generic_table),
            (
                404,
                "NoSuchGenericTableException".to_string(),
                ResourceNotFound
            )
        );
    }
}
