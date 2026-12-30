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
        AuthZGenericTableInfo, AuthZTableInfo, AuthZViewInfo, GenericTableIdentOrId,
        GenericTabularInfo, NamespaceId, NamespaceWithParent, ResolvedWarehouse, TableIdentOrId,
        TableInfo, TabularId, TabularIdentOrId, TabularIdentOwned, ViewIdentOrId, ViewInfo,
        authz::{
            ActionOnGenericTable, ActionOnTable, ActionOnView, AuthZCannotSeeGenericTable,
            AuthZCannotSeeTable, AuthZCannotSeeView, AuthZCannotUseWarehouseId, AuthZError,
            AuthZGenericTableActionForbidden, AuthZTableActionForbidden, AuthZViewActionForbidden,
            AuthorizationCountMismatch, AuthorizationDecision, Authorizer,
            CatalogGenericTableAction, CatalogTableAction, CatalogViewAction, GenericTableAction,
            IsAllowedActionError, MustUse, RefusalAnsweredAsNotFound, RequestedTask,
            RequireGenericTableActionError, RequireTableActionError, RequireViewActionError,
            TableAction, UserOrRole, ViewAction,
            access_check::{
                AccessCheckFacts, ActingPrincipal, AuthorizerDecisions, AuthorizerQuestion,
                ObjectKind, are_allowed_actions_on_objects,
            },
            hiding_rules::{
                ObjectAccessOutcome, ReadsGrants, Refusal, apply_hiding_rules, conclude_require,
                require_asks,
            },
        },
        events::{AuthorizationFailureReason, context::EntityType},
        requested_objects::{
            AwaitingAuthorization, FoundOrMissing, MissingObject, NamedTabular,
            ObjectBatchDecisionScope, TabularDecisionScope, TagsOfRequestedObjects,
            require_decision_tags, tabular_tag_targets,
        },
        tasks::TaskId,
    },
};

/// What the decisions on one kind of tabular need to know about the kind, for the tabulars
/// that `I` describes.
pub(super) trait TabularKind<A: Authorizer, I> {
    /// The authorizer's action on this kind.
    type Action: Clone + PartialEq + Send + Sync + ReadsGrants;
    /// How a request names a tabular of this kind.
    type Requested: Clone + std::fmt::Debug + Send + Sync;
    /// The error of a `require` on this kind.
    type RequireError: From<IsAllowedActionError>;
    /// The kind, as a count mismatch names it.
    const NAME: &'static str;

    /// The action that tells whether the caller can see a tabular of this kind.
    fn can_see() -> Self::Action;
    /// Whether `action` reads or writes data.
    fn is_data_plane(action: &Self::Action) -> bool;
    fn warehouse_id(info: &I) -> WarehouseId;
    fn namespace_id(info: &I) -> NamespaceId;
    fn tabular_id(info: &I) -> TabularId;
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
    /// The authorizer's decisions on `questions`, all for `principal`, in order.
    fn ask_authorizer<'a>(
        authorizer: &'a A,
        metadata: &'a RequestMetadata,
        warehouse: &'a ResolvedWarehouse,
        parent_namespaces: &'a HashMap<NamespaceId, NamespaceWithParent>,
        questions: QuestionsOnTabulars<'a, I, Self::Action>,
        principal: ActingPrincipal,
        tags: &'a TagsOfRequestedObjects,
    ) -> AuthorizerDecisions<'a>;
}

/// Questions to the authorizer, each with the tabular it is about and that tabular's namespace.
pub(super) type QuestionsOnTabulars<'a, I, Action> =
    Vec<((&'a NamespaceWithParent, &'a I), AuthorizerQuestion<Action>)>;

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

    fn is_data_plane(action: &A::TableAction) -> bool {
        action.is_data_plane()
    }

    fn warehouse_id(info: &I) -> WarehouseId {
        info.warehouse_id()
    }

    fn namespace_id(info: &I) -> NamespaceId {
        info.namespace_id()
    }

    fn tabular_id(info: &I) -> TabularId {
        TabularId::Table(info.table_id())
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
        questions: QuestionsOnTabulars<'a, I, A::TableAction>,
        principal: ActingPrincipal,
        tags: &'a TagsOfRequestedObjects,
    ) -> AuthorizerDecisions<'a> {
        Box::pin(async move {
            let questions: Vec<_> = questions
                .into_iter()
                .map(|((namespace, info), action)| (namespace, ActionOnTable { info, action }))
                .collect();
            authorizer
                .are_allowed_table_actions_impl(
                    metadata,
                    &principal,
                    warehouse,
                    parent_namespaces,
                    &questions,
                    tags,
                )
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

    fn is_data_plane(action: &A::ViewAction) -> bool {
        action.is_data_plane()
    }

    fn warehouse_id(info: &I) -> WarehouseId {
        info.warehouse_id()
    }

    fn namespace_id(info: &I) -> NamespaceId {
        info.namespace_id()
    }

    fn tabular_id(info: &I) -> TabularId {
        TabularId::View(info.view_id())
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
        questions: QuestionsOnTabulars<'a, I, A::ViewAction>,
        principal: ActingPrincipal,
        tags: &'a TagsOfRequestedObjects,
    ) -> AuthorizerDecisions<'a> {
        Box::pin(async move {
            let questions: Vec<_> = questions
                .into_iter()
                .map(|((namespace, info), action)| (namespace, ActionOnView { info, action }))
                .collect();
            authorizer
                .are_allowed_view_actions_impl(
                    metadata,
                    &principal,
                    warehouse,
                    parent_namespaces,
                    &questions,
                    tags,
                )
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

    fn is_data_plane(action: &A::GenericTableAction) -> bool {
        action.is_data_plane()
    }

    fn warehouse_id(info: &I) -> WarehouseId {
        info.warehouse_id()
    }

    fn namespace_id(info: &I) -> NamespaceId {
        info.namespace_id()
    }

    fn tabular_id(info: &I) -> TabularId {
        TabularId::GenericTable(info.generic_table_id())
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
        questions: QuestionsOnTabulars<'a, I, A::GenericTableAction>,
        principal: ActingPrincipal,
        tags: &'a TagsOfRequestedObjects,
    ) -> AuthorizerDecisions<'a> {
        Box::pin(async move {
            let questions: Vec<_> = questions
                .into_iter()
                .map(|((namespace, info), action)| {
                    (namespace, ActionOnGenericTable { info, action })
                })
                .collect();
            authorizer
                .are_allowed_generic_table_actions_impl(
                    metadata,
                    &principal,
                    warehouse,
                    parent_namespaces,
                    &questions,
                    tags,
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
    let can_see = K::can_see();
    let can_see_is_required = actions.contains(&can_see);
    let asked = require_asks(&can_see, actions);
    let principal = ActingPrincipal::caller();
    let allowed = are_allowed_actions_on_scope::<K, A, I, _>(
        authorizer, metadata, &scope, &principal, &asked,
    )
    .await?;
    let warehouse_id = scope.warehouse().warehouse_id;
    let decided = asked.into_iter().zip(allowed);
    match conclude_require(decided, can_see_is_required) {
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
    tags: &TagsOfRequestedObjects,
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
                (((*namespace, *info), action.clone()), facts)
            })
            .collect();
        let kind = ObjectKind {
            name: K::NAME,
            id: |(_, info): &(&NamespaceWithParent, &I)| {
                format!("{}/{}", K::warehouse_id(info), *K::tabular_id(info))
            },
        };
        let run_decisions = are_allowed_actions_on_objects(
            metadata,
            Some(warehouse.warehouse_id),
            principal,
            kind,
            run,
            |questions, principal| {
                let targets = questions.iter().flat_map(|((namespace, info), _)| {
                    let warehouse_id = K::warehouse_id(info);
                    let tabular_id = K::tabular_id(info);
                    tabular_tag_targets(warehouse_id, *namespace, parent_namespaces, tabular_id)
                });
                if let Err(not_read) = require_decision_tags(authorizer, tags, targets) {
                    return Box::pin(async move { Err(not_read.into()) });
                }
                K::ask_authorizer(
                    authorizer,
                    metadata,
                    warehouse,
                    parent_namespaces,
                    questions,
                    principal,
                    tags,
                )
            },
        )
        .await?;
        decisions.extend(run_decisions);
    }
    Ok(decisions)
}

/// The authorizer's answer to each of `actions` on the tabular of `scope`, for `principal`,
/// in order: one call of the authorizer.
pub(super) async fn are_allowed_actions_on_scope<K, A, I, R>(
    authorizer: &A,
    metadata: &RequestMetadata,
    scope: &TabularDecisionScope<I, R>,
    principal: &ActingPrincipal,
    actions: &[K::Action],
) -> Result<Vec<bool>, IsAllowedActionError>
where
    K: TabularKind<A, I>,
    A: Authorizer,
    I: Sync,
{
    let decisions =
        decide_actions_on_scope::<K, A, I, R>(authorizer, metadata, scope, principal, actions)
            .await?;
    Ok(decisions
        .into_iter()
        .map(|decision| decision.allowed)
        .collect())
}

/// The decision on each of `actions` on the tabular of `scope`, for `principal`, in order,
/// with the factors that determined it: one call of the authorizer.
pub(super) async fn decide_actions_on_scope<K, A, I, R>(
    authorizer: &A,
    metadata: &RequestMetadata,
    scope: &TabularDecisionScope<I, R>,
    principal: &ActingPrincipal,
    actions: &[K::Action],
) -> Result<Vec<AuthorizationDecision>, IsAllowedActionError>
where
    K: TabularKind<A, I>,
    A: Authorizer,
    I: Sync,
{
    let namespace = &scope.namespace().namespace;
    let checks = actions
        .iter()
        .map(|action| {
            (
                namespace,
                scope.tabular(),
                action.clone(),
                principal.clone(),
            )
        })
        .collect();
    are_allowed_tabular_actions::<K, A, I>(
        authorizer,
        metadata,
        scope.warehouse(),
        &scope.parent_namespaces(),
        checks,
        scope.tags(),
    )
    .await
}

/// [`are_allowed_actions_on_scope`] for `for_user`, or for the caller if `None`, with one
/// answer for each of `actions`.
pub(super) async fn are_allowed_actions_on_scope_arr<K, A, I, R, const N: usize>(
    authorizer: &A,
    metadata: &RequestMetadata,
    scope: &TabularDecisionScope<I, R>,
    for_user: Option<&UserOrRole>,
    actions: [K::Action; N],
) -> Result<MustUse<[bool; N]>, IsAllowedActionError>
where
    K: TabularKind<A, I>,
    A: Authorizer,
    I: Sync,
{
    let principal = ActingPrincipal::for_user(for_user);
    let allowed = are_allowed_actions_on_scope::<K, A, I, R>(
        authorizer, metadata, scope, &principal, &actions,
    )
    .await?;
    let n_returned = allowed.len();
    let allowed: [bool; N] = allowed
        .try_into()
        .map_err(|_| AuthorizationCountMismatch::new(N, n_returned, K::NAME))?;
    Ok(MustUse::from(allowed))
}

/// Decides, for the caller, each action on its tabular of kind `K`, all of them in the
/// warehouse of `batch`, such as the tabulars of a page of a listing: one call of the
/// authorizer. A tabular whose namespace is not in `batch`, or is outdated there, is refused.
pub(super) async fn are_allowed_actions_in_batch<K, A, I>(
    authorizer: &A,
    metadata: &RequestMetadata,
    batch: &ObjectBatchDecisionScope,
    tabulars: &[(&I, K::Action)],
) -> Result<Vec<AuthorizationDecision>, IsAllowedActionError>
where
    K: TabularKind<A, I>,
    A: Authorizer,
    I: Sync,
{
    let mut positions = Vec::with_capacity(tabulars.len());
    let mut checks = Vec::with_capacity(tabulars.len());
    for (position, (info, action)) in tabulars.iter().enumerate() {
        if let Some(namespace) = batch.current_namespace(K::namespace_id(info)) {
            positions.push(position);
            checks.push((namespace, *info, action.clone(), ActingPrincipal::caller()));
        }
    }
    let decisions = are_allowed_tabular_actions::<K, A, I>(
        authorizer,
        metadata,
        batch.warehouse(),
        batch.namespaces(),
        checks,
        batch.tags(),
    )
    .await?;
    let mut decided = vec![AuthorizationDecision::deny(); tabulars.len()];
    for (position, decision) in positions.into_iter().zip(decisions) {
        decided[position] = decision;
    }
    Ok(decided)
}

/// The refusal that answers for `tasks`, in request order, if one is refused. `decided` holds
/// the refusals of the tasks' tabulars, by their position in the batch, which lists the
/// tabulars in the order of their tasks, each with the type of the entity that failed. A task
/// that is missing answers "task not found", and a task whose tabular is missing or hidden
/// answers what `answer_hidden` gives for it; the first of them answers before a refused one.
pub(super) fn refusal_for_tasks(
    tasks: Vec<RequestedTask>,
    decided: Vec<(usize, Refusal<AuthZError>, EntityType)>,
    answer_hidden: fn(TaskId, AuthZError, EntityType) -> AuthZError,
) -> Option<AuthZError> {
    // The position in the request and the id of each task of a tabular, in batch order.
    let tasks_of_tabulars: Vec<(usize, TaskId)> = tasks
        .iter()
        .enumerate()
        .filter_map(|(position, task)| match task {
            RequestedTask::OfTabular(task_id) => Some((position, *task_id)),
            RequestedTask::Missing(_) | RequestedTask::Refused(_) => None,
        })
        .collect();
    let mut refusals = Vec::with_capacity(tasks.len());
    for (position, task) in tasks.into_iter().enumerate() {
        match task {
            RequestedTask::Missing(task_id) => {
                let reason = AuthorizationFailureReason::ResourceNotFound;
                let missing =
                    RefusalAnsweredAsNotFound::task_not_found(task_id, reason, EntityType::Task);
                refusals.push((position, Refusal::Hides(missing.into())));
            }
            RequestedTask::Refused(refusal) => refusals.push((position, Refusal::Forbids(refusal))),
            RequestedTask::OfTabular(_) => {}
        }
    }
    for (batch_position, refusal, failed) in decided {
        refusals.push(match (tasks_of_tabulars.get(batch_position), refusal) {
            (Some(&(position, task_id)), Refusal::Hides(refusal)) => (
                position,
                Refusal::Hides(answer_hidden(task_id, refusal, failed)),
            ),
            (Some(&(position, _)), refusal) => (position, refusal),
            // A refusal of a batch without a task of a tabular answers after the tasks.
            (None, refusal) => (usize::MAX, refusal),
        });
    }
    refusals.sort_unstable_by_key(|(position, _)| *position);
    apply_hiding_rules(refusals.into_iter().map(|(_, refusal)| refusal))
}

/// The refusals of the tabulars of tasks, which `batch` names in the order of their tasks,
/// each with its position in the batch and the type of the entity that failed: one call of the
/// authorizer per kind.
pub(super) async fn refusals_on_tabulars_of_tasks<A: Authorizer>(
    authorizer: &A,
    metadata: &RequestMetadata,
    batch: AwaitingAuthorization<ObjectBatchDecisionScope>,
    table_action: &A::TableAction,
    view_action: &A::ViewAction,
    generic_table_action: &A::GenericTableAction,
) -> Result<Vec<(usize, Refusal<AuthZError>, EntityType)>, IsAllowedActionError> {
    let batch = match open_batch(batch) {
        Ok(batch) => batch,
        // The warehouse of the batch is still out of date after a reload: it hides every
        // tabular, and the first of them in request order answers.
        Err(refusal) => return Ok(vec![(0, Refusal::Hides(refusal), EntityType::Warehouse)]),
    };
    let refusals = refusals_on_named_tabulars(
        authorizer,
        metadata,
        &batch,
        table_action,
        view_action,
        generic_table_action,
    )
    .await?;
    Ok(refusals
        .into_iter()
        .map(|(position, refusal)| {
            let tabular = entity_type_of(&batch.named_tabulars()[position]);
            (position, refusal, tabular)
        })
        .collect())
}

/// The entity type of `named`.
pub(super) fn entity_type_of(named: &NamedTabular) -> EntityType {
    match named {
        NamedTabular::Table(_) => EntityType::Table,
        NamedTabular::View(_) => EntityType::View,
        NamedTabular::GenericTable(_) => EntityType::GenericTable,
    }
}

/// The refusals of the tabulars `batch` names, with their positions in request order: a missing
/// tabular hides, and each found one is asked whether the caller can see it and the action of
/// its kind, in one call of the authorizer per kind.
pub(super) async fn refusals_on_named_tabulars<A: Authorizer>(
    authorizer: &A,
    metadata: &RequestMetadata,
    batch: &ObjectBatchDecisionScope,
    table_action: &A::TableAction,
    view_action: &A::ViewAction,
    generic_table_action: &A::GenericTableAction,
) -> Result<Vec<(usize, Refusal<AuthZError>)>, IsAllowedActionError> {
    let mut refusals = Vec::new();
    let mut tables = Vec::new();
    let mut views = Vec::new();
    let mut generic_tables = Vec::new();
    for (position, named) in batch.named_tabulars().iter().enumerate() {
        match named {
            NamedTabular::Table(FoundOrMissing::Found(table)) => {
                tables.push(NamedAsk::new(position, table, table_action.clone()));
            }
            NamedTabular::View(FoundOrMissing::Found(view)) => {
                views.push(NamedAsk::new(position, view, view_action.clone()));
            }
            NamedTabular::GenericTable(FoundOrMissing::Found(generic_table)) => {
                let action = generic_table_action.clone();
                generic_tables.push(NamedAsk::new(position, generic_table, action));
            }
            NamedTabular::Table(FoundOrMissing::Missing(_))
            | NamedTabular::View(FoundOrMissing::Missing(_))
            | NamedTabular::GenericTable(FoundOrMissing::Missing(_)) => {
                let refusal = missing_refusal(named);
                refusals.extend(refusal.map(|refusal| (position, Refusal::Hides(refusal))));
            }
        }
    }
    let (tables, views, generic_tables) = tokio::try_join!(
        decide_named_tabulars::<TableKind, A, TableInfo>(authorizer, metadata, batch, tables),
        decide_named_tabulars::<ViewKind, A, ViewInfo>(authorizer, metadata, batch, views),
        decide_named_tabulars::<GenericTableKind, A, GenericTabularInfo>(
            authorizer,
            metadata,
            batch,
            generic_tables,
        ),
    )?;
    refusals.extend(tables.into_iter().chain(views).chain(generic_tables));
    Ok(refusals)
}

/// "Not found" for `named` if it is missing.
pub(super) fn missing_refusal(named: &NamedTabular) -> Option<AuthZError> {
    match named {
        NamedTabular::Table(FoundOrMissing::Missing(missing)) => {
            Some(AuthZCannotSeeTable::new_missing(missing.clone()).into())
        }
        NamedTabular::View(FoundOrMissing::Missing(missing)) => {
            Some(AuthZCannotSeeView::new_missing(missing.clone()).into())
        }
        NamedTabular::GenericTable(FoundOrMissing::Missing(missing)) => {
            Some(AuthZCannotSeeGenericTable::new_missing(missing.clone()).into())
        }
        NamedTabular::Table(FoundOrMissing::Found(_))
        | NamedTabular::View(FoundOrMissing::Found(_))
        | NamedTabular::GenericTable(FoundOrMissing::Found(_)) => None,
    }
}

/// The batch, or "not found" for its first tabular if its warehouse is missing or hidden.
pub(super) fn open_batch(
    batch: AwaitingAuthorization<ObjectBatchDecisionScope>,
) -> Result<ObjectBatchDecisionScope, AuthZError> {
    let missing = match batch.open_for_decision() {
        FoundOrMissing::Found(batch) => return Ok(batch),
        FoundOrMissing::Missing(missing) => missing,
    };
    let Some(first) = missing.requested().first().cloned() else {
        let warehouse_id = missing.warehouse_id();
        let missing = missing.map_requested(|_| warehouse_id);
        return Err(AuthZCannotUseWarehouseId::new_missing(&missing).into());
    };
    Err(missing_tabular_answer(missing.map_requested(|_| first)))
}

/// "Not found" for the tabular that `missing` names, as its kind answers it.
pub(super) fn missing_tabular_answer(missing: MissingObject<TabularIdentOrId>) -> AuthZError {
    match missing.requested().clone() {
        TabularIdentOrId::Id(TabularId::Table(id)) => {
            AuthZCannotSeeTable::new_missing(missing.map_requested(|_| id.into())).into()
        }
        TabularIdentOrId::Ident(TabularIdentOwned::Table(ident)) => {
            AuthZCannotSeeTable::new_missing(missing.map_requested(|_| ident.into())).into()
        }
        TabularIdentOrId::Id(TabularId::View(id)) => {
            AuthZCannotSeeView::new_missing(missing.map_requested(|_| id.into())).into()
        }
        TabularIdentOrId::Ident(TabularIdentOwned::View(ident)) => {
            AuthZCannotSeeView::new_missing(missing.map_requested(|_| ident.into())).into()
        }
        TabularIdentOrId::Id(TabularId::GenericTable(id)) => {
            AuthZCannotSeeGenericTable::new_missing(missing.map_requested(|_| id.into())).into()
        }
        TabularIdentOrId::Ident(TabularIdentOwned::GenericTable(ident)) => {
            AuthZCannotSeeGenericTable::new_missing(missing.map_requested(|_| ident.into())).into()
        }
    }
}

/// A found tabular of a batch that a decision asks about: its position in the request, its
/// scope, and the action asked on it.
pub(super) struct NamedAsk<'b, T, I, Action> {
    position: usize,
    tabular: &'b TabularDecisionScope<T, I>,
    action: Action,
}

impl<'b, T, I, Action> NamedAsk<'b, T, I, Action> {
    pub(super) fn new(
        position: usize,
        tabular: &'b TabularDecisionScope<T, I>,
        action: Action,
    ) -> Self {
        Self {
            position,
            tabular,
            action,
        }
    }
}

/// The refusals of `tabulars`, found tabulars of kind `K` of `batch`. "Can see", then the
/// action, is asked on each, in one call of the authorizer.
pub(super) async fn decide_named_tabulars<K, A, I>(
    authorizer: &A,
    metadata: &RequestMetadata,
    batch: &ObjectBatchDecisionScope,
    tabulars: Vec<NamedAsk<'_, I, K::Requested, K::Action>>,
) -> Result<Vec<(usize, Refusal<AuthZError>)>, IsAllowedActionError>
where
    K: TabularKind<A, I, RequireError: Into<AuthZError>>,
    A: Authorizer,
    I: Sync,
{
    let checks = tabulars
        .iter()
        .flat_map(|ask| {
            [K::can_see(), ask.action.clone()].map(|action| {
                let namespace = &ask.tabular.namespace().namespace;
                let principal = ActingPrincipal::caller();
                (namespace, ask.tabular.tabular(), action, principal)
            })
        })
        .collect();
    let decisions = are_allowed_tabular_actions::<K, A, I>(
        authorizer,
        metadata,
        batch.warehouse(),
        batch.namespaces(),
        checks,
        batch.tags(),
    )
    .await?;
    let warehouse_id = batch.warehouse().warehouse_id;
    let refusals = tabulars
        .into_iter()
        .zip(decisions.as_chunks::<2>().0)
        .filter_map(|(ask, [can_see, allowed])| {
            let decided = [
                (K::can_see(), can_see.allowed),
                (ask.action, allowed.allowed),
            ];
            let requested = ask.tabular.requested().clone();
            // The action is decided next to "can see" also when it is that action.
            let refusal = match conclude_require(decided, false) {
                ObjectAccessOutcome::Allowed => return None,
                ObjectAccessOutcome::Hidden => {
                    Refusal::Hides(K::hidden(warehouse_id, requested, false).into())
                }
                ObjectAccessOutcome::Forbidden(action) => {
                    Refusal::Forbids(K::forbidden(warehouse_id, requested, &action).into())
                }
            };
            Some((ask.position, refusal))
        })
        .collect();
    Ok(refusals)
}

/// The batch, or the refusal that answers for it: the first missing or hidden tabular in
/// request order, before any forbidden one.
pub(super) fn answer_in_request_order(
    batch: ObjectBatchDecisionScope,
    mut refusals: Vec<(usize, Refusal<AuthZError>)>,
) -> Result<ObjectBatchDecisionScope, AuthZError> {
    refusals.sort_unstable_by_key(|(position, _)| *position);
    match apply_hiding_rules(refusals.into_iter().map(|(_, refusal)| refusal)) {
        Some(refusal) => Err(refusal),
        None => Ok(batch),
    }
}

#[cfg(test)]
mod tests {
    use std::{collections::HashMap, str::FromStr as _, sync::Arc};

    use AuthorizationFailureReason::{ActionForbidden, CannotSeeResource, ResourceNotFound};
    use iceberg::TableIdent;

    use super::*;
    use crate::service::{
        GenericTableId, Location, NamespaceHierarchy, TableId, TabularInfo, TagTarget, TagWithName,
        TagsToRead, UserId, ViewId, ViewOrTableInfo,
        authz::{
            AuthZGenericTableOps as _, AuthZTableOps as _, AuthZViewOps as _,
            BackendUnavailableOrCountMismatch, answer_for_task, tests::HidingAuthorizer,
        },
        events::{
            AuthorizationFailureReason, AuthorizationFailureSource as _, context::EntityType,
        },
        requested_objects::{ArcTagsOfRequestedObjects, test_objects::answer},
    };

    /// One tag named `name` on `target`.
    fn tag(target: TagTarget, name: &str) -> TagWithName {
        TagWithName::new_for_tests(target, name, None)
    }

    /// The tags of `targets`, read with `rows` on them.
    fn read(targets: &[TagTarget], rows: Vec<TagWithName>) -> ArcTagsOfRequestedObjects {
        let reads: Vec<TagsToRead> = targets.iter().copied().map(TagsToRead::Target).collect();
        Arc::new(TagsOfRequestedObjects::from_rows(&reads, rows))
    }

    fn caller() -> RequestMetadata {
        RequestMetadata::test_user(UserId::new_unchecked("test", "caller"))
    }

    /// The client's status, error type and message, and the reason and failed entity the
    /// record carries.
    fn task_answer(
        error: AuthZError,
    ) -> (
        u16,
        String,
        String,
        AuthorizationFailureReason,
        Option<EntityType>,
    ) {
        let (reason, failed) = (error.to_failure_reason(), error.failure_entity_type());
        let model = error.into_error_model();
        (model.code, model.r#type, model.message, reason, failed)
    }

    /// Controlling tasks answers for the first task in request order that is missing, or whose
    /// tabular is hidden, before a refused one: also when a task of a tabular comes after
    /// other tasks in the request, and when a warehouse still outdated after a reload hides
    /// every tabular.
    #[test]
    fn test_tasks_answer_for_the_first_missing_or_hidden_task_in_request_order() {
        let warehouse_id = WarehouseId::new_random();
        let task = || TaskId::from(uuid::Uuid::now_v7());
        let (missing, of_hidden) = (task(), task());
        let hidden = || -> AuthZError {
            AuthZCannotSeeTable::new_forbidden(warehouse_id, TableId::new_random()).into()
        };
        let forbidden = || -> AuthZError {
            let table = TableIdentOrId::from(TableId::new_random());
            AuthZTableActionForbidden::new(warehouse_id, table, &CatalogTableAction::ControlTasks)
                .into()
        };
        let missing_task = || {
            task_answer(
                RefusalAnsweredAsNotFound::task_not_found(
                    missing,
                    ResourceNotFound,
                    EntityType::Task,
                )
                .into(),
            )
        };

        let answered = refusal_for_tasks(
            vec![
                RequestedTask::Refused(forbidden()),
                RequestedTask::Missing(missing),
                RequestedTask::OfTabular(of_hidden),
            ],
            vec![(0, Refusal::Hides(hidden()), EntityType::Table)],
            answer_for_task,
        );
        assert_eq!(task_answer(answered.unwrap()), missing_task());

        let answered = refusal_for_tasks(
            vec![
                RequestedTask::Missing(missing),
                RequestedTask::OfTabular(of_hidden),
            ],
            vec![(0, Refusal::Hides(hidden()), EntityType::Warehouse)],
            answer_for_task,
        );
        assert_eq!(task_answer(answered.unwrap()), missing_task());

        let answered = refusal_for_tasks(
            vec![
                RequestedTask::OfTabular(of_hidden),
                RequestedTask::Missing(missing),
            ],
            vec![(0, Refusal::Hides(hidden()), EntityType::Warehouse)],
            answer_for_task,
        );
        assert_eq!(
            task_answer(answered.unwrap()),
            task_answer(
                RefusalAnsweredAsNotFound::task_not_found(
                    of_hidden,
                    CannotSeeResource,
                    EntityType::Warehouse
                )
                .into()
            )
        );
    }

    /// With the warehouse of the tasks' tabulars missing, or still outdated after a reload,
    /// controlling tasks answers for the first task in request order: a missing task, or a
    /// task whose tabular the warehouse hides.
    #[tokio::test]
    async fn test_tasks_in_a_missing_warehouse_answer_in_request_order() {
        let warehouse_id = WarehouseId::new_random();
        let table_id = TableId::new_random();
        let (missing, of_table) = (
            TaskId::from(uuid::Uuid::now_v7()),
            TaskId::from(uuid::Uuid::now_v7()),
        );
        let control = async |tasks: Vec<RequestedTask>| {
            let batch = AwaitingAuthorization::missing_parent(
                EntityType::Warehouse,
                warehouse_id,
                vec![TabularIdentOrId::Id(TabularId::Table(table_id))],
            );
            HidingAuthorizer::new()
                .require_tabular_actions_for_tasks(
                    &caller(),
                    batch,
                    tasks,
                    CatalogTableAction::ControlTasks,
                    CatalogViewAction::ControlTasks,
                    CatalogGenericTableAction::ControlTasks,
                )
                .await
                .unwrap_err()
        };
        let task_not_found = |task_id, reason, failed| {
            task_answer(RefusalAnsweredAsNotFound::task_not_found(task_id, reason, failed).into())
        };

        let answered = control(vec![
            RequestedTask::Missing(missing),
            RequestedTask::OfTabular(of_table),
        ])
        .await;
        assert_eq!(
            task_answer(answered),
            task_not_found(missing, ResourceNotFound, EntityType::Task)
        );

        let answered = control(vec![
            RequestedTask::OfTabular(of_table),
            RequestedTask::Missing(missing),
        ])
        .await;
        assert_eq!(
            task_answer(answered),
            task_not_found(of_table, ResourceNotFound, EntityType::Warehouse)
        );
    }

    /// A tabular `t` in a namespace of its own, named as `requested`.
    fn scope_of<T: std::fmt::Debug + PartialEq + Copy, I>(
        warehouse_id: WarehouseId,
        tabular_id: T,
        requested: I,
    ) -> TabularDecisionScope<TabularInfo<T>, I> {
        let namespace = NamespaceHierarchy::new_with_id(warehouse_id, NamespaceId::new_random());
        let tabular_ident = TableIdent::new(
            namespace.requested_namespace_ident().clone(),
            "t".to_string(),
        );
        let tabular = TabularInfo {
            warehouse_id,
            namespace_id: namespace.namespace_id(),
            namespace_version: 0.into(),
            warehouse_version: 0.into(),
            canonical_ident: tabular_ident.clone(),
            requested_ident: tabular_ident,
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

    /// A batch of `named` in `warehouse_id`, with the namespaces of the tabulars found.
    fn batch_of(
        warehouse_id: WarehouseId,
        named: Vec<NamedTabular>,
    ) -> AwaitingAuthorization<ObjectBatchDecisionScope> {
        let namespaces = named
            .iter()
            .filter_map(|named| match named {
                NamedTabular::Table(FoundOrMissing::Found(table)) => Some(table.namespace()),
                NamedTabular::View(FoundOrMissing::Found(view)) => Some(view.namespace()),
                NamedTabular::GenericTable(FoundOrMissing::Found(generic_table)) => {
                    Some(generic_table.namespace())
                }
                NamedTabular::Table(FoundOrMissing::Missing(_))
                | NamedTabular::View(FoundOrMissing::Missing(_))
                | NamedTabular::GenericTable(FoundOrMissing::Missing(_)) => None,
            })
            .map(|namespace| (namespace.namespace_id(), namespace.namespace.clone()))
            .collect();
        let warehouse = Arc::new(ResolvedWarehouse::new_with_id(warehouse_id));
        ObjectBatchDecisionScope::new(warehouse, namespaces, named).into()
    }

    /// The first missing or hidden tabular in request order answers for a batch, before a
    /// forbidden one, whatever its kind.
    #[tokio::test]
    async fn test_the_first_missing_or_hidden_tabular_answers_for_a_batch() {
        let warehouse_id = WarehouseId::new_random();
        let table_id = TableId::new_random();
        let view_id = ViewId::new_random();
        let generic_table_id = GenericTableId::new_random();
        let table = || {
            let table = scope_of(warehouse_id, table_id, TableIdentOrId::from(table_id));
            NamedTabular::Table(FoundOrMissing::Found(table))
        };
        let hidden_view = || {
            let view = scope_of(warehouse_id, view_id, ViewIdentOrId::from(view_id));
            NamedTabular::View(FoundOrMissing::Found(view))
        };
        let missing_generic_table = || {
            let requested = GenericTableIdentOrId::from(generic_table_id);
            let missing = MissingObject::new(warehouse_id, requested, None);
            NamedTabular::GenericTable(FoundOrMissing::Missing(missing))
        };
        let forbidden = (403, "TableActionForbidden", ActionForbidden);
        let view_hidden = (404, "NoSuchViewException", CannotSeeResource);
        let generic_table_missing = (404, "NoSuchGenericTableException", ResourceNotFound);

        // (the tabulars in request order, the answer)
        let cases = [
            (
                vec![table(), hidden_view(), missing_generic_table()],
                view_hidden.clone(),
            ),
            (
                vec![table(), missing_generic_table(), hidden_view()],
                generic_table_missing,
            ),
            (vec![hidden_view(), table()], view_hidden),
            (vec![table()], forbidden),
        ];
        for (i, (named, (code, typ, reason))) in cases.into_iter().enumerate() {
            let authz = HidingAuthorizer::new();
            authz.hide(&format!("view:{warehouse_id}/{view_id}"));
            authz.block_action("table:Undrop");
            let error = authz
                .require_tabular_actions(
                    &caller(),
                    batch_of(warehouse_id, named),
                    CatalogTableAction::Undrop,
                    CatalogViewAction::Undrop,
                    CatalogGenericTableAction::Undrop,
                )
                .await
                .unwrap_err();
            assert_eq!(answer(error), (code, typ.to_string(), reason), "case {i}");
        }

        let allowed = HidingAuthorizer::new()
            .require_tabular_actions(
                &caller(),
                batch_of(warehouse_id, vec![table(), hidden_view()]),
                CatalogTableAction::Undrop,
                CatalogViewAction::Undrop,
                CatalogGenericTableAction::Undrop,
            )
            .await
            .unwrap();
        assert_eq!(allowed.named_tabulars().len(), 2);
    }

    /// A cancel of soft-deletion tasks restores their tabulars. The first task in request
    /// order whose tabular is missing or hidden answers that its cancel is forbidden, and does
    /// not name the tabular. A tabular the caller may see but not undrop answers "forbidden"
    /// for the tabular.
    #[tokio::test]
    async fn test_a_cancel_answers_forbidden_on_the_task_of_a_missing_or_hidden_tabular() {
        let warehouse_id = WarehouseId::new_random();
        let table_id = TableId::new_random();
        let view_id = ViewId::new_random();
        let generic_table_id = GenericTableId::new_random();
        let task = || TaskId::from(uuid::Uuid::now_v7());
        let (of_table, of_view, of_generic_table) = (task(), task(), task());
        let table = || {
            let table = scope_of(warehouse_id, table_id, TableIdentOrId::from(table_id));
            NamedTabular::Table(FoundOrMissing::Found(table))
        };
        let hidden_view = || {
            let view = scope_of(warehouse_id, view_id, ViewIdentOrId::from(view_id));
            NamedTabular::View(FoundOrMissing::Found(view))
        };
        let missing_generic_table = || {
            let requested = GenericTableIdentOrId::from(generic_table_id);
            let missing = MissingObject::new(warehouse_id, requested, None);
            NamedTabular::GenericTable(FoundOrMissing::Missing(missing))
        };
        let cancel_forbidden = |task_id: TaskId, reason, failed| {
            let message = format!(
                "Not authorized to cancel task {task_id}: cancelling it restores the object the task would delete, and that needs `undrop` on the object."
            );
            let error_type = "TaskCancelForbidden".to_string();
            (403, error_type, message, reason, Some(failed))
        };
        let undrop_forbidden = task_answer(
            AuthZTableActionForbidden::new(
                warehouse_id,
                TableIdentOrId::from(table_id),
                &CatalogTableAction::Undrop,
            )
            .into(),
        );
        let authz = HidingAuthorizer::new();
        authz.hide(&format!("view:{warehouse_id}/{view_id}"));
        authz.block_action("table:Undrop");

        // (the tasks with their tabulars in request order, the answer)
        let cases = [
            (
                vec![
                    (of_table, table()),
                    (of_view, hidden_view()),
                    (of_generic_table, missing_generic_table()),
                ],
                cancel_forbidden(of_view, CannotSeeResource, EntityType::View),
            ),
            (
                vec![
                    (of_table, table()),
                    (of_generic_table, missing_generic_table()),
                    (of_view, hidden_view()),
                ],
                cancel_forbidden(of_generic_table, ResourceNotFound, EntityType::GenericTable),
            ),
            (vec![(of_table, table())], undrop_forbidden),
        ];
        for (i, (cancelled, expected)) in cases.into_iter().enumerate() {
            let (tasks, named): (Vec<TaskId>, Vec<NamedTabular>) = cancelled.into_iter().unzip();
            let error = authz
                .require_undrop_for_task_cancel(&caller(), batch_of(warehouse_id, named), &tasks)
                .await
                .unwrap_err();
            assert_eq!(task_answer(error), expected, "case {i}");
        }

        HidingAuthorizer::new()
            .require_undrop_for_task_cancel(
                &caller(),
                batch_of(warehouse_id, vec![table(), hidden_view()]),
                &[of_table, of_view],
            )
            .await
            .unwrap();
    }

    /// A batch whose warehouse is missing answers "not found" for its first tabular; the
    /// record names the warehouse.
    #[tokio::test]
    async fn test_a_batch_in_a_missing_warehouse_answers_for_its_first_tabular() {
        let warehouse_id = WarehouseId::new_random();
        let requested = vec![
            TabularIdentOrId::from(ViewId::new_random()),
            TabularIdentOrId::from(TableId::new_random()),
        ];
        let batch = AwaitingAuthorization::<ObjectBatchDecisionScope>::missing_parent(
            EntityType::Warehouse,
            warehouse_id,
            requested,
        );

        let error = HidingAuthorizer::new()
            .require_tabular_actions(
                &caller(),
                batch,
                CatalogTableAction::Undrop,
                CatalogViewAction::Undrop,
                CatalogGenericTableAction::Undrop,
            )
            .await
            .unwrap_err();

        assert_eq!(error.failure_entity_type(), Some(EntityType::Warehouse));
        assert_eq!(
            answer(error),
            (404, "NoSuchViewException".to_string(), ResourceNotFound)
        );
    }

    /// A warehouse the caller cannot use hides every tabular of a batch: the first tabular
    /// answers "not found", found or missing, and the record names the warehouse as the entity
    /// that failed.
    #[tokio::test]
    async fn test_a_warehouse_without_use_hides_every_tabular_of_a_batch() {
        let warehouse_id = WarehouseId::new_random();
        let table_id = TableId::new_random();
        let table = || {
            let table = scope_of(warehouse_id, table_id, TableIdentOrId::from(table_id));
            NamedTabular::Table(FoundOrMissing::Found(table))
        };
        let missing_view = || {
            let missing = MissingObject::new(warehouse_id, ViewId::new_random().into(), None);
            NamedTabular::View(FoundOrMissing::Missing(missing))
        };
        let hidden_by_warehouse = |typ: &str| (404, typ.to_string(), CannotSeeResource);
        let authz = HidingAuthorizer::new();
        authz.hide(&format!("warehouse:{warehouse_id}"));

        // (the tabulars in request order, the answer)
        let cases = [
            (
                vec![table(), missing_view()],
                hidden_by_warehouse("NoSuchTableException"),
            ),
            (
                vec![missing_view(), table()],
                hidden_by_warehouse("NoSuchViewException"),
            ),
        ];
        for (i, (named, expected)) in cases.into_iter().enumerate() {
            let error = authz
                .require_tabular_actions_in_usable_warehouse(
                    &caller(),
                    batch_of(warehouse_id, named),
                    CatalogTableAction::Undrop,
                    CatalogViewAction::Undrop,
                    CatalogGenericTableAction::Undrop,
                )
                .await
                .unwrap_err();
            assert_eq!(
                error.failure_entity_type(),
                Some(EntityType::Warehouse),
                "case {i}"
            );
            assert_eq!(answer(error), expected, "case {i}");
        }

        let allowed = HidingAuthorizer::new()
            .require_tabular_actions_in_usable_warehouse(
                &caller(),
                batch_of(warehouse_id, vec![table()]),
                CatalogTableAction::Undrop,
                CatalogViewAction::Undrop,
                CatalogGenericTableAction::Undrop,
            )
            .await
            .unwrap();
        assert_eq!(allowed.named_tabulars().len(), 1);
    }

    /// A batch that an earlier decision on the warehouse covers answers only for its first
    /// missing tabular.
    #[test]
    fn test_a_covered_batch_answers_only_for_a_missing_tabular() {
        let warehouse_id = WarehouseId::new_random();
        let table_id = TableId::new_random();
        let table = || {
            let table = scope_of(warehouse_id, table_id, TableIdentOrId::from(table_id));
            NamedTabular::Table(FoundOrMissing::Found(table))
        };
        let missing_view = {
            let missing = MissingObject::new(warehouse_id, ViewId::new_random().into(), None);
            NamedTabular::View(FoundOrMissing::Missing(missing))
        };
        let authz = HidingAuthorizer::new();
        authz.hide(&format!("table:{warehouse_id}/{table_id}"));

        let error = authz
            .require_tabulars_found(batch_of(warehouse_id, vec![table(), missing_view]))
            .unwrap_err();
        assert_eq!(
            answer(error),
            (404, "NoSuchViewException".to_string(), ResourceNotFound)
        );

        let covered = authz
            .require_tabulars_found(batch_of(warehouse_id, vec![table()]))
            .unwrap();
        assert_eq!(covered.named_tabulars().len(), 1);
    }

    /// A commit asks each table its own action, in one call.
    #[tokio::test]
    async fn test_a_commit_asks_each_table_its_own_action() {
        let warehouse_id = WarehouseId::new_random();
        let (first, second) = (TableId::new_random(), TableId::new_random());
        let named = || {
            [first, second]
                .map(|id| {
                    let table = scope_of(warehouse_id, id, TableIdentOrId::from(id));
                    NamedTabular::Table(FoundOrMissing::Found(table))
                })
                .to_vec()
        };
        let authz = HidingAuthorizer::new();
        authz.block_action("table:Undrop");

        let error = authz
            .require_table_commits(
                &caller(),
                batch_of(warehouse_id, named()),
                &[CatalogTableAction::Rename, CatalogTableAction::Undrop],
            )
            .await
            .unwrap_err();

        assert_eq!(
            answer(error),
            (403, "TableActionForbidden".to_string(), ActionForbidden)
        );
        let check = |id: TableId, action: &str| {
            let object = format!("table:{warehouse_id}/{id}");
            (object, action.to_string())
        };
        let asked = authz
            .tabular_checks()
            .into_iter()
            .map(|call| {
                call.into_iter()
                    .map(|check| (check.object, check.action))
                    .collect::<Vec<_>>()
            })
            .collect::<Vec<_>>();
        assert_eq!(
            asked,
            vec![vec![
                check(first, "GetMetadata"),
                check(first, "Rename"),
                check(second, "GetMetadata"),
                check(second, "Undrop"),
            ]]
        );

        let short = authz
            .require_table_commits(
                &caller(),
                batch_of(warehouse_id, named()),
                &[CatalogTableAction::Rename],
            )
            .await
            .unwrap_err();
        let expected = AuthZError::from(BackendUnavailableOrCountMismatch::from(
            AuthorizationCountMismatch::new(2, 1, "table"),
        ));
        assert_eq!(answer(short), answer(expected));
    }

    /// A page of a listing decides each tabular in its batch; one whose namespace is not in
    /// the batch is refused. A page of several kinds keeps the order of the page, and decides
    /// each kind on its own: a hidden view and a hidden generic table are refused.
    #[tokio::test]
    async fn test_a_page_decides_each_tabular_in_its_batch() {
        let warehouse_id = WarehouseId::new_random();
        let listed = scope_of(warehouse_id, TableId::new_random(), ());
        let elsewhere = scope_of(warehouse_id, TableId::new_random(), ());
        let view = scope_of(warehouse_id, ViewId::new_random(), ());
        let generic_table = scope_of(warehouse_id, GenericTableId::new_random(), ());
        let namespaces = [
            listed.namespace(),
            view.namespace(),
            generic_table.namespace(),
        ]
        .into_iter()
        .map(|namespace| (namespace.namespace_id(), namespace.namespace.clone()))
        .collect();
        let warehouse = Arc::new(ResolvedWarehouse::new_with_id(warehouse_id));
        let batch = ObjectBatchDecisionScope::new(warehouse, namespaces, Vec::new());
        let authz = HidingAuthorizer::new();

        let allowed = authz
            .are_allowed_table_actions_in_batch(
                &caller(),
                &batch,
                &[listed.tabular().clone(), elsewhere.tabular().clone()],
                CatalogTableAction::IncludeInList,
            )
            .await
            .unwrap()
            .into_allowed();
        assert_eq!(allowed, vec![true, false]);

        authz.hide(&format!(
            "view:{warehouse_id}/{}",
            view.tabular().tabular_id
        ));
        authz.hide(&format!(
            "generic_table:{warehouse_id}/{}",
            generic_table.tabular().tabular_id
        ));
        let page = [
            ViewOrTableInfo::Table(listed.tabular().clone()),
            ViewOrTableInfo::View(view.tabular().clone()),
            ViewOrTableInfo::GenericTable(generic_table.tabular().clone()),
            ViewOrTableInfo::Table(elsewhere.tabular().clone()),
        ];
        let allowed = authz
            .are_allowed_tabular_actions_in_batch(
                &caller(),
                &batch,
                &page,
                CatalogTableAction::IncludeInList,
                CatalogViewAction::IncludeInList,
                CatalogGenericTableAction::IncludeInList,
            )
            .await
            .unwrap()
            .into_allowed();
        assert_eq!(allowed, vec![true, false, false, false]);
    }

    /// A batch decides each table for its own action, all in one call of the authorizer, and
    /// answers in request order. A table may appear twice, each time with its own action; one
    /// whose namespace is not in the batch is refused without asking the authorizer.
    #[tokio::test]
    async fn test_a_batch_decides_each_table_for_its_own_action_in_one_call() {
        let warehouse_id = WarehouseId::new_random();
        let listed = scope_of(warehouse_id, TableId::new_random(), ());
        let elsewhere = scope_of(warehouse_id, TableId::new_random(), ());
        let namespaces = [(
            listed.namespace().namespace_id(),
            listed.namespace().namespace.clone(),
        )]
        .into_iter()
        .collect();
        let warehouse = Arc::new(ResolvedWarehouse::new_with_id(warehouse_id));
        let batch = ObjectBatchDecisionScope::new(warehouse, namespaces, Vec::new());
        let authz = HidingAuthorizer::new();
        authz.block_action("table:Undrop");

        let allowed = authz
            .are_allowed_per_table_actions_in_batch(
                &caller(),
                &batch,
                &[
                    (elsewhere.tabular(), CatalogTableAction::Rename),
                    (listed.tabular(), CatalogTableAction::Rename),
                    (listed.tabular(), CatalogTableAction::Undrop),
                ],
            )
            .await
            .unwrap()
            .into_allowed();

        assert_eq!(allowed, vec![false, true, false]);
        let object = format!("table:{warehouse_id}/{}", listed.tabular().tabular_id);
        let asked = authz
            .tabular_checks()
            .into_iter()
            .map(|call| {
                call.into_iter()
                    .map(|check| (check.object, check.action))
                    .collect::<Vec<_>>()
            })
            .collect::<Vec<_>>();
        assert_eq!(
            asked,
            vec![vec![
                (object.clone(), "Rename".to_string()),
                (object, "Undrop".to_string()),
            ]]
        );
    }

    /// An authorizer that decides on tags receives those of the table's warehouse,
    /// namespace and table: a tag on the namespace reaches the table decision. A decision
    /// whose tags were not all read fails before the authorizer is asked.
    #[tokio::test]
    async fn test_an_authorizer_that_decides_on_tags_receives_the_tags_of_the_decision() {
        let warehouse_id = WarehouseId::new_random();
        let table_id = TableId::new_random();
        let scope = scope_of(warehouse_id, table_id, TableIdentOrId::from(table_id));
        let warehouse = TagTarget::Warehouse(warehouse_id);
        let namespace = TagTarget::Namespace {
            warehouse_id,
            namespace_id: scope.namespace().namespace_id(),
        };
        let table = TagTarget::Tabular {
            warehouse_id,
            tabular_id: TabularId::Table(table_id),
        };
        let authz = HidingAuthorizer::new();
        authz.deny_when_tag("deny");
        let decide = |tags: ArcTagsOfRequestedObjects| {
            let scope = scope.clone().with_tags(tags);
            let authz = authz.clone();
            async move {
                authz
                    .are_allowed_table_actions_arr(
                        &caller(),
                        None,
                        &scope,
                        [CatalogTableAction::GetMetadata],
                    )
                    .await
                    .map(MustUse::into_inner)
            }
        };

        let untagged = read(&[warehouse, namespace, table], Vec::new());
        assert_eq!(decide(untagged).await.unwrap(), [true]);

        let tagged = read(&[warehouse, namespace, table], vec![tag(namespace, "deny")]);
        assert_eq!(decide(tagged).await.unwrap(), [false]);

        let asked = authz.tabular_checks().len();
        let without_namespace = read(&[warehouse, table], Vec::new());
        let error = decide(without_namespace).await.unwrap_err();
        assert_eq!(
            answer(AuthZError::from(error)),
            (
                500,
                "AuthorizationInternalError".to_string(),
                AuthorizationFailureReason::InternalAuthorizationError
            )
        );
        assert_eq!(authz.tabular_checks().len(), asked);
    }
}
