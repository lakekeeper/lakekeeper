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
            ActionOnGenericTable, ActionOnTable, ActionOnView, AskedAction,
            AuthZCannotSeeGenericTable, AuthZCannotSeeTable, AuthZCannotSeeView,
            AuthZCannotUseWarehouseId, AuthZError, AuthZGenericTableActionForbidden,
            AuthZTableActionForbidden, AuthZViewActionForbidden, AuthorizationCountMismatch,
            AuthorizationDecision, Authorizer, CatalogGenericTableAction, CatalogTableAction,
            CatalogViewAction, DecidingRequest, GenericTableAction, IsAllowedActionError, MustUse,
            RefusalAnsweredAsNotFound, RequestedTask, RequireGenericTableActionError,
            RequireTableActionError, RequireViewActionError, TableAction, UserOrRole, ViewAction,
            access_check::{
                AccessCheckFacts, ActingPrincipal, ActionToDecide, AuthorizerDecisions,
                AuthorizerQuestion, ObjectKind, are_allowed_actions,
            },
            decision_log::Question,
            guard::RequiredActions,
            hiding_rules::{
                ObjectAccessOutcome, ReadsGrants, Refusal, apply_hiding_rules, conclude_require,
            },
        },
        events::{
            AuthorizationFailureReason,
            context::{
                EntityDescriptor, EntityField, EntityType, UserProvidedGenericTable,
                UserProvidedTable, UserProvidedView,
            },
        },
        requested_objects::{
            AwaitingAuthorization, DecisionScope, FoundOrMissing, MissingObject, NamedTabular,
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
    fn asks_can_see() -> AskedAction<Self::Action>;
    /// The action of [`Self::asks_can_see`].
    fn can_see() -> Self::Action {
        Self::asks_can_see().action
    }
    /// The tabular as the request named it, as an entry of a record names it.
    fn entity(warehouse_id: WarehouseId, requested: &Self::Requested) -> EntityDescriptor;
    /// The tabular as a listing names it: by its stored name and its id.
    fn listed_entity(info: &I) -> EntityDescriptor;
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
    /// The authorizer's decisions on `actions`, all for `principal`, in order.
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

    fn asks_can_see() -> AskedAction<A::TableAction> {
        CatalogTableAction::GetMetadata.into()
    }

    fn entity(warehouse_id: WarehouseId, requested: &TableIdentOrId) -> EntityDescriptor {
        UserProvidedTable {
            warehouse_id,
            table: requested.clone(),
        }
        .descriptor()
    }

    fn listed_entity(info: &I) -> EntityDescriptor {
        let ident = info.canonical_table_ident();
        EntityDescriptor::new(EntityType::Table)
            .field(EntityField::WarehouseId, &info.warehouse_id())
            .field(EntityField::Namespace, &ident.namespace)
            .field(EntityField::Table, &ident.name)
            .field(EntityField::TableId, &info.table_id())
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
            let actions: Vec<_> = questions
                .into_iter()
                .map(|((namespace, info), action)| (namespace, ActionOnTable { info, action }))
                .collect();
            authorizer
                .are_allowed_table_actions_impl(
                    metadata,
                    &principal,
                    warehouse,
                    parent_namespaces,
                    &actions,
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

    fn asks_can_see() -> AskedAction<A::ViewAction> {
        CatalogViewAction::GetMetadata.into()
    }

    fn entity(warehouse_id: WarehouseId, requested: &ViewIdentOrId) -> EntityDescriptor {
        UserProvidedView {
            warehouse_id,
            view: requested.clone(),
        }
        .descriptor()
    }

    fn listed_entity(info: &I) -> EntityDescriptor {
        let ident = info.canonical_view_ident();
        EntityDescriptor::new(EntityType::View)
            .field(EntityField::WarehouseId, &info.warehouse_id())
            .field(EntityField::Namespace, &ident.namespace)
            .field(EntityField::View, &ident.name)
            .field(EntityField::ViewId, &info.view_id())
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
            let actions: Vec<_> = questions
                .into_iter()
                .map(|((namespace, info), action)| (namespace, ActionOnView { info, action }))
                .collect();
            authorizer
                .are_allowed_view_actions_impl(
                    metadata,
                    &principal,
                    warehouse,
                    parent_namespaces,
                    &actions,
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

    fn asks_can_see() -> AskedAction<A::GenericTableAction> {
        CatalogGenericTableAction::GetMetadata.into()
    }

    fn entity(warehouse_id: WarehouseId, requested: &GenericTableIdentOrId) -> EntityDescriptor {
        UserProvidedGenericTable {
            warehouse_id,
            generic_table: requested.clone(),
        }
        .descriptor()
    }

    fn listed_entity(info: &I) -> EntityDescriptor {
        let ident = info.canonical_generic_table_ident();
        EntityDescriptor::new(EntityType::GenericTable)
            .field(EntityField::WarehouseId, &info.warehouse_id())
            .field(EntityField::Namespace, &ident.namespace)
            .field(EntityField::GenericTable, &ident.name)
            .field(EntityField::GenericTableId, &info.generic_table_id())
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
            let actions: Vec<_> = questions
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
                    &actions,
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
    deciding: &DecidingRequest<'_>,
    tabular: AwaitingAuthorization<TabularDecisionScope<I, K::Requested>>,
    actions: &[AskedAction<K::Action>],
) -> Result<TabularDecisionScope<I, K::Requested>, K::RequireError>
where
    K: TabularKind<A, I>,
    A: Authorizer,
    I: Sync,
{
    let scope = match tabular.open_for_decision() {
        FoundOrMissing::Found(scope) => scope,
        FoundOrMissing::Missing(missing) => {
            let entity = K::entity(missing.warehouse_id(), missing.requested());
            deciding.refused_by_rule(actions, &entity);
            return Err(K::not_found(missing));
        }
    };
    let question = RequiredActions::new(K::asks_can_see(), actions);
    let principal = ActingPrincipal::caller();
    let step = deciding.step();
    let decisions =
        decide_actions_on_scope::<K, A, I>(authorizer, &step, &scope, &principal, question.asked())
            .await?;
    let outcome = question
        .conclude(&step, &decisions)
        .map(|asked| asked.action);
    answer_for_tabular::<K, A, I>(scope, outcome)
}

/// The scope, or the refusal that answers for `outcome`.
fn answer_for_tabular<K, A, I>(
    scope: TabularDecisionScope<I, K::Requested>,
    outcome: ObjectAccessOutcome<K::Action>,
) -> Result<TabularDecisionScope<I, K::Requested>, K::RequireError>
where
    K: TabularKind<A, I>,
    A: Authorizer,
{
    let warehouse_id = scope.warehouse().warehouse_id;
    match outcome {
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

/// One action to decide on a tabular.
pub(super) struct TabularCheck<'c, I, Action> {
    pub(super) namespace: &'c NamespaceWithParent,
    pub(super) info: &'c I,
    pub(super) action: Action,
    pub(super) principal: ActingPrincipal,
    /// What the decision is logged as.
    pub(super) question: Option<Question>,
}

/// Decides each of `checks` for the principal it names, in order. One access check runs per run
/// of checks for the same principal. The parents of every namespace are in `parent_namespaces`.
pub(super) async fn are_allowed_tabular_actions<K, A, I>(
    authorizer: &A,
    deciding: &DecidingRequest<'_>,
    warehouse: &ResolvedWarehouse,
    parent_namespaces: &HashMap<NamespaceId, NamespaceWithParent>,
    checks: Vec<TabularCheck<'_, I, K::Action>>,
    tags: &TagsOfRequestedObjects,
) -> Result<Vec<AuthorizationDecision>, IsAllowedActionError>
where
    K: TabularKind<A, I>,
    A: Authorizer,
    I: Sync,
{
    #[cfg(debug_assertions)]
    {
        let namespaces: Vec<&NamespaceWithParent> =
            checks.iter().map(|check| check.namespace).collect();
        super::table::validate_namespace_hierarchy(&namespaces, parent_namespaces);
    }

    let mut decisions = Vec::with_capacity(checks.len());
    let mut checks = checks.into_iter().peekable();
    while let Some(first) = checks.next() {
        let principal = first.principal.clone();
        let mut run = vec![first];
        while let Some(check) = checks.next_if(|check| check.principal == principal) {
            run.push(check);
        }
        let run = run
            .into_iter()
            .map(|check| {
                let facts = AccessCheckFacts {
                    warehouse_id: Some(K::warehouse_id(check.info)),
                    data_plane: K::is_data_plane(&check.action),
                };
                ActionToDecide {
                    object: (check.namespace, check.info),
                    action: check.action,
                    facts,
                    question: check.question,
                }
            })
            .collect();
        let run_decisions = are_allowed_actions(
            deciding,
            Some(warehouse.warehouse_id),
            principal,
            ObjectKind {
                name: K::NAME,
                id: |(_, info): &(&NamespaceWithParent, &I)| K::tabular_id(info).to_string(),
            },
            run,
            |undecided, principal| {
                let targets = undecided.iter().flat_map(|((namespace, info), _)| {
                    let warehouse_id = K::warehouse_id(info);
                    let tabular_id = K::tabular_id(info);
                    tabular_tag_targets(warehouse_id, *namespace, parent_namespaces, tabular_id)
                });
                if let Err(not_read) = require_decision_tags(authorizer, tags, targets) {
                    return Box::pin(async move { Err(not_read.into()) });
                }
                K::ask_authorizer(
                    authorizer,
                    deciding,
                    warehouse,
                    parent_namespaces,
                    undecided,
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

/// The decision on each of `actions` on the tabular of `scope`, for `principal`, in order,
/// with the factors that determined it: one call of the authorizer.
pub(super) async fn decide_actions_on_scope<K, A, I>(
    authorizer: &A,
    deciding: &DecidingRequest<'_>,
    scope: &TabularDecisionScope<I, K::Requested>,
    principal: &ActingPrincipal,
    actions: &[AskedAction<K::Action>],
) -> Result<Vec<AuthorizationDecision>, IsAllowedActionError>
where
    K: TabularKind<A, I>,
    A: Authorizer,
    I: Sync,
{
    let warehouse_id = scope.warehouse().warehouse_id;
    let checks = actions
        .iter()
        .map(|asked| TabularCheck {
            namespace: &scope.namespace().namespace,
            info: scope.tabular(),
            action: asked.action.clone(),
            principal: principal.clone(),
            question: deciding.question(asked, || K::entity(warehouse_id, scope.requested())),
        })
        .collect();
    are_allowed_tabular_actions::<K, A, I>(
        authorizer,
        deciding,
        scope.warehouse(),
        &scope.parent_namespaces(),
        checks,
        scope.tags(),
    )
    .await
}

/// Whether each of `actions` on the tabular of `scope` is allowed for `for_user`, or for the
/// caller if `None`, with one answer for each.
pub(super) async fn are_allowed_actions_on_scope_arr<K, A, I, const N: usize>(
    authorizer: &A,
    deciding: &DecidingRequest<'_>,
    scope: &TabularDecisionScope<I, K::Requested>,
    for_user: Option<&UserOrRole>,
    actions: [AskedAction<K::Action>; N],
) -> Result<MustUse<[bool; N]>, IsAllowedActionError>
where
    K: TabularKind<A, I>,
    A: Authorizer,
    I: Sync,
{
    let principal = ActingPrincipal::for_user(for_user);
    let allowed: Vec<bool> =
        decide_actions_on_scope::<K, A, I>(authorizer, deciding, scope, &principal, &actions)
            .await?
            .into_iter()
            .map(|decision| decision.allowed)
            .collect();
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
    deciding: &DecidingRequest<'_>,
    batch: &ObjectBatchDecisionScope,
    tabulars: &[(&I, AskedAction<K::Action>)],
) -> Result<Vec<AuthorizationDecision>, IsAllowedActionError>
where
    K: TabularKind<A, I>,
    A: Authorizer,
    I: Sync,
{
    let mut positions = Vec::with_capacity(tabulars.len());
    let mut checks = Vec::with_capacity(tabulars.len());
    for (position, (info, asked)) in tabulars.iter().enumerate() {
        if let Some(namespace) = batch.current_namespace(K::namespace_id(info)) {
            positions.push(position);
            checks.push(TabularCheck {
                namespace,
                info: *info,
                action: asked.action.clone(),
                principal: ActingPrincipal::caller(),
                question: deciding.question(asked, || K::listed_entity(info)),
            });
        } else {
            deciding.refused_by_rule(std::slice::from_ref(asked), &K::listed_entity(info));
        }
    }
    let decisions = are_allowed_tabular_actions::<K, A, I>(
        authorizer,
        deciding,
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
) -> Option<(Option<usize>, AuthZError)> {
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
    let refusals = refusals
        .into_iter()
        .map(|(position, refusal)| refusal.map(|error| (position, error)));
    let (refused, error) = apply_hiding_rules(refusals)?;
    let last_tabular = tasks_of_tabulars
        .iter()
        .rposition(|(position, _)| *position <= refused);
    Some((last_tabular, error))
}

/// One action asked on tabulars of any kind, by the kind.
pub(super) struct ActionsPerKind<A: Authorizer> {
    pub(super) table: AskedAction<A::TableAction>,
    pub(super) view: AskedAction<A::ViewAction>,
    pub(super) generic_table: AskedAction<A::GenericTableAction>,
}

/// Decides on the tabulars of `tasks`, which `batch` names in the order of their tasks: one call
/// of the authorizer per kind. A refusal answers as [`refusal_for_tasks`] gives it. The request
/// names tasks, so each decision on a tabular is one it needs. They are listed up to the tabular
/// that refuses the request.
pub(super) async fn decide_on_tabulars_of_tasks<A: Authorizer>(
    authorizer: &A,
    deciding: &DecidingRequest<'_>,
    batch: AwaitingAuthorization<ObjectBatchDecisionScope>,
    tasks: Vec<RequestedTask>,
    actions: ActionsPerKind<A>,
    answer_hidden: fn(TaskId, AuthZError, EntityType) -> AuthZError,
) -> Result<(), AuthZError> {
    let batch = match open_batch(batch) {
        Ok(batch) => batch,
        // The warehouse of the batch is still out of date after a reload: it hides every
        // tabular, and the first of them in request order answers.
        Err(refusal) => {
            let hidden = vec![(0, Refusal::Hides(refusal), EntityType::Warehouse)];
            let refusal = refusal_for_tasks(tasks, hidden, answer_hidden);
            return refusal.map_or(Ok(()), |(_, error)| Err(error));
        }
    };
    let ActionsPerKind {
        table,
        view,
        generic_table,
    } = &actions;
    let deciding = deciding.required();
    let mut decided =
        decide_on_named_tabulars(authorizer, &deciding, &batch, table, view, generic_table).await;
    if let Some(error) = decided.failure.take() {
        decided.had_no_effect_after(None);
        return Err(error.into());
    }
    let refusals = std::mem::take(&mut decided.refusals)
        .into_iter()
        .map(|(position, refusal)| {
            let tabular = entity_type_of(&batch.named_tabulars()[position]);
            (position, refusal, tabular)
        })
        .collect();
    match refusal_for_tasks(tasks, refusals, answer_hidden) {
        Some((refused, error)) => {
            decided.had_no_effect_after(refused);
            Err(error)
        }
        None => Ok(()),
    }
}

/// The entity type of `named`.
pub(super) fn entity_type_of(named: &NamedTabular) -> EntityType {
    match named {
        NamedTabular::Table(_) => EntityType::Table,
        NamedTabular::View(_) => EntityType::View,
        NamedTabular::GenericTable(_) => EntityType::GenericTable,
    }
}

/// What was decided on the tabulars a batch names.
pub(super) struct NamedDecisions<'a> {
    /// The step of each tabular, by its position in the request.
    steps: Vec<DecidingRequest<'a>>,
    /// The refusals of the refused ones, by position, in request order.
    refusals: Vec<(usize, Refusal<AuthZError>)>,
    /// The error of an authorizer that could not answer for some of them.
    failure: Option<IsAllowedActionError>,
}

impl NamedDecisions<'_> {
    /// States that the answers on the tabulars after the one at `last` had no effect, or on all
    /// of them if `None`.
    fn had_no_effect_after(&self, last: Option<usize>) {
        let first_unused = last.map_or(0, |last| last + 1);
        for step in self.steps.iter().skip(first_unused) {
            step.had_no_effect();
        }
    }

    /// The error that answers for the request, if it is refused: `failure` first, then the first
    /// missing or hidden tabular in request order, before any forbidden one.
    pub(super) fn into_result(mut self) -> Result<(), AuthZError> {
        if let Some(error) = self.failure.take() {
            self.had_no_effect_after(None);
            return Err(error.into());
        }
        let refusals = std::mem::take(&mut self.refusals)
            .into_iter()
            .map(|(position, refusal)| refusal.map(|error| (position, error)));
        match apply_hiding_rules(refusals) {
            Some((refused, error)) => {
                self.had_no_effect_after(Some(refused));
                Err(error)
            }
            None => Ok(()),
        }
    }
}

/// The one of `table`, `view` and `generic_table` that is for the kind of `requested`.
pub(super) fn of_kind<T>(requested: &TabularIdentOrId, table: T, view: T, generic_table: T) -> T {
    match requested {
        TabularIdentOrId::Id(TabularId::Table(_))
        | TabularIdentOrId::Ident(TabularIdentOwned::Table(_)) => table,
        TabularIdentOrId::Id(TabularId::View(_))
        | TabularIdentOrId::Ident(TabularIdentOwned::View(_)) => view,
        TabularIdentOrId::Id(TabularId::GenericTable(_))
        | TabularIdentOrId::Ident(TabularIdentOwned::GenericTable(_)) => generic_table,
    }
}

/// `requested` as an entry of a record names it.
pub(super) fn tabular_entity(
    warehouse_id: WarehouseId,
    requested: &TabularIdentOrId,
) -> EntityDescriptor {
    let table = |table| {
        UserProvidedTable {
            warehouse_id,
            table,
        }
        .descriptor()
    };
    let view = |view| UserProvidedView { warehouse_id, view }.descriptor();
    let generic_table = |generic_table| {
        UserProvidedGenericTable {
            warehouse_id,
            generic_table,
        }
        .descriptor()
    };
    match requested.clone() {
        TabularIdentOrId::Id(TabularId::Table(id)) => table(id.into()),
        TabularIdentOrId::Ident(TabularIdentOwned::Table(ident)) => table(ident.into()),
        TabularIdentOrId::Id(TabularId::View(id)) => view(id.into()),
        TabularIdentOrId::Ident(TabularIdentOwned::View(ident)) => view(ident.into()),
        TabularIdentOrId::Id(TabularId::GenericTable(id)) => generic_table(id.into()),
        TabularIdentOrId::Ident(TabularIdentOwned::GenericTable(ident)) => {
            generic_table(ident.into())
        }
    }
}

/// The decisions on the tabulars `batch` names: a missing tabular hides, and each found one is
/// asked whether the caller can see it and the action of its kind, in one call of the authorizer
/// per kind.
pub(super) async fn decide_on_named_tabulars<'a, A: Authorizer>(
    authorizer: &A,
    deciding: &DecidingRequest<'a>,
    batch: &ObjectBatchDecisionScope,
    table_action: &AskedAction<A::TableAction>,
    view_action: &AskedAction<A::ViewAction>,
    generic_table_action: &AskedAction<A::GenericTableAction>,
) -> NamedDecisions<'a> {
    let mut tables = Vec::new();
    let mut views = Vec::new();
    let mut generic_tables = Vec::new();
    for (position, named) in batch.named_tabulars().iter().enumerate() {
        match named {
            NamedTabular::Table(tabular) => tables.push(NamedAsk {
                position,
                tabular,
                action: table_action.clone(),
            }),
            NamedTabular::View(tabular) => views.push(NamedAsk {
                position,
                tabular,
                action: view_action.clone(),
            }),
            NamedTabular::GenericTable(tabular) => generic_tables.push(NamedAsk {
                position,
                tabular,
                action: generic_table_action.clone(),
            }),
        }
    }
    let steps: Vec<_> = batch
        .named_tabulars()
        .iter()
        .map(|_| deciding.step())
        .collect();
    let (tables, views, generic_tables) = tokio::join!(
        decide_named_tabulars::<TableKind, A, TableInfo>(
            authorizer, deciding, &steps, batch, tables
        ),
        decide_named_tabulars::<ViewKind, A, ViewInfo>(authorizer, deciding, &steps, batch, views),
        decide_named_tabulars::<GenericTableKind, A, GenericTabularInfo>(
            authorizer,
            deciding,
            &steps,
            batch,
            generic_tables,
        ),
    );
    let mut refusals = Vec::new();
    let mut failure = None;
    for (of_kind, failed) in [tables, views, generic_tables] {
        refusals.extend(of_kind);
        failure = failure.or(failed);
    }
    refusals.sort_unstable_by_key(|(position, _)| *position);
    NamedDecisions {
        steps,
        refusals,
        failure,
    }
}

/// As [`decide_on_named_tabulars`], for a batch that names only tables, each with its own action.
pub(super) async fn decide_on_named_tables<'a, A: Authorizer>(
    authorizer: &A,
    deciding: &DecidingRequest<'a>,
    batch: &ObjectBatchDecisionScope,
    tables: Vec<NamedAsk<'_, TableInfo, TableIdentOrId, A::TableAction>>,
) -> NamedDecisions<'a> {
    let steps: Vec<_> = tables.iter().map(|_| deciding.step()).collect();
    let (mut refusals, failure) = decide_named_tabulars::<TableKind, A, TableInfo>(
        authorizer, deciding, &steps, batch, tables,
    )
    .await;
    refusals.sort_unstable_by_key(|(position, _)| *position);
    NamedDecisions {
        steps,
        refusals,
        failure,
    }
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
    Err(missing_batch_answer(missing))
}

/// "Not found" for the first tabular of `missing`, a batch whose warehouse is missing or hidden.
pub(super) fn missing_batch_answer(missing: MissingObject<Vec<TabularIdentOrId>>) -> AuthZError {
    let Some(first) = missing.requested().first().cloned() else {
        let warehouse_id = missing.warehouse_id();
        let missing = missing.map_requested(|_| warehouse_id);
        return AuthZCannotUseWarehouseId::new_missing(&missing).into();
    };
    missing_tabular_answer(missing.map_requested(|_| first))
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

/// A tabular a batch names, with its position in the request and the action asked on it.
pub(super) struct NamedAsk<'b, I, R, Action>
where
    TabularDecisionScope<I, R>: DecisionScope,
{
    pub(super) position: usize,
    pub(super) tabular: &'b FoundOrMissing<TabularDecisionScope<I, R>>,
    pub(super) action: AskedAction<Action>,
}

/// The refusals of `named`, tabulars of kind `K` of `batch`, by position: a missing one hides.
/// "Can see", then the action, is asked on each found one, in its step of `steps` and in one call
/// of the authorizer. If the authorizer fails, its error comes with them.
async fn decide_named_tabulars<K, A, I>(
    authorizer: &A,
    deciding: &DecidingRequest<'_>,
    steps: &[DecidingRequest<'_>],
    batch: &ObjectBatchDecisionScope,
    named: Vec<NamedAsk<'_, I, K::Requested, K::Action>>,
) -> (
    Vec<(usize, Refusal<AuthZError>)>,
    Option<IsAllowedActionError>,
)
where
    K: TabularKind<A, I, RequireError: Into<AuthZError>>,
    A: Authorizer,
    I: Sync,
    TabularDecisionScope<I, K::Requested>: DecisionScope<Requested = K::Requested>,
{
    let warehouse_id = batch.warehouse().warehouse_id;
    let mut refusals = Vec::new();
    let mut found = Vec::with_capacity(named.len());
    for NamedAsk {
        position,
        tabular,
        action,
    } in named
    {
        match tabular {
            FoundOrMissing::Found(scope) => found.push((position, scope, action)),
            FoundOrMissing::Missing(missing) => {
                let entity = K::entity(warehouse_id, missing.requested());
                steps[position].refused_by_rule(&[action], &entity);
                let not_found = K::not_found(missing.clone());
                refusals.push((position, Refusal::Hides(not_found.into())));
            }
        }
    }
    let can_see = K::asks_can_see().required();
    let checks = found
        .iter()
        .flat_map(|(position, scope, asked)| {
            [&can_see, asked].map(|asked| TabularCheck {
                namespace: &scope.namespace().namespace,
                info: scope.tabular(),
                action: asked.action.clone(),
                principal: ActingPrincipal::caller(),
                question: steps[*position]
                    .question(asked, || K::entity(warehouse_id, scope.requested())),
            })
        })
        .collect();
    let decisions = are_allowed_tabular_actions::<K, A, I>(
        authorizer,
        deciding,
        batch.warehouse(),
        batch.namespaces(),
        checks,
        batch.tags(),
    )
    .await;
    let decisions = match decisions {
        Ok(decisions) => decisions,
        Err(error) => return (refusals, Some(error)),
    };
    for ((position, scope, asked), [sees, allowed]) in
        found.into_iter().zip(decisions.as_chunks::<2>().0)
    {
        let verdicts = [
            (K::can_see(), sees.allowed),
            (asked.action, allowed.allowed),
        ];
        let requested = scope.requested().clone();
        match refusal_on_tabular::<K, A, I>(warehouse_id, requested, verdicts) {
            Some(refusal) => refusals.push((position, refusal)),
            // A grant read stood in for a refused "can see", which had no effect.
            None if !sees.allowed => {
                steps[position].had_no_effect_where(|logged| logged.action == can_see.recorded_as);
            }
            None => {}
        }
    }
    (refusals, None)
}

/// The refusal of the tabular `requested`, if one follows from `verdicts`: "can see", then the
/// action asked on it, which is decided next to "can see" also when it is that action.
fn refusal_on_tabular<K, A, I>(
    warehouse_id: WarehouseId,
    requested: K::Requested,
    verdicts: [(K::Action, bool); 2],
) -> Option<Refusal<AuthZError>>
where
    K: TabularKind<A, I, RequireError: Into<AuthZError>>,
    A: Authorizer,
{
    match conclude_require(verdicts, false) {
        ObjectAccessOutcome::Allowed => None,
        ObjectAccessOutcome::Hidden => Some(Refusal::Hides(
            K::hidden(warehouse_id, requested, false).into(),
        )),
        ObjectAccessOutcome::Forbidden(action) => Some(Refusal::Forbids(
            K::forbidden(warehouse_id, requested, &action).into(),
        )),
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
        assert_eq!(task_answer(answered.unwrap().1), missing_task());

        let answered = refusal_for_tasks(
            vec![
                RequestedTask::Missing(missing),
                RequestedTask::OfTabular(of_hidden),
            ],
            vec![(0, Refusal::Hides(hidden()), EntityType::Warehouse)],
            answer_for_task,
        );
        assert_eq!(task_answer(answered.unwrap().1), missing_task());

        let answered = refusal_for_tasks(
            vec![
                RequestedTask::OfTabular(of_hidden),
                RequestedTask::Missing(missing),
            ],
            vec![(0, Refusal::Hides(hidden()), EntityType::Warehouse)],
            answer_for_task,
        );
        assert_eq!(
            task_answer(answered.unwrap().1),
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
                    &DecidingRequest::unrecorded(&caller()),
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
                .require_table_action(
                    &DecidingRequest::unrecorded(&caller()),
                    scope().into(),
                    action,
                )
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
                .require_table_action(
                    &DecidingRequest::unrecorded(&caller()),
                    missing,
                    CatalogTableAction::Rename,
                )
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
                &DecidingRequest::unrecorded(&caller()),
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
            .require_view_action(
                &DecidingRequest::unrecorded(&caller()),
                view().into(),
                CatalogViewAction::Rename,
            )
            .await
            .unwrap_err();
        let hidden_generic_table = authz
            .require_generic_table_action(
                &DecidingRequest::unrecorded(&caller()),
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
            .require_view_action(
                &DecidingRequest::unrecorded(&caller()),
                view().into(),
                CatalogViewAction::Rename,
            )
            .await
            .unwrap_err();
        let refused_generic_table = authz
            .require_generic_table_action(
                &DecidingRequest::unrecorded(&caller()),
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
                &DecidingRequest::unrecorded(&caller()),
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
                &DecidingRequest::unrecorded(&caller()),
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
                    &DecidingRequest::unrecorded(&caller()),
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
                &DecidingRequest::unrecorded(&caller()),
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
                .require_undrop_for_task_cancel(
                    &DecidingRequest::unrecorded(&caller()),
                    batch_of(warehouse_id, named),
                    &tasks,
                )
                .await
                .unwrap_err();
            assert_eq!(task_answer(error), expected, "case {i}");
        }

        HidingAuthorizer::new()
            .require_undrop_for_task_cancel(
                &DecidingRequest::unrecorded(&caller()),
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
                &DecidingRequest::unrecorded(&caller()),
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
                    &DecidingRequest::unrecorded(&caller()),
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
                &DecidingRequest::unrecorded(&caller()),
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
                &DecidingRequest::unrecorded(&caller()),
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
                &DecidingRequest::unrecorded(&caller()),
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
                &DecidingRequest::unrecorded(&caller()),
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
                &DecidingRequest::unrecorded(&caller()),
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
                &DecidingRequest::unrecorded(&caller()),
                &batch,
                &[
                    (elsewhere.tabular(), CatalogTableAction::Rename.into()),
                    (listed.tabular(), CatalogTableAction::Rename.into()),
                    (listed.tabular(), CatalogTableAction::Undrop.into()),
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
                        &DecidingRequest::unrecorded(&caller()),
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
