//! The decisions of the batch check: each check asks, for the principal it names, actions on
//! an object it names, and answers yes or no. A check on a missing object answers no, or, with
//! `error_on_not_found`, fails the batch with the object's "not found". A namespace that a path
//! in a check's action names is looked up with the objects of the checks. When it is missing,
//! the check answers no, or, with `error_on_not_found`, fails the batch with "namespace not
//! found". When the caller may not see it, the check answers no, with or without
//! `error_on_not_found`.

use std::{collections::HashMap, sync::Arc};

use itertools::Itertools as _;

use super::{
    AskedAction, AuthZCannotSeeGenericTable, AuthZCannotSeeNamespace, AuthZCannotSeeTable,
    AuthZCannotSeeView, AuthZCannotUseWarehouseId, AuthZError, AuthorizationCountMismatch,
    AuthorizationDecision, Authorizer, CatalogGenericTableAction, CatalogNamespaceAction,
    CatalogTableAction, CatalogViewAction, CatalogWarehouseAction, DecidingRequest,
    EventAction as _, UserOrRole,
    access_check::ActingPrincipal,
    entry,
    namespace::{CAN_SEE_PERMISSION, are_allowed_actions_on_namespaces, namespace_entity},
    refusal_on,
    tabular::{
        GenericTableKind, TableKind, TabularCheck as CheckOnTabular, TabularKind, ViewKind,
        are_allowed_tabular_actions,
    },
    warehouse::are_allowed_actions_on_warehouses,
};
use crate::{
    config::TRINO_OWNER_PROPERTY,
    service::{
        GenericTableIdentOrId, GenericTabularInfo, NamespaceId, NamespaceIdent, NamespaceIdentOrId,
        NamespaceWithParent, TableIdentOrId, TableInfo, TabularIdentOrId, ViewIdentOrId, ViewInfo,
        events::{
            Authorization, AuthorizationPurpose,
            context::{EntityType, ManagementAction},
        },
        requested_objects::{
            AwaitingAuthorization, CheckedObjectsDecisionScope, FoundOrMissing, MissingObject,
            NamedTabular, ObjectBatchDecisionScope,
        },
    },
};

/// What a check asks, and of which object of its warehouse.
#[derive(Debug, Clone)]
pub enum CheckedAction {
    Warehouse(CatalogWarehouseAction),
    Namespace(NamespaceIdentOrId, CatalogNamespaceAction),
    Table(TableIdentOrId, CatalogTableAction),
    View(ViewIdentOrId, ViewCheck),
    GenericTable(GenericTableIdentOrId, CatalogGenericTableAction),
}

impl CheckedAction {
    /// The namespace path in this check's action, such as a move's destination, and whether
    /// it ends with a new name. Only a namespace move's destination does: its last part is the
    /// name that the moved namespace takes.
    fn namespace_path_mut(&mut self) -> Option<(&mut Arc<Vec<String>>, bool)> {
        match self {
            CheckedAction::Warehouse(CatalogWarehouseAction::AcceptMovedNamespace { source })
            | CheckedAction::Namespace(
                _,
                CatalogNamespaceAction::AcceptMovedNamespace { source }
                | CatalogNamespaceAction::AcceptMovedTabular { source },
            ) => Some((source, false)),
            CheckedAction::Namespace(_, CatalogNamespaceAction::Move { destination, .. }) => {
                Some((destination, true))
            }
            CheckedAction::Table(_, CatalogTableAction::Move { destination })
            | CheckedAction::View(_, ViewCheck::Action(CatalogViewAction::Move { destination }))
            | CheckedAction::GenericTable(_, CatalogGenericTableAction::Move { destination }) => {
                Some((destination, false))
            }
            _ => None,
        }
    }

    /// The namespace that the namespace path in this check's action names, as
    /// [`namespace_of_path`] finds it.
    fn namespace_named_by_path(&self) -> Option<NamespaceIdent> {
        // The only path accessor takes `&mut self`, so this reads the path from a copy.
        let mut action = self.clone();
        let (path, ends_with_new_name) = action.namespace_path_mut()?;
        namespace_of_path(path, ends_with_new_name)
    }
}

/// The namespace that the namespace path `path` names: the path itself, or, if it ends with a
/// new name, its parent, where the moved namespace arrives. `None` for an empty path, and for
/// a namespace moved to the warehouse root, which needs no namespace.
fn namespace_of_path(path: &[String], ends_with_new_name: bool) -> Option<NamespaceIdent> {
    let namespace = NamespaceIdent::from_vec(path.to_vec()).ok()?;
    if ends_with_new_name {
        namespace.parent()
    } else {
        Some(namespace)
    }
}

/// What a check asks of a view.
#[derive(Debug, Clone)]
pub enum ViewCheck {
    Action(CatalogViewAction),
    /// May the principal, as the owner of a DEFINER view, read this view inside that view's
    /// query? Only if this view names an owner in `trino.run-as-owner` and the principal may
    /// `select` it.
    InDefinerView,
    /// May the principal replace this view? It needs `commit`, and `change_security_mode`
    /// too if the view runs as another user than the principal.
    Replace,
}

/// The checks of one principal, or of the caller if `None`, in one warehouse, each with its
/// position in the request.
#[derive(Debug, Clone)]
pub struct PrincipalChecks {
    pub principal: Option<UserOrRole>,
    pub checks: Vec<(usize, CheckedAction)>,
}

/// A view commit of any kind.
pub(crate) fn view_commit() -> CatalogViewAction {
    CatalogViewAction::Commit {
        updated_properties: std::sync::Arc::default(),
        removed_properties: std::sync::Arc::default(),
    }
}

/// The namespaces and the tabulars that `checks` name, for
/// [`crate::service::requested_objects::resolve_checked_objects`]. The namespaces include those
/// that paths in the actions name.
#[must_use]
pub fn objects_of_checks(
    checks: &[PrincipalChecks],
) -> (Vec<NamespaceIdentOrId>, Vec<TabularIdentOrId>) {
    let mut namespaces = Vec::new();
    let mut tabulars = Vec::new();
    for (_, action) in checks.iter().flat_map(|principal| &principal.checks) {
        if let Some(namespace) = action.namespace_named_by_path() {
            namespaces.push(NamespaceIdentOrId::Name(namespace));
        }
        match action {
            CheckedAction::Warehouse(_) => {}
            CheckedAction::Namespace(namespace, _) => namespaces.push(namespace.clone()),
            CheckedAction::Table(table, _) => tabulars.push(table.clone().into()),
            CheckedAction::View(view, _) => tabulars.push(view.clone().into()),
            CheckedAction::GenericTable(generic_table, _) => {
                tabulars.push(generic_table.clone().into());
            }
        }
    }
    (namespaces, tabulars.into_iter().unique().collect())
}

/// The checks of a batch check on the objects of one warehouse, with those objects.
#[derive(Debug)]
pub struct ChecksInWarehouse {
    pub objects: AwaitingAuthorization<CheckedObjectsDecisionScope>,
    pub checks: Vec<PrincipalChecks>,
}

/// The decisions on the checks of the request whose objects are in a warehouse that was
/// found, as [`answer_checks`] gives them. A check can have no decision, one, or several.
#[derive(Debug, Default)]
pub(crate) struct CheckAnswers {
    /// The decisions on the actions of each check, each with the position of its check.
    pub(crate) decisions: Vec<(usize, AuthorizationDecision)>,
    /// The path in the action of each check whose path names a namespace that was found and
    /// that the caller may see, with that namespace spelled as stored, by the position of the
    /// check. The new name at the end of a namespace move's destination stays as the check
    /// gives it.
    pub(crate) stored_paths: HashMap<usize, Vec<String>>,
    /// Whether the caller may see the namespace that the path in a check's action names, by the
    /// position of the check: an entry of the check in the record, and never part of the answer,
    /// which must not tell that a hidden namespace exists. A missing namespace is refused.
    pub(crate) path_visibility: HashMap<usize, Authorization>,
    /// What ends the batch, with the position of the first check it leaves without an answer: of
    /// several failures the one that comes first in the request.
    pub(crate) failure: Option<(usize, AuthZError)>,
}

impl CheckAnswers {
    fn failed(index: usize, error: AuthZError) -> Self {
        Self {
            failure: Some((index, error)),
            ..Self::default()
        }
    }

    fn merge(mut self, other: Self) -> Self {
        self.decisions.extend(other.decisions);
        self.stored_paths.extend(other.stored_paths);
        self.path_visibility.extend(other.path_visibility);
        self.failure = self
            .failure
            .into_iter()
            .chain(other.failure)
            .min_by_key(|(index, _)| *index);
        self
    }
}

/// The checks of a batch check, by warehouse, with their objects found or missing.
#[derive(Debug)]
pub(crate) struct ChecksToAnswer(
    Vec<(
        FoundOrMissing<CheckedObjectsDecisionScope>,
        Vec<PrincipalChecks>,
    )>,
);

impl ChecksToAnswer {
    /// With `error_on_not_found`, the first check in request order that names a missing object,
    /// or whose path names a missing namespace, fails the batch.
    ///
    /// # Errors
    /// The "not found" of that object or namespace.
    pub(crate) fn open(
        warehouses: Vec<ChecksInWarehouse>,
        error_on_not_found: bool,
    ) -> Result<Self, AuthZError> {
        let warehouses: Vec<_> = warehouses
            .into_iter()
            .map(|warehouse| (warehouse.objects.open_for_decision(), warehouse.checks))
            .collect();
        if error_on_not_found
            && let Some((_, not_found)) = warehouses
                .iter()
                .filter_map(|(objects, checks)| first_not_found(objects, checks))
                .min_by_key(|(index, _)| *index)
        {
            return Err(not_found);
        }
        Ok(Self(warehouses))
    }
}

/// The decisions on the actions of each check of `warehouses`, each with the position of its
/// check. A check that asks several actions has a decision for each; one that asks none, such
/// as a view inside a DEFINER view without an owner, has none.
///
/// A path in a check's action is decided spelled as stored: the namespace it names is looked
/// up by the name the check uses, and the answers give that path. Whether the caller may see
/// that namespace is decided once per warehouse, for all such namespaces. The answer does not
/// depend on whether the identity a check is for may see it.
///
/// A check on a missing object is denied, and so is a check whose path names a missing
/// namespace. A check whose path names a namespace the caller may not see is denied, with or
/// without `error_on_not_found`.
///
/// All checks are answered, also if one fails the batch: the record shows each answer, and
/// neither the record nor the error depends on which answer comes first. A failure is
/// `CannotInspectPermissions` or the authorizer's error.
///
/// Of the decisions on the tabulars, the log of `deciding` gets only whether the caller may
/// inspect the permissions of the principals the checks name. The caller lists the checks.
pub(crate) async fn answer_checks<A: Authorizer>(
    authorizer: &A,
    deciding: &DecidingRequest<'_>,
    ChecksToAnswer(warehouses): &ChecksToAnswer,
) -> CheckAnswers {
    // The checks of a step run at the same time. Each step opens before they start, in request
    // order, so the order of the log does not depend on which answer comes first.
    let steps: Vec<_> = warehouses
        .iter()
        .filter_map(|(objects, checks)| match objects {
            FoundOrMissing::Found(objects) => Some((objects, checks, deciding.step())),
            FoundOrMissing::Missing(_) => None,
        })
        .collect();
    let answers =
        futures::future::join_all(steps.iter().map(|(objects, checks, deciding)| async move {
            let visible =
                match path_namespaces_the_caller_may_see(authorizer, deciding, objects, checks)
                    .await
                {
                    Ok(visible) => visible,
                    Err(error) => return CheckAnswers::failed(first_position(checks), error),
                };
            let principals: Vec<_> = checks
                .iter()
                .map(|principal| (principal, deciding.step()))
                .collect();
            let answers = principals.iter().map(|(principal, deciding)| {
                answer_checks_of(authorizer, deciding, objects, principal, &visible)
            });
            let visibility = CheckAnswers {
                path_visibility: path_visibility(objects, checks, &visible),
                ..CheckAnswers::default()
            };
            futures::future::join_all(answers)
                .await
                .into_iter()
                .fold(visibility, CheckAnswers::merge)
        }))
        .await;
    answers
        .into_iter()
        .fold(CheckAnswers::default(), CheckAnswers::merge)
}

/// The position of the first of `checks` in the request.
fn first_position(checks: &[PrincipalChecks]) -> usize {
    checks
        .iter()
        .flat_map(|principal| &principal.checks)
        .map(|(index, _)| *index)
        .min()
        .unwrap_or_default()
}

/// The first check of `checks` in request order whose object is missing, with the object's
/// "not found". Its record names a missing parent of a tabular, and a missing namespace that a
/// path in the action names.
fn first_not_found(
    objects: &FoundOrMissing<CheckedObjectsDecisionScope>,
    checks: &[PrincipalChecks],
) -> Option<(usize, AuthZError)> {
    let all_checks = checks.iter().flat_map(|principal| &principal.checks);
    let objects = match objects {
        FoundOrMissing::Found(objects) => objects,
        FoundOrMissing::Missing(missing) => {
            let (index, _) = all_checks.min_by_key(|(index, _)| *index)?;
            let not_found = AuthZCannotUseWarehouseId::new_not_found(missing.warehouse_id());
            return Some((*index, not_found.into()));
        }
    };
    all_checks
        .filter_map(|(index, action)| {
            let not_found = missing_object(objects, action)
                .or_else(|| missing_namespace_named_by_path(objects, action))?;
            Some((*index, not_found))
        })
        .min_by_key(|(index, _)| *index)
}

/// The "not found" of the object `action` is on, if it is missing.
fn missing_object(
    objects: &CheckedObjectsDecisionScope,
    action: &CheckedAction,
) -> Option<AuthZError> {
    let warehouse_id = objects.warehouse().warehouse_id;
    let not_found = match action {
        CheckedAction::Namespace(namespace, _) if objects.namespace(namespace).is_none() => {
            AuthZCannotSeeNamespace::new_not_found(warehouse_id, namespace.clone()).into()
        }
        CheckedAction::Table(table, _) => {
            let missing = missing_tabular(objects, table.clone().into())?;
            AuthZCannotSeeTable::new_missing(missing.map_requested(|_| table.clone())).into()
        }
        CheckedAction::View(view, _) => {
            let missing = missing_tabular(objects, view.clone().into())?;
            AuthZCannotSeeView::new_missing(missing.map_requested(|_| view.clone())).into()
        }
        CheckedAction::GenericTable(generic_table, _) => {
            let missing = missing_tabular(objects, generic_table.clone().into())?;
            let missing = missing.map_requested(|_| generic_table.clone());
            AuthZCannotSeeGenericTable::new_missing(missing).into()
        }
        CheckedAction::Warehouse(_) | CheckedAction::Namespace(..) => return None,
    };
    Some(not_found)
}

/// The "not found" of the namespace that the path in `action` names, if it is missing. The
/// record names it as the entity that failed, unless the record names a namespace itself.
fn missing_namespace_named_by_path(
    objects: &CheckedObjectsDecisionScope,
    action: &CheckedAction,
) -> Option<AuthZError> {
    let namespace = NamespaceIdentOrId::Name(action.namespace_named_by_path()?);
    if objects.namespace(&namespace).is_some() {
        return None;
    }
    let warehouse_id = objects.warehouse().warehouse_id;
    let not_found = AuthZCannotSeeNamespace::new_not_found(warehouse_id, namespace);
    Some(refusal_on(EntityType::Namespace, not_found.into()))
}

/// The tabular `requested` names as missing, with its missing parent; `None` if it was found.
fn missing_tabular(
    objects: &CheckedObjectsDecisionScope,
    requested: TabularIdentOrId,
) -> Option<MissingObject<TabularIdentOrId>> {
    let warehouse_id = objects.warehouse().warehouse_id;
    match objects.tabulars() {
        // The warehouse is still older than the tabulars need after a reload.
        FoundOrMissing::Missing(batch) => Some(MissingObject::new(
            warehouse_id,
            requested,
            batch.missing_parent(),
        )),
        FoundOrMissing::Found(_) => match objects.named_tabular(&requested) {
            Some(named) => named.missing(),
            None => Some(MissingObject::new(warehouse_id, requested, None)),
        },
    }
}

/// The entry of each check of `checks` whose action names a namespace in a path: whether the
/// caller may see that namespace, named as the check names it.
fn path_visibility(
    objects: &CheckedObjectsDecisionScope,
    checks: &[PrincipalChecks],
    visible: &HashMap<NamespaceId, AuthorizationDecision>,
) -> HashMap<usize, Authorization> {
    let checks = checks.iter().flat_map(|principal| &principal.checks);
    checks
        .filter_map(|(index, action)| {
            let namespace = NamespaceIdentOrId::Name(action.namespace_named_by_path()?);
            let decision = objects
                .namespace(&namespace)
                .and_then(|found| visible.get(&found.namespace_id()).cloned())
                .unwrap_or_else(AuthorizationDecision::deny);
            let visibility = entry(
                AuthorizationPurpose::Required,
                CAN_SEE_PERMISSION.action_descriptor(),
                namespace_entity(objects.warehouse().warehouse_id, &namespace),
                Some(decision),
            );
            Some((*index, visibility))
        })
        .collect()
}

/// Whether the caller may see each namespace of `objects` that a path in `checks` names, by its
/// id, decided in one call of the authorizer. A check whose path names a namespace the caller
/// may not see answers no, so that without `error_on_not_found` a check does not tell the
/// caller whether such a namespace exists, as for the object of a check. This asks for
/// the caller, whatever identity a check is for: asking for the caller needs no right to
/// inspect another identity's permissions on that namespace.
async fn path_namespaces_the_caller_may_see<A: Authorizer>(
    authorizer: &A,
    deciding: &DecidingRequest<'_>,
    objects: &CheckedObjectsDecisionScope,
    checks: &[PrincipalChecks],
) -> Result<HashMap<NamespaceId, AuthorizationDecision>, AuthZError> {
    let actions: Vec<_> = checks
        .iter()
        .flat_map(|principal| &principal.checks)
        .filter_map(|(_, action)| {
            objects.namespace(&NamespaceIdentOrId::Name(action.namespace_named_by_path()?))
        })
        .unique_by(|namespace| namespace.namespace_id())
        .map(|namespace| (namespace, CAN_SEE_PERMISSION))
        .collect();
    if actions.is_empty() {
        return Ok(HashMap::new());
    }
    let decisions = are_allowed_actions_on_namespaces(
        authorizer,
        deciding,
        None,
        objects.warehouse(),
        objects.namespaces(),
        &actions,
        objects.tags(),
    )
    .await?
    .into_inner();
    Ok(actions
        .into_iter()
        .zip(decisions)
        .map(|((namespace, _), decision)| (namespace.namespace_id(), decision))
        .collect())
}

/// The decisions on the checks of one principal, as [`answer_checks`] gives them.
/// `visible_path_namespaces` tells for each namespace named in a path whether the caller may see
/// it.
async fn answer_checks_of<A: Authorizer>(
    authorizer: &A,
    deciding: &DecidingRequest<'_>,
    objects: &CheckedObjectsDecisionScope,
    principal: &PrincipalChecks,
    visible_path_namespaces: &HashMap<NamespaceId, AuthorizationDecision>,
) -> CheckAnswers {
    let for_user = principal.principal.as_ref();
    // The identity the checks are for, as `ViewCheck::Replace` compares it with a view's owner.
    let identity = for_user
        .cloned()
        .or_else(|| deciding.actor().to_user_or_role());
    ObjectChecks::of(
        objects,
        principal,
        identity.as_ref(),
        visible_path_namespaces,
    )
    .decide(authorizer, deciding, objects, for_user)
    .await
}

/// One action to decide on a tabular of kind `K`: the position of its check, the tabular's
/// namespace, the tabular and the action.
type TabularCheck<'o, K, A, I> = (
    usize,
    &'o NamespaceWithParent,
    &'o I,
    <K as TabularKind<A, I>>::Action,
);

/// The actions to decide for the checks of one principal, by the kind of their object, each
/// with the position of its check, and the paths as [`CheckAnswers::stored_paths`] gives them.
struct ObjectChecks<'o, A: Authorizer> {
    warehouse: Vec<(usize, CatalogWarehouseAction)>,
    namespaces: Vec<(usize, &'o NamespaceWithParent, CatalogNamespaceAction)>,
    tables: Vec<TabularCheck<'o, TableKind, A, TableInfo>>,
    views: Vec<TabularCheck<'o, ViewKind, A, ViewInfo>>,
    generic_tables: Vec<TabularCheck<'o, GenericTableKind, A, GenericTabularInfo>>,
    stored_paths: HashMap<usize, Vec<String>>,
}

impl<'o, A: Authorizer> ObjectChecks<'o, A> {
    /// The actions that the checks of `principal` ask of the objects of `objects`, with the
    /// paths in them spelled as stored. A check on a missing object asks none, and so has no
    /// decision. So does a check whose path names a namespace that is missing, or that
    /// `visible_path_namespaces` refuses. `identity` is the
    /// identity the checks are for.
    fn of(
        objects: &'o CheckedObjectsDecisionScope,
        principal: &PrincipalChecks,
        identity: Option<&UserOrRole>,
        visible_path_namespaces: &HashMap<NamespaceId, AuthorizationDecision>,
    ) -> Self {
        let mut checks = Self {
            warehouse: Vec::new(),
            namespaces: Vec::new(),
            tables: Vec::new(),
            views: Vec::new(),
            generic_tables: Vec::new(),
            stored_paths: HashMap::new(),
        };
        for (index, action) in &principal.checks {
            let index = *index;
            let mut action = action.clone();
            if let Some((path, ends_with_new_name)) = action.namespace_path_mut()
                && let Some(namespace) = namespace_of_path(path, ends_with_new_name)
            {
                let Some(namespace) = objects
                    .namespace(&NamespaceIdentOrId::Name(namespace))
                    .filter(|found| {
                        let visible = visible_path_namespaces.get(&found.namespace_id());
                        visible.is_some_and(|decision| decision.allowed)
                    })
                else {
                    continue;
                };
                let mut stored = namespace.canonical_ident().as_ref().clone();
                if ends_with_new_name {
                    stored.extend(path.last().cloned());
                }
                checks.stored_paths.insert(index, stored.clone());
                *path = Arc::new(stored);
            }
            checks.push(objects, index, action, identity);
        }
        checks
    }

    /// Adds the actions that the check at `index` asks with `action` of the objects of
    /// `objects`. A check whose object is missing adds none.
    fn push(
        &mut self,
        objects: &'o CheckedObjectsDecisionScope,
        index: usize,
        action: CheckedAction,
        identity: Option<&UserOrRole>,
    ) {
        match action {
            CheckedAction::Warehouse(action) => self.warehouse.push((index, action)),
            CheckedAction::Namespace(namespace, action) => {
                if let Some(namespace) = objects.namespace(&namespace) {
                    self.namespaces.push((index, namespace, action));
                }
            }
            CheckedAction::Table(table, action) => {
                let named = objects.named_tabular(&table.into());
                if let Some(NamedTabular::Table(FoundOrMissing::Found(table))) = named {
                    let info = table.tabular();
                    let action = action.on_table(info);
                    let namespace = &table.namespace().namespace;
                    self.tables.push((index, namespace, info, action.into()));
                }
            }
            CheckedAction::View(view, check) => {
                let named = objects.named_tabular(&view.into());
                if let Some(NamedTabular::View(FoundOrMissing::Found(view))) = named {
                    let (info, namespace) = (view.tabular(), &view.namespace().namespace);
                    for action in view_check_actions(info, &check, identity) {
                        self.views.push((index, namespace, info, action.into()));
                    }
                }
            }
            CheckedAction::GenericTable(generic_table, action) => {
                let named = objects.named_tabular(&generic_table.into());
                if let Some(NamedTabular::GenericTable(FoundOrMissing::Found(generic_table))) =
                    named
                {
                    let info = generic_table.tabular();
                    let namespace = &generic_table.namespace().namespace;
                    self.generic_tables
                        .push((index, namespace, info, action.into()));
                }
            }
        }
    }

    /// The answers to all the checks, for `for_user`: one call of the authorizer per kind of
    /// object.
    async fn decide(
        self,
        authorizer: &A,
        deciding: &DecidingRequest<'_>,
        objects: &'o CheckedObjectsDecisionScope,
        for_user: Option<&UserOrRole>,
    ) -> CheckAnswers {
        // The checks are in request order, so the first of a kind is the first a failure hits.
        let first_of_kind = [
            self.warehouse.first().map(|(index, ..)| *index),
            self.namespaces.first().map(|(index, ..)| *index),
            self.tables.first().map(|(index, ..)| *index),
            self.views.first().map(|(index, ..)| *index),
            self.generic_tables.first().map(|(index, ..)| *index),
        ];
        let [
            on_warehouse,
            on_namespaces,
            on_tables,
            on_views,
            on_generic_tables,
        ] = deciding.steps();
        let warehouse = async {
            if self.warehouse.is_empty() {
                return Ok(Vec::new());
            }
            let (indices, actions): (Vec<_>, Vec<_>) = self
                .warehouse
                .into_iter()
                .map(|(index, action)| (index, (&**objects.warehouse(), action)))
                .unzip();
            let decisions = are_allowed_actions_on_warehouses(
                authorizer,
                &on_warehouse,
                for_user,
                &actions,
                objects.tags(),
            )
            .await?
            .into_inner();
            with_positions(indices, decisions, "warehouse")
        };
        let namespaces = async {
            if self.namespaces.is_empty() {
                return Ok(Vec::new());
            }
            let (indices, actions): (Vec<_>, Vec<_>) = self
                .namespaces
                .into_iter()
                .map(|(index, namespace, action)| (index, (namespace, action)))
                .unzip();
            let decisions = are_allowed_actions_on_namespaces(
                authorizer,
                &on_namespaces,
                for_user,
                objects.warehouse(),
                objects.namespaces(),
                &actions,
                objects.tags(),
            )
            .await?
            .into_inner();
            with_positions(indices, decisions, "namespace")
        };
        let tabulars = async {
            let FoundOrMissing::Found(batch) = objects.tabulars() else {
                return (Ok(Vec::new()), Ok(Vec::new()), Ok(Vec::new()));
            };
            tokio::join!(
                decide_kind::<TableKind, A, _>(
                    authorizer,
                    &on_tables,
                    batch,
                    for_user,
                    self.tables
                ),
                decide_kind::<ViewKind, A, _>(authorizer, &on_views, batch, for_user, self.views),
                decide_kind::<GenericTableKind, A, _>(
                    authorizer,
                    &on_generic_tables,
                    batch,
                    for_user,
                    self.generic_tables,
                ),
            )
        };
        let (warehouse, namespaces, (tables, views, generic_tables)) =
            tokio::join!(warehouse, namespaces, tabulars);
        let answers = CheckAnswers {
            stored_paths: self.stored_paths,
            ..CheckAnswers::default()
        };
        [warehouse, namespaces, tables, views, generic_tables]
            .into_iter()
            .zip(first_of_kind)
            .map(|(decisions, first)| match decisions {
                Ok(decisions) => CheckAnswers {
                    decisions,
                    ..CheckAnswers::default()
                },
                Err(error) => CheckAnswers::failed(first.unwrap_or_default(), error),
            })
            .fold(answers, CheckAnswers::merge)
    }
}

/// The decisions on `checks`, all on tabulars of kind `K` in the warehouse of `batch`, for
/// `for_user`, each with the position of its check.
async fn decide_kind<K, A, I>(
    authorizer: &A,
    deciding: &DecidingRequest<'_>,
    batch: &ObjectBatchDecisionScope,
    for_user: Option<&UserOrRole>,
    checks: Vec<TabularCheck<'_, K, A, I>>,
) -> Result<Vec<(usize, AuthorizationDecision)>, AuthZError>
where
    K: TabularKind<A, I>,
    A: Authorizer,
    I: Sync,
{
    if checks.is_empty() {
        return Ok(Vec::new());
    }
    // Only the inspections of these questions are logged, and none of them names its action.
    let deciding = deciding.only_inspections();
    let introspect = AskedAction::named((), ManagementAction::IntrospectPermissions.descriptor());
    let (indices, actions): (Vec<_>, Vec<_>) = checks
        .into_iter()
        .map(|(index, namespace, info, action)| {
            let principal = ActingPrincipal::for_user(for_user);
            let question = deciding.question(&introspect, || K::listed_entity(info));
            let check = CheckOnTabular {
                namespace,
                info,
                action,
                principal,
                question,
            };
            (index, check)
        })
        .unzip();
    let decisions = are_allowed_tabular_actions::<K, A, I>(
        authorizer,
        &deciding,
        batch.warehouse(),
        batch.namespaces(),
        actions,
        batch.tags(),
    )
    .await?;
    with_positions(indices, decisions, K::NAME)
}

/// `decisions`, each with the position of the check it belongs to.
fn with_positions(
    indices: Vec<usize>,
    decisions: Vec<AuthorizationDecision>,
    kind: &str,
) -> Result<Vec<(usize, AuthorizationDecision)>, AuthZError> {
    if indices.len() != decisions.len() {
        return Err(AuthorizationCountMismatch::new(indices.len(), decisions.len(), kind).into());
    }
    Ok(indices.into_iter().zip(decisions).collect())
}

/// The view actions a check asks, each of which must be allowed. An empty list denies the
/// check. `identity` is the identity the check is for.
fn view_check_actions(
    view_info: &ViewInfo,
    check: &ViewCheck,
    identity: Option<&UserOrRole>,
) -> Vec<CatalogViewAction> {
    let owner = view_info.properties.get(TRINO_OWNER_PROPERTY);
    match check {
        ViewCheck::Action(action) => vec![action.clone()],
        ViewCheck::InDefinerView if owner.is_some() => vec![CatalogViewAction::Select],
        ViewCheck::InDefinerView => {
            tracing::info!(
                "Denying a read of view '{}' ({}) in warehouse {} inside a DEFINER view: the \
                 view has no engine owner property, so the outer owner's rights do not pass \
                 through it",
                view_info.requested_ident,
                view_info.tabular_id,
                view_info.warehouse_id,
            );
            Vec::new()
        }
        // A replacement may make a DEFINER view of another user run as the caller.
        ViewCheck::Replace if owner.is_some_and(|owner| !is_user(identity, owner)) => {
            vec![view_commit(), CatalogViewAction::ChangeSecurityMode]
        }
        ViewCheck::Replace => vec![view_commit()],
    }
}

/// Whether `identity` is the user `owner` names in `trino.run-as-owner`. Only this key counts:
/// the caller is the Trino bridge, which sends a Trino user as that name within an identity
/// provider.
fn is_user(identity: Option<&UserOrRole>, owner: &str) -> bool {
    matches!(identity, Some(UserOrRole::User(user)) if user.subject_in_idp() == owner)
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::{
        WarehouseId,
        service::{
            GenericTableId, ResolvedWarehouse, TableId, ViewId,
            authz::ActionDescriptor,
            events::{AuthorizationFailureSource as _, context::ActionContextKey},
        },
    };

    /// The action of `check` as its audit record names it: the descriptor of the action it
    /// carries. Only a view check with an action carries one.
    fn recorded_action(check: &CheckedAction) -> ActionDescriptor {
        match check {
            CheckedAction::Warehouse(action) => action.action_descriptor(),
            CheckedAction::Namespace(_, action) => action.action_descriptor(),
            CheckedAction::Table(_, action) => action.action_descriptor(),
            CheckedAction::View(_, ViewCheck::Action(action)) => action.action_descriptor(),
            CheckedAction::View(..) => unreachable!("the test builds view checks with an action"),
            CheckedAction::GenericTable(_, action) => action.action_descriptor(),
        }
    }

    /// The namespace path accessor finds a path in exactly the actions whose audit record names
    /// a `source` or a `destination`, and finds that path, so the batch check's record can put
    /// the stored path there. It ends with a new name only in a namespace move, whose
    /// destination is the full new path.
    #[test]
    fn test_the_namespace_path_of_an_action_is_the_path_it_records() {
        let namespace = NamespaceIdentOrId::Id(NamespaceId::new_random());
        let warehouse = CatalogWarehouseAction::variants()
            .iter()
            .map(|action| CheckedAction::Warehouse(action.clone()));
        let namespaces = CatalogNamespaceAction::variants()
            .iter()
            .map(|action| CheckedAction::Namespace(namespace.clone(), action.clone()));
        let tables = CatalogTableAction::variants().iter().map(|action| {
            CheckedAction::Table(TableIdentOrId::Id(TableId::new_random()), action.clone())
        });
        let views = CatalogViewAction::variants().iter().map(|action| {
            let view = ViewIdentOrId::Id(ViewId::new_random());
            CheckedAction::View(view, ViewCheck::Action(action.clone()))
        });
        let generic_tables = CatalogGenericTableAction::variants().iter().map(|action| {
            let generic_table = GenericTableIdentOrId::Id(GenericTableId::new_random());
            CheckedAction::GenericTable(generic_table, action.clone())
        });
        let path = vec!["Sales".to_string(), "Emea".to_string()];
        for mut action in warehouse
            .chain(namespaces)
            .chain(tables)
            .chain(views)
            .chain(generic_tables)
        {
            if let Some((found, _)) = action.namespace_path_mut() {
                *found = Arc::new(path.clone());
            }
            let found = action
                .namespace_path_mut()
                .map(|(found, ends_with_new_name)| (found.as_ref().clone(), ends_with_new_name));
            let recorded = recorded_action(&action)
                .context
                .into_iter()
                .find_map(|key| match key {
                    ActionContextKey::Source(path) | ActionContextKey::Destination(path) => {
                        Some(path)
                    }
                    _ => None,
                });
            let is_namespace_move = matches!(
                action,
                CheckedAction::Namespace(_, CatalogNamespaceAction::Move { .. })
            );
            let expected = recorded.map(|recorded| (recorded, is_namespace_move));
            assert_eq!(found, expected, "{action:?}");
        }
    }

    /// With `error_on_not_found`, the answer for a missing table names the table, and the
    /// record names the parent that made it missing.
    #[test]
    fn test_a_missing_table_is_not_found_with_its_missing_parent() {
        let warehouse_id = WarehouseId::new_random();
        let warehouse = Arc::new(ResolvedWarehouse::new_with_id(warehouse_id));
        let table = TableIdentOrId::Id(TableId::new_random());
        let checks = [PrincipalChecks {
            principal: None,
            checks: vec![(
                0,
                CheckedAction::Table(table.clone(), CatalogTableAction::ReadData),
            )],
        }];
        let missing_below = |parent| {
            let missing = MissingObject::new(warehouse_id, table.clone(), parent);
            FoundOrMissing::Found(ObjectBatchDecisionScope::new(
                warehouse.clone(),
                HashMap::new(),
                vec![NamedTabular::Table(FoundOrMissing::Missing(missing))],
            ))
        };
        let warehouse_still_older = FoundOrMissing::Missing(MissingObject::new(
            warehouse_id,
            vec![TabularIdentOrId::from(table.clone())],
            Some(EntityType::Warehouse),
        ));
        for (tabulars, missing_parent) in [
            (missing_below(None), None),
            (
                missing_below(Some(EntityType::Namespace)),
                Some(EntityType::Namespace),
            ),
            (warehouse_still_older, Some(EntityType::Warehouse)),
        ] {
            let objects = FoundOrMissing::Found(CheckedObjectsDecisionScope::new_for_tests(
                warehouse.clone(),
                tabulars,
            ));
            let (index, error) = first_not_found(&objects, &checks).unwrap();
            assert_eq!(index, 0);
            assert_eq!(error.failure_entity_type(), missing_parent);
            assert_eq!(error.into_error_model().r#type, "NoSuchTableException");
        }
    }
}
