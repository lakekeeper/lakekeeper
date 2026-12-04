//! The decisions of the batch check: each check asks, for the principal it names, actions on
//! an object it names, and answers yes or no. A check on a missing object answers no, or
//! fails the batch with the object's "not found".

use itertools::Itertools as _;

use super::{
    AuthZCannotSeeGenericTable, AuthZCannotSeeNamespace, AuthZCannotSeeTable, AuthZCannotSeeView,
    AuthZCannotUseWarehouseId, AuthZError, AuthorizationCountMismatch, AuthorizationDecision,
    Authorizer, CatalogGenericTableAction, CatalogNamespaceAction, CatalogTableAction,
    CatalogViewAction, CatalogWarehouseAction, UserOrRole,
    access_check::ActingPrincipal,
    namespace::are_allowed_actions_on_namespaces,
    tabular::{GenericTableKind, TableKind, TabularKind, ViewKind, are_allowed_tabular_actions},
    warehouse::are_allowed_actions_on_warehouses,
};
use crate::{
    api::RequestMetadata,
    config::TRINO_OWNER_PROPERTY,
    service::{
        GenericTableIdentOrId, GenericTabularInfo, NamespaceIdentOrId, NamespaceWithParent,
        TableIdentOrId, TableInfo, TabularIdentOrId, ViewIdentOrId, ViewInfo,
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
/// [`crate::service::requested_objects::resolve_checked_objects`].
#[must_use]
pub fn objects_of_checks(
    checks: &[PrincipalChecks],
) -> (Vec<NamespaceIdentOrId>, Vec<TabularIdentOrId>) {
    let mut namespaces = Vec::new();
    let mut tabulars = Vec::new();
    for (_, action) in checks.iter().flat_map(|principal| &principal.checks) {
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

/// The decisions on the actions of each check of `warehouses`, each with the position of its
/// check. A check that asks several actions has a decision for each; one that asks none, such
/// as a view inside a DEFINER view without an owner, has none.
///
/// A check on a missing object has no decision. With `error_on_not_found`, the first such
/// check in request order fails the batch with the object's "not found", before any
/// decision.
///
/// # Errors
/// "Not found" as above, or the authorizer's error.
pub(crate) async fn answer_checks<A: Authorizer>(
    authorizer: &A,
    metadata: &RequestMetadata,
    warehouses: Vec<ChecksInWarehouse>,
    error_on_not_found: bool,
) -> Result<Vec<(usize, AuthorizationDecision)>, AuthZError> {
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
    let answers = futures::future::try_join_all(
        warehouses
            .iter()
            .filter_map(|(objects, checks)| match objects {
                FoundOrMissing::Found(objects) => Some((objects, checks)),
                FoundOrMissing::Missing(_) => None,
            })
            .flat_map(|(objects, checks)| {
                checks.iter().map(move |principal| {
                    answer_checks_of(authorizer, metadata, objects, principal)
                })
            }),
    )
    .await?;
    Ok(answers.into_iter().flatten().collect())
}

/// The first check of `checks` in request order whose object is missing, with the object's
/// "not found". Its record names a missing parent of a tabular.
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
    let warehouse_id = objects.warehouse().warehouse_id;
    all_checks
        .filter_map(|(index, action)| {
            let not_found: AuthZError = match action {
                CheckedAction::Namespace(namespace, _)
                    if objects.namespace(namespace).is_none() =>
                {
                    AuthZCannotSeeNamespace::new_not_found(warehouse_id, namespace.clone()).into()
                }
                CheckedAction::Table(table, _) => {
                    let missing = missing_tabular(objects, table.clone().into())?;
                    AuthZCannotSeeTable::new_missing(missing.map_requested(|_| table.clone()))
                        .into()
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
            Some((*index, not_found))
        })
        .min_by_key(|(index, _)| *index)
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

/// The decisions on the checks of one principal, as [`answer_checks`] gives them. Checks on
/// missing objects have none.
async fn answer_checks_of<A: Authorizer>(
    authorizer: &A,
    metadata: &RequestMetadata,
    objects: &CheckedObjectsDecisionScope,
    principal: &PrincipalChecks,
) -> Result<Vec<(usize, AuthorizationDecision)>, AuthZError> {
    let for_user = principal.principal.as_ref();
    // The identity the checks are for, as `ViewCheck::Replace` compares it with a view's owner.
    let identity = for_user
        .cloned()
        .or_else(|| metadata.actor().to_user_or_role());
    ObjectChecks::of(objects, principal, identity.as_ref())
        .decide(authorizer, metadata, objects, for_user)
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
/// with the position of its check.
struct ObjectChecks<'o, A: Authorizer> {
    warehouse: Vec<(usize, CatalogWarehouseAction)>,
    namespaces: Vec<(usize, &'o NamespaceWithParent, CatalogNamespaceAction)>,
    tables: Vec<TabularCheck<'o, TableKind, A, TableInfo>>,
    views: Vec<TabularCheck<'o, ViewKind, A, ViewInfo>>,
    generic_tables: Vec<TabularCheck<'o, GenericTableKind, A, GenericTabularInfo>>,
}

impl<'o, A: Authorizer> ObjectChecks<'o, A> {
    /// The actions that the checks of `principal` ask of the objects of `objects`. A check on a
    /// missing object asks none. `identity` is the identity the checks are for.
    fn of(
        objects: &'o CheckedObjectsDecisionScope,
        principal: &PrincipalChecks,
        identity: Option<&UserOrRole>,
    ) -> Self {
        let mut checks = Self {
            warehouse: Vec::new(),
            namespaces: Vec::new(),
            tables: Vec::new(),
            views: Vec::new(),
            generic_tables: Vec::new(),
        };
        for (index, action) in &principal.checks {
            let index = *index;
            match action {
                CheckedAction::Warehouse(action) => checks.warehouse.push((index, action.clone())),
                CheckedAction::Namespace(namespace, action) => {
                    if let Some(namespace) = objects.namespace(namespace) {
                        checks.namespaces.push((index, namespace, action.clone()));
                    }
                }
                CheckedAction::Table(table, action) => {
                    let named = objects.named_tabular(&table.clone().into());
                    if let Some(NamedTabular::Table(FoundOrMissing::Found(table))) = named {
                        let info = table.tabular();
                        let action = action.clone().on_table(info);
                        let namespace = &table.namespace().namespace;
                        checks.tables.push((index, namespace, info, action.into()));
                    }
                }
                CheckedAction::View(view, check) => {
                    let named = objects.named_tabular(&view.clone().into());
                    if let Some(NamedTabular::View(FoundOrMissing::Found(view))) = named {
                        let (info, namespace) = (view.tabular(), &view.namespace().namespace);
                        for action in view_check_actions(info, check, identity) {
                            checks.views.push((index, namespace, info, action.into()));
                        }
                    }
                }
                CheckedAction::GenericTable(generic_table, action) => {
                    let named = objects.named_tabular(&generic_table.clone().into());
                    if let Some(NamedTabular::GenericTable(FoundOrMissing::Found(generic_table))) =
                        named
                    {
                        let info = generic_table.tabular();
                        let namespace = &generic_table.namespace().namespace;
                        let action = action.clone().into();
                        checks.generic_tables.push((index, namespace, info, action));
                    }
                }
            }
        }
        checks
    }

    /// The decisions on all the actions, each with the position of its check, for `for_user`:
    /// one call of the authorizer per kind of object.
    async fn decide(
        self,
        authorizer: &A,
        metadata: &RequestMetadata,
        objects: &'o CheckedObjectsDecisionScope,
        for_user: Option<&UserOrRole>,
    ) -> Result<Vec<(usize, AuthorizationDecision)>, AuthZError> {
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
                metadata,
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
                metadata,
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
                return Ok((Vec::new(), Vec::new(), Vec::new()));
            };
            tokio::try_join!(
                decide_kind::<TableKind, A, _>(authorizer, metadata, batch, for_user, self.tables),
                decide_kind::<ViewKind, A, _>(authorizer, metadata, batch, for_user, self.views),
                decide_kind::<GenericTableKind, A, _>(
                    authorizer,
                    metadata,
                    batch,
                    for_user,
                    self.generic_tables,
                ),
            )
        };
        let (warehouse, namespaces, (tables, views, generic_tables)) =
            tokio::try_join!(warehouse, namespaces, tabulars)?;
        Ok(warehouse
            .into_iter()
            .chain(namespaces)
            .chain(tables)
            .chain(views)
            .chain(generic_tables)
            .collect())
    }
}

/// The decisions on `checks`, all on tabulars of kind `K` in the warehouse of `batch`, for
/// `for_user`, each with the position of its check.
async fn decide_kind<K, A, I>(
    authorizer: &A,
    metadata: &RequestMetadata,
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
    let (indices, actions): (Vec<_>, Vec<_>) = checks
        .into_iter()
        .map(|(index, namespace, info, action)| {
            let principal = ActingPrincipal::for_user(for_user);
            (index, (namespace, info, action, principal))
        })
        .unzip();
    let decisions = are_allowed_tabular_actions::<K, A, I>(
        authorizer,
        metadata,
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
                view_info.tabular_ident,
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
    use std::{collections::HashMap, sync::Arc};

    use super::*;
    use crate::{
        WarehouseId,
        service::{
            ResolvedWarehouse, TableId,
            events::{AuthorizationFailureSource as _, context::EntityType},
        },
    };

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
