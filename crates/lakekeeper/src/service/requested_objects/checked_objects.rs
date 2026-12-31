//! The objects that the checks of a batch check name in one warehouse.
//!
//! A batch check answers for any principal, about objects it names by id or by name. Its
//! objects load per warehouse: the warehouse first, active or inactive, then its namespaces
//! and its tabulars at the same time, then the tags of all of them in one read.

use std::collections::HashMap;

use itertools::Itertools as _;

use super::{
    ArcTagsOfRequestedObjects, AwaitingAuthorization, DecisionScope, FoundOrMissing, MissingObject,
    NamedTabular, ObjectBatchDecisionScope, Resolved,
    batch::{batch_with_tags, load_tabular_batch, missing_warehouse},
    read_decision_tags,
};
use crate::{
    WarehouseId,
    service::{
        ArcResolvedWarehouse, CachePolicy, CatalogNamespaceOps, CatalogStore, CatalogWarehouseOps,
        FoundNamespaces, NamespaceId, NamespaceIdent, NamespaceIdentOrId, NamespaceWithParent,
        SecretStore, State, TabularIdentOrId, TabularListFlags, TagTarget, WarehouseStatus,
        authz::Authorizer,
    },
};

/// The objects that the checks of a batch check name in one warehouse.
#[derive(Debug, Clone)]
pub struct CheckedObjectsDecisionScope {
    warehouse: ArcResolvedWarehouse,
    /// The namespaces the checks name and those of the tabulars, with their parents, and the
    /// id that each namespace name of the checks found.
    found: FoundNamespaces,
    /// The tabulars the checks name, or the fact that the warehouse is still older than they
    /// need after a reload.
    tabulars: FoundOrMissing<ObjectBatchDecisionScope>,
    /// The position of each tabular in `tabulars`, by how the request named it.
    tabular_positions: HashMap<TabularIdentOrId, usize>,
    /// The tags the round read of the warehouse and its namespaces.
    tags: ArcTagsOfRequestedObjects,
}

impl CheckedObjectsDecisionScope {
    /// The tags the round read of the warehouse and its namespaces.
    #[must_use]
    pub fn tags(&self) -> &ArcTagsOfRequestedObjects {
        &self.tags
    }

    #[must_use]
    pub fn warehouse(&self) -> &ArcResolvedWarehouse {
        &self.warehouse
    }

    /// The namespaces the checks name and those of the tabulars, with their parents, keyed by
    /// id.
    #[must_use]
    pub fn namespaces(&self) -> &HashMap<NamespaceId, NamespaceWithParent> {
        &self.found.namespaces
    }

    /// The namespace `namespace` names, if it was found.
    #[must_use]
    pub fn namespace(&self, namespace: &NamespaceIdentOrId) -> Option<&NamespaceWithParent> {
        self.found.get(namespace)
    }

    /// The tabular `requested` names, if the warehouse is current for the tabulars.
    #[must_use]
    pub fn named_tabular(&self, requested: &TabularIdentOrId) -> Option<&NamedTabular> {
        let FoundOrMissing::Found(batch) = &self.tabulars else {
            return None;
        };
        self.tabular_positions
            .get(requested)
            .map(|position| &batch.named_tabulars()[*position])
    }

    /// The tabulars the checks name, or the fact that the warehouse is still older than they
    /// need after a reload.
    #[must_use]
    pub fn tabulars(&self) -> &FoundOrMissing<ObjectBatchDecisionScope> {
        &self.tabulars
    }
}

impl DecisionScope for CheckedObjectsDecisionScope {
    type Requested = WarehouseId;
    type Missing = MissingObject<Self::Requested>;
}

#[cfg(test)]
impl CheckedObjectsDecisionScope {
    /// `warehouse` with the tabulars `tabulars`, and no namespaces.
    pub(crate) fn new_for_tests(
        warehouse: ArcResolvedWarehouse,
        tabulars: FoundOrMissing<ObjectBatchDecisionScope>,
    ) -> Self {
        Self {
            warehouse,
            found: FoundNamespaces::default(),
            tabular_positions: tabular_positions(&tabulars),
            tabulars,
            tags: ArcTagsOfRequestedObjects::default(),
        }
    }
}

/// The objects of the warehouse `warehouse_id` that the checks of a batch check name: the
/// warehouse, active or inactive, the namespaces `namespaces`, and the tabulars `tabulars`.
/// A tabular named by id may be in any state; a name names a live tabular, so dropped
/// tabulars and staged tables that were not committed yet are named by id.
///
/// # Errors
/// The store's error if it cannot read one of them.
pub async fn resolve_checked_objects<A, C, S>(
    state: &State<A, C, S>,
    warehouse_id: WarehouseId,
    namespaces: &[NamespaceIdentOrId],
    tabulars: &[TabularIdentOrId],
) -> Resolved<CheckedObjectsDecisionScope>
where
    A: Authorizer + Clone,
    C: CatalogStore,
    S: SecretStore,
{
    let warehouse = C::get_warehouse_by_id_cache_aware(
        warehouse_id,
        WarehouseStatus::active_and_inactive(),
        CachePolicy::Use,
        state.catalog.clone(),
    )
    .await?;
    let Some(warehouse) = warehouse else {
        return Ok(AwaitingAuthorization::missing(warehouse_id, warehouse_id));
    };
    let (namespaces, loaded) = tokio::join!(
        load_namespaces(state, warehouse_id, namespaces),
        load_tabular_batch(
            state,
            warehouse.clone(),
            tabulars,
            TabularListFlags::all(),
            TabularListFlags::active(),
        ),
    );
    let found = namespaces?;
    // One read covers the warehouse, the namespaces the checks name and the tabulars with
    // their parents.
    let (warehouse, found, tabulars, tags) = if let Some((parents, named)) = loaded? {
        let found = with_namespaces_of_tabulars(found, parents.found.namespaces);
        let batch = batch_with_tags(
            state,
            None,
            parents.warehouse,
            found.namespaces.clone(),
            named,
            [],
        )
        .await?;
        let tags = batch.tags().clone();
        (
            batch.warehouse().clone(),
            found,
            FoundOrMissing::Found(batch),
            tags,
        )
    } else {
        let targets: Vec<TagTarget> = std::iter::once(TagTarget::Warehouse(warehouse_id))
            .chain(
                found
                    .namespaces
                    .keys()
                    .map(|namespace_id| TagTarget::Namespace {
                        warehouse_id,
                        namespace_id: *namespace_id,
                    }),
            )
            .collect();
        let tags = read_decision_tags(state, None, targets).await?;
        let missing = missing_warehouse(warehouse_id, tabulars.to_vec()).open_for_decision();
        (warehouse, found, missing, tags)
    };
    Ok(CheckedObjectsDecisionScope {
        warehouse,
        found,
        tabular_positions: tabular_positions(&tabulars),
        tabulars,
        tags,
    }
    .into())
}

/// Adds `of_tabulars` to the namespaces the checks found. `of_tabulars` holds the namespace of
/// every tabular named by name, found or missing, and the namespaces reloaded for the tabulars
/// found, each with its parents. Where both hold a namespace, the copy of `of_tabulars` wins,
/// also when it is older: the scope of a tabular holds that copy, and a tabular must not be
/// decided on two versions of its namespace. A name finds nothing when that copy shows its
/// namespace at another stored path.
fn with_namespaces_of_tabulars(
    mut found: FoundNamespaces,
    of_tabulars: HashMap<NamespaceId, NamespaceWithParent>,
) -> FoundNamespaces {
    for namespace in of_tabulars.into_values() {
        found.insert(namespace);
    }
    found
}

/// The position of each tabular of `tabulars`, by how the request named it.
fn tabular_positions(
    tabulars: &FoundOrMissing<ObjectBatchDecisionScope>,
) -> HashMap<TabularIdentOrId, usize> {
    match tabulars {
        FoundOrMissing::Found(batch) => batch
            .named_tabulars()
            .iter()
            .enumerate()
            .map(|(position, named)| (named.requested(), position))
            .collect(),
        FoundOrMissing::Missing(_) => HashMap::new(),
    }
}

/// The namespaces `namespaces` names in the warehouse `warehouse_id`, with their parents, and
/// the id that each name among them found. A namespace read both by id and by name keeps the
/// newer copy, as [`FoundNamespaces::merge_keeping_newer`] keeps it.
async fn load_namespaces<A, C, S>(
    state: &State<A, C, S>,
    warehouse_id: WarehouseId,
    namespaces: &[NamespaceIdentOrId],
) -> Result<FoundNamespaces, super::ResolveRequestedObjectsError>
where
    A: Authorizer + Clone,
    C: CatalogStore,
    S: SecretStore,
{
    let ids: Vec<NamespaceId> = namespaces
        .iter()
        .filter_map(|namespace| match namespace {
            NamespaceIdentOrId::Id(id) => Some(*id),
            NamespaceIdentOrId::Name(_) => None,
        })
        .unique()
        .collect();
    let names: Vec<&NamespaceIdent> = namespaces
        .iter()
        .filter_map(|namespace| match namespace {
            NamespaceIdentOrId::Name(name) => Some(name),
            NamespaceIdentOrId::Id(_) => None,
        })
        .unique()
        .collect();
    let (by_id, by_name) = tokio::join!(
        async {
            if ids.is_empty() {
                return Ok(HashMap::new());
            }
            C::get_namespaces_by_id(warehouse_id, &ids, state.catalog.clone()).await
        },
        async {
            if names.is_empty() {
                return Ok(FoundNamespaces::default());
            }
            C::get_namespaces_by_ident(warehouse_id, &names, state.catalog.clone()).await
        },
    );
    let mut found = by_name?;
    found.merge_keeping_newer(by_id?);
    Ok(found)
}

#[cfg(test)]
mod tests {
    use std::sync::Arc;

    use super::*;
    use crate::service::{NamespaceHierarchy, NamespaceVersion};

    fn ident(parts: &[&str]) -> NamespaceIdent {
        NamespaceIdent::from_vec(parts.iter().map(ToString::to_string).collect()).unwrap()
    }

    /// The checks share the copy of a namespace that the tabulars hold, older or newer than the
    /// copy a name found. A name finds that copy while its stored path is the one the name
    /// found, and keeps its spelling; otherwise the name finds nothing.
    #[test]
    fn test_the_checks_share_the_copy_of_a_namespace_that_the_tabulars_hold() {
        let warehouse_id = WarehouseId::new_random();
        let loaded =
            NamespaceHierarchy::new_with_id(warehouse_id, NamespaceId::new_random()).namespace;
        let namespace_id = loaded.namespace_id();
        let stored_as = |name: &[&str], version: i64| {
            let mut namespace = loaded.clone();
            let stored = Arc::make_mut(&mut namespace.namespace);
            stored.namespace_ident = ident(name);
            stored.version = version.into();
            namespace
        };
        let found_by = |name: &[&str], namespace: NamespaceWithParent| FoundNamespaces {
            namespaces: HashMap::from([(
                namespace_id,
                namespace.with_requested_ident(ident(name)),
            )]),
            ids: HashMap::from([(ident(name), namespace_id)]),
        };
        let shared =
            |name: &[&str], version: i64| HashMap::from([(namespace_id, stored_as(name, version))]);
        let held = |found: &FoundNamespaces| {
            let namespace = &found.namespaces[&namespace_id];
            (
                namespace.version(),
                namespace.canonical_ident().clone(),
                namespace.requested_namespace_ident().clone(),
            )
        };
        let version = |version: i64| -> NamespaceVersion { version.into() };

        let found = with_namespaces_of_tabulars(
            found_by(&["A", "X"], stored_as(&["a", "x"], 1)),
            shared(&["a", "x"], 2),
        );
        assert_eq!(
            found.ids,
            HashMap::from([(ident(&["A", "X"]), namespace_id)])
        );
        assert_eq!(
            held(&found),
            (version(2), ident(&["a", "x"]), ident(&["A", "X"]))
        );

        let found = with_namespaces_of_tabulars(
            found_by(&["A", "x"], stored_as(&["a", "x"], 1)),
            shared(&["b", "x"], 2),
        );
        assert_eq!(found.ids, HashMap::new());
        assert_eq!(
            held(&found),
            (version(2), ident(&["b", "x"]), ident(&["b", "x"]))
        );

        let found = with_namespaces_of_tabulars(
            found_by(&["B", "x"], stored_as(&["b", "x"], 3)),
            shared(&["a", "x"], 2),
        );
        assert_eq!(found.ids, HashMap::new());
        assert_eq!(
            held(&found),
            (version(2), ident(&["a", "x"]), ident(&["a", "x"]))
        );
    }
}
