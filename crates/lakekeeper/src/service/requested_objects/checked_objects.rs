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
        NamespaceId, NamespaceIdent, NamespaceIdentOrId, NamespaceWithParent, SecretStore, State,
        TabularIdentOrId, TabularListFlags, TagTarget, WarehouseStatus, authz::Authorizer,
    },
};

/// The objects that the checks of a batch check name in one warehouse.
#[derive(Debug, Clone)]
pub struct CheckedObjectsDecisionScope {
    warehouse: ArcResolvedWarehouse,
    /// The namespaces the checks name and those of the tabulars, with their parents, keyed by
    /// id.
    namespaces: HashMap<NamespaceId, NamespaceWithParent>,
    /// The id of each namespace the checks name, and of its parents, by the name it loaded under.
    namespace_ids: HashMap<NamespaceIdent, NamespaceId>,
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
        &self.namespaces
    }

    /// The namespace `namespace` names, if it was found.
    #[must_use]
    pub fn namespace(&self, namespace: &NamespaceIdentOrId) -> Option<&NamespaceWithParent> {
        match namespace {
            NamespaceIdentOrId::Id(id) => self.namespaces.get(id),
            NamespaceIdentOrId::Name(name) => self
                .namespace_ids
                .get(name)
                .and_then(|id| self.namespaces.get(id)),
        }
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
            namespaces: HashMap::new(),
            namespace_ids: HashMap::new(),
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
    let mut namespaces = namespaces?;
    // By the names the checks wrote, before a reloaded copy takes the place of a namespace.
    let namespace_ids = namespaces
        .values()
        .map(|namespace| {
            (
                namespace.namespace_ident().clone(),
                namespace.namespace_id(),
            )
        })
        .collect();
    // One read covers the warehouse, the namespaces the checks name and the tabulars with
    // their parents.
    let (warehouse, tabulars, tags) = if let Some((parents, named)) = loaded? {
        let mut batch_namespaces = parents.namespaces;
        // A namespace that both reads hold counts as the tabulars brought it, for every check:
        // the scope of each tabular holds that copy.
        for (namespace_id, namespace) in &namespaces {
            batch_namespaces
                .entry(*namespace_id)
                .or_insert_with(|| namespace.clone());
        }
        let batch =
            batch_with_tags(state, None, parents.warehouse, batch_namespaces, named, []).await?;
        // Every check decides on the warehouse and the namespaces as the tabulars brought
        // them up to date, with the parents of a reloaded namespace, which may have moved.
        namespaces.clone_from(batch.namespaces());
        let tags = batch.tags().clone();
        (
            batch.warehouse().clone(),
            FoundOrMissing::Found(batch),
            tags,
        )
    } else {
        let targets: Vec<TagTarget> = std::iter::once(TagTarget::Warehouse(warehouse_id))
            .chain(namespaces.keys().map(|namespace_id| TagTarget::Namespace {
                warehouse_id,
                namespace_id: *namespace_id,
            }))
            .collect();
        let tags = read_decision_tags(state, None, targets).await?;
        let missing = missing_warehouse(warehouse_id, tabulars.to_vec()).open_for_decision();
        (warehouse, missing, tags)
    };
    Ok(CheckedObjectsDecisionScope {
        warehouse,
        namespaces,
        namespace_ids,
        tabular_positions: tabular_positions(&tabulars),
        tabulars,
        tags,
    }
    .into())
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

/// The namespaces `namespaces` names in the warehouse `warehouse_id`, with their parents.
async fn load_namespaces<A, C, S>(
    state: &State<A, C, S>,
    warehouse_id: WarehouseId,
    namespaces: &[NamespaceIdentOrId],
) -> Result<HashMap<NamespaceId, NamespaceWithParent>, super::ResolveRequestedObjectsError>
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
                return Ok(HashMap::new());
            }
            C::get_namespaces_by_ident(warehouse_id, &names, state.catalog.clone()).await
        },
    );
    let mut loaded = by_id?;
    loaded.extend(by_name?);
    Ok(loaded)
}
