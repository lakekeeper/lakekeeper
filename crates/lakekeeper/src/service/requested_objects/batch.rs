//! The tabulars one request names, decided in one round.

use std::collections::{HashMap, HashSet};

use itertools::Itertools as _;

use super::{
    ArcTagsOfRequestedObjects, AwaitingAuthorization, CurrentParents, DecisionScope,
    FoundOrMissing, GenericTableDecisionScope, MissingObject, ResolveRequestedObjectsError,
    Resolved, TableDecisionScope, ViewDecisionScope, WarehouseDecisionScope, found_or_missing,
    load_warehouse, read_decision_tags, refresh_parents_to_versions_of,
};
#[cfg(feature = "test-utils")]
use super::{TagsOfRequestedObjects, namespace_tag_targets};
#[cfg(feature = "test-utils")]
use crate::service::TagWithName;
use crate::{
    WarehouseId,
    service::{
        ArcResolvedWarehouse, BasicTabularInfo, CachePolicy, CatalogNamespaceOps, CatalogStore,
        CatalogTabularOps, FoundNamespaces, NamespaceId, NamespaceIdent, NamespaceWithParent,
        SecretStore, State, TableIdent, TableInfo, TabularId, TabularIdentBorrowed,
        TabularIdentOrId, TabularIdentOwned, TabularListFlags, TagTarget, ViewOrTableInfo,
        authz::Authorizer, events::context::EntityType,
    },
};

/// A tabular one request names: its decision scope, or the fact that it is missing.
#[derive(Debug, Clone)]
pub enum NamedTabular {
    Table(FoundOrMissing<TableDecisionScope>),
    View(FoundOrMissing<ViewDecisionScope>),
    GenericTable(FoundOrMissing<GenericTableDecisionScope>),
}

impl NamedTabular {
    /// The tabular, if it was found.
    #[must_use]
    pub fn found(&self) -> Option<ViewOrTableInfo> {
        match self {
            Self::Table(FoundOrMissing::Found(table)) => Some(table.tabular().clone().into()),
            Self::View(FoundOrMissing::Found(view)) => Some(view.tabular().clone().into()),
            Self::GenericTable(FoundOrMissing::Found(generic_table)) => {
                Some(generic_table.tabular().clone().into())
            }
            Self::Table(FoundOrMissing::Missing(_))
            | Self::View(FoundOrMissing::Missing(_))
            | Self::GenericTable(FoundOrMissing::Missing(_)) => None,
        }
    }

    /// The id of the tabular, if it was found.
    #[must_use]
    pub fn found_id(&self) -> Option<TabularId> {
        match self {
            Self::Table(FoundOrMissing::Found(table)) => Some(table.tabular().tabular_id()),
            Self::View(FoundOrMissing::Found(view)) => Some(view.tabular().tabular_id()),
            Self::GenericTable(FoundOrMissing::Found(generic_table)) => {
                Some(generic_table.tabular().tabular_id())
            }
            Self::Table(FoundOrMissing::Missing(_))
            | Self::View(FoundOrMissing::Missing(_))
            | Self::GenericTable(FoundOrMissing::Missing(_)) => None,
        }
    }

    /// The tabular as missing, with its missing parent, if it was not found.
    #[must_use]
    pub fn missing(&self) -> Option<MissingObject<TabularIdentOrId>> {
        match self {
            Self::Table(FoundOrMissing::Missing(missing)) => {
                Some(missing.clone().map_requested(Into::into))
            }
            Self::View(FoundOrMissing::Missing(missing)) => {
                Some(missing.clone().map_requested(Into::into))
            }
            Self::GenericTable(FoundOrMissing::Missing(missing)) => {
                Some(missing.clone().map_requested(Into::into))
            }
            Self::Table(FoundOrMissing::Found(_))
            | Self::View(FoundOrMissing::Found(_))
            | Self::GenericTable(FoundOrMissing::Found(_)) => None,
        }
    }

    /// The same tabular; if it was found, its scope with the tags `tags` of its round.
    fn with_tags(self, tags: &ArcTagsOfRequestedObjects) -> Self {
        match self {
            Self::Table(FoundOrMissing::Found(table)) => {
                Self::Table(FoundOrMissing::Found(table.with_tags(tags.clone())))
            }
            Self::View(FoundOrMissing::Found(view)) => {
                Self::View(FoundOrMissing::Found(view.with_tags(tags.clone())))
            }
            Self::GenericTable(FoundOrMissing::Found(generic_table)) => {
                Self::GenericTable(FoundOrMissing::Found(generic_table.with_tags(tags.clone())))
            }
            missing @ (Self::Table(FoundOrMissing::Missing(_))
            | Self::View(FoundOrMissing::Missing(_))
            | Self::GenericTable(FoundOrMissing::Missing(_))) => missing,
        }
    }

    /// The tabular as the request named it.
    #[must_use]
    pub fn requested(&self) -> TabularIdentOrId {
        match self {
            Self::Table(FoundOrMissing::Found(table)) => table.requested().clone().into(),
            Self::Table(FoundOrMissing::Missing(missing)) => missing.requested().clone().into(),
            Self::View(FoundOrMissing::Found(view)) => view.requested().clone().into(),
            Self::View(FoundOrMissing::Missing(missing)) => missing.requested().clone().into(),
            Self::GenericTable(FoundOrMissing::Found(generic_table)) => {
                generic_table.requested().clone().into()
            }
            Self::GenericTable(FoundOrMissing::Missing(missing)) => {
                missing.requested().clone().into()
            }
        }
    }
}

/// The tabulars one request names, in request order, with their warehouse and the namespaces
/// of the tabulars found, for a decision on all of them in one round. The batch of a page of a
/// listing names no tabulars: it holds the namespaces of the tabulars the listing found, or the
/// namespaces of the page and their parents.
#[derive(Debug, Clone)]
pub struct ObjectBatchDecisionScope {
    warehouse: ArcResolvedWarehouse,
    /// The namespaces of the batch and their parents, keyed by id.
    namespaces: HashMap<NamespaceId, NamespaceWithParent>,
    /// The namespaces of a page still older than a tabular in them needs after a reload. They
    /// stay in `namespaces` as the parents of others.
    outdated: HashSet<NamespaceId>,
    named_tabulars: Vec<NamedTabular>,
    /// The tags the round read, shared by the scopes of the round.
    tags: ArcTagsOfRequestedObjects,
}

impl ObjectBatchDecisionScope {
    pub(in crate::service) fn new(
        warehouse: ArcResolvedWarehouse,
        namespaces: HashMap<NamespaceId, NamespaceWithParent>,
        named_tabulars: Vec<NamedTabular>,
    ) -> Self {
        Self {
            warehouse,
            namespaces,
            outdated: HashSet::new(),
            named_tabulars,
            tags: ArcTagsOfRequestedObjects::default(),
        }
    }

    /// A batch that names no tabulars, as the batch of a page of a listing, for tests outside
    /// `service`: for decisions on `namespaces`, which include their parents, and on the
    /// tabulars `listed` in them. No tag is on the warehouse, on a namespace or on a tabular.
    #[cfg(feature = "test-utils")]
    #[must_use]
    pub fn new_for_tests(
        warehouse: ArcResolvedWarehouse,
        namespaces: impl IntoIterator<Item = NamespaceWithParent>,
        listed: impl IntoIterator<Item = TabularId>,
    ) -> Self {
        let warehouse_id = warehouse.warehouse_id;
        let namespaces: HashMap<NamespaceId, NamespaceWithParent> = namespaces
            .into_iter()
            .map(|namespace| (namespace.namespace_id(), namespace))
            .collect();
        let of_namespaces = namespaces
            .values()
            .flat_map(|namespace| namespace_tag_targets(warehouse_id, namespace, &namespaces));
        let of_tabulars = listed.into_iter().map(|tabular_id| TagTarget::Tabular {
            warehouse_id,
            tabular_id,
        });
        let targets: Vec<TagTarget> = std::iter::once(TagTarget::Warehouse(warehouse_id))
            .chain(of_namespaces)
            .chain(of_tabulars)
            .collect();
        Self::new(warehouse, namespaces, Vec::new())
            .with_tags(TagsOfRequestedObjects::untagged_for_tests(targets))
    }

    /// The same batch, with the tags `rows` on its warehouse, its namespaces or its listed
    /// tabulars, for tests outside `service`.
    ///
    /// # Panics
    /// If a row is on another object than those.
    #[cfg(feature = "test-utils")]
    #[must_use]
    pub fn with_tags_for_tests(self, rows: impl IntoIterator<Item = TagWithName>) -> Self {
        let tags = self.tags.with_rows_for_tests(rows);
        self.with_tags(tags)
    }

    /// The namespace `namespace_id` of the batch, unless it is still older than a tabular in
    /// it needs after a reload.
    pub(in crate::service) fn current_namespace(
        &self,
        namespace_id: NamespaceId,
    ) -> Option<&NamespaceWithParent> {
        self.namespaces
            .get(&namespace_id)
            .filter(|_| !self.outdated.contains(&namespace_id))
    }

    /// Whether the namespace `namespace_id` is still older than a tabular in it needs after a
    /// reload, or the reload did not find it.
    #[must_use]
    pub fn is_outdated(&self, namespace_id: NamespaceId) -> bool {
        self.outdated.contains(&namespace_id)
    }

    /// The same batch, with the tags `tags` of its round.
    #[must_use]
    pub(in crate::service) fn with_tags(self, tags: ArcTagsOfRequestedObjects) -> Self {
        Self { tags, ..self }
    }

    /// The tags its round read.
    #[must_use]
    pub fn tags(&self) -> &ArcTagsOfRequestedObjects {
        &self.tags
    }

    #[must_use]
    pub fn warehouse(&self) -> &ArcResolvedWarehouse {
        &self.warehouse
    }

    /// The namespaces of the batch and their parents, keyed by id, as the authorizer's
    /// `*_impl` methods take them.
    #[must_use]
    pub fn namespaces(&self) -> &HashMap<NamespaceId, NamespaceWithParent> {
        &self.namespaces
    }

    /// The tabulars the request named, in request order.
    #[must_use]
    pub fn named_tabulars(&self) -> &[NamedTabular] {
        &self.named_tabulars
    }
}

impl DecisionScope for ObjectBatchDecisionScope {
    type Requested = Vec<TabularIdentOrId>;
    type Missing = MissingObject<Self::Requested>;
}

/// The tabulars `tabulars`, named by id, in the warehouse of `warehouse`, which an earlier
/// round decided, in request order and in one of the states of `flags`. They load as
/// [`resolve_tabular_batch_in_warehouse`] loads them.
///
/// # Errors
/// The store's error if it cannot read one of them.
pub async fn resolve_tabular_batch_by_id_in_warehouse<A, C, S>(
    state: &State<A, C, S>,
    warehouse: &WarehouseDecisionScope,
    tabulars: &[TabularId],
    flags: TabularListFlags,
) -> Resolved<ObjectBatchDecisionScope>
where
    A: Authorizer + Clone,
    C: CatalogStore,
    S: SecretStore,
{
    let tabulars: Vec<TabularIdentOrId> = tabulars.iter().copied().map(Into::into).collect();
    resolve_tabular_batch_in_warehouse(state, warehouse, &tabulars, flags, flags).await
}

/// The tabulars `tabulars` in the warehouse of `warehouse`, in request order: those named by
/// id in one of the states of `id_flags`, those named by name in one of the states of
/// `name_flags`. The tabulars and the namespaces of those named by name load at the same
/// time, then, by id, the namespaces that did not load with them.
///
/// A tabular that is missing, or whose namespace is missing or still older than the tabular
/// needs after a reload, is missing in the batch. So is a tabular of another kind than the
/// request names.
///
/// # Errors
/// The store's error if it cannot read one of them.
pub async fn resolve_tabular_batch_in_warehouse<A, C, S>(
    state: &State<A, C, S>,
    warehouse: &WarehouseDecisionScope,
    tabulars: &[TabularIdentOrId],
    id_flags: TabularListFlags,
    name_flags: TabularListFlags,
) -> Resolved<ObjectBatchDecisionScope>
where
    A: Authorizer + Clone,
    C: CatalogStore,
    S: SecretStore,
{
    let warehouse_id = warehouse.warehouse().warehouse_id;
    let earlier = warehouse.tags().clone();
    let loaded = warehouse.warehouse().clone();
    let Some((parents, named)) =
        load_tabular_batch(state, loaded, tabulars, id_flags, name_flags).await?
    else {
        return Ok(missing_warehouse(warehouse_id, tabulars.to_vec()));
    };
    let (warehouse, namespaces) = (parents.warehouse, parents.found.namespaces);
    let batch = batch_with_tags(state, Some(&earlier), warehouse, namespaces, named, []).await?;
    Ok(batch.into())
}

/// The tabulars `tabulars` in `warehouse`, in request order, as
/// [`resolve_tabular_batch_in_warehouse`] loads them, with the parents they need. `None` if the
/// warehouse is missing or still older than they need after a reload.
pub(super) async fn load_tabular_batch<A, C, S>(
    state: &State<A, C, S>,
    warehouse: ArcResolvedWarehouse,
    tabulars: &[TabularIdentOrId],
    id_flags: TabularListFlags,
    name_flags: TabularListFlags,
) -> Result<Option<(CurrentParents, Vec<NamedTabular>)>, ResolveRequestedObjectsError>
where
    A: Authorizer + Clone,
    C: CatalogStore,
    S: SecretStore,
{
    let warehouse_id = warehouse.warehouse_id;
    let ids: Vec<TabularId> = tabulars
        .iter()
        .filter_map(|tabular| match tabular {
            TabularIdentOrId::Id(id) => Some(*id),
            TabularIdentOrId::Ident(_) => None,
        })
        .unique()
        .collect();
    let names: Vec<TabularIdentBorrowed<'_>> = tabulars
        .iter()
        .filter_map(|tabular| match tabular {
            TabularIdentOrId::Ident(name) => Some(name.as_borrowed()),
            TabularIdentOrId::Id(_) => None,
        })
        .collect();
    let namespace_names: Vec<&NamespaceIdent> = names
        .iter()
        .map(|name| name.as_table_ident().namespace())
        .unique()
        .collect();
    let catalog = || state.catalog.clone();
    let (found_by_id, found_by_name, namespaces_by_name) = tokio::join!(
        async {
            if ids.is_empty() {
                return Ok(Vec::new());
            }
            C::get_tabular_infos_by_id(warehouse_id, &ids, id_flags, catalog()).await
        },
        async {
            if names.is_empty() {
                return Ok(HashMap::new());
            }
            C::get_tabular_infos_by_ident(warehouse_id, &names, name_flags, catalog()).await
        },
        async {
            if namespace_names.is_empty() {
                return Ok(FoundNamespaces::default());
            }
            C::get_namespaces_by_ident(warehouse_id, &namespace_names, catalog()).await
        },
    );
    let (found_by_id, found_by_name) = (found_by_id?, found_by_name?);
    // The refresh loads the namespaces of the tabulars named by id.
    let found = found_by_id.iter().chain(found_by_name.values());
    let Some(parents) =
        refresh_parents_to_versions_of(state, warehouse, namespaces_by_name?, found).await?
    else {
        return Ok(None);
    };
    let found_by_id: HashMap<TabularId, ViewOrTableInfo> = found_by_id
        .into_iter()
        .map(|info| (info.tabular_id(), info))
        .collect();
    let named_tabulars = tabulars
        .iter()
        .map(|tabular| match tabular {
            TabularIdentOrId::Id(id) => named_by_id(&parents, *id, found_by_id.get(id).cloned()),
            TabularIdentOrId::Ident(name) => {
                let found = found_by_name.get(name.as_table_ident()).cloned();
                named_by_name(&parents, name, found)
            }
        })
        .collect();
    Ok(Some((parents, named_tabulars)))
}

/// The tabular named by `id`, from what was loaded: `found` if it is of the kind `id` names.
fn named_by_id(
    parents: &CurrentParents,
    id: TabularId,
    found: Option<ViewOrTableInfo>,
) -> NamedTabular {
    match id {
        TabularId::Table(id) => NamedTabular::Table(found_or_missing(
            parents,
            id.into(),
            found.and_then(ViewOrTableInfo::into_table_info),
            None,
        )),
        TabularId::View(id) => NamedTabular::View(found_or_missing(
            parents,
            id.into(),
            found.and_then(ViewOrTableInfo::into_view_info),
            None,
        )),
        TabularId::GenericTable(id) => NamedTabular::GenericTable(found_or_missing(
            parents,
            id.into(),
            found.and_then(ViewOrTableInfo::into_generic_table_info),
            None,
        )),
    }
}

/// The tabular named by `name`, from what was loaded: `found` if it is of the kind `name`
/// names. A tabular whose namespace did not load is missing below its namespace.
fn named_by_name(
    parents: &CurrentParents,
    name: &TabularIdentOwned,
    found: Option<ViewOrTableInfo>,
) -> NamedTabular {
    let ident = name.as_table_ident();
    let missing_parent =
        (!parents.has_namespace_named(ident.namespace())).then_some(EntityType::Namespace);
    match name {
        TabularIdentOwned::Table(ident) => NamedTabular::Table(found_or_missing(
            parents,
            ident.clone().into(),
            found.and_then(ViewOrTableInfo::into_table_info),
            missing_parent,
        )),
        TabularIdentOwned::View(ident) => NamedTabular::View(found_or_missing(
            parents,
            ident.clone().into(),
            found.and_then(ViewOrTableInfo::into_view_info),
            missing_parent,
        )),
        TabularIdentOwned::GenericTable(ident) => NamedTabular::GenericTable(found_or_missing(
            parents,
            ident.clone().into(),
            found.and_then(ViewOrTableInfo::into_generic_table_info),
            missing_parent,
        )),
    }
}

/// The tabulars `tabulars` of the active warehouse `warehouse_id`, named by id, such as those
/// of an undrop, in request order and in one of the states of `flags`. The warehouse loads
/// first; the tabulars below it load as [`resolve_tabular_batch_by_id_in_warehouse`] loads
/// them.
///
/// # Errors
/// The store's error if it cannot read one of them.
pub async fn resolve_tabular_batch_by_id<A, C, S>(
    state: &State<A, C, S>,
    cache_policy: CachePolicy,
    warehouse_id: WarehouseId,
    tabulars: &[TabularId],
    flags: TabularListFlags,
) -> Resolved<ObjectBatchDecisionScope>
where
    A: Authorizer + Clone,
    C: CatalogStore,
    S: SecretStore,
{
    let Some(warehouse) = load_warehouse(state, cache_policy, warehouse_id).await? else {
        let requested = tabulars.iter().copied().map(TabularIdentOrId::Id).collect();
        return Ok(missing_warehouse(warehouse_id, requested));
    };
    let warehouse = WarehouseDecisionScope::new(warehouse);
    resolve_tabular_batch_by_id_in_warehouse(state, &warehouse, tabulars, flags).await
}

/// The tables `tables` of the active warehouse `warehouse_id`, named by name, such as those
/// of a commit of several tables, in request order and in one of the states of `flags`. The
/// warehouse, the namespaces and the tables load at the same time.
///
/// A table that is missing, or whose namespace is missing or still older than the table
/// needs after a reload, is missing in the batch.
///
/// # Errors
/// The store's error if it cannot read one of them.
pub async fn resolve_table_batch_by_name<A, C, S>(
    state: &State<A, C, S>,
    cache_policy: CachePolicy,
    warehouse_id: WarehouseId,
    tables: &[TableIdent],
    flags: TabularListFlags,
) -> Resolved<ObjectBatchDecisionScope>
where
    A: Authorizer + Clone,
    C: CatalogStore,
    S: SecretStore,
{
    let namespace_names: Vec<&NamespaceIdent> =
        tables.iter().map(TableIdent::namespace).unique().collect();
    let table_names: Vec<&TableIdent> = tables.iter().collect();
    let (warehouse, namespaces, found) = tokio::join!(
        load_warehouse(state, cache_policy, warehouse_id),
        C::get_namespaces_by_ident(warehouse_id, &namespace_names, state.catalog.clone()),
        C::get_table_infos_by_ident(warehouse_id, &table_names, flags, state.catalog.clone()),
    );
    let requested = || {
        tables
            .iter()
            .map(|table| TabularIdentOrId::Ident(TabularIdentOwned::Table(table.clone())))
            .collect()
    };
    let Some(warehouse) = warehouse? else {
        return Ok(missing_warehouse(warehouse_id, requested()));
    };
    let found = found?;
    let Some(parents) =
        refresh_parents_to_versions_of(state, warehouse, namespaces?, &found).await?
    else {
        return Ok(missing_warehouse(warehouse_id, requested()));
    };
    let found: HashMap<TableIdent, TableInfo> = found
        .into_iter()
        .map(|info| (info.requested_ident.clone(), info))
        .collect();
    let named = tables
        .iter()
        .map(|table| {
            let namespace_loaded = parents.has_namespace_named(table.namespace());
            NamedTabular::Table(found_or_missing(
                &parents,
                table.clone().into(),
                found.get(table).cloned(),
                (!namespace_loaded).then_some(EntityType::Namespace),
            ))
        })
        .collect();
    let (warehouse, namespaces) = (parents.warehouse, parents.found.namespaces);
    let batch = batch_with_tags(state, None, warehouse, namespaces, named, []).await?;
    Ok(batch.into())
}

/// The batch of a page of `tabulars` that a listing of the warehouse of `warehouse` found, such
/// as a search: their namespaces with their parents, at least at the versions the tabulars
/// carry. A tabular whose namespace is still older after a reload is refused. `None` if the
/// warehouse is missing or still older after a reload: the listing answers like a missing
/// warehouse. A listing only filters what the store found, so the batch awaits no decision.
///
/// # Errors
/// The store's error if it cannot read the warehouse or the namespaces.
pub async fn resolve_parents_of_tabulars<A, C, S, T>(
    state: &State<A, C, S>,
    warehouse: &WarehouseDecisionScope,
    tabulars: &[T],
) -> Result<Option<ObjectBatchDecisionScope>, ResolveRequestedObjectsError>
where
    A: Authorizer + Clone,
    C: CatalogStore,
    S: SecretStore,
    T: BasicTabularInfo,
{
    let earlier = Some(warehouse.tags());
    let warehouse = warehouse.warehouse().clone();
    let loaded = FoundNamespaces::default();
    let Some(parents) = refresh_parents_to_versions_of(state, warehouse, loaded, tabulars).await?
    else {
        return Ok(None);
    };
    let listed = tabulars.iter().map(BasicTabularInfo::tabular_id);
    let (warehouse, namespaces) = (parents.warehouse, parents.found.namespaces);
    let batch = batch_with_tags(state, earlier, warehouse, namespaces, Vec::new(), listed).await?;
    Ok(Some(ObjectBatchDecisionScope {
        outdated: parents.outdated,
        ..batch
    }))
}

/// The batch of a page of the tabulars `tabulars` that a listing of the namespace of `batch`
/// found: `batch`, with the tags of the tabulars. A listing only filters what the store found,
/// so the batch awaits no decision.
///
/// # Errors
/// The store's error if it cannot read the tags.
pub async fn resolve_listed_tabulars<A, C, S>(
    state: &State<A, C, S>,
    batch: &ObjectBatchDecisionScope,
    tabulars: impl IntoIterator<Item = TabularId>,
) -> Result<ObjectBatchDecisionScope, ResolveRequestedObjectsError>
where
    A: Authorizer + Clone,
    C: CatalogStore,
    S: SecretStore,
{
    let warehouse_id = batch.warehouse().warehouse_id;
    let targets = tabulars.into_iter().map(|tabular_id| TagTarget::Tabular {
        warehouse_id,
        tabular_id,
    });
    let tags = read_decision_tags(state, Some(batch.tags()), targets).await?;
    Ok(batch.clone().with_tags(tags))
}

/// The batch of a page of a namespace listing in the warehouse of `warehouse`: the namespaces
/// of the page and their parents, as the listing read them in one statement, with their tags.
///
/// # Errors
/// The store's error if it cannot read the tags.
pub async fn resolve_namespace_page<A, C, S>(
    state: &State<A, C, S>,
    warehouse: &WarehouseDecisionScope,
    parents: impl IntoIterator<Item = (NamespaceId, NamespaceWithParent)>,
    page: &[NamespaceWithParent],
) -> Result<ObjectBatchDecisionScope, ResolveRequestedObjectsError>
where
    A: Authorizer + Clone,
    C: CatalogStore,
    S: SecretStore,
{
    let page = page
        .iter()
        .map(|namespace| (namespace.namespace_id(), namespace.clone()));
    let namespaces = parents.into_iter().chain(page).collect();
    let earlier = Some(warehouse.tags());
    let warehouse = warehouse.warehouse().clone();
    batch_with_tags(state, earlier, warehouse, namespaces, Vec::new(), []).await
}

/// The batch of `named` in `warehouse`, with the tags of the warehouse, of every namespace of
/// `namespaces`, and of each tabular `named` found or `listed` holds. `earlier` holds the tags
/// an earlier round of the request read. The scopes of the tabulars found share the batch's
/// tags.
pub(super) async fn batch_with_tags<A, C, S>(
    state: &State<A, C, S>,
    earlier: Option<&ArcTagsOfRequestedObjects>,
    warehouse: ArcResolvedWarehouse,
    namespaces: HashMap<NamespaceId, NamespaceWithParent>,
    named: Vec<NamedTabular>,
    listed: impl IntoIterator<Item = TabularId>,
) -> Result<ObjectBatchDecisionScope, ResolveRequestedObjectsError>
where
    A: Authorizer + Clone,
    C: CatalogStore,
    S: SecretStore,
{
    let warehouse_id = warehouse.warehouse_id;
    let tabular = |tabular_id| TagTarget::Tabular {
        warehouse_id,
        tabular_id,
    };
    let found = named.iter().filter_map(NamedTabular::found_id);
    let targets: Vec<TagTarget> = std::iter::once(TagTarget::Warehouse(warehouse_id))
        .chain(namespaces.keys().map(|namespace_id| TagTarget::Namespace {
            warehouse_id,
            namespace_id: *namespace_id,
        }))
        .chain(found.chain(listed).map(tabular))
        .collect();
    let tags = read_decision_tags(state, earlier, targets).await?;
    let named = named
        .into_iter()
        .map(|tabular| tabular.with_tags(&tags))
        .collect();
    Ok(ObjectBatchDecisionScope::new(warehouse, namespaces, named).with_tags(tags))
}

/// A batch whose warehouse is missing, or still older than its tabulars need after a reload.
pub(super) fn missing_warehouse(
    warehouse_id: WarehouseId,
    requested: Vec<TabularIdentOrId>,
) -> AwaitingAuthorization<ObjectBatchDecisionScope> {
    AwaitingAuthorization::missing_parent(EntityType::Warehouse, warehouse_id, requested)
}
