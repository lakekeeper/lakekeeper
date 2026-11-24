//! The tabulars one request names, decided in one round.

use std::collections::HashMap;

use itertools::Itertools as _;

use super::{
    AwaitingAuthorization, DecisionScope, FoundOrMissing, GenericTableDecisionScope,
    ResolveRequestedObjectsError, Resolved, TableDecisionScope, ViewDecisionScope,
    WarehouseDecisionScope, found_or_missing, load_warehouse, refresh_parents_to_versions_of,
};
use crate::{
    WarehouseId,
    service::{
        ArcResolvedWarehouse, BasicTabularInfo, CachePolicy, CatalogNamespaceOps, CatalogStore,
        CatalogTabularOps, NamespaceId, NamespaceIdent, NamespaceWithParent, SecretStore, State,
        TableIdent, TableInfo, TabularId, TabularIdentOrId, TabularIdentOwned, TabularListFlags,
        ViewOrTableInfo, authz::Authorizer, events::context::EntityType,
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
/// listing names no tabulars: it holds the namespaces of the tabulars the listing found.
#[derive(Debug, Clone)]
pub struct ObjectBatchDecisionScope {
    warehouse: ArcResolvedWarehouse,
    /// The namespaces of the tabulars found and their parents, keyed by id.
    namespaces: HashMap<NamespaceId, NamespaceWithParent>,
    named_tabulars: Vec<NamedTabular>,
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
            named_tabulars,
        }
    }

    #[must_use]
    pub fn warehouse(&self) -> &ArcResolvedWarehouse {
        &self.warehouse
    }

    /// The namespaces of the tabulars found and their parents, keyed by id, as the
    /// authorizer's `*_impl` methods take them.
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
}

/// The tabulars `tabulars`, named by id, in the warehouse of `warehouse`, which an earlier
/// round decided, in request order and in one of the states of `flags`. The tabulars load
/// first, then their namespaces.
///
/// A tabular that is missing, or whose namespace is missing or still older than the tabular
/// needs after a reload, is missing in the batch. So is a tabular of another kind than the
/// request names.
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
    let warehouse_id = warehouse.warehouse().warehouse_id;
    let found =
        C::get_tabular_infos_by_id(warehouse_id, tabulars, flags, state.catalog.clone()).await?;
    let namespace_ids = found
        .iter()
        .map(BasicTabularInfo::namespace_id)
        .unique()
        .collect_vec();
    let namespaces =
        C::get_namespaces_by_id(warehouse_id, &namespace_ids, state.catalog.clone()).await?;
    let warehouse = warehouse.warehouse().clone();
    let Some(parents) =
        refresh_parents_to_versions_of(state, warehouse, namespaces, &found).await?
    else {
        let requested = tabulars.iter().copied().map(TabularIdentOrId::Id).collect();
        return Ok(missing_warehouse(warehouse_id, requested));
    };
    let found: HashMap<TabularId, ViewOrTableInfo> = found
        .into_iter()
        .map(|info| (info.tabular_id(), info))
        .collect();
    let named = tabulars
        .iter()
        .map(|id| {
            let found = found.get(id).cloned();
            match *id {
                TabularId::Table(id) => NamedTabular::Table(found_or_missing(
                    &parents,
                    id.into(),
                    found.and_then(ViewOrTableInfo::into_table_info),
                    None,
                )),
                TabularId::View(id) => NamedTabular::View(found_or_missing(
                    &parents,
                    id.into(),
                    found.and_then(ViewOrTableInfo::into_view_info),
                    None,
                )),
                TabularId::GenericTable(id) => NamedTabular::GenericTable(found_or_missing(
                    &parents,
                    id.into(),
                    found.and_then(ViewOrTableInfo::into_generic_table_info),
                    None,
                )),
            }
        })
        .collect();
    Ok(ObjectBatchDecisionScope::new(parents.warehouse, parents.namespaces, named).into())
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
        .map(|info| (info.tabular_ident.clone(), info))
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
    Ok(ObjectBatchDecisionScope::new(parents.warehouse, parents.namespaces, named).into())
}

/// The batch of a page of `tabulars` that a listing of the warehouse of `warehouse` found, such
/// as a search: their namespaces with their parents. A listing only filters what the store
/// found, so the batch awaits no decision.
///
/// # Errors
/// The store's error if it cannot read the namespaces.
pub async fn resolve_parents_of_tabulars<A, C, S, T>(
    state: &State<A, C, S>,
    warehouse: &WarehouseDecisionScope,
    tabulars: &[T],
) -> Result<ObjectBatchDecisionScope, ResolveRequestedObjectsError>
where
    A: Authorizer + Clone,
    C: CatalogStore,
    S: SecretStore,
    T: BasicTabularInfo,
{
    let warehouse_id = warehouse.warehouse().warehouse_id;
    let namespace_ids = tabulars
        .iter()
        .map(BasicTabularInfo::namespace_id)
        .unique()
        .collect_vec();
    let namespaces =
        C::get_namespaces_by_id(warehouse_id, &namespace_ids, state.catalog.clone()).await?;
    let warehouse = warehouse.warehouse().clone();
    Ok(ObjectBatchDecisionScope::new(
        warehouse,
        namespaces,
        Vec::new(),
    ))
}

/// A batch whose warehouse is missing, or still older than its tabulars need after a reload.
fn missing_warehouse(
    warehouse_id: WarehouseId,
    requested: Vec<TabularIdentOrId>,
) -> AwaitingAuthorization<ObjectBatchDecisionScope> {
    AwaitingAuthorization::missing_parent(EntityType::Warehouse, warehouse_id, requested)
}
