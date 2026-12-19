//! The objects a request names, loaded before the authorizer decides on them.
//!
//! The `resolve_…` functions load what a round of a request names, with the parents of each
//! object, and return it as an [`AwaitingAuthorization`] that only the decision methods
//! open. Those for listed objects, for the parents of tabulars and for a created table return
//! the scope itself. A missing object is a fact that the decision answers; only a failing
//! store is an error. They never ask for a decision.
//!
//! The loading rules:
//!
//! - Objects that do not depend on each other load at the same time.
//! - A tabular named by id loads first, then its namespace.
//! - A warehouse or namespace loaded with a tabular is brought up to the versions that
//!   tabular carries, and a tabular's namespace that was not loaded with it loads by id.
//!   Other loads of a warehouse or namespace take the `CachePolicy` the route passes.
//! - The `CachePolicy` of a resolve that names a namespace is the namespace's. The warehouse
//!   above that namespace loads through the cache.
//! - They run inside the block whose result the record call records, so a failing store is
//!   recorded.
//! - They never run inside an open transaction.
//!
//! The `resolve_…` functions read from the store the tags a decision needs.
//! [`planned_table_scope`] reads nothing: a table that does not exist yet has no stored tags,
//! so the caller passes them.

mod awaiting_authorization;
mod batch;
mod checked_objects;
mod decision_scope;
mod in_project;
mod load_chain;
mod tags;

use std::{
    collections::{HashMap, HashSet},
    sync::Arc,
};

use iceberg_ext::catalog::rest::ErrorModel;

#[cfg(test)]
pub(crate) use self::decision_scope::test_objects;
#[cfg(any(test, feature = "test-utils"))]
pub use self::tags::count_tag_statements;
use self::tags::tabular_of_column;
pub use self::{
    awaiting_authorization::{AwaitingAuthorization, FoundOrMissing, MissingObject},
    batch::{
        NamedTabular, ObjectBatchDecisionScope, resolve_listed_tabulars, resolve_namespace_page,
        resolve_parents_of_tabulars, resolve_table_batch_by_name, resolve_tabular_batch_by_id,
        resolve_tabular_batch_by_id_in_warehouse, resolve_tabular_batch_in_warehouse,
    },
    checked_objects::{CheckedObjectsDecisionScope, resolve_checked_objects},
    decision_scope::{
        DecisionScope, GenericTableDecisionScope, ListedWarehousesDecisionScope,
        NamespaceDecisionScope, TableDecisionScope, TabularDecisionScope, ViewDecisionScope,
        WarehouseDecisionScope,
    },
    in_project::{
        resolve_generic_table_by_id_in_project, resolve_namespace_by_id_in_project,
        resolve_table_by_id_in_project, resolve_view_by_id_in_project,
        resolve_warehouse_in_project,
    },
    load_chain::{LoadChain, RequestedLoadChain, TargetTags, resolve_load_chain},
    tags::{ArcTagsOfRequestedObjects, TagTargetNotRead, TagsOfRequestedObjects, tag_ancestors},
};
pub(in crate::service) use self::{
    load_chain::LoadChainEnd,
    tags::{
        namespace_tag_targets, read_decision_tags, read_tags, require_decision_tags,
        tabular_tag_targets,
    },
};
use crate::{
    WarehouseId,
    service::{
        ArcResolvedWarehouse, BasicTabularInfo, CachePolicy, CatalogBackendError,
        CatalogGetNamespaceError, CatalogGetWarehouseByIdError, CatalogNamespaceOps, CatalogStore,
        CatalogTabularOps, CatalogWarehouseOps, GenericTableId, GenericTableIdentOrId,
        GetTabularInfoError, NamespaceHierarchy, NamespaceId, NamespaceIdent, NamespaceIdentOrId,
        NamespaceVersion, NamespaceWithParent, ResolvedWarehouse, SecretStore, State, TableId,
        TableIdent, TableIdentOrId, TableInfo, TabularId, TabularListFlags, TagTarget, TagWithName,
        TagsToRead, ViewId, ViewIdentOrId, WarehouseStatus, WarehouseVersion,
        authz::{AuthorizationInternalError, Authorizer, IsAllowedActionError},
        build_namespace_hierarchy,
        events::{context::EntityType, impl_authorization_failure_source},
    },
};

/// A failing store while resolving the objects of a request. A missing object is not one.
#[derive(Debug, derive_more::From)]
pub enum ResolveRequestedObjectsError {
    GetWarehouse(CatalogGetWarehouseByIdError),
    GetNamespace(CatalogGetNamespaceError),
    GetTabular(GetTabularInfoError),
    ReadTags(CatalogBackendError),
}

impl From<ResolveRequestedObjectsError> for ErrorModel {
    fn from(err: ResolveRequestedObjectsError) -> Self {
        match err {
            ResolveRequestedObjectsError::GetWarehouse(e) => e.into(),
            ResolveRequestedObjectsError::GetNamespace(e) => e.into(),
            ResolveRequestedObjectsError::GetTabular(e) => e.into(),
            ResolveRequestedObjectsError::ReadTags(e) => e.into(),
        }
    }
}

impl_authorization_failure_source!(ResolveRequestedObjectsError => InternalCatalogError);

type Resolved<S> = Result<AwaitingAuthorization<S>, ResolveRequestedObjectsError>;

/// The warehouse `warehouse_id`, in one of the statuses of `status_filter`: the routes that
/// manage a warehouse pass `WarehouseStatus::active_and_inactive()`, so that an inactive
/// warehouse can be read, activated or deleted.
///
/// # Errors
/// The store's error if it cannot read the warehouse.
pub async fn resolve_warehouse_by_id<A: Authorizer + Clone, C: CatalogStore, S: SecretStore>(
    state: &State<A, C, S>,
    cache_policy: CachePolicy,
    status_filter: &[WarehouseStatus],
    warehouse_id: WarehouseId,
) -> Resolved<WarehouseDecisionScope> {
    let warehouse = C::get_warehouse_by_id_cache_aware(
        warehouse_id,
        status_filter,
        cache_policy,
        state.catalog.clone(),
    )
    .await?;
    let Some(warehouse) = warehouse else {
        return Ok(AwaitingAuthorization::missing(warehouse_id, warehouse_id));
    };
    let tags = read_decision_tags(state, None, [TagTarget::Warehouse(warehouse_id)]).await?;
    Ok(WarehouseDecisionScope::new(warehouse)
        .with_tags(tags)
        .into())
}

/// The namespace `namespace` of the active warehouse `warehouse_id`, with its parents. The
/// warehouse and the namespace load at the same time: the namespace with `cache_policy`, the
/// warehouse through the cache.
///
/// # Errors
/// The store's error if it cannot read the warehouse or the namespace.
pub async fn resolve_namespace_by_name<A: Authorizer + Clone, C: CatalogStore, S: SecretStore>(
    state: &State<A, C, S>,
    cache_policy: CachePolicy,
    warehouse_id: WarehouseId,
    namespace: &NamespaceIdent,
) -> Resolved<NamespaceDecisionScope> {
    resolve_namespace(state, cache_policy, warehouse_id, namespace.clone().into()).await
}

/// The namespace `namespace_id` of the active warehouse `warehouse_id`, with its parents.
/// The warehouse and the namespace load at the same time: the namespace with `cache_policy`,
/// the warehouse through the cache.
///
/// # Errors
/// The store's error if it cannot read the warehouse or the namespace.
pub async fn resolve_namespace_by_id<A: Authorizer + Clone, C: CatalogStore, S: SecretStore>(
    state: &State<A, C, S>,
    cache_policy: CachePolicy,
    warehouse_id: WarehouseId,
    namespace_id: NamespaceId,
) -> Resolved<NamespaceDecisionScope> {
    resolve_namespace(state, cache_policy, warehouse_id, namespace_id.into()).await
}

async fn resolve_namespace<A: Authorizer + Clone, C: CatalogStore, S: SecretStore>(
    state: &State<A, C, S>,
    cache_policy: CachePolicy,
    warehouse_id: WarehouseId,
    requested: NamespaceIdentOrId,
) -> Resolved<NamespaceDecisionScope> {
    let (warehouse, namespace) = tokio::join!(
        load_warehouse(state, CachePolicy::Use, warehouse_id),
        C::get_namespace_cache_aware(
            warehouse_id,
            requested.clone(),
            cache_policy,
            state.catalog.clone(),
        ),
    );
    let Some(warehouse) = warehouse? else {
        return Ok(AwaitingAuthorization::missing_parent(
            EntityType::Warehouse,
            warehouse_id,
            requested,
        ));
    };
    let Some(namespace) = namespace? else {
        return Ok(AwaitingAuthorization::missing(warehouse_id, requested));
    };
    let tags = read_decision_tags(state, None, tag_ancestors(&namespace)).await?;
    Ok(NamespaceDecisionScope::new(warehouse, namespace, requested)
        .with_tags(tags)
        .into())
}

/// The warehouses a listing returned, for a decision on each, with their tags.
///
/// # Errors
/// The store's error if it cannot read the tags.
pub async fn resolve_listed_warehouses<A: Authorizer + Clone, C: CatalogStore, S: SecretStore>(
    state: &State<A, C, S>,
    warehouses: Vec<ArcResolvedWarehouse>,
) -> Result<ListedWarehousesDecisionScope, ResolveRequestedObjectsError> {
    let targets: Vec<TagTarget> = warehouses
        .iter()
        .map(|warehouse| TagTarget::Warehouse(warehouse.warehouse_id))
        .collect();
    let tags = read_decision_tags(state, None, targets).await?;
    Ok(ListedWarehousesDecisionScope::new(warehouses).with_tags(tags))
}

/// The table `table` of the active warehouse `warehouse_id`, with its namespace and the
/// namespace's parents, in one of the states of `flags`. The warehouse, the namespace and
/// the table load at the same time: the namespace with `cache_policy`, the warehouse through
/// the cache.
///
/// # Errors
/// The store's error if it cannot read one of them.
pub async fn resolve_table_by_name<A: Authorizer + Clone, C: CatalogStore, S: SecretStore>(
    state: &State<A, C, S>,
    cache_policy: CachePolicy,
    warehouse_id: WarehouseId,
    table: &TableIdent,
    flags: TabularListFlags,
) -> Resolved<TableDecisionScope> {
    let tabular = C::get_table_info(warehouse_id, table.clone(), flags, state.catalog.clone());
    let requested = TableIdentOrId::from(table.clone());
    resolve_tabular_by_name(
        state,
        cache_policy,
        warehouse_id,
        &table.namespace,
        requested,
        tabular,
    )
    .await
}

/// The table `table_id` of the active warehouse `warehouse_id`, with its namespace and the
/// namespace's parents, in one of the states of `flags`. The warehouse, with `cache_policy`,
/// and the table load at the same time, then the namespace.
///
/// # Errors
/// The store's error if it cannot read one of them.
pub async fn resolve_table_by_id<A: Authorizer + Clone, C: CatalogStore, S: SecretStore>(
    state: &State<A, C, S>,
    cache_policy: CachePolicy,
    warehouse_id: WarehouseId,
    table_id: TableId,
    flags: TabularListFlags,
) -> Resolved<TableDecisionScope> {
    let tabular = C::get_table_info(warehouse_id, table_id, flags, state.catalog.clone());
    let requested = TableIdentOrId::from(table_id);
    resolve_tabular_by_id(state, cache_policy, warehouse_id, requested, tabular).await
}

/// The view `view` of the active warehouse `warehouse_id`, as
/// [`resolve_table_by_name`] loads a table.
///
/// # Errors
/// The store's error if it cannot read one of them.
pub async fn resolve_view_by_name<A: Authorizer + Clone, C: CatalogStore, S: SecretStore>(
    state: &State<A, C, S>,
    cache_policy: CachePolicy,
    warehouse_id: WarehouseId,
    view: &TableIdent,
    flags: TabularListFlags,
) -> Resolved<ViewDecisionScope> {
    let tabular = C::get_view_info(warehouse_id, view.clone(), flags, state.catalog.clone());
    let requested = ViewIdentOrId::from(view.clone());
    resolve_tabular_by_name(
        state,
        cache_policy,
        warehouse_id,
        &view.namespace,
        requested,
        tabular,
    )
    .await
}

/// The view `view_id` of the active warehouse `warehouse_id`, as [`resolve_table_by_id`]
/// loads a table.
///
/// # Errors
/// The store's error if it cannot read one of them.
pub async fn resolve_view_by_id<A: Authorizer + Clone, C: CatalogStore, S: SecretStore>(
    state: &State<A, C, S>,
    cache_policy: CachePolicy,
    warehouse_id: WarehouseId,
    view_id: ViewId,
    flags: TabularListFlags,
) -> Resolved<ViewDecisionScope> {
    let tabular = C::get_view_info(warehouse_id, view_id, flags, state.catalog.clone());
    let requested = ViewIdentOrId::from(view_id);
    resolve_tabular_by_id(state, cache_policy, warehouse_id, requested, tabular).await
}

/// The generic table `generic_table` of the active warehouse `warehouse_id`, as
/// [`resolve_table_by_name`] loads a table.
///
/// # Errors
/// The store's error if it cannot read one of them.
pub async fn resolve_generic_table_by_name<
    A: Authorizer + Clone,
    C: CatalogStore,
    S: SecretStore,
>(
    state: &State<A, C, S>,
    cache_policy: CachePolicy,
    warehouse_id: WarehouseId,
    generic_table: &TableIdent,
    flags: TabularListFlags,
) -> Resolved<GenericTableDecisionScope> {
    let tabular = C::get_generic_table_info(
        warehouse_id,
        generic_table.clone(),
        flags,
        state.catalog.clone(),
    );
    let requested = GenericTableIdentOrId::from(generic_table.clone());
    resolve_tabular_by_name(
        state,
        cache_policy,
        warehouse_id,
        &generic_table.namespace,
        requested,
        tabular,
    )
    .await
}

/// The generic table `generic_table_id` of the active warehouse `warehouse_id`, as
/// [`resolve_table_by_id`] loads a table.
///
/// # Errors
/// The store's error if it cannot read one of them.
pub async fn resolve_generic_table_by_id<A: Authorizer + Clone, C: CatalogStore, S: SecretStore>(
    state: &State<A, C, S>,
    cache_policy: CachePolicy,
    warehouse_id: WarehouseId,
    generic_table_id: GenericTableId,
    flags: TabularListFlags,
) -> Resolved<GenericTableDecisionScope> {
    let tabular =
        C::get_generic_table_info(warehouse_id, generic_table_id, flags, state.catalog.clone());
    let requested = GenericTableIdentOrId::from(generic_table_id);
    resolve_tabular_by_id(state, cache_policy, warehouse_id, requested, tabular).await
}

/// The namespace of `tabular`, which the request found in the warehouse of `warehouse`
/// without naming it, such as by its location, and the scope of both. An answer names the
/// tabular as `requested`.
///
/// # Errors
/// The store's error if it cannot read the namespace, or the warehouse again.
pub async fn resolve_found_tabular_in_warehouse<A, C, S, T, I>(
    state: &State<A, C, S>,
    warehouse: &WarehouseDecisionScope,
    requested: I,
    tabular: T,
) -> Resolved<TabularDecisionScope<T, I>>
where
    A: Authorizer + Clone,
    C: CatalogStore,
    S: SecretStore,
    T: BasicTabularInfo,
    I: Clone + std::fmt::Debug + Send + Sync,
{
    let earlier = Some(warehouse.tags());
    let warehouse = warehouse.warehouse().clone();
    resolve_parents_of_tabular(state, warehouse, requested, tabular, earlier).await
}

/// A tabular named by name: its warehouse, its namespace and the tabular load at the same
/// time, the namespace with `cache_policy` and the warehouse through the cache.
async fn resolve_tabular_by_name<A, C, S, T, I>(
    state: &State<A, C, S>,
    cache_policy: CachePolicy,
    warehouse_id: WarehouseId,
    namespace: &NamespaceIdent,
    requested: I,
    tabular: impl Future<Output = Result<Option<T>, GetTabularInfoError>> + Send,
) -> Resolved<TabularDecisionScope<T, I>>
where
    A: Authorizer + Clone,
    C: CatalogStore,
    S: SecretStore,
    T: BasicTabularInfo,
    I: Clone + std::fmt::Debug + Send + Sync,
{
    let (warehouse, namespace, tabular) = tokio::join!(
        load_warehouse(state, CachePolicy::Use, warehouse_id),
        C::get_namespace_cache_aware(
            warehouse_id,
            namespace.clone(),
            cache_policy,
            state.catalog.clone(),
        ),
        tabular,
    );
    let Some(warehouse) = warehouse? else {
        return Ok(AwaitingAuthorization::missing_parent(
            EntityType::Warehouse,
            warehouse_id,
            requested,
        ));
    };
    let Some(namespace) = namespace? else {
        return Ok(AwaitingAuthorization::missing_parent(
            EntityType::Namespace,
            warehouse_id,
            requested,
        ));
    };
    let Some(tabular) = tabular? else {
        return Ok(AwaitingAuthorization::missing(warehouse_id, requested));
    };
    // A cached namespace of this name with another id was dropped or renamed since; the
    // refresh then loads the tabular's namespace by id.
    let loaded = std::iter::once(namespace.namespace)
        .chain(namespace.parents)
        .map(|namespace| (namespace.namespace_id(), namespace))
        .collect();
    complete_tabular_scope(state, warehouse, loaded, tabular, requested, None).await
}

/// A tabular named by id: the warehouse, with `cache_policy`, and the tabular load at the
/// same time, then the tabular's namespace.
async fn resolve_tabular_by_id<A, C, S, T, I>(
    state: &State<A, C, S>,
    cache_policy: CachePolicy,
    warehouse_id: WarehouseId,
    requested: I,
    tabular: impl Future<Output = Result<Option<T>, GetTabularInfoError>> + Send,
) -> Resolved<TabularDecisionScope<T, I>>
where
    A: Authorizer + Clone,
    C: CatalogStore,
    S: SecretStore,
    T: BasicTabularInfo,
    I: Clone + std::fmt::Debug + Send + Sync,
{
    let (warehouse, tabular) =
        tokio::join!(load_warehouse(state, cache_policy, warehouse_id), tabular);
    let Some(warehouse) = warehouse? else {
        return Ok(AwaitingAuthorization::missing_parent(
            EntityType::Warehouse,
            warehouse_id,
            requested,
        ));
    };
    let Some(tabular) = tabular? else {
        return Ok(AwaitingAuthorization::missing(warehouse_id, requested));
    };
    resolve_parents_of_tabular(state, warehouse, requested, tabular, None).await
}

/// The namespace of `tabular`, loaded by id in `warehouse` at least at the version the tabular
/// carries, and the scope of both. `earlier` holds the tags an earlier round of the request
/// read.
pub(super) async fn resolve_parents_of_tabular<A, C, S, T, I>(
    state: &State<A, C, S>,
    warehouse: ArcResolvedWarehouse,
    requested: I,
    tabular: T,
    earlier: Option<&ArcTagsOfRequestedObjects>,
) -> Resolved<TabularDecisionScope<T, I>>
where
    A: Authorizer + Clone,
    C: CatalogStore,
    S: SecretStore,
    T: BasicTabularInfo,
    I: Clone + std::fmt::Debug + Send + Sync,
{
    complete_tabular_scope(
        state,
        warehouse,
        HashMap::new(),
        tabular,
        requested,
        earlier,
    )
    .await
}

/// The scope of `tabular`, with the warehouse and the tabular's namespace brought up to the
/// versions the tabular carries from what `loaded` holds, and the tags of all three after that
/// refresh. `earlier` holds the tags an earlier round of the request read.
async fn complete_tabular_scope<A, C, S, T, I>(
    state: &State<A, C, S>,
    warehouse: ArcResolvedWarehouse,
    loaded: HashMap<NamespaceId, NamespaceWithParent>,
    tabular: T,
    requested: I,
    earlier: Option<&ArcTagsOfRequestedObjects>,
) -> Resolved<TabularDecisionScope<T, I>>
where
    A: Authorizer + Clone,
    C: CatalogStore,
    S: SecretStore,
    T: BasicTabularInfo,
    I: Clone + std::fmt::Debug + Send + Sync,
{
    let warehouse_id = warehouse.warehouse_id;
    let namespace_id = tabular.namespace_id();
    let Some(parents) =
        refresh_parents_to_versions_of(state, warehouse, loaded, [&tabular]).await?
    else {
        return Ok(AwaitingAuthorization::missing_parent(
            EntityType::Warehouse,
            warehouse_id,
            requested,
        ));
    };
    let Some(namespace) = parents.hierarchy_of(namespace_id) else {
        return Ok(AwaitingAuthorization::missing_parent(
            EntityType::Namespace,
            warehouse_id,
            requested,
        ));
    };
    let tabular_target = TagTarget::Tabular {
        warehouse_id,
        tabular_id: tabular.tabular_id(),
    };
    let targets = tag_ancestors(&namespace)
        .into_iter()
        .chain([tabular_target]);
    let tags = read_decision_tags(state, earlier, targets).await?;
    Ok(
        TabularDecisionScope::new(parents.warehouse, namespace, tabular, requested)
            .with_tags(tags)
            .into(),
    )
}

/// The scope of `table`, which the request has just created in the namespace of `namespace`,
/// with the tags a decision on it needs.
///
/// # Errors
/// The store's error if it cannot read the tags.
pub async fn resolve_created_table<A, C, S>(
    state: &State<A, C, S>,
    namespace: &NamespaceDecisionScope,
    table: TableInfo,
) -> Result<TableDecisionScope, ResolveRequestedObjectsError>
where
    A: Authorizer + Clone,
    C: CatalogStore,
    S: SecretStore,
{
    let warehouse_id = namespace.warehouse().warehouse_id;
    let table_target = TagTarget::Tabular {
        warehouse_id,
        tabular_id: TabularId::Table(table.tabular_id),
    };
    let targets = tag_ancestors(namespace.namespace())
        .into_iter()
        .chain([table_target]);
    let tags = read_decision_tags(state, Some(namespace.tags()), targets).await?;
    Ok(table_scope_in(namespace, table, tags))
}

/// The scope of `table`, a table that does not exist yet, in the namespace of `namespace`, for a
/// decision on it before it is created.
///
/// The store is not read, so `tags` must hold every tag the table will carry, on itself and on
/// its columns. Do not pass a table that exists: its stored tags would be ignored. An authorizer
/// that learns of a table through its `create_table` hook has no record of this one yet, so it
/// allows no action on it.
///
/// # Errors
/// [`PlannedTableOutsideScope`] if `table` is not in the namespace of `namespace`, or a row of
/// `tags` is on another object than the table or its columns.
pub fn planned_table_scope(
    namespace: &NamespaceDecisionScope,
    table: TableInfo,
    tags: impl IntoIterator<Item = TagWithName>,
) -> Result<TableDecisionScope, PlannedTableOutsideScope> {
    if table.namespace_id != namespace.namespace().namespace_id() {
        return Err(PlannedTableOutsideScope::Namespace(table.namespace_id));
    }
    let warehouse_id = namespace.warehouse().warehouse_id;
    let tabular_id = TabularId::Table(table.tabular_id);
    let table_target = TagTarget::Tabular {
        warehouse_id,
        tabular_id,
    };
    let rows: Vec<TagWithName> = tags.into_iter().collect();
    let on_table =
        |target| target == table_target || tabular_of_column(target) == Some(table_target);
    if let Some(row) = rows.iter().find(|row| !on_table(row.tag.target)) {
        return Err(PlannedTableOutsideScope::Tag(row.tag.target));
    }
    let reads = [
        TagsToRead::Target(table_target),
        TagsToRead::AllColumnsOf {
            warehouse_id,
            tabular_id,
        },
    ];
    let own_tags = TagsOfRequestedObjects::from_rows(&reads, rows);
    let tags = namespace.tags().as_ref().clone().merged_with(own_tags);
    Ok(table_scope_in(namespace, table, Arc::new(tags)))
}

/// A table or tag passed for a planned table scope that does not belong in it.
#[derive(Debug, Clone, PartialEq, Eq, thiserror::Error)]
pub enum PlannedTableOutsideScope {
    #[error("The planned table is in the namespace {0:?}, not in the namespace of the scope")]
    Namespace(NamespaceId),
    #[error("A tag passed for the planned table is on {0:?}, not on the table or its columns")]
    Tag(TagTarget),
}

impl From<PlannedTableOutsideScope> for IsAllowedActionError {
    fn from(err: PlannedTableOutsideScope) -> Self {
        AuthorizationInternalError::new(err).into()
    }
}

impl From<PlannedTableOutsideScope> for ErrorModel {
    fn from(err: PlannedTableOutsideScope) -> Self {
        ErrorModel::internal(
            "The planned table or its tags do not fit the scope",
            "PlannedTableOutsideScope",
            Some(Box::new(err)),
        )
    }
}

/// The scope of `table` in the namespace of `namespace`, with the tags `tags`.
fn table_scope_in(
    namespace: &NamespaceDecisionScope,
    table: TableInfo,
    tags: ArcTagsOfRequestedObjects,
) -> TableDecisionScope {
    let requested = TableIdentOrId::from(table.tabular_ident.clone());
    let warehouse = namespace.warehouse().clone();
    TableDecisionScope::new(warehouse, namespace.namespace().clone(), table, requested)
        .with_tags(tags)
}

/// The active warehouse `warehouse_id`, for a resolve of the objects inside it.
async fn load_warehouse<A: Authorizer + Clone, C: CatalogStore, S: SecretStore>(
    state: &State<A, C, S>,
    cache_policy: CachePolicy,
    warehouse_id: WarehouseId,
) -> Result<Option<ArcResolvedWarehouse>, CatalogGetWarehouseByIdError> {
    C::get_warehouse_by_id_cache_aware(
        warehouse_id,
        WarehouseStatus::active(),
        cache_policy,
        state.catalog.clone(),
    )
    .await
}

/// What a set of tabulars needs that the loaded warehouse and namespaces do not hold.
#[derive(Debug, Default, PartialEq)]
struct OutdatedParents {
    /// The warehouse version the tabulars need, if the loaded warehouse is older.
    warehouse: Option<WarehouseVersion>,
    /// Each namespace a tabular is in that is not loaded, or is older than a tabular in it
    /// carries, with the version it needs.
    namespaces: HashMap<NamespaceId, NamespaceVersion>,
}

/// What `tabulars` need of their parents that `warehouse` and `namespaces` do not hold.
fn outdated_parents<'t, T: BasicTabularInfo + 't>(
    warehouse: &ResolvedWarehouse,
    namespaces: &HashMap<NamespaceId, NamespaceWithParent>,
    tabulars: impl IntoIterator<Item = &'t T>,
) -> OutdatedParents {
    let mut outdated = OutdatedParents::default();
    for tabular in tabulars {
        if warehouse.version < tabular.warehouse_version() {
            outdated.warehouse = outdated.warehouse.max(Some(tabular.warehouse_version()));
        }
        let namespace_id = tabular.namespace_id();
        let is_current = namespaces
            .get(&namespace_id)
            .is_some_and(|namespace| namespace.version() >= tabular.namespace_version());
        if !is_current {
            let needed = outdated
                .namespaces
                .entry(namespace_id)
                .or_insert(tabular.namespace_version());
            *needed = (*needed).max(tabular.namespace_version());
        }
    }
    outdated
}

/// The parents of several tabulars, at least at the versions the tabulars carry.
struct CurrentParents {
    warehouse: ArcResolvedWarehouse,
    namespaces: HashMap<NamespaceId, NamespaceWithParent>,
    /// The namespaces that are still older than a tabular in them needs after a reload, or
    /// that the reload did not find. Their tabulars count as missing; they stay in
    /// `namespaces` as the parents of other namespaces.
    outdated: HashSet<NamespaceId>,
}

impl CurrentParents {
    /// The namespace `namespace_id` with its parents; `None` if it was not loaded, or is still
    /// older than a tabular in it needs.
    fn hierarchy_of(&self, namespace_id: NamespaceId) -> Option<NamespaceHierarchy> {
        self.namespaces
            .get(&namespace_id)
            .filter(|_| !self.outdated.contains(&namespace_id))
            .map(|namespace| build_namespace_hierarchy(namespace, &self.namespaces))
    }

    /// Whether a namespace of the name `namespace` was loaded.
    fn has_namespace_named(&self, namespace: &NamespaceIdent) -> bool {
        self.namespaces
            .values()
            .any(|loaded| loaded.namespace_ident() == namespace)
    }
}

/// The tabular `requested` names, from what was loaded in the warehouse of `parents`: its
/// decision scope if it was found and its namespace is current, or missing. A tabular that
/// was not found is missing below `missing_parent`.
fn found_or_missing<T, I>(
    parents: &CurrentParents,
    requested: I,
    found: Option<T>,
    missing_parent: Option<EntityType>,
) -> FoundOrMissing<TabularDecisionScope<T, I>>
where
    T: BasicTabularInfo,
    I: Clone + std::fmt::Debug + Send + Sync,
{
    let warehouse_id = parents.warehouse.warehouse_id;
    let Some(tabular) = found else {
        return FoundOrMissing::Missing(MissingObject::new(
            warehouse_id,
            requested,
            missing_parent,
        ));
    };
    match parents.hierarchy_of(tabular.namespace_id()) {
        Some(namespace) => FoundOrMissing::Found(TabularDecisionScope::new(
            parents.warehouse.clone(),
            namespace,
            tabular,
            requested,
        )),
        None => FoundOrMissing::Missing(MissingObject::new(
            warehouse_id,
            requested,
            Some(EntityType::Namespace),
        )),
    }
}

/// `warehouse` and the namespaces of `tabulars` brought up to the versions the tabulars
/// carry: what `namespaces` does not hold, or holds at an older version, loads by id in one
/// statement. A tabular whose namespace is not found counts as missing.
///
/// `None` if the warehouse is missing or still older after the reload. A reload that still
/// sees an older version means replication lag or a concurrent change, and answers like a
/// missing object.
async fn refresh_parents_to_versions_of<'t, A, C, S, T>(
    state: &State<A, C, S>,
    warehouse: ArcResolvedWarehouse,
    mut namespaces: HashMap<NamespaceId, NamespaceWithParent>,
    tabulars: impl IntoIterator<Item = &'t T>,
) -> Result<Option<CurrentParents>, ResolveRequestedObjectsError>
where
    A: Authorizer + Clone,
    C: CatalogStore,
    S: SecretStore,
    T: BasicTabularInfo + 't,
{
    let warehouse_id = warehouse.warehouse_id;
    let outdated_parents = outdated_parents(&warehouse, &namespaces, tabulars);
    let reload_warehouse = async {
        match outdated_parents.warehouse {
            None => Ok(Some(warehouse)),
            Some(version) => C::get_warehouse_by_id_cache_aware(
                warehouse_id,
                WarehouseStatus::active(),
                CachePolicy::RequireMinimumVersion(*version),
                state.catalog.clone(),
            )
            .await
            .map(|reloaded| reloaded.filter(|reloaded| reloaded.version >= version)),
        }
    };
    let reload_namespaces = async {
        if outdated_parents.namespaces.is_empty() {
            return Ok(HashMap::new());
        }
        C::get_namespaces_by_id_at_least(
            warehouse_id,
            &outdated_parents.namespaces,
            state.catalog.clone(),
        )
        .await
    };
    let (warehouse, reloaded) = tokio::join!(reload_warehouse, reload_namespaces);
    let Some(warehouse) = warehouse? else {
        tracing::warn!(
            warehouse_id = %warehouse_id,
            "Warehouse missing, or still older than its tabulars need, after a reload. Answering as missing."
        );
        return Ok(None);
    };
    let reloaded = reloaded?;
    let mut outdated = HashSet::new();
    for (namespace_id, version) in &outdated_parents.namespaces {
        let is_current = reloaded
            .get(namespace_id)
            .is_some_and(|namespace| namespace.version() >= *version);
        if !is_current {
            tracing::warn!(
                warehouse_id = %warehouse_id,
                namespace_id = %namespace_id,
                "Namespace missing, or still older than its tabulars need, after a reload. Answering as missing."
            );
            outdated.insert(*namespace_id);
        }
    }
    merge_reloaded_namespaces(&mut namespaces, reloaded);
    Ok(Some(CurrentParents {
        warehouse,
        namespaces,
        outdated,
    }))
}

/// `reloaded` merged into `namespaces`. A namespace held at a newer version keeps that copy:
/// a reload also returns parents, and a cached parent can be older. A reloaded namespace
/// whose stored name did not change keeps the name as the request wrote it, upper and lower
/// case included, so that the name still finds it; a renamed one carries its new name.
fn merge_reloaded_namespaces(
    namespaces: &mut HashMap<NamespaceId, NamespaceWithParent>,
    reloaded: HashMap<NamespaceId, NamespaceWithParent>,
) {
    for (namespace_id, namespace) in reloaded {
        let namespace = match namespaces.get(&namespace_id) {
            Some(earlier) if earlier.version() > namespace.version() => continue,
            Some(earlier) if earlier.canonical_ident() == namespace.canonical_ident() => {
                namespace.with_requested_ident(earlier.namespace_ident().clone())
            }
            _ => namespace,
        };
        namespaces.insert(namespace_id, namespace);
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    /// A namespace in `warehouse_id` at `version`.
    fn namespace_at(warehouse_id: WarehouseId, version: i64) -> NamespaceWithParent {
        let mut namespace =
            NamespaceHierarchy::new_with_id(warehouse_id, NamespaceId::new_random()).namespace;
        Arc::make_mut(&mut namespace.namespace).version = version.into();
        namespace
    }

    /// A table in `namespace_id` that carries the versions `(namespace, warehouse)`.
    fn table_in(
        warehouse_id: WarehouseId,
        namespace_id: NamespaceId,
        (namespace_version, warehouse_version): (i64, i64),
    ) -> TableInfo {
        let mut table = TableInfo::new_random(warehouse_id);
        table.namespace_id = namespace_id;
        table.namespace_version = namespace_version.into();
        table.warehouse_version = warehouse_version.into();
        table
    }

    /// A parent is needed at the highest version any of its tabulars carries, whatever their
    /// order; a namespace that was not loaded is needed by id.
    #[test]
    fn test_outdated_parents_are_needed_at_the_highest_version_their_tabulars_carry() {
        let warehouse_id = WarehouseId::new_random();
        let mut warehouse = ResolvedWarehouse::new_with_id(warehouse_id);
        warehouse.version = 2.into();
        let older = namespace_at(warehouse_id, 2);
        let current = namespace_at(warehouse_id, 4);
        let not_loaded = NamespaceId::new_random();
        let namespaces = HashMap::from([
            (older.namespace_id(), older.clone()),
            (current.namespace_id(), current.clone()),
        ]);
        let tables = [
            table_in(warehouse_id, older.namespace_id(), (3, 3)),
            table_in(warehouse_id, older.namespace_id(), (5, 5)),
            table_in(warehouse_id, older.namespace_id(), (4, 4)),
            table_in(warehouse_id, current.namespace_id(), (4, 2)),
            table_in(warehouse_id, not_loaded, (1, 2)),
            table_in(warehouse_id, not_loaded, (0, 2)),
        ];

        assert_eq!(
            outdated_parents(&warehouse, &namespaces, &tables),
            OutdatedParents {
                warehouse: Some(5.into()),
                namespaces: HashMap::from([
                    (older.namespace_id(), 5.into()),
                    (not_loaded, 1.into()),
                ]),
            }
        );
    }

    /// A reloaded namespace keeps the name as the request wrote it, upper and lower case
    /// included, while its stored name is the same, so that the name still finds it. After a
    /// rename, it carries its new name.
    #[test]
    fn test_a_reloaded_namespace_keeps_the_requested_name_until_it_is_renamed() {
        let ident = |parts: &[&str]| {
            NamespaceIdent::from_vec(parts.iter().map(ToString::to_string).collect()).unwrap()
        };
        let warehouse_id = WarehouseId::new_random();
        let loaded = namespace_at(warehouse_id, 1);
        let namespace_id = loaded.namespace_id();
        let stored_as = |name: &[&str], version: i64| {
            let mut namespace = loaded.clone();
            let stored = Arc::make_mut(&mut namespace.namespace);
            stored.namespace_ident = ident(name);
            stored.version = version.into();
            namespace
        };
        let requested = ident(&["Sales"]);
        let earlier = stored_as(&["sales"], 1).with_requested_ident(requested.clone());
        let mut parents = CurrentParents {
            warehouse: Arc::new(ResolvedWarehouse::new_with_id(warehouse_id)),
            namespaces: HashMap::from([(namespace_id, earlier)]),
            outdated: HashSet::new(),
        };

        let reloaded = HashMap::from([(namespace_id, stored_as(&["sales"], 2))]);
        merge_reloaded_namespaces(&mut parents.namespaces, reloaded);
        let reloaded_version: NamespaceVersion = 2.into();
        assert_eq!(
            parents.namespaces[&namespace_id].version(),
            reloaded_version
        );
        assert!(parents.has_namespace_named(&requested));

        let renamed = HashMap::from([(namespace_id, stored_as(&["p", "sales"], 3))]);
        merge_reloaded_namespaces(&mut parents.namespaces, renamed);
        assert!(!parents.has_namespace_named(&requested));
        assert!(parents.has_namespace_named(&ident(&["p", "sales"])));
    }

    /// A reload returns the parents of what it loads too, and a cached parent can be older
    /// than the copy already held: the newer copy stays.
    #[test]
    fn test_a_reload_keeps_a_newer_namespace_already_held() {
        let warehouse_id = WarehouseId::new_random();
        let held = namespace_at(warehouse_id, 7);
        let namespace_id = held.namespace_id();
        let mut older = held.clone();
        Arc::make_mut(&mut older.namespace).version = 6.into();
        let mut namespaces = HashMap::from([(namespace_id, held)]);

        merge_reloaded_namespaces(&mut namespaces, HashMap::from([(namespace_id, older)]));
        let held_version: NamespaceVersion = 7.into();
        assert_eq!(namespaces[&namespace_id].version(), held_version);
    }

    /// The scope of a new namespace in `warehouse_id`, with `rows` on the warehouse or the
    /// namespace.
    fn namespace_scope(
        warehouse_id: WarehouseId,
        rows: impl IntoIterator<Item = TagWithName>,
    ) -> NamespaceDecisionScope {
        NamespaceDecisionScope::new_for_tests(
            Arc::new(ResolvedWarehouse::new_with_id(warehouse_id)),
            NamespaceHierarchy::new_with_id(warehouse_id, NamespaceId::new_random()),
        )
        .with_tags_for_tests(rows)
    }

    fn table_target(table: &TableInfo) -> TagTarget {
        TagTarget::Tabular {
            warehouse_id: table.warehouse_id,
            tabular_id: TabularId::Table(table.tabular_id),
        }
    }

    fn column_target(table: &TableInfo, field_id: i32) -> TagTarget {
        TagTarget::Column {
            warehouse_id: table.warehouse_id,
            tabular_id: TabularId::Table(table.tabular_id),
            field_id,
        }
    }

    /// A table about to be created carries the tags it will be created with, on itself and its
    /// columns, and the tags its namespace's round read: a decision on it finds every tag it
    /// needs.
    #[test]
    fn test_a_planned_table_carries_its_own_tags_and_those_of_its_namespace() {
        let warehouse_id = WarehouseId::new_random();
        let warehouse_tag =
            TagWithName::new_for_tests(TagTarget::Warehouse(warehouse_id), "owner", Some("sales"));
        let namespace = namespace_scope(warehouse_id, [warehouse_tag.clone()]);
        let table = table_in(warehouse_id, namespace.namespace().namespace_id(), (0, 0));
        let table_tag = TagWithName::new_for_tests(table_target(&table), "pii", Some("yes"));

        let scope = planned_table_scope(&namespace, table.clone(), [table_tag.clone()]).unwrap();

        let decision_targets = tabular_tag_targets(
            warehouse_id,
            &namespace.namespace().namespace,
            &namespace.parent_namespaces(),
            TabularId::Table(table.tabular_id),
        );
        let reads: Vec<TagsToRead> = decision_targets
            .iter()
            .copied()
            .map(TagsToRead::Target)
            .chain([TagsToRead::AllColumnsOf {
                warehouse_id,
                tabular_id: TabularId::Table(table.tabular_id),
            }])
            .collect();
        assert_eq!(
            **scope.tags(),
            TagsOfRequestedObjects::from_rows(&reads, [warehouse_tag, table_tag])
        );
        assert_eq!(scope.tags().require_tags_of(decision_targets), Ok(()));
        assert_eq!(scope.tabular(), &table);
        assert_eq!(
            scope.requested(),
            &TableIdentOrId::from(table.tabular_ident.clone())
        );
    }

    /// A table about to be created with no tags is untagged, not unread, on itself and on its
    /// columns.
    #[test]
    fn test_a_planned_table_given_no_tags_has_none() {
        let warehouse_id = WarehouseId::new_random();
        let namespace = namespace_scope(warehouse_id, []);
        let table = table_in(warehouse_id, namespace.namespace().namespace_id(), (0, 0));

        let scope = planned_table_scope(&namespace, table.clone(), []).unwrap();

        let target = table_target(&table);
        assert_eq!(scope.tags().direct_tags(target), Ok([].as_slice()));
        assert_eq!(scope.tags().column_tags(target), Ok(Vec::new()));
    }

    /// A column tag a planned table is given is read as the tag of its column, not of the
    /// table.
    #[test]
    fn test_a_planned_table_carries_the_column_tags_it_is_given() {
        let warehouse_id = WarehouseId::new_random();
        let namespace = namespace_scope(warehouse_id, []);
        let table = table_in(warehouse_id, namespace.namespace().namespace_id(), (0, 0));
        let column_tag = TagWithName::new_for_tests(column_target(&table, 1), "pii", Some("yes"));

        let scope = planned_table_scope(&namespace, table.clone(), [column_tag.clone()]).unwrap();

        let target = table_target(&table);
        assert_eq!(scope.tags().direct_tags(target), Ok([].as_slice()));
        assert_eq!(scope.tags().column_tags(target), Ok(vec![&column_tag]));
    }

    /// A table in another namespace than the scope's is an error: a decision would not see the
    /// tags and permissions it inherits.
    #[test]
    fn test_a_planned_table_in_another_namespace_is_an_error() {
        let warehouse_id = WarehouseId::new_random();
        let namespace = namespace_scope(warehouse_id, []);
        let other_namespace = NamespaceId::new_random();
        let table = table_in(warehouse_id, other_namespace, (0, 0));

        let error = planned_table_scope(&namespace, table, []).unwrap_err();

        assert_eq!(error, PlannedTableOutsideScope::Namespace(other_namespace));
    }

    /// A tag on another tabular is an error: the table would read as untagged.
    #[test]
    fn test_a_planned_table_given_a_tag_of_another_tabular_is_an_error() {
        let warehouse_id = WarehouseId::new_random();
        let namespace = namespace_scope(warehouse_id, []);
        let table = table_in(warehouse_id, namespace.namespace().namespace_id(), (0, 0));
        let other = table_in(warehouse_id, namespace.namespace().namespace_id(), (0, 0));
        let other_tag = TagWithName::new_for_tests(table_target(&other), "pii", Some("yes"));

        let error = planned_table_scope(&namespace, table, [other_tag]).unwrap_err();

        assert_eq!(error, PlannedTableOutsideScope::Tag(table_target(&other)));
    }
}
