//! The objects a request names inside the request's project, such as the target of a grant
//! or of a tag.
//!
//! The warehouse loads first and must belong to the request's project. Only then does the
//! object below it load. A warehouse of another project hides what the request names: it
//! answers like a missing object, whether the object exists or not, and the record says the
//! caller cannot see it.
//!
//! With [`TargetTags::Read`] or [`TargetTags::ReadLatest`], a resolve also reads the tags of its
//! target for the route, in the statement that reads the tags of the decision.

use super::{
    AwaitingAuthorization, DecisionScope, GenericTableDecisionScope, NamespaceDecisionScope,
    Resolved, TableDecisionScope, TabularDecisionScope, TargetTags, ViewDecisionScope,
    WarehouseDecisionScope, read_tags, resolve_parents_of_tabular, tag_ancestors, target_tag_reads,
};
use crate::{
    WarehouseId,
    service::{
        ArcResolvedWarehouse, BasicTabularInfo, CachePolicy, CatalogGetWarehouseByIdError,
        CatalogNamespaceOps, CatalogStore, CatalogTabularOps, CatalogWarehouseOps, GenericTableId,
        GenericTableIdentOrId, GetTabularInfoError, NamespaceId, NamespaceIdentOrId, ProjectId,
        SecretStore, State, TableId, TableIdentOrId, TabularListFlags, TagTarget, ViewId,
        ViewIdentOrId, WarehouseStatus, authz::Authorizer, events::context::EntityType,
    },
};

/// The warehouse a request names inside its project, as it was found.
enum WarehouseInProject {
    Found(ArcResolvedWarehouse),
    Missing,
    OtherProject,
}

impl WarehouseInProject {
    /// The warehouse, or how `requested`, an object below it, answers.
    fn or_answer<S: DecisionScope>(
        self,
        warehouse_id: WarehouseId,
        requested: &S::Requested,
    ) -> Result<ArcResolvedWarehouse, AwaitingAuthorization<S>> {
        match self {
            Self::Found(warehouse) => Ok(warehouse),
            Self::Missing => Err(AwaitingAuthorization::missing_parent(
                EntityType::Warehouse,
                warehouse_id,
                requested.clone(),
            )),
            Self::OtherProject => Err(AwaitingAuthorization::hidden(
                Some(EntityType::Warehouse),
                warehouse_id,
                requested.clone(),
            )),
        }
    }
}

async fn load_warehouse_in_project<A, C, S>(
    state: &State<A, C, S>,
    cache_policy: CachePolicy,
    status_filter: &[WarehouseStatus],
    project_id: &ProjectId,
    warehouse_id: WarehouseId,
) -> Result<WarehouseInProject, CatalogGetWarehouseByIdError>
where
    A: Authorizer + Clone,
    C: CatalogStore,
    S: SecretStore,
{
    let warehouse = C::get_warehouse_by_id_cache_aware(
        warehouse_id,
        status_filter,
        cache_policy,
        state.catalog.clone(),
    )
    .await?;
    Ok(match warehouse {
        None => WarehouseInProject::Missing,
        Some(warehouse) if *warehouse.project_id != *project_id => WarehouseInProject::OtherProject,
        Some(warehouse) => WarehouseInProject::Found(warehouse),
    })
}

/// The warehouse `warehouse_id` of the request's project `project_id`, in one of the
/// statuses of `status_filter`. A warehouse of another project is hidden.
///
/// # Errors
/// The store's error if it cannot read the warehouse.
pub async fn resolve_warehouse_in_project<A, C, S>(
    state: &State<A, C, S>,
    cache_policy: CachePolicy,
    status_filter: &[WarehouseStatus],
    project_id: &ProjectId,
    warehouse_id: WarehouseId,
    target_tags: TargetTags,
) -> Resolved<WarehouseDecisionScope>
where
    A: Authorizer + Clone,
    C: CatalogStore,
    S: SecretStore,
{
    let warehouse =
        load_warehouse_in_project(state, cache_policy, status_filter, project_id, warehouse_id)
            .await?;
    Ok(match warehouse {
        WarehouseInProject::Found(warehouse) => {
            let targets = [TagTarget::Warehouse(warehouse_id)];
            let target_reads = target_tag_reads(target_tags, &targets);
            let tags = read_tags(state, None, targets, target_reads, target_tags.recency()).await?;
            WarehouseDecisionScope::new(warehouse)
                .with_tags(tags)
                .into()
        }
        WarehouseInProject::Missing => AwaitingAuthorization::missing(warehouse_id, warehouse_id),
        WarehouseInProject::OtherProject => {
            AwaitingAuthorization::hidden(None, warehouse_id, warehouse_id)
        }
    })
}

/// The namespace `namespace_id` of the active warehouse `warehouse_id` of the request's
/// project `project_id`, with its parents. The warehouse loads first, through the cache, then
/// the namespace with `cache_policy`.
///
/// # Errors
/// The store's error if it cannot read the warehouse or the namespace.
pub async fn resolve_namespace_by_id_in_project<A, C, S>(
    state: &State<A, C, S>,
    cache_policy: CachePolicy,
    project_id: &ProjectId,
    warehouse_id: WarehouseId,
    namespace_id: NamespaceId,
    target_tags: TargetTags,
) -> Resolved<NamespaceDecisionScope>
where
    A: Authorizer + Clone,
    C: CatalogStore,
    S: SecretStore,
{
    let requested = NamespaceIdentOrId::Id(namespace_id);
    let warehouse = load_warehouse_in_project(
        state,
        CachePolicy::Use,
        WarehouseStatus::active(),
        project_id,
        warehouse_id,
    )
    .await?;
    let warehouse = match warehouse.or_answer(warehouse_id, &requested) {
        Ok(warehouse) => warehouse,
        Err(answer) => return Ok(answer),
    };
    let namespace = C::get_namespace_cache_aware(
        warehouse_id,
        requested.clone(),
        cache_policy,
        state.catalog.clone(),
    )
    .await?;
    let Some(namespace) = namespace else {
        return Ok(AwaitingAuthorization::missing(warehouse_id, requested));
    };
    let targets = tag_ancestors(&namespace);
    let target_reads = target_tag_reads(target_tags, &targets);
    let tags = read_tags(state, None, targets, target_reads, target_tags.recency()).await?;
    Ok(NamespaceDecisionScope::new(warehouse, namespace, requested)
        .with_tags(tags)
        .into())
}

/// The table `table_id` of the active warehouse `warehouse_id` of the request's project
/// `project_id`, in one of the states of `flags`, with its namespace and the namespace's
/// parents. The warehouse loads first, then the table, then its namespace.
///
/// # Errors
/// The store's error if it cannot read one of them.
pub async fn resolve_table_by_id_in_project<A, C, S>(
    state: &State<A, C, S>,
    cache_policy: CachePolicy,
    project_id: &ProjectId,
    warehouse_id: WarehouseId,
    table_id: TableId,
    flags: TabularListFlags,
    target_tags: TargetTags,
) -> Resolved<TableDecisionScope>
where
    A: Authorizer + Clone,
    C: CatalogStore,
    S: SecretStore,
{
    let table = C::get_table_info(warehouse_id, table_id, flags, state.catalog.clone());
    let requested = TableIdentOrId::from(table_id);
    resolve_tabular_by_id_in_project(
        state,
        cache_policy,
        project_id,
        warehouse_id,
        requested,
        table,
        target_tags,
    )
    .await
}

/// The view `view_id` of the request's project, as [`resolve_table_by_id_in_project`]
/// loads a table.
///
/// # Errors
/// The store's error if it cannot read one of them.
pub async fn resolve_view_by_id_in_project<A, C, S>(
    state: &State<A, C, S>,
    cache_policy: CachePolicy,
    project_id: &ProjectId,
    warehouse_id: WarehouseId,
    view_id: ViewId,
    flags: TabularListFlags,
    target_tags: TargetTags,
) -> Resolved<ViewDecisionScope>
where
    A: Authorizer + Clone,
    C: CatalogStore,
    S: SecretStore,
{
    let view = C::get_view_info(warehouse_id, view_id, flags, state.catalog.clone());
    let requested = ViewIdentOrId::from(view_id);
    resolve_tabular_by_id_in_project(
        state,
        cache_policy,
        project_id,
        warehouse_id,
        requested,
        view,
        target_tags,
    )
    .await
}

/// The generic table `generic_table_id` of the request's project, as
/// [`resolve_table_by_id_in_project`] loads a table.
///
/// # Errors
/// The store's error if it cannot read one of them.
pub async fn resolve_generic_table_by_id_in_project<A, C, S>(
    state: &State<A, C, S>,
    cache_policy: CachePolicy,
    project_id: &ProjectId,
    warehouse_id: WarehouseId,
    generic_table_id: GenericTableId,
    flags: TabularListFlags,
    target_tags: TargetTags,
) -> Resolved<GenericTableDecisionScope>
where
    A: Authorizer + Clone,
    C: CatalogStore,
    S: SecretStore,
{
    let generic_table =
        C::get_generic_table_info(warehouse_id, generic_table_id, flags, state.catalog.clone());
    let requested = GenericTableIdentOrId::from(generic_table_id);
    resolve_tabular_by_id_in_project(
        state,
        cache_policy,
        project_id,
        warehouse_id,
        requested,
        generic_table,
        target_tags,
    )
    .await
}

/// The tabular `tabular` loads, named as `requested`, in the active warehouse `warehouse_id` of
/// the request's project `project_id`. The warehouse loads first, then the tabular, then its
/// namespace.
async fn resolve_tabular_by_id_in_project<A, C, S, T, I>(
    state: &State<A, C, S>,
    cache_policy: CachePolicy,
    project_id: &ProjectId,
    warehouse_id: WarehouseId,
    requested: I,
    tabular: impl Future<Output = Result<Option<T>, GetTabularInfoError>> + Send,
    target_tags: TargetTags,
) -> Resolved<TabularDecisionScope<T, I>>
where
    A: Authorizer + Clone,
    C: CatalogStore,
    S: SecretStore,
    T: BasicTabularInfo,
    I: Clone + std::fmt::Debug + Send + Sync,
{
    let warehouse = load_warehouse_in_project(
        state,
        cache_policy,
        WarehouseStatus::active(),
        project_id,
        warehouse_id,
    )
    .await?;
    let warehouse = match warehouse.or_answer(warehouse_id, &requested) {
        Ok(warehouse) => warehouse,
        Err(answer) => return Ok(answer),
    };
    match tabular.await? {
        Some(tabular) => {
            resolve_parents_of_tabular(state, warehouse, requested, tabular, None, target_tags)
                .await
        }
        None => Ok(AwaitingAuthorization::missing(warehouse_id, requested)),
    }
}
