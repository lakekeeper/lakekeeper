use crate::{
    WarehouseId,
    request_metadata::RequestMetadata,
    service::{
        ArcResolvedWarehouse, CachePolicy, CatalogStore, SecretStore, State, TabularId,
        TabularListFlags, WarehouseStatus,
        authz::{
            AuthZError, AuthZTableOps, Authorizer, AuthzWarehouseOps, CatalogGenericTableAction,
            CatalogTableAction, CatalogViewAction, CatalogWarehouseAction,
        },
        requested_objects::{
            WarehouseDecisionScope, resolve_tabular_batch_by_id,
            resolve_tabular_batch_by_id_in_warehouse, resolve_warehouse_by_id,
        },
        tasks::TaskId,
    },
};

/// The tabulars an undrop reads: active and soft-deleted ones, not staged ones.
const UNDROP_FLAGS: TabularListFlags = TabularListFlags {
    include_active: true,
    include_deleted: true,
    include_staged: false,
};

/// `Undrop` on each of `request`, and `Use` on their warehouse, in one round. A warehouse the
/// caller cannot use hides every tabular. The first missing or hidden tabular in request order
/// answers, before any forbidden one.
pub(crate) async fn require_undrop_permissions<
    A: Authorizer + Clone,
    C: CatalogStore,
    S: SecretStore,
>(
    state: &State<A, C, S>,
    warehouse_id: WarehouseId,
    request: &[TabularId],
    request_metadata: &RequestMetadata,
) -> Result<ArcResolvedWarehouse, AuthZError> {
    let tabulars = resolve_tabular_batch_by_id(
        state,
        CachePolicy::Skip,
        warehouse_id,
        request,
        UNDROP_FLAGS,
    )
    .await?;
    let tabulars = state
        .authz
        .require_tabular_actions_in_usable_warehouse(
            request_metadata,
            tabulars,
            CatalogTableAction::Undrop,
            CatalogViewAction::Undrop,
            CatalogGenericTableAction::Undrop,
        )
        .await?;
    Ok(tabulars.warehouse().clone())
}

/// `Undrop` on the tabular of each soft-deletion task of `cancelled`, in the warehouse of
/// `warehouse`, which the caller is already allowed to use: a cancel restores the tabular of
/// its task. The first task in request order whose tabular is missing or hidden answers that
/// its cancel is forbidden, before any tabular the caller may see but not undrop.
pub(crate) async fn require_undrop_for_task_cancel<
    A: Authorizer + Clone,
    C: CatalogStore,
    S: SecretStore,
>(
    state: &State<A, C, S>,
    warehouse: &WarehouseDecisionScope,
    cancelled: &[(TaskId, TabularId)],
    request_metadata: &RequestMetadata,
) -> Result<(), AuthZError> {
    let (tasks, tabulars): (Vec<TaskId>, Vec<TabularId>) = cancelled.iter().copied().unzip();
    let tabulars =
        resolve_tabular_batch_by_id_in_warehouse(state, warehouse, &tabulars, UNDROP_FLAGS).await?;
    state
        .authz
        .require_undrop_for_task_cancel(request_metadata, tabulars, &tasks)
        .await
}

#[derive(Debug)]
pub(super) struct AuthorizeListSoftDeletedTabularsResponse {
    pub(super) warehouse: WarehouseDecisionScope,
    pub(super) can_list_everything: bool,
}

pub(super) async fn authorize_list_soft_deleted_tabulars<
    A: Authorizer + Clone,
    C: CatalogStore,
    S: SecretStore,
>(
    state: &State<A, C, S>,
    request_metadata: &RequestMetadata,
    warehouse_id: WarehouseId,
) -> Result<AuthorizeListSoftDeletedTabularsResponse, AuthZError> {
    let warehouse = resolve_warehouse_by_id(
        state,
        CachePolicy::Use,
        WarehouseStatus::active(),
        warehouse_id,
    )
    .await?;
    let (warehouse, [can_list_everything]) = state
        .authz
        .require_warehouse_actions_and_decide(
            request_metadata,
            warehouse,
            None,
            &[CatalogWarehouseAction::ListDeletedTabulars],
            [CatalogWarehouseAction::ListEverything],
        )
        .await?;

    Ok(AuthorizeListSoftDeletedTabularsResponse {
        warehouse,
        can_list_everything,
    })
}
