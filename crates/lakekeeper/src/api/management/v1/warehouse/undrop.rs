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

/// `Undrop` on each of `request`, in the warehouse of `warehouse`, which the caller is
/// already allowed to use. The first missing or hidden tabular in request order answers, before
/// any forbidden one.
pub(crate) async fn require_undrop_in_warehouse<
    A: Authorizer + Clone,
    C: CatalogStore,
    S: SecretStore,
>(
    state: &State<A, C, S>,
    warehouse: &WarehouseDecisionScope,
    request: &[TabularId],
    request_metadata: &RequestMetadata,
) -> Result<(), AuthZError> {
    let tabulars =
        resolve_tabular_batch_by_id_in_warehouse(state, warehouse, request, UNDROP_FLAGS).await?;
    state
        .authz
        .require_tabular_actions(
            request_metadata,
            tabulars,
            CatalogTableAction::Undrop,
            CatalogViewAction::Undrop,
            CatalogGenericTableAction::Undrop,
        )
        .await?;
    Ok(())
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
    let warehouse = state
        .authz
        .require_warehouse_action(
            request_metadata,
            warehouse,
            CatalogWarehouseAction::ListDeletedTabulars,
        )
        .await?;
    let [can_list_everything] = state
        .authz
        .are_allowed_warehouse_actions_arr(
            request_metadata,
            None,
            &warehouse,
            [CatalogWarehouseAction::ListEverything],
        )
        .await?
        .into_inner();

    Ok(AuthorizeListSoftDeletedTabularsResponse {
        warehouse,
        can_list_everything,
    })
}
