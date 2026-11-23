use crate::{
    WarehouseId,
    request_metadata::RequestMetadata,
    service::{
        ArcResolvedWarehouse, CachePolicy, CatalogNamespaceOps, CatalogStore, CatalogTabularOps,
        ResolvedWarehouse, SecretStore, State, TabularId, TabularListFlags, ViewOrTableInfo,
        WarehouseStatus,
        authz::{
            AuthZCannotSeeNamespace, AuthZCannotSeeTable, AuthZCannotSeeView, AuthZError,
            AuthZTableOps, Authorizer, AuthzWarehouseOps, CatalogGenericTableAction,
            CatalogTableAction, CatalogViewAction, CatalogWarehouseAction, RequireTableActionError,
        },
        requested_objects::resolve_warehouse_by_id,
        require_namespace_for_tabular,
    },
};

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
    let warehouse = resolve_warehouse_by_id(
        state,
        CachePolicy::Skip,
        WarehouseStatus::active(),
        warehouse_id,
    )
    .await?;
    let warehouse = state
        .authz
        .require_warehouse_action(request_metadata, warehouse, CatalogWarehouseAction::Use)
        .await?
        .into_warehouse();
    require_undrop_in_warehouse::<A, C>(
        &warehouse,
        request,
        &state.authz,
        state.catalog.clone(),
        request_metadata,
    )
    .await?;
    Ok(warehouse)
}

/// `Undrop` on each of `request`, in a warehouse the caller is already allowed to use.
pub(crate) async fn require_undrop_in_warehouse<A: Authorizer, C: CatalogStore>(
    warehouse: &ResolvedWarehouse,
    request: &[TabularId],
    authorizer: &A,
    catalog_state: C::State,
    request_metadata: &RequestMetadata,
) -> Result<(), AuthZError> {
    let warehouse_id = warehouse.warehouse_id;
    let tabulars = C::get_tabular_infos_by_id(
        warehouse_id,
        request,
        TabularListFlags {
            include_active: true,
            include_deleted: true,
            include_staged: false,
        },
        catalog_state.clone(),
    )
    .await
    .map_err(RequireTableActionError::from)?;

    let found_tabulars = tabulars
        .iter()
        .map(|t| (t.tabular_id(), t))
        .collect::<std::collections::HashMap<_, _>>();

    let missing = request
        .iter()
        .filter(|id| !found_tabulars.contains_key(id))
        .collect::<Vec<_>>();
    if let Some(id) = missing.first() {
        match **id {
            TabularId::Table(id) => {
                return Err(AuthZCannotSeeTable::new_not_found(warehouse_id, id).into());
            }
            TabularId::View(id) => {
                return Err(AuthZCannotSeeView::new_not_found(warehouse_id, id).into());
            }
            TabularId::GenericTable(id) => {
                return Err(
                    crate::service::authz::AuthZCannotSeeGenericTable::new_not_found(
                        warehouse_id,
                        id,
                    )
                    .into(),
                );
            }
        }
    }

    let namespaces = C::get_namespaces_by_id(
        warehouse_id,
        &tabulars
            .iter()
            .map(ViewOrTableInfo::namespace_id)
            .collect::<Vec<_>>(),
        catalog_state,
    )
    .await
    .map_err(RequireTableActionError::from)?;

    let actions = tabulars
        .iter()
        .map(|t| {
            Ok::<_, AuthZCannotSeeNamespace>((
                require_namespace_for_tabular(&namespaces, t)?,
                t.as_action_request(
                    CatalogViewAction::Undrop,
                    CatalogTableAction::Undrop,
                    CatalogGenericTableAction::Undrop,
                    None,
                ),
            ))
        })
        .collect::<Result<Vec<_>, _>>()?;
    authorizer
        .require_tabular_actions(request_metadata, warehouse, &namespaces, &actions)
        .await?;
    Ok(())
}

#[derive(Debug)]
pub(super) struct AuthorizeListSoftDeletedTabularsResponse {
    pub(super) warehouse: ArcResolvedWarehouse,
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
        warehouse: warehouse.into_warehouse(),
        can_list_everything,
    })
}
