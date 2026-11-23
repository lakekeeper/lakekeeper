use std::{str::FromStr, sync::Arc};

use iceberg_ext::catalog::rest::ErrorModel;
use itertools::Itertools as _;
use lakekeeper_io::Location;
use serde::{Deserialize, Serialize};

use super::ApiServer;
use crate::{
    WarehouseId,
    api::{ApiContext, RequestMetadata, Result},
    service::{
        ArcResolvedWarehouse, CachePolicy, CatalogNamespaceOps, CatalogSearchTabularInfo,
        CatalogStore, CatalogTabularOps, SecretStore, State, TabularId, TabularListFlags,
        WarehouseStatus,
        authz::{
            AuthZError, AuthZTableOps, Authorizer, AuthzWarehouseOps, CatalogGenericTableAction,
            CatalogTableAction, CatalogViewAction, CatalogWarehouseAction,
        },
        events::{
            APIEventContext,
            context::{WarehouseActionSearchTabulars, authz_to_error_no_audit},
        },
        requested_objects::resolve_warehouse_by_id,
        require_namespace_for_tabular,
    },
};

impl<C: CatalogStore, A: Authorizer + Clone, S: SecretStore> TabularManagementService<C, A, S>
    for ApiServer<C, A, S>
{
}

#[async_trait::async_trait]
pub trait TabularManagementService<C: CatalogStore, A: Authorizer, S: SecretStore>
where
    Self: Send + Sync + 'static,
{
    async fn search_tabular(
        warehouse_id: WarehouseId,
        context: ApiContext<State<A, C, S>>,
        request_metadata: RequestMetadata,
        request: SearchTabularRequest,
    ) -> Result<SearchTabularResponse> {
        // -------------------- AUTHZ --------------------
        let event_ctx = APIEventContext::for_warehouse(
            Arc::new(request_metadata),
            context.v1_state.events.clone(),
            warehouse_id,
            WarehouseActionSearchTabulars {},
        );

        let authz_result = authorize_search_tabular(
            &context.v1_state,
            event_ctx.request_metadata(),
            warehouse_id,
        )
        .await;
        let authorizer = context.v1_state.authz;
        let (
            event_ctx,
            AuthorizeSearchTabularResult {
                warehouse,
                authz_list_all,
            },
        ) = event_ctx.emit_authz(authz_result)?;

        // -------------------- Business Logic & Tabular level AuthZ filters --------------------
        let all_matches = if let Ok(location) = Location::from_str(&request.search)
            && warehouse.storage_profile.is_allowed_location(&location)
        {
            search_tabular_by_location::<C>(warehouse_id, location, &context.v1_state.catalog)
                .await?
        } else {
            search_tabular_by_string::<C>(warehouse_id, request.search, &context.v1_state.catalog)
                .await?
        };
        let namespace_ids = all_matches
            .iter()
            .map(|t| t.tabular.namespace_id())
            .collect_vec();
        let namespaces =
            C::get_namespaces_by_id(warehouse_id, &namespace_ids, context.v1_state.catalog).await?;

        let actions = all_matches
            .iter()
            .map(|t| {
                Ok::<_, ErrorModel>((
                    require_namespace_for_tabular(&namespaces, t)
                        .map_err(authz_to_error_no_audit)?,
                    t.tabular.as_action_request(
                        CatalogViewAction::IncludeInList,
                        CatalogTableAction::IncludeInList,
                        CatalogGenericTableAction::IncludeInList,
                        None,
                    ),
                ))
            })
            .collect::<Result<Vec<_>, _>>()?;

        let authz_decisions = if authz_list_all {
            vec![true; actions.len()]
        } else {
            authorizer
                .are_allowed_tabular_actions_vec(
                    event_ctx.request_metadata(),
                    &warehouse,
                    &namespaces,
                    &actions,
                )
                .await
                .map_err(authz_to_error_no_audit)?
                .into_allowed()
        };

        // Merge authorized tables and views and show best matches first.
        let mut authorized_tabulars = all_matches
            .into_iter()
            .zip(authz_decisions)
            .filter_map(|(t, allowed)| {
                if allowed {
                    let table_ident = t.tabular.tabular_ident().clone();
                    Some(SearchTabular {
                        namespace_name: table_ident.namespace.to_vec(),
                        tabular_name: table_ident.name.clone(),
                        tabular_id: t.tabular.tabular_id(),
                        distance: t.distance,
                    })
                } else {
                    None
                }
            })
            .collect::<Vec<_>>();
        // sort `f32` by treating NaN as greater than any number
        authorized_tabulars.sort_by(|a, b| {
            a.distance
                .partial_cmp(&b.distance)
                .unwrap_or(std::cmp::Ordering::Greater)
        });

        Ok(SearchTabularResponse {
            tabulars: authorized_tabulars,
        })
    }
}

async fn search_tabular_by_location<C: CatalogStore>(
    warehouse_id: WarehouseId,
    location: Location,
    state: &C::State,
) -> Result<Vec<CatalogSearchTabularInfo>> {
    let info = C::get_tabular_infos_by_s3_location(
        warehouse_id,
        &location,
        TabularListFlags::active(),
        state.clone(),
    )
    .await?
    .map(|tabular| CatalogSearchTabularInfo {
        tabular,
        distance: None,
    });
    Ok(info.into_iter().collect())
}

async fn search_tabular_by_string<C: CatalogStore>(
    warehouse_id: WarehouseId,
    mut search: String,
    state: &C::State,
) -> Result<Vec<CatalogSearchTabularInfo>> {
    if search.chars().count() > 64 {
        search = search.chars().take(64).collect();
    }
    let res = C::search_tabular(warehouse_id, &search, state.clone()).await?;
    Ok(res.search_results)
}

struct AuthorizeSearchTabularResult {
    warehouse: ArcResolvedWarehouse,
    authz_list_all: bool,
}

async fn authorize_search_tabular<A: Authorizer + Clone, C: CatalogStore, S: SecretStore>(
    state: &State<A, C, S>,
    request_metadata: &RequestMetadata,
    warehouse_id: WarehouseId,
) -> Result<AuthorizeSearchTabularResult, AuthZError> {
    let warehouse = resolve_warehouse_by_id(
        state,
        CachePolicy::Use,
        WarehouseStatus::active(),
        warehouse_id,
    )
    .await?;
    let warehouse = state
        .authz
        .require_warehouse_action(request_metadata, warehouse, CatalogWarehouseAction::Use)
        .await?;
    let [authz_list_all] = state
        .authz
        .are_allowed_warehouse_actions_arr(
            request_metadata,
            None,
            &warehouse,
            [CatalogWarehouseAction::ListEverything],
        )
        .await?
        .into_inner();

    Ok(AuthorizeSearchTabularResult {
        warehouse: warehouse.into_warehouse(),
        authz_list_all,
    })
}

#[derive(Debug, Deserialize)]
#[cfg_attr(feature = "open-api", derive(utoipa::ToSchema))]
pub struct SearchTabularRequest {
    /// Name, UUID, or storage path of a table or view. A name is cut to 64 characters.
    // `max_length` is `MAX_LOCATION_LEN` from `lakekeeper_io::location`.
    #[cfg_attr(feature = "open-api", schema(max_length = 4096))]
    pub search: String,
}

/// Search result for tabulars
#[derive(Debug, Serialize)]
#[cfg_attr(feature = "open-api", derive(utoipa::ToSchema))]
pub struct SearchTabularResponse {
    /// List of tabulars matching the search criteria
    pub tabulars: Vec<SearchTabular>,
}

#[derive(Debug, Serialize, Clone)]
#[cfg_attr(feature = "open-api", derive(utoipa::ToSchema))]
#[serde(rename_all = "kebab-case")]
pub struct SearchTabular {
    /// Namespace name
    pub namespace_name: Vec<String>,
    /// Tabular name
    pub tabular_name: String,
    /// ID of the tabular
    pub tabular_id: TabularId,
    /// Better matches have a lower distance
    pub distance: Option<f32>,
}
