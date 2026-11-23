use std::collections::HashMap;

use iceberg_ext::catalog::rest::ErrorModel;

use crate::{
    WarehouseId,
    api::RequestMetadata,
    service::{
        ArcResolvedWarehouse, AuthZGenericTableInfo, CachePolicy, CatalogBackendError,
        CatalogNamespaceOps, CatalogStore, CatalogTabularOps, CatalogWarehouseOps, GenericTableId,
        GenericTableIdentOrId, GenericTabularInfo, GetTabularInfoError, IcebergErrorResponse,
        InternalParseLocationError, InvalidNamespaceIdentifier, NamespaceHierarchy, NamespaceId,
        NamespaceWithParent, ResolvedWarehouse, SerializationError, TabularId, TabularListFlags,
        TabularNotFound, UnexpectedTabularInResponse, ViewOrTableInfo,
        authz::{
            ActionOnGenericTable, AuthZError, AuthorizationBackendUnavailable,
            AuthorizationCountMismatch, AuthorizationDecision, AuthorizationInternalError,
            Authorizer, AuthzBadRequest, AuthzNamespaceOps, AuthzWarehouseOps,
            BackendUnavailableOrCountMismatch, CannotInspectPermissions, CatalogGenericTableAction,
            IsAllowedActionError, MustUse, UserOrRole,
            access_check::{AccessCheckFacts, ActingPrincipal, are_allowed_actions},
        },
        events::{
            AuthorizationFailureReason, AuthorizationFailureSource,
            context::UserProvidedGenericTable, delegate_authorization_failure_source,
        },
    },
};

pub(super) const CAN_SEE_PERMISSION: CatalogGenericTableAction =
    CatalogGenericTableAction::GetMetadata;

pub trait GenericTableAction
where
    Self: std::fmt::Display
        + std::fmt::Debug
        + Send
        + Sync
        + 'static
        + Clone
        + PartialEq
        + Eq
        + From<CatalogGenericTableAction>,
{
    /// Whether this action reads or writes generic-table row data (as opposed
    /// to metadata or catalog operations). Used to exclude data-plane actions
    /// from the instance-admin bypass.
    fn is_data_plane(&self) -> bool;

    /// Whether this action reads the generic table's grants, which also makes the generic
    /// table visible.
    fn reads_grants(&self) -> bool {
        *self == CatalogGenericTableAction::ReadGrants.into()
    }
}

impl GenericTableAction for CatalogGenericTableAction {
    fn is_data_plane(&self) -> bool {
        matches!(self, Self::ReadData | Self::WriteData)
    }
}

// ------------------ Cannot See Error ------------------
#[derive(Debug, PartialEq, Eq)]
pub struct AuthZCannotSeeGenericTable {
    warehouse_id: WarehouseId,
    generic_table: GenericTableIdentOrId,
    internal_resource_not_found: bool,
    /// Set when the generic table was accessed via a DEFINER referenced-by chain
    is_delegated_execution: Option<bool>,
}
impl AuthZCannotSeeGenericTable {
    #[must_use]
    pub fn new(
        warehouse_id: WarehouseId,
        generic_table: impl Into<GenericTableIdentOrId>,
        resource_not_found: bool,
    ) -> Self {
        Self {
            warehouse_id,
            generic_table: generic_table.into(),
            internal_resource_not_found: resource_not_found,
            is_delegated_execution: None,
        }
    }

    #[must_use]
    pub fn new_not_found(
        warehouse_id: WarehouseId,
        generic_table: impl Into<GenericTableIdentOrId>,
    ) -> Self {
        Self::new(warehouse_id, generic_table, true)
    }

    #[must_use]
    pub fn new_forbidden(
        warehouse_id: WarehouseId,
        generic_table: impl Into<GenericTableIdentOrId>,
    ) -> Self {
        Self::new(warehouse_id, generic_table, false)
    }

    #[must_use]
    pub fn with_delegated_execution(mut self, is_delegated: bool) -> Self {
        self.is_delegated_execution = Some(is_delegated);
        self
    }
}
impl AuthorizationFailureSource for AuthZCannotSeeGenericTable {
    fn into_error_model(self) -> ErrorModel {
        let AuthZCannotSeeGenericTable {
            warehouse_id,
            generic_table,
            internal_resource_not_found: _,
            is_delegated_execution,
        } = self;
        let mut err = TabularNotFound::new(warehouse_id, generic_table);
        if is_delegated_execution == Some(true) {
            err = err
                .append_detail("Access denied during delegated execution via DEFINER view chain");
        }
        err.into()
    }

    fn to_failure_reason(&self) -> AuthorizationFailureReason {
        if self.internal_resource_not_found {
            AuthorizationFailureReason::ResourceNotFound
        } else {
            AuthorizationFailureReason::CannotSeeResource
        }
    }
}
// ------------------ Action Forbidden Error ------------------
#[derive(Debug, PartialEq, Eq)]
pub struct AuthZGenericTableActionForbidden {
    warehouse_id: WarehouseId,
    generic_table: GenericTableIdentOrId,
    action: String,
}
impl AuthZGenericTableActionForbidden {
    #[must_use]
    pub fn new(
        warehouse_id: WarehouseId,
        generic_table: impl Into<GenericTableIdentOrId>,
        action: &impl GenericTableAction,
    ) -> Self {
        Self {
            warehouse_id,
            generic_table: generic_table.into(),
            action: action.to_string(),
        }
    }
}
impl AuthorizationFailureSource for AuthZGenericTableActionForbidden {
    fn into_error_model(self) -> ErrorModel {
        let AuthZGenericTableActionForbidden {
            warehouse_id,
            generic_table,
            action,
        } = self;
        ErrorModel::forbidden(
            format!(
                "Generic table action `{action}` forbidden on generic table {generic_table} in warehouse `{warehouse_id}`"
            ),
            "GenericTableActionForbidden",
            None,
        )
    }
    fn to_failure_reason(&self) -> AuthorizationFailureReason {
        AuthorizationFailureReason::ActionForbidden
    }
}

#[derive(Debug, derive_more::From)]
pub enum RequireGenericTableActionError {
    AuthZGenericTableActionForbidden(AuthZGenericTableActionForbidden),
    AuthorizationBackendUnavailable(AuthorizationBackendUnavailable),
    AuthorizationCountMismatch(AuthorizationCountMismatch),
    AuthorizationInternalError(AuthorizationInternalError),
    CannotInspectPermissions(CannotInspectPermissions),
    AuthorizerValidationFailed(AuthzBadRequest),
    AuthZCannotSeeGenericTable(AuthZCannotSeeGenericTable),
    CatalogBackendError(CatalogBackendError),
    InvalidNamespaceIdentifier(InvalidNamespaceIdentifier),
    SerializationError(SerializationError),
    UnexpectedTabularInResponse(UnexpectedTabularInResponse),
    InternalParseLocationError(InternalParseLocationError),
}

impl From<BackendUnavailableOrCountMismatch> for RequireGenericTableActionError {
    fn from(err: BackendUnavailableOrCountMismatch) -> Self {
        match err {
            BackendUnavailableOrCountMismatch::AuthorizationBackendUnavailable(e) => e.into(),
            BackendUnavailableOrCountMismatch::AuthorizationCountMismatch(e) => e.into(),
        }
    }
}
impl From<IsAllowedActionError> for RequireGenericTableActionError {
    fn from(err: IsAllowedActionError) -> Self {
        match err {
            IsAllowedActionError::AuthorizationBackendUnavailable(e) => e.into(),
            IsAllowedActionError::CannotInspectPermissions(e) => e.into(),
            IsAllowedActionError::BadRequest(e) => e.into(),
            IsAllowedActionError::CountMismatch(e) => e.into(),
            IsAllowedActionError::InternalError(e) => e.into(),
        }
    }
}
impl From<GetTabularInfoError> for RequireGenericTableActionError {
    fn from(err: GetTabularInfoError) -> Self {
        match err {
            GetTabularInfoError::CatalogBackendError(e) => e.into(),
            GetTabularInfoError::InvalidNamespaceIdentifier(e) => e.into(),
            GetTabularInfoError::SerializationError(e) => e.into(),
            GetTabularInfoError::UnexpectedTabularInResponse(e) => e.into(),
            GetTabularInfoError::InternalParseLocationError(e) => e.into(),
        }
    }
}
delegate_authorization_failure_source!(RequireGenericTableActionError => {
    AuthZGenericTableActionForbidden,
    AuthorizationBackendUnavailable,
    AuthorizationCountMismatch,
    AuthorizationInternalError,
    CannotInspectPermissions,
    AuthZCannotSeeGenericTable,
    CatalogBackendError,
    InvalidNamespaceIdentifier,
    SerializationError,
    UnexpectedTabularInResponse,
    InternalParseLocationError,
    AuthorizerValidationFailed
});

#[async_trait::async_trait]
pub trait AuthZGenericTableOps: Authorizer {
    fn require_generic_table_presence<T: AuthZGenericTableInfo>(
        &self,
        warehouse_id: WarehouseId,
        user_provided: impl Into<GenericTableIdentOrId> + Send,
        result: Result<Option<T>, impl Into<RequireGenericTableActionError> + Send>,
    ) -> Result<T, RequireGenericTableActionError> {
        let info = result.map_err(Into::into)?;
        let Some(info) = info else {
            return Err(
                AuthZCannotSeeGenericTable::new_not_found(warehouse_id, user_provided).into(),
            );
        };
        Ok(info)
    }

    async fn require_generic_table_action<T: AuthZGenericTableInfo>(
        &self,
        metadata: &RequestMetadata,
        warehouse: &ResolvedWarehouse,
        namespace: &NamespaceHierarchy,
        user_provided: impl Into<GenericTableIdentOrId> + Send,
        result: Result<Option<T>, impl Into<RequireGenericTableActionError> + Send>,
        action: impl Into<Self::GenericTableAction> + Send,
    ) -> Result<T, RequireGenericTableActionError> {
        let warehouse_id = warehouse.warehouse_id;
        let user_provided = user_provided.into();
        let info =
            self.require_generic_table_presence(warehouse_id, user_provided.clone(), result)?;
        let ident = info.generic_table_ident().clone();

        #[cfg(debug_assertions)]
        {
            match &user_provided {
                GenericTableIdentOrId::Id(user_id) => {
                    debug_assert_eq!(
                        *user_id,
                        info.generic_table_id(),
                        "Generic table ID in request ({user_id}) does not match the resolved generic table ID ({})",
                        info.generic_table_id()
                    );
                }
                GenericTableIdentOrId::Ident(user_ident) => {
                    debug_assert_eq!(
                        user_ident,
                        info.generic_table_ident(),
                        "Generic table identifier in request ({user_ident}) does not match the resolved generic table identifier ({})",
                        info.generic_table_ident()
                    );
                }
            }
        }

        let cant_see_err =
            AuthZCannotSeeGenericTable::new_forbidden(warehouse_id, user_provided).into();
        let action = action.into();

        if action == CAN_SEE_PERMISSION.into() {
            let is_allowed = self
                .is_allowed_generic_table_action(
                    metadata, None, warehouse, namespace, &info, action,
                )
                .await?
                .into_inner();
            is_allowed.then_some(info).ok_or(cant_see_err)
        } else {
            let parent_namespaces = namespace
                .parents
                .iter()
                .map(|ns| (ns.namespace_id(), ns.clone()))
                .collect();
            let actions = [CAN_SEE_PERMISSION.into(), action.clone()].map(|action| {
                let action = ActionOnGenericTable {
                    info: &info,
                    action,
                    user: None,
                    is_delegated_execution: false,
                };
                (&namespace.namespace, action)
            });
            let decisions = self
                .are_allowed_generic_table_actions_vec(
                    metadata,
                    warehouse,
                    &parent_namespaces,
                    &actions,
                )
                .await?
                .into_allowed();
            let [can_see, is_allowed] = decisions[..] else {
                unreachable!("a batch of two actions has two decisions");
            };
            if can_see {
                is_allowed.then_some(info).ok_or_else(|| {
                    AuthZGenericTableActionForbidden::new(warehouse_id, ident.clone(), &action)
                        .into()
                })
            } else if is_allowed && action.reads_grants() {
                // The grant-read action doubles as visibility; see the same arm in
                // require_warehouse_action.
                Ok(info)
            } else {
                Err(cant_see_err)
            }
        }
    }

    async fn is_allowed_generic_table_action(
        &self,
        metadata: &RequestMetadata,
        for_user: Option<&UserOrRole>,
        warehouse: &ResolvedWarehouse,
        namespace: &NamespaceHierarchy,
        info: &impl AuthZGenericTableInfo,
        action: impl Into<Self::GenericTableAction> + Send,
    ) -> Result<MustUse<bool>, IsAllowedActionError> {
        let parent_namespaces = namespace
            .parents
            .iter()
            .map(|ns| (ns.namespace_id(), ns.clone()))
            .collect();
        let action = ActionOnGenericTable {
            info,
            action: action.into(),
            user: for_user,
            is_delegated_execution: false,
        };
        let decisions = self
            .are_allowed_generic_table_actions_vec(
                metadata,
                warehouse,
                &parent_namespaces,
                &[(&namespace.namespace, action)],
            )
            .await?
            .into_allowed();
        let [decision] = decisions[..] else {
            unreachable!("a batch of one action has one decision");
        };
        Ok(decision.into())
    }

    async fn are_allowed_generic_table_actions_vec<
        A: GenericTableAction + Into<Self::GenericTableAction> + Send + Clone + Sync,
    >(
        &self,
        metadata: &RequestMetadata,
        warehouse: &ResolvedWarehouse,
        parent_namespaces: &HashMap<NamespaceId, NamespaceWithParent>,
        actions: &[(
            &NamespaceWithParent,
            ActionOnGenericTable<'_, '_, impl AuthZGenericTableInfo, A>,
        )],
    ) -> Result<MustUse<Vec<AuthorizationDecision>>, IsAllowedActionError> {
        #[cfg(debug_assertions)]
        {
            let namespaces: Vec<&NamespaceWithParent> = actions.iter().map(|(ns, _)| *ns).collect();
            super::table::validate_namespace_hierarchy(&namespaces, parent_namespaces);
        }

        // Each access check decides for one principal: one check per run of actions for the
        // same principal.
        let mut decisions = Vec::with_capacity(actions.len());
        for run in actions.chunk_by(|(_, a), (_, b)| {
            (a.user, a.is_delegated_execution) == (b.user, b.is_delegated_execution)
        }) {
            let principal = ActingPrincipal {
                user: run[0].1.user.cloned(),
                is_delegated_execution: run[0].1.is_delegated_execution,
            };
            let run = run
                .iter()
                .map(|(namespace, action)| {
                    let facts = AccessCheckFacts {
                        warehouse_id: Some(action.info.warehouse_id()),
                        data_plane: action.action.is_data_plane(),
                    };
                    ((*namespace, action.info, action.action.clone()), facts)
                })
                .collect();
            let run_decisions = are_allowed_actions(
                metadata,
                Some(warehouse.warehouse_id),
                principal,
                "generic_table",
                run,
                |undecided, principal| {
                    Box::pin(async move {
                        let undecided: Vec<_> = undecided
                            .into_iter()
                            .map(|(namespace, info, action)| {
                                let action = ActionOnGenericTable {
                                    info,
                                    action,
                                    user: principal.user.as_ref(),
                                    is_delegated_execution: principal.is_delegated_execution,
                                };
                                (namespace, action)
                            })
                            .collect();
                        self.are_allowed_generic_table_actions_impl(
                            metadata,
                            warehouse,
                            parent_namespaces,
                            &undecided,
                        )
                        .await
                    })
                },
            )
            .await?;
            decisions.extend(run_decisions);
        }
        Ok(MustUse::from(decisions))
    }

    /// Fetches the warehouse, namespace hierarchy, and generic table, then
    /// authorizes `action` against the resolved generic table in one call.
    ///
    /// Mirrors `AuthZTableOps::load_and_authorize_table_operation`:
    /// supports addressing the generic table either by id or by identifier,
    /// performs TOCTOU-safe warehouse/namespace version refresh, and runs the
    /// authorization check.
    ///
    /// # Returns
    /// A tuple of `(warehouse, namespace, generic_table)` if all checks pass.
    ///
    /// # Errors
    /// Returns `AuthZError` if the warehouse, namespace, or generic table is not
    /// found, identifiers are inconsistent, the user is not authorized, or a
    /// catalog/authorization backend error occurs.
    async fn load_and_authorize_generic_table_operation<C: CatalogStore>(
        &self,
        request_metadata: &RequestMetadata,
        user_provided: &UserProvidedGenericTable,
        table_flags: TabularListFlags,
        action: impl Into<Self::GenericTableAction> + Send,
        catalog_state: C::State,
    ) -> Result<(ArcResolvedWarehouse, NamespaceHierarchy, GenericTabularInfo), AuthZError> {
        let warehouse_id = user_provided.warehouse_id;
        let action = action.into();

        // Determine the fetch strategy based on whether we have an id or an ident.
        let (warehouse, namespace, info) = match &user_provided.generic_table {
            GenericTableIdentOrId::Id(generic_table_id) => {
                fetch_warehouse_namespace_generic_table_by_id::<C, _>(
                    self,
                    warehouse_id,
                    *generic_table_id,
                    table_flags,
                    catalog_state.clone(),
                )
                .await?
            }
            GenericTableIdentOrId::Ident(ident) => {
                // For an identifier: fetch warehouse, namespace, and table in parallel.
                let (warehouse_result, namespace_result, info_result) = tokio::join!(
                    C::get_active_warehouse_by_id(warehouse_id, catalog_state.clone()),
                    C::get_namespace(warehouse_id, ident.namespace.clone(), catalog_state.clone()),
                    C::get_generic_table_info(
                        warehouse_id,
                        ident.clone(),
                        table_flags,
                        catalog_state.clone()
                    )
                );

                let warehouse = self.require_warehouse_presence(warehouse_id, warehouse_result)?;
                let namespace = self.require_namespace_presence(
                    warehouse_id,
                    ident.namespace.clone(),
                    namespace_result,
                )?;
                let info =
                    self.require_generic_table_presence(warehouse_id, ident.clone(), info_result)?;

                (warehouse, namespace, info)
            }
        };

        // Validate warehouse and namespace id/version consistency (with TOCTOU protection).
        let (warehouse, namespace) =
            super::table::refresh_warehouse_and_namespace_if_needed::<C, _, _>(
                &warehouse,
                namespace,
                &info,
                AuthZCannotSeeGenericTable::new_not_found(
                    warehouse_id,
                    user_provided.generic_table.clone(),
                ),
                self,
                catalog_state,
            )
            .await?;

        // Perform the authorization check.
        let info = self
            .require_generic_table_action(
                request_metadata,
                &warehouse,
                &namespace,
                user_provided.generic_table.clone(),
                Ok::<_, RequireGenericTableActionError>(Some(info)),
                action,
            )
            .await?;

        Ok((warehouse, namespace, info))
    }
}

impl<T> AuthZGenericTableOps for T where T: Authorizer {}

pub(crate) async fn fetch_warehouse_namespace_generic_table_by_id<C, A>(
    authorizer: &A,
    warehouse_id: WarehouseId,
    generic_table_id: GenericTableId,
    table_flags: TabularListFlags,
    catalog_state: C::State,
) -> Result<(ArcResolvedWarehouse, NamespaceHierarchy, GenericTabularInfo), AuthZError>
where
    C: CatalogStore,
    A: AuthzWarehouseOps + AuthzNamespaceOps,
{
    let lookup_ids = [TabularId::GenericTable(generic_table_id)];
    let (warehouse_result, info_result) = tokio::join!(
        C::get_active_warehouse_by_id(warehouse_id, catalog_state.clone()),
        C::get_tabular_infos_by_id(
            warehouse_id,
            &lookup_ids,
            table_flags,
            catalog_state.clone(),
        ),
    );

    let warehouse = authorizer.require_warehouse_presence(warehouse_id, warehouse_result)?;

    let infos = info_result.map_err(|e| {
        AuthZError::RequireGenericTableActionError(
            RequireGenericTableActionError::CatalogBackendError(
                CatalogBackendError::new_unexpected(ErrorModel::from(IcebergErrorResponse::from(
                    e,
                ))),
            ),
        )
    })?;
    let info = infos
        .into_iter()
        .find_map(|i| match i {
            ViewOrTableInfo::GenericTable(g) => Some(g),
            _ => None,
        })
        .ok_or_else(|| AuthZCannotSeeGenericTable::new_not_found(warehouse_id, generic_table_id))?;

    let namespace_id = info.namespace_id;
    let namespace_result = C::get_namespace_cache_aware(
        warehouse_id,
        namespace_id,
        CachePolicy::RequireMinimumVersion(*info.namespace_version),
        catalog_state.clone(),
    )
    .await;
    let namespace =
        authorizer.require_namespace_presence(warehouse_id, namespace_id, namespace_result)?;

    let (warehouse, namespace) =
        super::table::refresh_warehouse_and_namespace_if_needed::<C, _, _>(
            &warehouse,
            namespace,
            &info,
            AuthZCannotSeeGenericTable::new_not_found(warehouse_id, generic_table_id),
            authorizer,
            catalog_state,
        )
        .await?;

    Ok((warehouse, namespace, info))
}
