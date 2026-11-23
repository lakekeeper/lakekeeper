use std::{
    collections::{HashMap, HashSet},
    sync::Arc,
};

use iceberg_ext::catalog::rest::ErrorModel;
use itertools::Itertools as _;
use lakekeeper_io::s3::S3Location;

use super::{
    generic_table::CAN_SEE_PERMISSION as GENERIC_TABLE_CAN_SEE_PERMISSION,
    view::CAN_SEE_PERMISSION as VIEW_CAN_SEE_PERMISSION,
};
use crate::{
    WarehouseId,
    api::RequestMetadata,
    service::{
        ArcResolvedWarehouse, AuthZGenericTableInfo, AuthZTableInfo, AuthZViewInfo,
        CatalogBackendError, CatalogGetNamespaceError, GetTabularInfoByLocationError,
        GetTabularInfoError, InternalParseLocationError, InvalidNamespaceIdentifier,
        NamespaceHierarchy, NamespaceId, NamespaceWithParent, ResolvedWarehouse,
        SerializationError, TableId, TableIdentOrId, TableInfo, TabularNotFound, TaskNotFoundError,
        UnexpectedTabularInResponse, WarehouseStatus,
        authz::{
            AuthZCannotSeeGenericTable, AuthZCannotSeeView, AuthZError,
            AuthZGenericTableActionForbidden, AuthZGenericTableOps, AuthZViewActionForbidden,
            AuthZViewOps, AuthorizationBackendUnavailable, AuthorizationCountMismatch,
            AuthorizationDecision, AuthorizationInternalError, Authorizer, AuthzBadRequest,
            AuthzNamespaceOps, AuthzWarehouseOps, BackendUnavailableOrCountMismatch,
            CannotInspectPermissions, CatalogGenericTableAction, CatalogTableAction,
            CatalogViewAction, IsAllowedActionError, MustUse, UserOrRole,
            access_check::{AccessCheckFacts, ActingPrincipal, are_allowed_actions},
        },
        catalog_store::{
            BasicTabularInfo, CachePolicy, CatalogNamespaceOps, CatalogStore, CatalogTabularOps,
            CatalogWarehouseOps, TabularListFlags,
        },
        events::{
            AuthorizationFailureReason, AuthorizationFailureSource, context::UserProvidedTable,
            delegate_authorization_failure_source,
        },
    },
};

const CAN_SEE_PERMISSION: CatalogTableAction = CatalogTableAction::GetMetadata;

/// Refreshes warehouse and namespace if their versions are outdated.
///
/// This is a generic helper that works for both tables and views.
/// It checks warehouse and namespace ID and version consistency, refetching if necessary.
/// Warehouse and namespace refetches are performed in parallel when both are required.
#[allow(clippy::too_many_lines)]
pub async fn refresh_warehouse_and_namespace_if_needed<C, A, T>(
    warehouse: &ResolvedWarehouse,
    namespace: NamespaceHierarchy,
    tabular_info: &T,
    cannot_see_error: impl Into<AuthZError>,
    authorizer: &A,
    catalog_state: C::State,
) -> Result<(ArcResolvedWarehouse, NamespaceHierarchy), AuthZError>
where
    C: CatalogStore,
    A: AuthzNamespaceOps + AuthzWarehouseOps,
    T: BasicTabularInfo,
{
    let warehouse_id = warehouse.warehouse_id;
    let required_warehouse_version = tabular_info.warehouse_version();
    let required_namespace_version = tabular_info.namespace_version();

    let namespace_id_matches = tabular_info.namespace_id() == namespace.namespace.namespace_id();
    let namespace_version_sufficient = namespace.namespace.version() >= required_namespace_version;
    let warehouse_version_sufficient = warehouse.version >= required_warehouse_version;

    // If all checks pass, return warehouse and namespace as-is
    if namespace_id_matches && namespace_version_sufficient && warehouse_version_sufficient {
        return Ok((Arc::new(warehouse.clone()), namespace));
    }

    // Log the reasons for refetch
    if !namespace_id_matches {
        tracing::debug!(
            warehouse_id = %warehouse_id,
            tabular_id = %tabular_info.tabular_id(),
            tabular_namespace_id = %tabular_info.namespace_id(),
            fetched_namespace_id = %namespace.namespace.namespace_id(),
            "Namespace ID mismatch after fetching namespace for table, refetching namespace"
        );
    }
    if !namespace_version_sufficient {
        tracing::debug!(
            warehouse_id = %warehouse_id,
            tabular_id = %tabular_info.tabular_id(),
            namespace_id = %tabular_info.namespace_id(),
            fetched_version = %namespace.namespace.version(),
            required_version = %required_namespace_version,
            "Namespace version too old for table requirement, refetching namespace"
        );
    }
    if !warehouse_version_sufficient {
        tracing::debug!(
            warehouse_id = %warehouse_id,
            fetched_version = %warehouse.version,
            required_version = %required_warehouse_version,
            "Warehouse version too old for table requirement, refetching warehouse"
        );
    }

    // Refetch warehouse and/or namespace in parallel when both are needed
    let warehouse_needs_refetch = !warehouse_version_sufficient;
    let namespace_needs_refetch = !namespace_id_matches || !namespace_version_sufficient;

    let (refetched_warehouse, refetched_namespace) =
        match (warehouse_needs_refetch, namespace_needs_refetch) {
            (true, true) => {
                let (warehouse_result, namespace_result) = tokio::join!(
                    C::get_warehouse_by_id_cache_aware(
                        warehouse_id,
                        WarehouseStatus::active(),
                        CachePolicy::RequireMinimumVersion(*required_warehouse_version),
                        catalog_state.clone()
                    ),
                    C::get_namespace_cache_aware(
                        warehouse_id,
                        tabular_info.tabular_ident().namespace.clone(),
                        CachePolicy::RequireMinimumVersion(*required_namespace_version),
                        catalog_state.clone()
                    )
                );

                let warehouse =
                    authorizer.require_warehouse_presence(warehouse_id, warehouse_result)?;
                let namespace = authorizer.require_namespace_presence(
                    warehouse_id,
                    tabular_info.namespace_id(),
                    namespace_result,
                )?;

                (warehouse, namespace)
            }
            (true, false) => {
                let warehouse_result = C::get_warehouse_by_id_cache_aware(
                    warehouse_id,
                    WarehouseStatus::active(),
                    CachePolicy::RequireMinimumVersion(*required_warehouse_version),
                    catalog_state,
                )
                .await;

                let warehouse =
                    authorizer.require_warehouse_presence(warehouse_id, warehouse_result)?;
                (warehouse, namespace)
            }
            (false, true) => {
                let namespace_result = C::get_namespace_cache_aware(
                    warehouse_id,
                    tabular_info.tabular_ident().namespace.clone(),
                    CachePolicy::RequireMinimumVersion(*required_namespace_version),
                    catalog_state,
                )
                .await;

                let namespace = authorizer.require_namespace_presence(
                    warehouse_id,
                    tabular_info.namespace_id(),
                    namespace_result,
                )?;

                (Arc::new(warehouse.clone()), namespace)
            }
            (false, false) => {
                // This shouldn't happen as we already returned early if all checks passed
                return Ok((Arc::new(warehouse.clone()), namespace));
            }
        };

    // Validate again after refetch
    let refetched_namespace_id_matches =
        tabular_info.namespace_id() == refetched_namespace.namespace.namespace_id();
    let refetched_namespace_version_sufficient =
        refetched_namespace.namespace.version() >= required_namespace_version;
    let refetched_warehouse_version_sufficient =
        refetched_warehouse.version >= required_warehouse_version;

    if !refetched_namespace_id_matches {
        // Namespace ID still doesn't match - serious consistency issue
        tracing::warn!(
            warehouse_id = %warehouse_id,
            tabular_id = %tabular_info.tabular_id(),
            tabular_namespace_id = %tabular_info.namespace_id(),
            refetched_namespace_id = %refetched_namespace.namespace.namespace_id(),
            "Namespace ID mismatch persists after refetch - High Replication Lag, TOCTOU race condition or data corruption"
        );

        return Err(cannot_see_error.into());
    }

    if !refetched_namespace_version_sufficient {
        // Namespace version still insufficient after refetch
        tracing::warn!(
            warehouse_id = %warehouse_id,
            tabular_id = %tabular_info.tabular_id(),
            namespace_id = %tabular_info.namespace_id(),
            refetched_version = %refetched_namespace.namespace.version(),
            required_version = %required_namespace_version,
            "Namespace version still insufficient after refetch - High Replication Lag, TOCTOU race condition or data corruption"
        );

        return Err(cannot_see_error.into());
    }

    if !refetched_warehouse_version_sufficient {
        // Warehouse version still insufficient after refetch
        tracing::warn!(
            warehouse_id = %warehouse_id,
            refetched_version = %refetched_warehouse.version,
            required_version = %required_warehouse_version,
            "Warehouse version still insufficient after refetch - High Replication Lag, TOCTOU race condition or data corruption"
        );

        return Err(cannot_see_error.into());
    }

    Ok((refetched_warehouse, refetched_namespace))
}

/// Validates that the full namespace hierarchy is provided for all namespaces.
/// This is a debug assertion to ensure data consistency.
#[cfg(debug_assertions)]
pub(super) fn validate_namespace_hierarchy(
    namespaces: &[&NamespaceWithParent],
    parent_namespaces: &HashMap<NamespaceId, NamespaceWithParent>,
) {
    for ns in namespaces {
        let mut this_ns = *ns;
        while let Some((parent_id, parent_version)) = this_ns.parent {
            assert!(
                parent_namespaces.contains_key(&parent_id),
                "Parent namespace ID {} of namespace ID {} not found in provided parent namespaces",
                parent_id,
                this_ns.namespace_id()
            );

            let parent_ns = parent_namespaces
                .get(&parent_id)
                .expect("Parent namespace must exist");
            assert!(
                parent_ns.version() == parent_version,
                "Parent namespace version mismatch for namespace ID {}: expected {}, found {}",
                this_ns.namespace_id(),
                parent_version,
                parent_ns.version()
            );
            let expected_parent_ns = this_ns.namespace_ident().clone().parent().unwrap();

            assert!(
                &expected_parent_ns == parent_ns.namespace_ident(),
                "Parent namespace identifier mismatch for namespace ID {}: expected {:?}, found {:?}",
                this_ns.namespace_id(),
                expected_parent_ns,
                parent_ns.namespace_ident()
            );

            this_ns = parent_ns;
        }
    }
}

pub trait TableAction
where
    Self: std::hash::Hash
        + std::fmt::Display
        + std::fmt::Debug
        + Send
        + Sync
        + 'static
        + Clone
        + PartialEq
        + Eq
        + From<CatalogTableAction>,
{
    /// Whether this action reads or writes table row data (as opposed to metadata
    /// or catalog operations). The instance-admin bypass
    /// ([`InstanceAdminAuthorizer::has_bypass`]) covers control-plane actions
    /// only; this flag lets the `are_allowed_table_actions_vec` bypass exclude
    /// data-plane actions so they still route through the resource authorizer.
    ///
    /// [`InstanceAdminAuthorizer::has_bypass`]: crate::service::authz::instance_admin::InstanceAdminAuthorizer::has_bypass
    fn is_data_plane(&self) -> bool;
}

impl TableAction for CatalogTableAction {
    fn is_data_plane(&self) -> bool {
        matches!(self, Self::ReadData | Self::WriteData)
    }
}

// ------------------ Cannot See Error ------------------
#[derive(Debug, PartialEq, Eq)]
pub struct AuthZCannotSeeTable {
    warehouse_id: WarehouseId,
    table: TableIdentOrId,
    internal_resource_not_found: bool,
    /// Set when the table was accessed via a DEFINER referenced-by chain
    is_delegated_execution: Option<bool>,
}
impl AuthZCannotSeeTable {
    #[must_use]
    fn new(
        warehouse_id: WarehouseId,
        table: impl Into<TableIdentOrId>,
        resource_not_found: bool,
    ) -> Self {
        Self {
            warehouse_id,
            table: table.into(),
            internal_resource_not_found: resource_not_found,
            is_delegated_execution: None,
        }
    }

    #[must_use]
    pub fn new_not_found(warehouse_id: WarehouseId, table: impl Into<TableIdentOrId>) -> Self {
        Self::new(warehouse_id, table, true)
    }

    #[must_use]
    pub fn new_forbidden(warehouse_id: WarehouseId, table: impl Into<TableIdentOrId>) -> Self {
        Self::new(warehouse_id, table, false)
    }

    #[must_use]
    pub fn with_delegated_execution(mut self, is_delegated: bool) -> Self {
        self.is_delegated_execution = Some(is_delegated);
        self
    }
}

impl AuthorizationFailureSource for AuthZCannotSeeTable {
    fn into_error_model(self) -> ErrorModel {
        let AuthZCannotSeeTable {
            warehouse_id,
            table,
            internal_resource_not_found: _,
            is_delegated_execution,
        } = self;
        let mut err = TabularNotFound::new(warehouse_id, table);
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

#[derive(Debug, Clone)]
pub struct AuthZCannotSeeTableLocation {
    warehouse_id: WarehouseId,
    table_location: Arc<S3Location>,
    is_not_found: bool,
}
impl AuthZCannotSeeTableLocation {
    #[must_use]
    pub fn new(
        warehouse_id: WarehouseId,
        table_location: Arc<S3Location>,
        is_not_found: bool,
    ) -> Self {
        Self {
            warehouse_id,
            table_location,
            is_not_found,
        }
    }

    #[must_use]
    pub fn new_not_found(warehouse_id: WarehouseId, table_location: Arc<S3Location>) -> Self {
        Self::new(warehouse_id, table_location, true)
    }

    #[must_use]
    pub fn new_forbidden(warehouse_id: WarehouseId, table_location: Arc<S3Location>) -> Self {
        Self::new(warehouse_id, table_location, false)
    }
}
impl AuthorizationFailureSource for AuthZCannotSeeTableLocation {
    fn into_error_model(self) -> ErrorModel {
        let AuthZCannotSeeTableLocation {
            warehouse_id,
            table_location,
            is_not_found: _,
        } = self;
        ErrorModel::bad_request(
            format!(
                "Table does not exist or user does not have permission to view it at location `{table_location}` in warehouse `{warehouse_id}`",
            ),
            "NoSuchTableLocationException",
            None,
        )
    }
    fn to_failure_reason(&self) -> AuthorizationFailureReason {
        if self.is_not_found {
            AuthorizationFailureReason::ResourceNotFound
        } else {
            AuthorizationFailureReason::CannotSeeResource
        }
    }
}
// ------------------ Action Forbidden Error ------------------
#[derive(Debug, PartialEq, Eq)]
pub struct AuthZTableActionForbidden {
    warehouse_id: WarehouseId,
    table: TableIdentOrId,
    action: String,
}
impl AuthZTableActionForbidden {
    #[must_use]
    pub fn new(
        warehouse_id: WarehouseId,
        table: impl Into<TableIdentOrId>,
        action: &impl TableAction,
    ) -> Self {
        Self {
            warehouse_id,
            table: table.into(),
            action: action.to_string(),
        }
    }
}
impl AuthorizationFailureSource for AuthZTableActionForbidden {
    fn into_error_model(self) -> ErrorModel {
        let AuthZTableActionForbidden {
            warehouse_id,
            table,
            action,
        } = self;
        ErrorModel::forbidden(
            format!(
                "Table action `{action}` forbidden on table {table} in warehouse `{warehouse_id}`"
            ),
            "TableActionForbidden",
            None,
        )
    }
    fn to_failure_reason(&self) -> AuthorizationFailureReason {
        AuthorizationFailureReason::ActionForbidden
    }
}

#[derive(Debug, derive_more::From)]
pub enum RequireTableActionError {
    AuthZTableActionForbidden(AuthZTableActionForbidden),
    AuthorizationBackendUnavailable(AuthorizationBackendUnavailable),
    AuthorizationCountMismatch(AuthorizationCountMismatch),
    AuthorizationInternalError(AuthorizationInternalError),
    CannotInspectPermissions(CannotInspectPermissions),
    AuthorizerValidationFailed(AuthzBadRequest),
    // Hide the existence of the table
    AuthZCannotSeeTable(AuthZCannotSeeTable),
    // Propagated directly
    CatalogBackendError(CatalogBackendError),
    InvalidNamespaceIdentifier(InvalidNamespaceIdentifier),
    SerializationError(SerializationError),
    UnexpectedTabularInResponse(UnexpectedTabularInResponse),
    InternalParseLocationError(InternalParseLocationError),
}
impl From<CatalogGetNamespaceError> for RequireTableActionError {
    fn from(err: CatalogGetNamespaceError) -> Self {
        match err {
            CatalogGetNamespaceError::CatalogBackendError(e) => e.into(),
            CatalogGetNamespaceError::InvalidNamespaceIdentifier(e) => e.into(),
            CatalogGetNamespaceError::SerializationError(e) => e.into(),
        }
    }
}
impl From<BackendUnavailableOrCountMismatch> for RequireTableActionError {
    fn from(err: BackendUnavailableOrCountMismatch) -> Self {
        match err {
            BackendUnavailableOrCountMismatch::AuthorizationBackendUnavailable(e) => e.into(),
            BackendUnavailableOrCountMismatch::AuthorizationCountMismatch(e) => e.into(),
        }
    }
}
impl From<GetTabularInfoError> for RequireTableActionError {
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
impl From<GetTabularInfoByLocationError> for RequireTableActionError {
    fn from(err: GetTabularInfoByLocationError) -> Self {
        match err {
            GetTabularInfoByLocationError::CatalogBackendError(e) => e.into(),
            GetTabularInfoByLocationError::InvalidNamespaceIdentifier(e) => e.into(),
            GetTabularInfoByLocationError::SerializationError(e) => e.into(),
            GetTabularInfoByLocationError::UnexpectedTabularInResponse(e) => e.into(),
            GetTabularInfoByLocationError::InternalParseLocationError(e) => e.into(),
        }
    }
}
impl From<IsAllowedActionError> for RequireTableActionError {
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
delegate_authorization_failure_source!(RequireTableActionError => {
    AuthZTableActionForbidden,
    AuthorizationBackendUnavailable,
    AuthorizationCountMismatch,
    AuthorizationInternalError,
    CannotInspectPermissions,
    AuthZCannotSeeTable,
    CatalogBackendError,
    InvalidNamespaceIdentifier,
    SerializationError,
    UnexpectedTabularInResponse,
    InternalParseLocationError,
    AuthorizerValidationFailed
});

#[derive(Debug, PartialEq, derive_more::From)]
pub enum RequireTabularActionsError {
    AuthorizationBackendUnavailable(AuthorizationBackendUnavailable),
    AuthZCannotSeeTable(AuthZCannotSeeTable),
    AuthZCannotSeeView(AuthZCannotSeeView),
    AuthZCannotSeeGenericTable(AuthZCannotSeeGenericTable),
    AuthZViewActionForbidden(AuthZViewActionForbidden),
    AuthZTableActionForbidden(AuthZTableActionForbidden),
    AuthZGenericTableActionForbidden(AuthZGenericTableActionForbidden),
    AuthorizationCountMismatch(AuthorizationCountMismatch),
    AuthorizationInternalError(AuthorizationInternalError),
    CannotInspectPermissions(CannotInspectPermissions),
    AuthorizerValidationFailed(AuthzBadRequest),
}
delegate_authorization_failure_source!(RequireTabularActionsError => {
    AuthorizationBackendUnavailable,
    AuthZCannotSeeTable,
    AuthZCannotSeeView,
    AuthZCannotSeeGenericTable,
    AuthZViewActionForbidden,
    AuthZTableActionForbidden,
    AuthZGenericTableActionForbidden,
    AuthorizationCountMismatch,
    AuthorizationInternalError,
    CannotInspectPermissions,
    AuthorizerValidationFailed
});
impl From<BackendUnavailableOrCountMismatch> for RequireTabularActionsError {
    fn from(err: BackendUnavailableOrCountMismatch) -> Self {
        match err {
            BackendUnavailableOrCountMismatch::AuthorizationBackendUnavailable(e) => e.into(),
            BackendUnavailableOrCountMismatch::AuthorizationCountMismatch(e) => e.into(),
        }
    }
}
impl From<IsAllowedActionError> for RequireTabularActionsError {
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

impl AuthorizationFailureSource for TaskNotFoundError {
    fn into_error_model(self) -> ErrorModel {
        self.into()
    }

    fn to_failure_reason(&self) -> AuthorizationFailureReason {
        AuthorizationFailureReason::ResourceNotFound
    }
}

#[async_trait::async_trait]
pub trait AuthZTableOps: Authorizer {
    fn require_table_presence<T: AuthZTableInfo>(
        &self,
        warehouse_id: WarehouseId,
        user_provided_table: impl Into<TableIdentOrId> + Send,
        table: Result<Option<T>, impl Into<RequireTableActionError> + Send>,
    ) -> Result<T, RequireTableActionError> {
        let table = table.map_err(Into::into)?;
        let Some(table) = table else {
            return Err(
                AuthZCannotSeeTable::new_not_found(warehouse_id, user_provided_table).into(),
            );
        };
        Ok(table)
    }

    async fn require_table_action<T: AuthZTableInfo>(
        &self,
        metadata: &RequestMetadata,
        warehouse: &ResolvedWarehouse,
        namespace: &NamespaceHierarchy,
        user_provided_table: impl Into<TableIdentOrId> + Send,
        table: Result<Option<T>, impl Into<RequireTableActionError> + Send>,
        action: impl Into<Self::TableAction> + Send,
    ) -> Result<T, RequireTableActionError> {
        let warehouse_id = warehouse.warehouse_id;
        // OK to return because this goes via the Into method
        // of RequireTableActionError
        let user_provided_table = user_provided_table.into();
        let table =
            self.require_table_presence(warehouse_id, user_provided_table.clone(), table)?;
        let table_ident = table.table_ident().clone();
        let cant_see_err =
            AuthZCannotSeeTable::new_forbidden(warehouse_id, user_provided_table.clone()).into();
        let action = action.into();

        #[cfg(debug_assertions)]
        {
            match &user_provided_table {
                TableIdentOrId::Id(user_id) => {
                    debug_assert_eq!(
                        *user_id,
                        table.table_id(),
                        "Table ID in request ({user_id}) does not match the resolved table ID ({})",
                        table.table_id()
                    );
                }
                TableIdentOrId::Ident(user_ident) => {
                    debug_assert_eq!(
                        user_ident,
                        table.table_ident(),
                        "Table identifier in request ({user_ident}) does not match the resolved table identifier ({})",
                        table.table_ident()
                    );
                }
            }
        }

        if action == CAN_SEE_PERMISSION.into() {
            let is_allowed = self
                .is_allowed_table_action(metadata, None, warehouse, namespace, &table, action)
                .await?
                .into_inner();
            is_allowed.then_some(table).ok_or(cant_see_err)
        } else {
            let parent_namespaces: HashMap<_, _> = namespace
                .parents
                .iter()
                .map(|ns| (ns.namespace_id(), ns.clone()))
                .collect();
            let [can_see_table, is_allowed] = self
                .are_allowed_table_actions_arr(
                    metadata,
                    warehouse,
                    &parent_namespaces,
                    &[
                        (
                            &namespace.namespace,
                            ActionOnTable {
                                info: &table,
                                action: CAN_SEE_PERMISSION.into(),
                                user: None,
                                is_delegated_execution: false,
                            },
                        ),
                        (
                            &namespace.namespace,
                            ActionOnTable {
                                info: &table,
                                action: action.clone(),
                                user: None,
                                is_delegated_execution: false,
                            },
                        ),
                    ],
                )
                .await?
                .into_inner();
            if can_see_table {
                is_allowed.then_some(table).ok_or_else(|| {
                    AuthZTableActionForbidden::new(warehouse_id, table_ident.clone(), &action)
                        .into()
                })
            } else if is_allowed && action == CatalogTableAction::ReadGrants.into() {
                // The grant-read action doubles as visibility; see the same arm in
                // require_warehouse_action.
                Ok(table)
            } else {
                return Err(cant_see_err);
            }
        }
    }

    /// Fetches and authorizes a table operation in one call.
    ///
    /// This is a convenience method that combines:
    /// 1. Parallel fetching of warehouse, namespace, and table
    /// 2. Validation of warehouse and namespace presence
    /// 3. Namespace ID consistency check
    /// 4. Authorization of the specified action
    ///
    /// # Arguments
    /// * `request_metadata` - The request metadata containing actor information
    /// * `warehouse_id` - The warehouse ID
    /// * `table_ident` - Either a `TableIdent` (name-based) or `TableId` (UUID-based)
    /// * `table_flags` - Flags to control which tables to include (active, staged, deleted)
    /// * `action` - The action to authorize (e.g., `CanDrop`, `CanReadData`, etc.)
    /// * `catalog_state` - The catalog state for database operations
    ///
    /// # Returns
    /// A tuple of `(warehouse, namespace, table)` if all checks pass
    ///
    /// # Errors
    /// Returns `RequireTableActionError` if:
    /// - Warehouse, namespace, or table not found
    /// - Namespace ID mismatch
    /// - User not authorized for the action
    /// - Database or authorization backend errors
    async fn load_and_authorize_table_operation<C: CatalogStore>(
        &self,
        request_metadata: &RequestMetadata,
        user_provided_table: &UserProvidedTable,
        table_flags: TabularListFlags,
        action: impl Into<Self::TableAction> + Send,
        catalog_state: C::State,
    ) -> Result<(ArcResolvedWarehouse, NamespaceHierarchy, TableInfo), AuthZError> {
        let warehouse_id = user_provided_table.warehouse_id;
        let action = action.into();

        // Determine the fetch strategy based on whether we have a TableId or TableIdent
        let (warehouse, namespace, table_info) = match &user_provided_table.table {
            TableIdentOrId::Id(table_id) => {
                fetch_warehouse_namespace_table_by_id::<C, _>(
                    self,
                    warehouse_id,
                    *table_id,
                    table_flags,
                    catalog_state.clone(),
                )
                .await?
            }
            TableIdentOrId::Ident(table_ident) => {
                // For TableIdent: fetch all three in parallel
                let (warehouse_result, namespace_result, table_result) = tokio::join!(
                    C::get_active_warehouse_by_id(warehouse_id, catalog_state.clone()),
                    C::get_namespace(
                        warehouse_id,
                        table_ident.namespace.clone(),
                        catalog_state.clone()
                    ),
                    C::get_table_info(
                        warehouse_id,
                        table_ident.clone(),
                        table_flags,
                        catalog_state.clone()
                    )
                );

                // Validate presence
                let warehouse = self.require_warehouse_presence(warehouse_id, warehouse_result)?;
                let namespace = self.require_namespace_presence(
                    warehouse_id,
                    table_ident.namespace.clone(),
                    namespace_result,
                )?;
                let table =
                    self.require_table_presence(warehouse_id, table_ident.clone(), table_result)?;

                (warehouse, namespace, table)
            }
        };

        // Validate warehouse and namespace ID and version consistency (with TOCTOU protection)
        let (warehouse, namespace) = refresh_warehouse_and_namespace_if_needed::<C, _, _>(
            &warehouse,
            namespace,
            &table_info,
            AuthZCannotSeeTable::new_not_found(warehouse_id, user_provided_table.table.clone()),
            self,
            catalog_state,
        )
        .await?;

        // Perform authorization check
        let table_info = self
            .require_table_action(
                request_metadata,
                &warehouse,
                &namespace,
                user_provided_table.table.clone(),
                Ok::<_, RequireTableActionError>(Some(table_info)),
                action,
            )
            .await?;

        Ok((warehouse, namespace, table_info))
    }

    async fn require_table_actions<T: AuthZTableInfo>(
        &self,
        metadata: &RequestMetadata,
        warehouse: &ResolvedWarehouse,
        parent_namespaces: &HashMap<NamespaceId, NamespaceWithParent>,
        tables_with_actions: &[(
            &NamespaceWithParent,
            &T,
            impl Into<Self::TableAction> + Send + Sync + Clone,
        )],
        // OK Output is a sideproduct that caller may use
    ) -> Result<(), RequireTableActionError> {
        let tables_with_actions: HashMap<
            (WarehouseId, TableId),
            (&NamespaceWithParent, &T, HashSet<Self::TableAction>),
        > = tables_with_actions
            .iter()
            .fold(HashMap::new(), |mut acc, (ns, table, action)| {
                acc.entry((table.warehouse_id(), table.table_id()))
                    .or_insert_with(|| (ns, table, HashSet::new()))
                    .2
                    .insert(action.clone().into());
                acc
            });

        // Prepare batch authorization requests.
        // Make sure CAN_SEE_PERMISSION comes first for each table.
        let batch_requests = tables_with_actions
            .into_iter()
            .flat_map(|(_id, (ns, table, mut actions))| {
                actions.remove(&CAN_SEE_PERMISSION.into());
                itertools::chain(std::iter::once(CAN_SEE_PERMISSION.into()), actions).map(
                    move |action| {
                        (
                            ns,
                            ActionOnTable {
                                info: table,
                                action,
                                user: None,
                                is_delegated_execution: false,
                            },
                        )
                    },
                )
            })
            .collect_vec();
        // Perform batch authorization
        let decisions = self
            .are_allowed_table_actions_vec(metadata, warehouse, parent_namespaces, &batch_requests)
            .await?
            .into_allowed();

        // Check authorization results.
        // Due to ordering above, CAN_SEE_PERMISSION is always first for each table.
        for ((_ns, action), &is_allowed) in batch_requests.iter().zip(decisions.iter()) {
            if !is_allowed {
                if action.action == CAN_SEE_PERMISSION.into() {
                    return Err(AuthZCannotSeeTable::new_forbidden(
                        action.info.warehouse_id(),
                        action.info.table_id(),
                    )
                    .into());
                }
                return Err(AuthZTableActionForbidden::new(
                    action.info.warehouse_id(),
                    action.info.table_ident().clone(),
                    &action.action,
                )
                .into());
            }
        }

        Ok(())
    }

    async fn is_allowed_table_action(
        &self,
        metadata: &RequestMetadata,
        for_user: Option<&UserOrRole>,
        warehouse: &ResolvedWarehouse,
        namespace: &NamespaceHierarchy,
        table: &impl AuthZTableInfo,
        action: impl Into<Self::TableAction> + Send,
    ) -> Result<MustUse<bool>, IsAllowedActionError> {
        let parent_namespaces: HashMap<_, _> = namespace
            .parents
            .iter()
            .map(|ns| (ns.namespace_id(), ns.clone()))
            .collect();
        let [decision] = self
            .are_allowed_table_actions_arr(
                metadata,
                warehouse,
                &parent_namespaces,
                &[(
                    &namespace.namespace,
                    ActionOnTable {
                        info: table,
                        action: action.into(),
                        user: for_user,
                        is_delegated_execution: false,
                    },
                )],
            )
            .await?
            .into_inner();
        Ok(decision.into())
    }

    async fn are_allowed_table_actions_arr<
        const N: usize,
        A: TableAction + Into<Self::TableAction> + Send + Sync,
    >(
        &self,
        metadata: &RequestMetadata,
        warehouse: &ResolvedWarehouse,
        parent_namespaces: &HashMap<NamespaceId, NamespaceWithParent>,
        actions: &[(
            &NamespaceWithParent,
            ActionOnTable<'_, '_, impl AuthZTableInfo, A>,
        ); N],
    ) -> Result<MustUse<[bool; N]>, IsAllowedActionError> {
        let actions_vec: Vec<_> = actions
            .iter()
            .map(|(ns, action)| (*ns, action.clone()))
            .collect();
        let result = self
            .are_allowed_table_actions_vec(metadata, warehouse, parent_namespaces, &actions_vec)
            .await?
            .into_allowed();
        let n_returned = result.len();
        let arr: [bool; N] = result
            .try_into()
            .map_err(|_| AuthorizationCountMismatch::new(N, n_returned, "table"))?;
        Ok(MustUse::from(arr))
    }

    async fn are_allowed_table_actions_vec<
        A: TableAction + Into<Self::TableAction> + Send + Sync,
    >(
        &self,
        metadata: &RequestMetadata,
        warehouse: &ResolvedWarehouse,
        parent_namespaces: &HashMap<NamespaceId, NamespaceWithParent>,
        actions: &[(
            &NamespaceWithParent,
            ActionOnTable<'_, '_, impl AuthZTableInfo, A>,
        )],
    ) -> Result<MustUse<Vec<AuthorizationDecision>>, IsAllowedActionError> {
        #[cfg(debug_assertions)]
        {
            let namespaces: Vec<&NamespaceWithParent> = actions.iter().map(|(ns, _)| *ns).collect();
            validate_namespace_hierarchy(&namespaces, parent_namespaces);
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
                "table",
                run,
                |undecided, principal| {
                    Box::pin(async move {
                        let undecided: Vec<_> = undecided
                            .into_iter()
                            .map(|(namespace, info, action)| {
                                let action = ActionOnTable {
                                    info,
                                    action,
                                    user: principal.user.as_ref(),
                                    is_delegated_execution: principal.is_delegated_execution,
                                };
                                (namespace, action)
                            })
                            .collect();
                        self.are_allowed_table_actions_impl(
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

    async fn are_allowed_tabular_actions_vec<
        AT: TableAction + Into<Self::TableAction> + Send + Sync + Clone,
        AV: super::view::ViewAction + Into<Self::ViewAction> + Send + Sync + Clone,
        AG: super::generic_table::GenericTableAction
            + Into<Self::GenericTableAction>
            + Send
            + Clone
            + Sync,
    >(
        &self,
        metadata: &RequestMetadata,
        warehouse: &ResolvedWarehouse,
        parent_namespaces: &HashMap<NamespaceId, NamespaceWithParent>,
        actions: &[(
            &NamespaceWithParent,
            ActionOnTableOrView<
                '_,
                '_,
                impl AuthZTableInfo,
                impl AuthZViewInfo,
                AT,
                AV,
                impl AuthZGenericTableInfo,
                AG,
            >,
        )],
    ) -> Result<MustUse<Vec<AuthorizationDecision>>, IsAllowedActionError> {
        let mut tables = Vec::new();
        let mut views = Vec::new();
        let mut generic_tables = Vec::new();
        for (ns, action) in actions {
            match action {
                ActionOnTableOrView::Table(table_action) => {
                    tables.push((*ns, table_action.clone()));
                }
                ActionOnTableOrView::View(view_action) => {
                    views.push((*ns, view_action.clone()));
                }
                ActionOnTableOrView::GenericTable(generic_action) => {
                    generic_tables.push((*ns, generic_action.clone()));
                }
            }
        }

        let table_results = if tables.is_empty() {
            Vec::new()
        } else {
            self.are_allowed_table_actions_vec(metadata, warehouse, parent_namespaces, &tables)
                .await?
                .into_inner()
        };

        let view_results = if views.is_empty() {
            Vec::new()
        } else {
            self.are_allowed_view_actions_vec(metadata, warehouse, parent_namespaces, &views)
                .await?
                .into_inner()
        };

        let generic_table_results = if generic_tables.is_empty() {
            Vec::new()
        } else {
            self.are_allowed_generic_table_actions_vec(
                metadata,
                warehouse,
                parent_namespaces,
                &generic_tables,
            )
            .await?
            .into_inner()
        };

        if table_results.len() != tables.len() {
            return Err(AuthorizationCountMismatch::new(
                tables.len(),
                table_results.len(),
                "table",
            )
            .into());
        }
        if view_results.len() != views.len() {
            return Err(
                AuthorizationCountMismatch::new(views.len(), view_results.len(), "view").into(),
            );
        }
        if generic_table_results.len() != generic_tables.len() {
            return Err(AuthorizationCountMismatch::new(
                generic_tables.len(),
                generic_table_results.len(),
                "generic_table",
            )
            .into());
        }

        // Reorder results to match the original order of actions. Each per-type
        // result is consumed in order (lengths validated above), carrying its
        // `determined_by` through unchanged.
        let mut table_results = table_results.into_iter();
        let mut view_results = view_results.into_iter();
        let mut generic_table_results = generic_table_results.into_iter();
        let ordered_results: Vec<AuthorizationDecision> = actions
            .iter()
            .map(|(_ns, action)| match action {
                ActionOnTableOrView::Table(_) => table_results.next().unwrap(),
                ActionOnTableOrView::View(_) => view_results.next().unwrap(),
                ActionOnTableOrView::GenericTable(_) => generic_table_results.next().unwrap(),
            })
            .collect();

        #[cfg(debug_assertions)]
        {
            debug_assert_eq!(
                ordered_results.len(),
                actions.len(),
                "Final result length {} does not match input actions length {}",
                ordered_results.len(),
                actions.len()
            );
        }

        Ok(ordered_results.into())
    }

    /// Requires the action of each tabular. "Can see" (`GetMetadata`) is asked in the same
    /// batch: a caller who cannot see a tabular gets its `AuthZCannotSee*` error, one who can
    /// see it but may not act its `*ActionForbidden` error. The first refused tabular, in the
    /// order of `tabulars`, decides.
    async fn require_tabular_actions<
        AT: TableAction + Into<Self::TableAction> + Send + Sync + Clone,
        AV: super::view::ViewAction + Into<Self::ViewAction> + Send + Sync + Clone,
        AG: super::generic_table::GenericTableAction
            + Into<Self::GenericTableAction>
            + Send
            + Clone
            + Sync,
    >(
        &self,
        metadata: &RequestMetadata,
        warehouse: &ResolvedWarehouse,
        parent_namespaces: &HashMap<NamespaceId, NamespaceWithParent>,
        tabulars: &[(
            &NamespaceWithParent,
            ActionOnTableOrView<
                '_,
                '_,
                impl AuthZTableInfo,
                impl AuthZViewInfo,
                AT,
                AV,
                impl AuthZGenericTableInfo,
                AG,
            >,
        )],
    ) -> Result<(), RequireTabularActionsError> {
        // Two checks per tabular, in the order of `tabulars`: "can see", then its action.
        let checks = tabulars
            .iter()
            .flat_map(|(namespace, tabular)| {
                can_see_then_action(tabular).map(|check| (*namespace, check))
            })
            .collect_vec();
        let decisions = self
            .are_allowed_tabular_actions_vec(metadata, warehouse, parent_namespaces, &checks)
            .await?
            .into_allowed();
        if decisions.len() != checks.len() {
            return Err(
                AuthorizationCountMismatch::new(checks.len(), decisions.len(), "tabular").into(),
            );
        }

        // The grant-read actions double as visibility; see the same arm in
        // require_warehouse_action.
        for ((_namespace, tabular), &[can_see, allowed]) in
            tabulars.iter().zip(decisions.as_chunks::<2>().0)
        {
            match tabular {
                ActionOnTableOrView::Table(table) => {
                    let (warehouse_id, table_id) =
                        (table.info.warehouse_id(), table.info.table_id());
                    if can_see && !allowed {
                        let action = table.action.clone().into();
                        return Err(AuthZTableActionForbidden::new(
                            warehouse_id,
                            table_id,
                            &action,
                        )
                        .into());
                    }
                    let reads_grants = table.action == AT::from(CatalogTableAction::ReadGrants);
                    if !(can_see || (allowed && reads_grants)) {
                        return Err(
                            AuthZCannotSeeTable::new_forbidden(warehouse_id, table_id).into()
                        );
                    }
                }
                ActionOnTableOrView::View(view) => {
                    let (warehouse_id, view_id) = (view.info.warehouse_id(), view.info.view_id());
                    if can_see && !allowed {
                        let action = view.action.clone().into();
                        return Err(
                            AuthZViewActionForbidden::new(warehouse_id, view_id, &action).into(),
                        );
                    }
                    let reads_grants = view.action == AV::from(CatalogViewAction::ReadGrants);
                    if !(can_see || (allowed && reads_grants)) {
                        return Err(AuthZCannotSeeView::new_forbidden(warehouse_id, view_id).into());
                    }
                }
                ActionOnTableOrView::GenericTable(generic_table) => {
                    let warehouse_id = generic_table.info.warehouse_id();
                    let generic_table_id = generic_table.info.generic_table_id();
                    if can_see && !allowed {
                        let action = generic_table.action.clone().into();
                        return Err(AuthZGenericTableActionForbidden::new(
                            warehouse_id,
                            generic_table_id,
                            &action,
                        )
                        .into());
                    }
                    let reads_grants =
                        generic_table.action == AG::from(CatalogGenericTableAction::ReadGrants);
                    if !(can_see || (allowed && reads_grants)) {
                        return Err(AuthZCannotSeeGenericTable::new_forbidden(
                            warehouse_id,
                            generic_table_id,
                        )
                        .into());
                    }
                }
            }
        }

        Ok(())
    }
}

impl<T> AuthZTableOps for T where T: Authorizer {}

pub(crate) async fn fetch_warehouse_namespace_table_by_id<C, A>(
    authorizer: &A,
    warehouse_id: WarehouseId,
    user_provided_table: TableId,
    table_flags: TabularListFlags,
    catalog_state: C::State,
) -> Result<(ArcResolvedWarehouse, NamespaceHierarchy, TableInfo), AuthZError>
where
    C: CatalogStore,
    A: AuthzWarehouseOps + AuthzNamespaceOps,
{
    // For TableId: fetch warehouse and table in parallel first
    let (warehouse_result, table_result) = tokio::join!(
        C::get_active_warehouse_by_id(warehouse_id, catalog_state.clone()),
        C::get_table_info(
            warehouse_id,
            user_provided_table,
            table_flags,
            catalog_state.clone()
        )
    );

    // Validate warehouse and table presence
    let warehouse = authorizer.require_warehouse_presence(warehouse_id, warehouse_result)?;
    let table_info =
        authorizer.require_table_presence(warehouse_id, user_provided_table, table_result)?;

    // Fetch namespace with cache policy to ensure it's at least as fresh as the table
    let namespace_result = C::get_namespace_cache_aware(
        warehouse_id,
        table_info.table_ident().namespace.clone(), // Must fetch via name to ensure consistency. Id is checked later
        CachePolicy::RequireMinimumVersion(*table_info.namespace_version),
        catalog_state.clone(),
    )
    .await;

    let namespace = authorizer.require_namespace_presence(
        warehouse_id,
        table_info.namespace_id,
        namespace_result,
    )?;

    let (warehouse, namespace) = refresh_warehouse_and_namespace_if_needed::<C, _, _>(
        &warehouse,
        namespace,
        &table_info,
        AuthZCannotSeeTable::new_not_found(warehouse_id, user_provided_table),
        authorizer,
        catalog_state,
    )
    .await?;

    Ok((warehouse, namespace, table_info))
}

/// Represents an action to be performed on a table with authorization context.
///
/// The `is_delegated_execution` flag indicates whether this action is being performed
/// as part of a delegated execution (e.g., DEFINER view execution) where the specified
/// user's permissions are used without requiring the caller to have permission inspection rights.
pub struct ActionOnTable<'a, 'u, I: AuthZTableInfo, A> {
    pub info: &'a I,
    pub action: A,
    pub user: Option<&'u UserOrRole>,
    /// If true, skip guard checks (`CanReadAssignments`) and allow delegated execution.
    /// Use for DEFINER views where the view owner's permissions are used directly.
    pub is_delegated_execution: bool,
}

impl<I: AuthZTableInfo, A: Clone> Clone for ActionOnTable<'_, '_, I, A> {
    fn clone(&self) -> Self {
        Self {
            info: self.info,
            action: self.action.clone(),
            user: self.user,
            is_delegated_execution: self.is_delegated_execution,
        }
    }
}

impl<I: AuthZTableInfo, A> std::fmt::Debug for ActionOnTable<'_, '_, I, A> {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("ActionOnTable")
            .field("info", &format!("<{}>", std::any::type_name::<I>()))
            .field("action", &std::any::type_name::<A>())
            .field("user", &self.user)
            .field("is_delegated_execution", &self.is_delegated_execution)
            .finish()
    }
}

/// Represents an action to be performed on a view with authorization context.
///
/// The `is_delegated_execution` flag indicates whether this action is being performed
/// as part of a delegated execution (e.g., DEFINER view execution) where the specified
/// user's permissions are used without requiring the caller to have permission inspection rights.
pub struct ActionOnView<'a, 'u, I: AuthZViewInfo, A> {
    pub info: &'a I,
    pub action: A,
    pub user: Option<&'u UserOrRole>,
    /// If true, skip guard checks (`CanReadAssignments`) and allow delegated execution.
    /// Use for DEFINER views where the view owner's permissions are used directly.
    pub is_delegated_execution: bool,
}

impl<I: AuthZViewInfo, A: Clone> Clone for ActionOnView<'_, '_, I, A> {
    fn clone(&self) -> Self {
        Self {
            info: self.info,
            action: self.action.clone(),
            user: self.user,
            is_delegated_execution: self.is_delegated_execution,
        }
    }
}

impl<I: AuthZViewInfo, A> std::fmt::Debug for ActionOnView<'_, '_, I, A> {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("ActionOnView")
            .field("info", &format!("<{}>", std::any::type_name::<I>()))
            .field("action", &std::any::type_name::<A>())
            .field("user", &self.user)
            .field("is_delegated_execution", &self.is_delegated_execution)
            .finish()
    }
}

/// Represents an action to be performed on a generic table with authorization context.
///
/// The `is_delegated_execution` flag indicates whether this action is being performed
/// as part of a delegated execution (e.g., DEFINER view execution that references this
/// generic table) where the specified user's permissions are used without requiring the
/// caller to have permission inspection rights.
pub struct ActionOnGenericTable<'a, 'u, I: AuthZGenericTableInfo, A> {
    pub info: &'a I,
    pub action: A,
    pub user: Option<&'u UserOrRole>,
    /// If true, skip guard checks (`CanReadAssignments`) and allow delegated execution.
    /// Use for DEFINER views that reference this generic table.
    pub is_delegated_execution: bool,
}

impl<I: AuthZGenericTableInfo, A: Clone> Clone for ActionOnGenericTable<'_, '_, I, A> {
    fn clone(&self) -> Self {
        Self {
            info: self.info,
            action: self.action.clone(),
            user: self.user,
            is_delegated_execution: self.is_delegated_execution,
        }
    }
}

impl<I: AuthZGenericTableInfo, A> std::fmt::Debug for ActionOnGenericTable<'_, '_, I, A> {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("ActionOnGenericTable")
            .field("info", &format!("<{}>", std::any::type_name::<I>()))
            .field("action", &std::any::type_name::<A>())
            .field("user", &self.user)
            .field("is_delegated_execution", &self.is_delegated_execution)
            .finish()
    }
}

/// The two checks that decide one tabular in `require_tabular_actions`: "can see"
/// (`GetMetadata`), then its action.
fn can_see_then_action<'a, 'u, IT, IV, AT, AV, IG, AG>(
    tabular: &ActionOnTableOrView<'a, 'u, IT, IV, AT, AV, IG, AG>,
) -> [ActionOnTableOrView<'a, 'u, IT, IV, AT, AV, IG, AG>; 2]
where
    IT: AuthZTableInfo,
    IV: AuthZViewInfo,
    IG: AuthZGenericTableInfo,
    AT: TableAction,
    AV: super::view::ViewAction,
    AG: super::generic_table::GenericTableAction,
{
    match tabular {
        ActionOnTableOrView::Table(table) => [
            ActionOnTableOrView::Table(ActionOnTable {
                action: CAN_SEE_PERMISSION.into(),
                ..*table
            }),
            ActionOnTableOrView::Table(table.clone()),
        ],
        ActionOnTableOrView::View(view) => [
            ActionOnTableOrView::View(ActionOnView {
                action: VIEW_CAN_SEE_PERMISSION.into(),
                ..*view
            }),
            ActionOnTableOrView::View(view.clone()),
        ],
        ActionOnTableOrView::GenericTable(generic_table) => [
            ActionOnTableOrView::GenericTable(ActionOnGenericTable {
                action: GENERIC_TABLE_CAN_SEE_PERMISSION.into(),
                ..*generic_table
            }),
            ActionOnTableOrView::GenericTable(generic_table.clone()),
        ],
    }
}

#[derive(Debug)]
pub enum ActionOnTableOrView<
    'a,
    'u,
    IT: AuthZTableInfo,
    IV: AuthZViewInfo,
    AT,
    AV,
    IG: AuthZGenericTableInfo,
    AG,
> {
    Table(ActionOnTable<'a, 'u, IT, AT>),
    View(ActionOnView<'a, 'u, IV, AV>),
    GenericTable(ActionOnGenericTable<'a, 'u, IG, AG>),
}
