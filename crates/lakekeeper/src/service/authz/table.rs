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
        SerializationError, State, TableId, TableIdentOrId, TableInfo, TabularNotFound,
        TaskNotFoundError, UnexpectedTabularInResponse,
        authz::{
            AuthZCannotSeeGenericTable, AuthZCannotSeeView, AuthZError,
            AuthZGenericTableActionForbidden, AuthZGenericTableOps, AuthZViewActionForbidden,
            AuthZViewOps, AuthorizationBackendUnavailable, AuthorizationCountMismatch,
            AuthorizationDecision, AuthorizationInternalError, Authorizer, AuthzBadRequest,
            BackendUnavailableOrCountMismatch, CannotInspectPermissions, CatalogTableAction,
            IsAllowedActionError, MustUse, UserOrRole,
            access_check::ActingPrincipal,
            load_chain::decide_load_chain,
            tabular::{TableKind, are_allowed_tabular_actions, require_actions_on_tabular},
        },
        catalog_store::{CachePolicy, CatalogStore, TabularListFlags},
        events::{
            AuthorizationFailureReason, AuthorizationFailureSource, context::EntityType,
            delegate_authorization_failure_source,
        },
        requested_objects::{
            AwaitingAuthorization, FoundOrMissing, LoadChain, MissingObject, TableDecisionScope,
            resolve_table_by_id,
        },
        secrets::SecretStore,
        storage::StoragePermissions,
    },
};

const CAN_SEE_PERMISSION: CatalogTableAction = CatalogTableAction::GetMetadata;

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

    /// Whether this action reads the table's grants, which also makes the table visible.
    fn reads_grants(&self) -> bool {
        *self == CatalogTableAction::ReadGrants.into()
    }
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
    /// The type of the missing parent, if the table itself was not reached.
    failure_entity_type: Option<EntityType>,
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
            failure_entity_type: None,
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

    /// "Not found" for a table that is missing, or whose warehouse or namespace is
    /// missing. The record names the missing parent.
    #[must_use]
    pub fn new_missing(missing: MissingObject<TableIdentOrId>) -> Self {
        let failure_entity_type = missing.missing_parent();
        Self {
            failure_entity_type,
            ..Self::new_not_found(missing.warehouse_id(), missing.into_requested())
        }
    }
}

impl AuthorizationFailureSource for AuthZCannotSeeTable {
    fn into_error_model(self) -> ErrorModel {
        let AuthZCannotSeeTable {
            warehouse_id,
            table,
            internal_resource_not_found: _,
            is_delegated_execution,
            failure_entity_type: _,
        } = self;
        let mut err = TabularNotFound::new(warehouse_id, table);
        if is_delegated_execution == Some(true) {
            err = err
                .append_detail("Access denied during delegated execution via DEFINER view chain");
        }
        err.into()
    }
    fn failure_entity_type(&self) -> Option<EntityType> {
        self.failure_entity_type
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
    /// Decides a load of a table through `chain`: the table's scope, and the storage
    /// permissions its read and write decisions give. The first refused view of the chain
    /// answers "view not found"; a missing entry, or a table the principal cannot see,
    /// answers "not found".
    async fn require_table_load(
        &self,
        metadata: &RequestMetadata,
        chain: AwaitingAuthorization<LoadChain>,
    ) -> Result<(TableDecisionScope, Option<StoragePermissions>), AuthZError> {
        decide_load_chain::<TableKind, Self, TableInfo>(self, metadata, chain).await
    }

    /// Requires `action` on the table, and in the same call whether the caller can see it.
    /// A refusal names the table as the request named it.
    async fn require_table_action(
        &self,
        metadata: &RequestMetadata,
        table: AwaitingAuthorization<TableDecisionScope>,
        action: impl Into<Self::TableAction> + Send,
    ) -> Result<TableDecisionScope, RequireTableActionError> {
        require_actions_on_tabular::<TableKind, Self, TableInfo>(
            self,
            metadata,
            table,
            &[action.into()],
        )
        .await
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
        let action = ActionOnTable {
            info: table,
            action: action.into(),
            user: for_user,
            is_delegated_execution: false,
        };
        let decisions = self
            .are_allowed_table_actions_vec(
                metadata,
                warehouse,
                &namespace.parents_by_id(),
                &[(&namespace.namespace, action)],
            )
            .await?
            .into_allowed();
        let [decision] = decisions[..] else {
            unreachable!("a batch of one action has one decision");
        };
        Ok(decision.into())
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
        let actions = actions
            .iter()
            .map(|(namespace, action)| {
                let principal = ActingPrincipal {
                    user: action.user.cloned(),
                    is_delegated_execution: action.is_delegated_execution,
                };
                (
                    *namespace,
                    action.info,
                    action.action.clone().into(),
                    principal,
                )
            })
            .collect();
        are_allowed_tabular_actions::<TableKind, Self, _>(
            self,
            metadata,
            warehouse,
            parent_namespaces,
            actions,
        )
        .await
        .map(MustUse::from)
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
                    let reads_grants = table.action.reads_grants();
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
                    let reads_grants = view.action.reads_grants();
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
                    let reads_grants = generic_table.action.reads_grants();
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

/// The table `table_id` with its namespace and warehouse, loaded as
/// [`resolve_table_by_id`] loads them, for a route that decides on them with
/// [`AuthZTableOps::are_allowed_table_actions_vec`].
pub(crate) async fn fetch_warehouse_namespace_table_by_id<A, C, S>(
    state: &State<A, C, S>,
    warehouse_id: WarehouseId,
    table_id: TableId,
    table_flags: TabularListFlags,
) -> Result<(ArcResolvedWarehouse, NamespaceHierarchy, TableInfo), AuthZError>
where
    A: Authorizer + Clone,
    C: CatalogStore,
    S: SecretStore,
{
    let table =
        resolve_table_by_id(state, CachePolicy::Use, warehouse_id, table_id, table_flags).await?;
    match table.open_for_decision() {
        FoundOrMissing::Found(scope) => Ok(scope.into_parts()),
        FoundOrMissing::Missing(missing) => Err(AuthZCannotSeeTable::new_missing(missing).into()),
    }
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
