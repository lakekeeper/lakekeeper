use std::{collections::HashMap, sync::Arc};

use iceberg_ext::catalog::rest::ErrorModel;
use lakekeeper_io::s3::S3Location;

use crate::{
    WarehouseId,
    api::RequestMetadata,
    service::{
        AuthZGenericTableInfo, AuthZTableInfo, AuthZViewInfo, CatalogBackendError,
        CatalogGetNamespaceError, GetTabularInfoByLocationError, GetTabularInfoError,
        InternalParseLocationError, InvalidNamespaceIdentifier, NamespaceId, NamespaceWithParent,
        SerializationError, TableIdentOrId, TableInfo, TabularNotFound, TaskNotFoundError,
        UnexpectedTabularInResponse, ViewOrTableInfo,
        authz::{
            AuthZError, AuthorizationBackendUnavailable, AuthorizationCountMismatch,
            AuthorizationInternalError, Authorizer, AuthzBadRequest,
            BackendUnavailableOrCountMismatch, CannotInspectPermissions, CatalogTableAction,
            IsAllowedActionError, MustUse, UserOrRole,
            access_check::ActingPrincipal,
            load_chain::decide_load_chain,
            tabular::{
                TableKind, are_allowed_actions_in_batch, are_allowed_actions_on_listed_tabulars,
                are_allowed_actions_on_scope_arr, are_allowed_tabular_actions,
                require_actions_on_named_tabulars,
                require_actions_on_named_tabulars_in_usable_warehouse, require_actions_on_tabular,
                require_actions_on_tasks, require_commits_on_named_tables,
                require_found_named_tabulars,
            },
        },
        events::{
            AuthorizationFailureReason, AuthorizationFailureSource, context::EntityType,
            delegate_authorization_failure_source,
        },
        requested_objects::{
            AwaitingAuthorization, LoadChain, MissingObject, NamespaceDecisionScope,
            ObjectBatchDecisionScope, TableDecisionScope,
        },
        storage::StoragePermissions,
        tasks::TaskId,
    },
};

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
    /// only; this flag lets the access check exclude data-plane actions from the
    /// bypass, so they still route through the resource authorizer.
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
        let resource_not_found = !missing.is_hidden();
        Self {
            failure_entity_type,
            ..Self::new(
                missing.warehouse_id(),
                missing.into_requested(),
                resource_not_found,
            )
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

    /// Decides each of `actions` on the table for `for_user`, or for the caller if `None`,
    /// and requires none of them.
    async fn are_allowed_table_actions_arr<const N: usize, A: Into<Self::TableAction> + Send>(
        &self,
        metadata: &RequestMetadata,
        for_user: Option<&UserOrRole>,
        table: &TableDecisionScope,
        actions: [A; N],
    ) -> Result<MustUse<[bool; N]>, IsAllowedActionError> {
        let actions = actions.map(Into::into);
        are_allowed_actions_on_scope_arr::<TableKind, Self, TableInfo, _, N>(
            self, metadata, table, for_user, actions,
        )
        .await
    }

    /// Requires, for each tabular `batch` names, that the caller can see it and may perform
    /// the action of its kind: one call of the authorizer per kind. The first missing or
    /// hidden tabular in request order answers "not found", before any forbidden one.
    async fn require_tabular_actions(
        &self,
        metadata: &RequestMetadata,
        batch: AwaitingAuthorization<ObjectBatchDecisionScope>,
        table_action: impl Into<Self::TableAction> + Send,
        view_action: impl Into<Self::ViewAction> + Send,
        generic_table_action: impl Into<Self::GenericTableAction> + Send,
    ) -> Result<ObjectBatchDecisionScope, AuthZError> {
        require_actions_on_named_tabulars(
            self,
            metadata,
            batch,
            &table_action.into(),
            &view_action.into(),
            &generic_table_action.into(),
        )
        .await
    }

    /// Requires the action of its kind on the tabular of each of `tasks`, whose tabulars
    /// `batch` names in the order of the tasks: one call of the authorizer per kind. A task
    /// that is missing, or whose tabular is missing or hidden, answers "task not found"; the
    /// first such task in request order answers, before any refused one.
    async fn require_tabular_actions_for_tasks(
        &self,
        metadata: &RequestMetadata,
        batch: AwaitingAuthorization<ObjectBatchDecisionScope>,
        tasks: Vec<RequestedTask>,
        table_action: impl Into<Self::TableAction> + Send,
        view_action: impl Into<Self::ViewAction> + Send,
        generic_table_action: impl Into<Self::GenericTableAction> + Send,
    ) -> Result<(), AuthZError> {
        require_actions_on_tasks(
            self,
            metadata,
            batch,
            tasks,
            &table_action.into(),
            &view_action.into(),
            &generic_table_action.into(),
        )
        .await
    }

    /// As [`Self::require_tabular_actions`], and asks in the same round whether the caller
    /// can use the warehouse of `batch`: a warehouse the caller cannot use hides every tabular
    /// of the batch.
    async fn require_tabular_actions_in_usable_warehouse(
        &self,
        metadata: &RequestMetadata,
        batch: AwaitingAuthorization<ObjectBatchDecisionScope>,
        table_action: impl Into<Self::TableAction> + Send,
        view_action: impl Into<Self::ViewAction> + Send,
        generic_table_action: impl Into<Self::GenericTableAction> + Send,
    ) -> Result<ObjectBatchDecisionScope, AuthZError> {
        require_actions_on_named_tabulars_in_usable_warehouse(
            self,
            metadata,
            batch,
            &table_action.into(),
            &view_action.into(),
            &generic_table_action.into(),
        )
        .await
    }

    /// Decides, for the caller, `action` on each of `tables`, all of them in the warehouse of
    /// `batch`, such as the tables of a page of a listing: one call of the authorizer. A
    /// table whose namespace is not in `batch` is refused.
    async fn are_allowed_table_actions_in_batch<T: AuthZTableInfo>(
        &self,
        metadata: &RequestMetadata,
        batch: &ObjectBatchDecisionScope,
        tables: &[T],
        action: impl Into<Self::TableAction> + Send,
    ) -> Result<MustUse<Vec<bool>>, IsAllowedActionError> {
        let action = action.into();
        let tables: Vec<_> = tables.iter().map(|table| (table, action.clone())).collect();
        are_allowed_actions_in_batch::<TableKind, Self, T>(self, metadata, batch, &tables)
            .await
            .map(MustUse::from)
    }

    /// Decides, for the caller, the action of its kind on each of `tabulars`, all of them in
    /// the warehouse of `batch`, such as those of a search: one call of the authorizer per
    /// kind. A tabular whose namespace is not in `batch` is refused.
    async fn are_allowed_tabular_actions_in_batch(
        &self,
        metadata: &RequestMetadata,
        batch: &ObjectBatchDecisionScope,
        tabulars: &[ViewOrTableInfo],
        table_action: impl Into<Self::TableAction> + Send,
        view_action: impl Into<Self::ViewAction> + Send,
        generic_table_action: impl Into<Self::GenericTableAction> + Send,
    ) -> Result<MustUse<Vec<bool>>, IsAllowedActionError> {
        are_allowed_actions_on_listed_tabulars(
            self,
            metadata,
            batch,
            tabulars,
            &table_action.into(),
            &view_action.into(),
            &generic_table_action.into(),
        )
        .await
        .map(MustUse::from)
    }

    /// The tabulars `batch` names, for a round whose earlier decision covers every tabular of
    /// its warehouse, such as a permission on all its tasks: the first missing tabular in
    /// request order answers "not found".
    fn require_tabulars_found(
        &self,
        batch: AwaitingAuthorization<ObjectBatchDecisionScope>,
    ) -> Result<ObjectBatchDecisionScope, AuthZError> {
        require_found_named_tabulars(batch)
    }

    /// Requires, for each table of a commit that `batch` names, `actions[i]` on the table at
    /// position `i`, and that the caller can see it, in one call of the authorizer. The
    /// first missing or hidden table in request order answers "not found", before any
    /// forbidden one.
    async fn require_table_commits(
        &self,
        metadata: &RequestMetadata,
        batch: AwaitingAuthorization<ObjectBatchDecisionScope>,
        actions: &[CatalogTableAction],
    ) -> Result<ObjectBatchDecisionScope, AuthZError> {
        require_commits_on_named_tables(self, metadata, batch, actions).await
    }
}

impl<T> AuthZTableOps for T where T: Authorizer {}

/// What the caller may do with the storage of `table`, which the request has just created in
/// the namespace of `namespace`. As on a load, `GetMetadata` decides access, and `ReadData`
/// and `WriteData` decide the credentials.
///
/// # Errors
/// "Not found" for the table when the caller may not see it, or the authorizer's error.
pub(crate) async fn storage_permissions_on_created_table<A: Authorizer>(
    authorizer: &A,
    metadata: &RequestMetadata,
    namespace: &NamespaceDecisionScope,
    table: &TableInfo,
) -> Result<Option<StoragePermissions>, RequireTableActionError> {
    let on_table = |action: CatalogTableAction| {
        let principal = ActingPrincipal::caller();
        (
            &namespace.namespace().namespace,
            table,
            action.into(),
            principal,
        )
    };
    let decisions = are_allowed_tabular_actions::<TableKind, A, TableInfo>(
        authorizer,
        metadata,
        namespace.warehouse(),
        &namespace.parent_namespaces(),
        vec![
            on_table(CatalogTableAction::GetMetadata),
            on_table(CatalogTableAction::ReadData),
            on_table(CatalogTableAction::WriteData),
        ],
        namespace.tags(),
    )
    .await?;
    let [can_get_metadata, can_read, can_write] = &decisions[..] else {
        unreachable!("a batch of three actions has three decisions");
    };
    if !can_get_metadata.allowed {
        let warehouse_id = namespace.warehouse().warehouse_id;
        return Err(
            AuthZCannotSeeTable::new_forbidden(warehouse_id, table.tabular_ident.clone()).into(),
        );
    }
    Ok(StoragePermissions::from_data_privileges(
        can_read.allowed,
        can_write.allowed,
    ))
}

/// A task a request names, by what decides on it.
#[derive(Debug)]
pub enum RequestedTask {
    /// The task does not exist in the warehouse.
    Missing(TaskId),
    /// A task of a table, view or generic table: the next tabular of the batch.
    OfTabular(TaskId),
    /// A task the caller may see but not act on, with its refusal, such as a task of the
    /// warehouse itself that only a permission on the warehouse covers.
    Refused(AuthZError),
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
