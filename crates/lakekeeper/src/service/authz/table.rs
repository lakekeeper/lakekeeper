#[cfg(debug_assertions)]
use std::collections::HashMap;
use std::sync::Arc;

use iceberg_ext::catalog::rest::ErrorModel;
use lakekeeper_io::s3::S3Location;

#[cfg(feature = "test-utils")]
use crate::service::authz::tabular::decide_actions_on_scope;
#[cfg(debug_assertions)]
use crate::service::{NamespaceId, NamespaceWithParent};
use crate::{
    WarehouseId,
    api::RequestMetadata,
    service::{
        AuthZGenericTableInfo, AuthZTableInfo, AuthZViewInfo, CatalogBackendError,
        CatalogGetNamespaceError, GenericTabularInfo, GetTabularInfoByLocationError,
        GetTabularInfoError, InternalParseLocationError, InvalidNamespaceIdentifier,
        SerializationError, TableIdentOrId, TableInfo, TabularNotFound, TaskNotFoundError,
        UnexpectedTabularInResponse, ViewInfo, ViewOrTableInfo,
        authz::{
            AuthZError, AuthorizationBackendUnavailable, AuthorizationCountMismatch,
            AuthorizationDecision, AuthorizationInternalError, Authorizer, AuthzBadRequest,
            AuthzWarehouseOps, BackendUnavailableOrCountMismatch, CannotInspectPermissions,
            CatalogGenericTableAction, CatalogTableAction, CatalogViewAction,
            CatalogWarehouseAction, IsAllowedActionError, MustUse, ReadsGrants,
            RefusalAnsweredAsNotFound, UserOrRole,
            access_check::ActingPrincipal,
            answer_for_cancelled_task, answer_for_task,
            hiding_rules::Refusal,
            load_chain::{LoadChainTarget, allowed, decide_load_chain},
            tabular::{
                GenericTableKind, NamedAsk, TableKind, ViewKind, answer_in_request_order,
                are_allowed_actions_in_batch, are_allowed_actions_on_scope,
                are_allowed_actions_on_scope_arr, decide_named_tabulars, missing_refusal,
                open_batch, refusal_for_tasks, refusals_on_named_tabulars,
                refusals_on_tabulars_of_tasks, require_actions_on_tabular,
            },
        },
        events::{
            AuthorizationFailureReason, AuthorizationFailureSource, context::EntityType,
            delegate_authorization_failure_source,
        },
        requested_objects::{
            AwaitingAuthorization, FoundOrMissing, LoadChain, MissingObject, NamedTabular,
            ObjectBatchDecisionScope, TableAtLocationDecisionScope, TableDecisionScope,
            WarehouseDecisionScope,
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
        + From<CatalogTableAction>
        + ReadsGrants,
{
    /// Whether this action reads or writes table row data (as opposed to metadata
    /// or catalog operations). The instance-admin bypass
    /// ([`InstanceAdminAuthorizer::has_bypass`]) covers control-plane actions
    /// only; this flag lets the access check exclude data-plane actions from the
    /// bypass, so they still route through the resource authorizer.
    ///
    /// [`InstanceAdminAuthorizer::has_bypass`]: crate::service::authz::instance_admin::InstanceAdminAuthorizer::has_bypass
    fn is_data_plane(&self) -> bool;
}

impl ReadsGrants for CatalogTableAction {
    fn reads_grants(&self) -> bool {
        matches!(self, Self::ReadGrants)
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
    /// The type of the missing parent, if the tabular at the location was not reached.
    failure_entity_type: Option<EntityType>,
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
            failure_entity_type: None,
        }
    }

    /// "No table at the location" for a sign request whose tabular is missing, or whose
    /// warehouse or namespace is missing. The record names the missing parent.
    #[must_use]
    pub fn new_missing(missing: MissingObject<Arc<S3Location>>) -> Self {
        let failure_entity_type = missing.missing_parent();
        let is_not_found = !missing.is_hidden();
        Self {
            failure_entity_type,
            ..Self::new(
                missing.warehouse_id(),
                missing.into_requested(),
                is_not_found,
            )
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
            failure_entity_type: _,
        } = self;
        ErrorModel::bad_request(
            format!(
                "Table does not exist or user does not have permission to view it at location `{table_location}` in warehouse `{warehouse_id}`",
            ),
            "NoSuchTableLocationException",
            None,
        )
    }
    fn failure_entity_type(&self) -> Option<EntityType> {
        self.failure_entity_type
    }
    fn to_failure_reason(&self) -> AuthorizationFailureReason {
        if self.is_not_found {
            AuthorizationFailureReason::ResourceNotFound
        } else {
            AuthorizationFailureReason::CannotSeeResource
        }
    }
}

/// `refusal` of a tabular that a sign request found at `location`, answered like no tabular
/// at the location when the tabular is missing or hidden from the caller, so that the answer
/// does not tell that one is there. The record keeps the reason.
pub(super) fn answer_at_location(
    warehouse_id: WarehouseId,
    location: Arc<S3Location>,
    refusal: AuthZError,
) -> AuthZError {
    match refusal.to_failure_reason() {
        reason @ (AuthorizationFailureReason::ResourceNotFound
        | AuthorizationFailureReason::CannotSeeResource) => {
            let answer = AuthZCannotSeeTableLocation::new_not_found(warehouse_id, location);
            RefusalAnsweredAsNotFound::new(answer, reason, refusal.failure_entity_type()).into()
        }
        _ => refusal,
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

    /// Requires `action` on the table that a sign request found at a location, as
    /// [`Self::require_table_action`] does. A missing table, or one the caller cannot see,
    /// answers like no table at the location; the record keeps the reason.
    async fn require_table_action_at_location(
        &self,
        metadata: &RequestMetadata,
        table: AwaitingAuthorization<TableAtLocationDecisionScope>,
        action: impl Into<Self::TableAction> + Send,
    ) -> Result<TableDecisionScope, AuthZError> {
        let (table, location) = table
            .open_or(AuthZCannotSeeTableLocation::new_missing)?
            .into_parts();
        let warehouse_id = table.warehouse().warehouse_id;
        self.require_table_action(metadata, table.into(), action)
            .await
            .map_err(|refusal| answer_at_location(warehouse_id, location, refusal.into()))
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

    /// Decides each of `actions` on the table for `principal`, in order, with the factors
    /// that determined each decision. For tests outside `service`: a request decides for a
    /// principal other than the caller only as part of a load or of a check for another
    /// user.
    #[cfg(feature = "test-utils")]
    async fn are_allowed_table_actions_for_tests<
        A: Into<Self::TableAction> + Clone + Send + Sync,
    >(
        &self,
        metadata: &RequestMetadata,
        principal: &ActingPrincipal,
        table: &TableDecisionScope,
        actions: &[A],
    ) -> Result<MustUse<Vec<AuthorizationDecision>>, IsAllowedActionError> {
        let actions: Vec<Self::TableAction> = actions.iter().cloned().map(Into::into).collect();
        decide_actions_on_scope::<TableKind, Self, TableInfo, _>(
            self, metadata, table, principal, &actions,
        )
        .await
        .map(MustUse::from)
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
        let batch = open_batch(batch)?;
        let refusals = refusals_on_named_tabulars(
            self,
            metadata,
            &batch,
            &table_action.into(),
            &view_action.into(),
            &generic_table_action.into(),
        )
        .await?;
        answer_in_request_order(batch, refusals)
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
        let decided = refusals_on_tabulars_of_tasks(
            self,
            metadata,
            batch,
            &table_action.into(),
            &view_action.into(),
            &generic_table_action.into(),
        )
        .await?;
        refusal_for_tasks(tasks, decided, answer_for_task).map_or(Ok(()), Err)
    }

    /// Requires `Undrop` on the tabular of each of `tasks`, the soft-deletion tasks a request
    /// cancels: a cancel restores the tabular of its task. `batch` names the tabulars in the
    /// order of the tasks: one call of the authorizer per kind. A task whose tabular is
    /// missing or hidden answers that its cancel is forbidden, and does not name the tabular;
    /// the first such task in request order answers, before a tabular the caller may see but
    /// not undrop.
    async fn require_undrop_for_task_cancel(
        &self,
        metadata: &RequestMetadata,
        batch: AwaitingAuthorization<ObjectBatchDecisionScope>,
        tasks: &[TaskId],
    ) -> Result<(), AuthZError> {
        let decided = refusals_on_tabulars_of_tasks(
            self,
            metadata,
            batch,
            &CatalogTableAction::Undrop.into(),
            &CatalogViewAction::Undrop.into(),
            &CatalogGenericTableAction::Undrop.into(),
        )
        .await?;
        let tasks = tasks
            .iter()
            .copied()
            .map(RequestedTask::OfTabular)
            .collect();
        refusal_for_tasks(tasks, decided, answer_for_cancelled_task).map_or(Ok(()), Err)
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
        let batch = open_batch(batch)?;
        let warehouse =
            WarehouseDecisionScope::new(batch.warehouse().clone()).with_tags(batch.tags().clone());
        let requested = batch
            .named_tabulars()
            .iter()
            .map(NamedTabular::requested)
            .collect();
        let hidden_batch = AwaitingAuthorization::hidden(
            Some(EntityType::Warehouse),
            warehouse.warehouse().warehouse_id,
            requested,
        );
        let (can_use, decided) = tokio::join!(
            self.are_allowed_warehouse_actions_arr(
                metadata,
                None,
                &warehouse,
                [CatalogWarehouseAction::Use],
            ),
            self.require_tabular_actions(
                metadata,
                batch.into(),
                table_action,
                view_action,
                generic_table_action,
            ),
        );
        let [can_use] = can_use?.into_inner();
        if can_use {
            decided
        } else {
            open_batch(hidden_batch)
        }
    }

    /// Decides, for the caller, `action` on each of `tables`, all of them in the warehouse of
    /// `batch`, such as the tables of a page of a listing: one call of the authorizer. A
    /// table whose namespace is not in `batch`, or is outdated there, is refused.
    async fn are_allowed_table_actions_in_batch<T: AuthZTableInfo>(
        &self,
        metadata: &RequestMetadata,
        batch: &ObjectBatchDecisionScope,
        tables: &[T],
        action: impl Into<Self::TableAction> + Send,
    ) -> Result<MustUse<Vec<AuthorizationDecision>>, IsAllowedActionError> {
        let action = action.into();
        let tables: Vec<_> = tables.iter().map(|table| (table, action.clone())).collect();
        are_allowed_actions_in_batch::<TableKind, Self, T>(self, metadata, batch, &tables)
            .await
            .map(MustUse::from)
    }

    /// Decides, for the caller, each action on its table, all of them in the warehouse of
    /// `batch`: one call of the authorizer. A table may appear more than once, each time
    /// with its own action. A table whose namespace is not in `batch`, or is outdated there,
    /// is refused.
    async fn are_allowed_per_table_actions_in_batch<T: AuthZTableInfo>(
        &self,
        metadata: &RequestMetadata,
        batch: &ObjectBatchDecisionScope,
        tables: &[(&T, Self::TableAction)],
    ) -> Result<MustUse<Vec<AuthorizationDecision>>, IsAllowedActionError> {
        are_allowed_actions_in_batch::<TableKind, Self, T>(self, metadata, batch, tables)
            .await
            .map(MustUse::from)
    }

    /// Decides, for the caller, the action of its kind on each of `tabulars`, all of them in
    /// the warehouse of `batch`, such as those of a search: one call of the authorizer per
    /// kind. A tabular whose namespace is not in `batch`, or is outdated there, is refused.
    async fn are_allowed_tabular_actions_in_batch(
        &self,
        metadata: &RequestMetadata,
        batch: &ObjectBatchDecisionScope,
        tabulars: &[ViewOrTableInfo],
        table_action: impl Into<Self::TableAction> + Send,
        view_action: impl Into<Self::ViewAction> + Send,
        generic_table_action: impl Into<Self::GenericTableAction> + Send,
    ) -> Result<MustUse<Vec<AuthorizationDecision>>, IsAllowedActionError> {
        let (table_action, view_action, generic_table_action) = (
            table_action.into(),
            view_action.into(),
            generic_table_action.into(),
        );
        let mut tables = Vec::new();
        let mut views = Vec::new();
        let mut generic_tables = Vec::new();
        for tabular in tabulars {
            match tabular {
                ViewOrTableInfo::Table(info) => tables.push((info, table_action.clone())),
                ViewOrTableInfo::View(info) => views.push((info, view_action.clone())),
                ViewOrTableInfo::GenericTable(info) => {
                    generic_tables.push((info, generic_table_action.clone()));
                }
            }
        }
        let (tables, views, generic_tables) = tokio::try_join!(
            are_allowed_actions_in_batch::<TableKind, Self, TableInfo>(
                self, metadata, batch, &tables
            ),
            are_allowed_actions_in_batch::<ViewKind, Self, ViewInfo>(self, metadata, batch, &views),
            are_allowed_actions_in_batch::<GenericTableKind, Self, GenericTabularInfo>(
                self,
                metadata,
                batch,
                &generic_tables,
            ),
        )?;
        let (mut tables, mut views, mut generic_tables) = (
            tables.into_iter(),
            views.into_iter(),
            generic_tables.into_iter(),
        );
        let decisions: Vec<AuthorizationDecision> = tabulars
            .iter()
            .map(|tabular| {
                let decision = match tabular {
                    ViewOrTableInfo::Table(_) => tables.next(),
                    ViewOrTableInfo::View(_) => views.next(),
                    ViewOrTableInfo::GenericTable(_) => generic_tables.next(),
                };
                decision.unwrap_or_else(AuthorizationDecision::deny)
            })
            .collect();
        Ok(MustUse::from(decisions))
    }

    /// The tabulars `batch` names, for a round whose earlier decision covers every tabular of
    /// its warehouse, such as a permission on all its tasks: the first missing tabular in
    /// request order answers "not found".
    fn require_tabulars_found(
        &self,
        batch: AwaitingAuthorization<ObjectBatchDecisionScope>,
    ) -> Result<ObjectBatchDecisionScope, AuthZError> {
        let batch = open_batch(batch)?;
        match batch.named_tabulars().iter().find_map(missing_refusal) {
            Some(refusal) => Err(refusal),
            None => Ok(batch),
        }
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
        let batch = open_batch(batch)?;
        let named = batch.named_tabulars();
        if named.len() != actions.len() {
            let mismatch = AuthorizationCountMismatch::new(named.len(), actions.len(), "table");
            return Err(BackendUnavailableOrCountMismatch::from(mismatch).into());
        }
        let mut refusals = Vec::new();
        let mut tables = Vec::with_capacity(actions.len());
        for ((position, named), action) in named.iter().enumerate().zip(actions) {
            match named {
                NamedTabular::Table(FoundOrMissing::Found(table)) => {
                    let action = action.clone().on_table(table.tabular()).into();
                    tables.push(NamedAsk::new(position, table, action));
                }
                NamedTabular::Table(FoundOrMissing::Missing(missing)) => {
                    let refusal = AuthZCannotSeeTable::new_missing(missing.clone());
                    refusals.push((position, Refusal::Hides(refusal.into())));
                }
                NamedTabular::View(_) | NamedTabular::GenericTable(_) => {
                    let unexpected = UnexpectedTabularInResponse::new()
                        .append_detail("A commit names only tables".to_string());
                    return Err(RequireTableActionError::from(unexpected).into());
                }
            }
        }
        let tables =
            decide_named_tabulars::<TableKind, Self, TableInfo>(self, metadata, &batch, tables)
                .await?;
        refusals.extend(tables);
        answer_in_request_order(batch, refusals)
    }
}

impl<T> AuthZTableOps for T where T: Authorizer {}

/// What the caller may do with the storage of `table`, which the request has just created:
/// decided as a load of the table decides it. `GetMetadata` decides access, and the load's
/// rule for `ReadData` and `WriteData` decides the credentials.
///
/// # Errors
/// "Not found" for the table when the caller may not see it, or the authorizer's error.
pub(crate) async fn storage_permissions_on_created_table<A: Authorizer>(
    authorizer: &A,
    metadata: &RequestMetadata,
    table: &TableDecisionScope,
) -> Result<Option<StoragePermissions>, RequireTableActionError> {
    let actions = <TableKind as LoadChainTarget<A, TableInfo>>::actions();
    let decisions = are_allowed_actions_on_scope::<TableKind, A, TableInfo, _>(
        authorizer,
        metadata,
        table,
        &ActingPrincipal::caller(),
        &actions,
    )
    .await?;
    let decided: Vec<_> = actions.into_iter().zip(decisions).collect();
    if !allowed(&decided, &CatalogTableAction::GetMetadata.into()) {
        let warehouse_id = table.warehouse().warehouse_id;
        let table_ident = table.tabular().tabular_ident.clone();
        return Err(AuthZCannotSeeTable::new_forbidden(warehouse_id, table_ident).into());
    }
    Ok(<TableKind as LoadChainTarget<A, TableInfo>>::output(
        &decided,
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

/// An action on a table. The call that carries it names the principal it is decided for.
pub struct ActionOnTable<'a, I: AuthZTableInfo, A> {
    pub info: &'a I,
    pub action: A,
}

impl<I: AuthZTableInfo, A: Clone> Clone for ActionOnTable<'_, I, A> {
    fn clone(&self) -> Self {
        Self {
            info: self.info,
            action: self.action.clone(),
        }
    }
}

impl<I: AuthZTableInfo, A> std::fmt::Debug for ActionOnTable<'_, I, A> {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("ActionOnTable")
            .field("info", &format!("<{}>", std::any::type_name::<I>()))
            .field("action", &std::any::type_name::<A>())
            .finish()
    }
}

/// An action on a view. The call that carries it names the principal it is decided for.
pub struct ActionOnView<'a, I: AuthZViewInfo, A> {
    pub info: &'a I,
    pub action: A,
}

impl<I: AuthZViewInfo, A: Clone> Clone for ActionOnView<'_, I, A> {
    fn clone(&self) -> Self {
        Self {
            info: self.info,
            action: self.action.clone(),
        }
    }
}

impl<I: AuthZViewInfo, A> std::fmt::Debug for ActionOnView<'_, I, A> {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("ActionOnView")
            .field("info", &format!("<{}>", std::any::type_name::<I>()))
            .field("action", &std::any::type_name::<A>())
            .finish()
    }
}

/// An action on a generic table. The call that carries it names the principal it is decided
/// for.
pub struct ActionOnGenericTable<'a, I: AuthZGenericTableInfo, A> {
    pub info: &'a I,
    pub action: A,
}

impl<I: AuthZGenericTableInfo, A: Clone> Clone for ActionOnGenericTable<'_, I, A> {
    fn clone(&self) -> Self {
        Self {
            info: self.info,
            action: self.action.clone(),
        }
    }
}

impl<I: AuthZGenericTableInfo, A> std::fmt::Debug for ActionOnGenericTable<'_, I, A> {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("ActionOnGenericTable")
            .field("info", &format!("<{}>", std::any::type_name::<I>()))
            .field("action", &std::any::type_name::<A>())
            .finish()
    }
}

#[cfg(test)]
mod tests {
    use AuthorizationFailureReason::{CannotSeeResource, ResourceNotFound};

    use super::*;
    use crate::service::{UserId, authz::tests::HidingAuthorizer};

    /// A sign request with no table at its location, or with a table below a missing or
    /// unreachable parent, answers like no table at the location. The record keeps the reason
    /// and names the missing parent.
    #[tokio::test]
    async fn test_a_missing_table_at_a_location_answers_like_no_table_there() {
        let caller = RequestMetadata::test_user(UserId::new_unchecked("test", "caller"));
        let warehouse_id = WarehouseId::new_random();
        let location = Arc::new(
            S3Location::try_from_str("s3://bucket/ns/orders/data/a.parquet", false).unwrap(),
        );
        let message = format!(
            "Table does not exist or user does not have permission to view it at location `{location}` in warehouse `{warehouse_id}`"
        );

        // (case, the table, the reason, the missing parent)
        let cases = [
            (
                "no table at the location",
                AwaitingAuthorization::missing(warehouse_id, location.clone()),
                ResourceNotFound,
                None,
            ),
            (
                "the namespace of the table is missing",
                AwaitingAuthorization::missing_parent(
                    EntityType::Namespace,
                    warehouse_id,
                    location.clone(),
                ),
                ResourceNotFound,
                Some(EntityType::Namespace),
            ),
            (
                "the warehouse of the table is out of reach",
                AwaitingAuthorization::hidden(
                    Some(EntityType::Warehouse),
                    warehouse_id,
                    location.clone(),
                ),
                CannotSeeResource,
                Some(EntityType::Warehouse),
            ),
        ];
        for (case, table, reason, missing_parent) in cases {
            let refusal = HidingAuthorizer::new()
                .require_table_action_at_location(&caller, table, CatalogTableAction::ReadData)
                .await
                .unwrap_err();
            assert_eq!(
                (refusal.to_failure_reason(), refusal.failure_entity_type()),
                (reason, missing_parent),
                "{case}"
            );
            let model = refusal.into_error_model();
            assert_eq!(
                (model.code, model.r#type.as_str(), model.message.as_str()),
                (400, "NoSuchTableLocationException", message.as_str()),
                "{case}"
            );
        }
    }
}
