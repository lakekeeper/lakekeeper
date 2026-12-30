#[cfg(debug_assertions)]
use std::collections::HashMap;
use std::sync::Arc;

use iceberg_ext::catalog::rest::ErrorModel;
use lakekeeper_io::s3::S3Location;

#[cfg(debug_assertions)]
use crate::service::{NamespaceId, NamespaceWithParent};
use crate::{
    WarehouseId,
    service::{
        AuthZGenericTableInfo, AuthZTableInfo, AuthZViewInfo, CatalogBackendError,
        CatalogGetNamespaceError, GenericTabularInfo, GetTabularInfoByLocationError,
        GetTabularInfoError, InternalParseLocationError, InvalidNamespaceIdentifier,
        SerializationError, TableIdentOrId, TableInfo, TabularIdentOrId, TabularNotFound,
        TaskNotFoundError, UnexpectedTabularInResponse, ViewInfo, ViewOrTableInfo,
        authz::{
            AskedAction, AuthZError, AuthorizationBackendUnavailable, AuthorizationCountMismatch,
            AuthorizationDecision, AuthorizationInternalError, Authorizer, AuthzBadRequest,
            BackendUnavailableOrCountMismatch, CannotInspectPermissions, CatalogGenericTableAction,
            CatalogTableAction, CatalogViewAction, DecidingRequest, EventAction,
            IsAllowedActionError, MustUse, ReadsGrants, UserOrRole,
            access_check::{ActingPrincipal, DecisionConsistency},
            answer_for_cancelled_task, answer_for_task, behind_gate,
            load_chain::{LoadChainTarget, allowed, decide_load_chain},
            single_answer,
            tabular::{
                ActionsPerKind, GenericTableKind, NamedAsk, TableKind, TabularKind, ViewKind,
                are_allowed_actions_in_batch, are_allowed_actions_on_scope_arr,
                decide_actions_on_scope, decide_on_named_tables, decide_on_named_tabulars,
                decide_on_tabulars_of_tasks, missing_batch_answer, missing_refusal, of_kind,
                open_batch, require_actions_on_tabular, tabular_entity,
            },
            warehouse::{
                AuthzWarehouseOps as _, CAN_SEE_PERMISSION as CAN_USE_WAREHOUSE,
                RequireWarehouseActionError,
            },
        },
        events::{
            AuthorizationFailureReason, AuthorizationFailureSource, context::EntityType,
            delegate_authorization_failure_source,
        },
        requested_objects::{
            AwaitingAuthorization, FoundOrMissing, LoadChain, MissingObject, NamedTabular,
            ObjectBatchDecisionScope, TableDecisionScope, WarehouseDecisionScope,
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
            let expected_parent_ns = this_ns.canonical_ident().clone().parent().unwrap();

            assert!(
                &expected_parent_ns == parent_ns.canonical_ident(),
                "Parent namespace identifier mismatch for namespace ID {}: expected {:?}, found {:?}",
                this_ns.namespace_id(),
                expected_parent_ns,
                parent_ns.canonical_ident()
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
    /// answers "not found". `requested` is the action the request asks for: `GetMetadata`,
    /// `ReadData` or `WriteData`. The record lists the other two by what they are to it.
    async fn require_table_load(
        &self,
        deciding: &DecidingRequest<'_>,
        chain: AwaitingAuthorization<LoadChain>,
        requested: CatalogTableAction,
    ) -> Result<(TableDecisionScope, Option<StoragePermissions>), AuthZError> {
        let requested = requested.into();
        decide_load_chain::<TableKind, Self, TableInfo>(self, deciding, chain, requested).await
    }

    /// Requires `action` on the table, and in the same call whether the caller can see it.
    /// A refusal names the table as the request named it.
    async fn require_table_action(
        &self,
        deciding: &DecidingRequest<'_>,
        table: AwaitingAuthorization<TableDecisionScope>,
        action: impl Into<AskedAction<Self::TableAction>> + Send,
    ) -> Result<TableDecisionScope, RequireTableActionError> {
        require_actions_on_tabular::<TableKind, Self, TableInfo>(
            self,
            deciding,
            table,
            &[action.into()],
        )
        .await
    }

    /// Decides each of `actions` on the table for `for_user`, or for the caller if `None`,
    /// and requires none of them.
    async fn are_allowed_table_actions_arr<
        const N: usize,
        A: Into<AskedAction<Self::TableAction>> + Send,
    >(
        &self,
        deciding: &DecidingRequest<'_>,
        for_user: Option<&UserOrRole>,
        table: &TableDecisionScope,
        actions: [A; N],
    ) -> Result<MustUse<[bool; N]>, IsAllowedActionError> {
        let actions = actions.map(Into::into);
        are_allowed_actions_on_scope_arr::<TableKind, Self, TableInfo, N>(
            self, deciding, table, for_user, actions,
        )
        .await
    }

    /// Decides each of `actions` on the table for `principal`, in order, with the factors
    /// that determined each decision. For tests outside `service`: a request decides for a
    /// principal other than the caller only as part of a load or of a check for another
    /// user.
    #[cfg(feature = "test-utils")]
    async fn are_allowed_table_actions_for_tests<
        A: Into<AskedAction<Self::TableAction>> + Clone + Send + Sync,
    >(
        &self,
        deciding: &DecidingRequest<'_>,
        principal: &ActingPrincipal,
        table: &TableDecisionScope,
        actions: &[A],
    ) -> Result<MustUse<Vec<AuthorizationDecision>>, IsAllowedActionError> {
        let actions: Vec<AskedAction<Self::TableAction>> =
            actions.iter().cloned().map(Into::into).collect();
        decide_actions_on_scope::<TableKind, Self, TableInfo>(
            self, deciding, table, principal, &actions,
        )
        .await
        .map(MustUse::from)
    }

    /// Requires, for each tabular `batch` names, that the caller can see it and may perform
    /// the action of its kind: one call of the authorizer per kind. The first missing or
    /// hidden tabular in request order answers "not found", before any forbidden one.
    async fn require_tabular_actions(
        &self,
        deciding: &DecidingRequest<'_>,
        batch: AwaitingAuthorization<ObjectBatchDecisionScope>,
        table_action: impl Into<AskedAction<Self::TableAction>> + Send,
        view_action: impl Into<AskedAction<Self::ViewAction>> + Send,
        generic_table_action: impl Into<AskedAction<Self::GenericTableAction>> + Send,
    ) -> Result<ObjectBatchDecisionScope, AuthZError> {
        let table = table_action.into();
        let view = view_action.into();
        let generic_table = generic_table_action.into();
        let batch = match batch.open_for_decision() {
            FoundOrMissing::Found(batch) => batch,
            FoundOrMissing::Missing(missing) => {
                return missing_batch(deciding, missing, |_, requested| {
                    Some(
                        of_kind(
                            requested,
                            &table.name_only(),
                            &view.name_only(),
                            &generic_table.name_only(),
                        )
                        .clone(),
                    )
                });
            }
        };
        decide_on_named_tabulars(self, deciding, &batch, &table, &view, &generic_table)
            .await
            .into_result()?;
        Ok(batch)
    }

    /// Requires the action of its kind on the tabular of each of `tasks`, whose tabulars
    /// `batch` names in the order of the tasks: one call of the authorizer per kind. A task
    /// that is missing, or whose tabular is missing or hidden, answers "task not found"; the
    /// first such task in request order answers, before any refused one.
    async fn require_tabular_actions_for_tasks(
        &self,
        deciding: &DecidingRequest<'_>,
        batch: AwaitingAuthorization<ObjectBatchDecisionScope>,
        tasks: Vec<RequestedTask>,
        table_action: impl Into<AskedAction<Self::TableAction>> + Send,
        view_action: impl Into<AskedAction<Self::ViewAction>> + Send,
        generic_table_action: impl Into<AskedAction<Self::GenericTableAction>> + Send,
    ) -> Result<(), AuthZError> {
        let actions = ActionsPerKind {
            table: table_action.into(),
            view: view_action.into(),
            generic_table: generic_table_action.into(),
        };
        decide_on_tabulars_of_tasks(self, deciding, batch, tasks, actions, answer_for_task).await
    }

    /// Requires `Undrop` on the tabular of each of `tasks`, the soft-deletion tasks a request
    /// cancels: a cancel restores the tabular of its task. `batch` names the tabulars in the
    /// order of the tasks: one call of the authorizer per kind. A task whose tabular is
    /// missing or hidden answers that its cancel is forbidden, and does not name the tabular;
    /// the first such task in request order answers, before a tabular the caller may see but
    /// not undrop.
    async fn require_undrop_for_task_cancel(
        &self,
        deciding: &DecidingRequest<'_>,
        batch: AwaitingAuthorization<ObjectBatchDecisionScope>,
        tasks: &[TaskId],
    ) -> Result<(), AuthZError> {
        let actions = ActionsPerKind {
            table: CatalogTableAction::Undrop.into(),
            view: CatalogViewAction::Undrop.into(),
            generic_table: CatalogGenericTableAction::Undrop.into(),
        };
        let tasks = tasks
            .iter()
            .copied()
            .map(RequestedTask::OfTabular)
            .collect();
        decide_on_tabulars_of_tasks(
            self,
            deciding,
            batch,
            tasks,
            actions,
            answer_for_cancelled_task,
        )
        .await
    }

    /// As [`Self::require_tabular_actions`], and asks in the same round whether the caller
    /// can use the warehouse of `batch`: a warehouse the caller cannot use hides every tabular
    /// of the batch.
    async fn require_tabular_actions_in_usable_warehouse(
        &self,
        deciding: &DecidingRequest<'_>,
        batch: AwaitingAuthorization<ObjectBatchDecisionScope>,
        table_action: impl Into<AskedAction<Self::TableAction>> + Send,
        view_action: impl Into<AskedAction<Self::ViewAction>> + Send,
        generic_table_action: impl Into<AskedAction<Self::GenericTableAction>> + Send,
    ) -> Result<ObjectBatchDecisionScope, AuthZError> {
        let table_action = table_action.into();
        let view_action = view_action.into();
        let generic_table_action = generic_table_action.into();
        let batch = match batch.open_for_decision() {
            FoundOrMissing::Found(batch) => batch,
            FoundOrMissing::Missing(missing) => {
                return missing_batch(deciding, missing, |_, requested| {
                    Some(
                        of_kind(
                            requested,
                            &table_action.name_only(),
                            &view_action.name_only(),
                            &generic_table_action.name_only(),
                        )
                        .clone(),
                    )
                });
            }
        };
        let warehouse =
            WarehouseDecisionScope::new(batch.warehouse().clone()).with_tags(batch.tags().clone());
        let requested = batch
            .named_tabulars()
            .iter()
            .map(NamedTabular::requested)
            .collect();
        let hidden_batch =
            MissingObject::below_warehouse(warehouse.warehouse().warehouse_id, requested, true);
        let (use_step, batch_step) = (deciding.required().step(), deciding.step());
        let (can_use, decided) = tokio::join!(
            self.require_warehouse_action(&use_step, warehouse.into(), CAN_USE_WAREHOUSE),
            self.require_tabular_actions(
                &batch_step,
                batch.into(),
                table_action,
                view_action,
                generic_table_action,
            ),
        );
        let gate = can_use.map(drop).map_err(|refusal| match refusal {
            RequireWarehouseActionError::AuthZCannotUseWarehouseId(_) => {
                missing_batch_answer(hidden_batch)
            }
            other => other.into(),
        });
        behind_gate(&batch_step, gate, decided)
    }

    /// Decides, for the caller, `action` on each of `tables`, all of them in the warehouse of
    /// `batch`, such as the tables of a page of a listing: one call of the authorizer. A
    /// table whose namespace is not in `batch`, or is outdated there, is refused.
    async fn are_allowed_table_actions_in_batch<T: AuthZTableInfo>(
        &self,
        deciding: &DecidingRequest<'_>,
        batch: &ObjectBatchDecisionScope,
        tables: &[T],
        action: impl Into<AskedAction<Self::TableAction>> + Send,
    ) -> Result<MustUse<Vec<AuthorizationDecision>>, IsAllowedActionError> {
        let action = action.into();
        let tables: Vec<_> = tables.iter().map(|table| (table, action.clone())).collect();
        are_allowed_actions_in_batch::<TableKind, Self, T>(self, deciding, batch, &tables)
            .await
            .map(MustUse::from)
    }

    /// Decides, for the caller, each action on its table, all of them in the warehouse of
    /// `batch`: one call of the authorizer. A table may appear more than once, each time
    /// with its own action. A table whose namespace is not in `batch`, or is outdated there,
    /// is refused.
    async fn are_allowed_per_table_actions_in_batch<T: AuthZTableInfo>(
        &self,
        deciding: &DecidingRequest<'_>,
        batch: &ObjectBatchDecisionScope,
        tables: &[(&T, AskedAction<Self::TableAction>)],
    ) -> Result<MustUse<Vec<AuthorizationDecision>>, IsAllowedActionError> {
        are_allowed_actions_in_batch::<TableKind, Self, T>(self, deciding, batch, tables)
            .await
            .map(MustUse::from)
    }

    /// Decides, for the caller, the action of its kind on each of `tabulars`, all of them in
    /// the warehouse of `batch`, such as those of a search: one call of the authorizer per
    /// kind. A tabular whose namespace is not in `batch`, or is outdated there, is refused.
    async fn are_allowed_tabular_actions_in_batch(
        &self,
        deciding: &DecidingRequest<'_>,
        batch: &ObjectBatchDecisionScope,
        tabulars: &[ViewOrTableInfo],
        table_action: impl Into<AskedAction<Self::TableAction>> + Send,
        view_action: impl Into<AskedAction<Self::ViewAction>> + Send,
        generic_table_action: impl Into<AskedAction<Self::GenericTableAction>> + Send,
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
                self, deciding, batch, &tables
            ),
            are_allowed_actions_in_batch::<ViewKind, Self, ViewInfo>(self, deciding, batch, &views),
            are_allowed_actions_in_batch::<GenericTableKind, Self, GenericTabularInfo>(
                self,
                deciding,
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
        deciding: &DecidingRequest<'_>,
        batch: AwaitingAuthorization<ObjectBatchDecisionScope>,
        actions: &[CatalogTableAction],
    ) -> Result<ObjectBatchDecisionScope, AuthZError> {
        let names: Vec<_> = actions
            .iter()
            .map(|action| AskedAction::named((), action.action_descriptor()))
            .collect();
        let commits = actions;
        let batch = match batch.open_for_decision() {
            FoundOrMissing::Found(batch) => batch,
            FoundOrMissing::Missing(missing) => {
                return missing_batch(deciding, missing, |position, _| {
                    names.get(position).cloned()
                });
            }
        };
        decide_on_commits(self, deciding, &batch, commits).await?;
        Ok(batch)
    }
}

/// "Not found" for the first tabular of a batch whose warehouse is missing or hidden, with an
/// entry for each tabular the request named. `action` names the action requested on the
/// tabular at a position, `None` if the request gives none for it.
fn missing_batch(
    deciding: &DecidingRequest<'_>,
    missing: MissingObject<Vec<TabularIdentOrId>>,
    action: impl Fn(usize, &TabularIdentOrId) -> Option<AskedAction<()>>,
) -> Result<ObjectBatchDecisionScope, AuthZError> {
    let warehouse_id = missing.warehouse_id();
    for (position, requested) in missing.requested().iter().enumerate() {
        if let Some(action) = action(position, requested) {
            deciding.refused_by_rule(&[action], &tabular_entity(warehouse_id, requested));
        }
    }
    Err(missing_batch_answer(missing))
}

/// Requires `actions[i]` on the table at position `i` of `batch`, and
/// that the caller can see it, in one call of the authorizer. The record names each action as the
/// request states it, without the stored data that the authorizer gets with it.
async fn decide_on_commits<A: Authorizer>(
    authorizer: &A,
    deciding: &DecidingRequest<'_>,
    batch: &ObjectBatchDecisionScope,
    actions: &[CatalogTableAction],
) -> Result<(), AuthZError> {
    let tabulars = batch.named_tabulars();
    if tabulars.len() != actions.len() {
        let mismatch = AuthorizationCountMismatch::new(tabulars.len(), actions.len(), "table");
        return Err(BackendUnavailableOrCountMismatch::from(mismatch).into());
    }
    let mut tables = Vec::with_capacity(actions.len());
    for (position, (named, action)) in tabulars.iter().zip(actions).enumerate() {
        let NamedTabular::Table(tabular) = named else {
            let unexpected = UnexpectedTabularInResponse::new()
                .append_detail("A commit names only tables".to_string());
            return Err(RequireTableActionError::from(unexpected).into());
        };
        let recorded_as = action.action_descriptor();
        let action = match tabular {
            FoundOrMissing::Found(table) => action.clone().on_table(table.tabular()),
            FoundOrMissing::Missing(_) => action.clone(),
        };
        tables.push(NamedAsk {
            position,
            tabular,
            action: AskedAction::named(action.into(), recorded_as),
        });
    }
    decide_on_named_tables(authorizer, deciding, batch, tables)
        .await
        .into_result()
}

impl<T> AuthZTableOps for T where T: Authorizer {}

/// What the caller may do with `table`, which its request has just created: decided as a load
/// of the table decides it, in one call that must see what creating the table wrote to the
/// authorizer, such as the caller's ownership of the table. Returns the storage permissions;
/// with `None`, the caller gets no storage access. A table the caller may not see answers "not
/// found".
pub(crate) async fn access_to_created_table<A: Authorizer>(
    authorizer: &A,
    deciding: &DecidingRequest<'_>,
    table: &TableDecisionScope,
) -> Result<Option<StoragePermissions>, RequireTableActionError> {
    let principal = ActingPrincipal::caller().with_consistency(DecisionConsistency::ReadYourWrites);
    let actions = <TableKind as LoadChainTarget<A, TableInfo>>::actions();
    let decisions = decide_actions_on_scope::<TableKind, A, TableInfo>(
        authorizer,
        &deciding.extra(),
        table,
        &principal,
        &actions,
    )
    .await?;
    let verdicts: Vec<_> = actions
        .into_iter()
        .zip(decisions)
        .map(|(asked, decision)| (asked.action, decision.allowed))
        .collect();
    if allowed(
        &verdicts,
        &<TableKind as TabularKind<A, TableInfo>>::can_see(),
    ) {
        return Ok(<TableKind as LoadChainTarget<A, TableInfo>>::output(
            &verdicts,
        ));
    }
    let warehouse_id = table.warehouse().warehouse_id;
    Err(AuthZCannotSeeTable::new_forbidden(warehouse_id, table.requested().clone()).into())
}

/// Whether the caller may see the tasks of `table`.
pub(crate) async fn may_get_tasks_of_table<A: Authorizer>(
    authorizer: &A,
    deciding: &DecidingRequest<'_>,
    table: &TableDecisionScope,
) -> Result<bool, IsAllowedActionError> {
    let decisions = decide_actions_on_scope::<TableKind, A, TableInfo>(
        authorizer,
        deciding,
        table,
        &ActingPrincipal::caller(),
        &[CatalogTableAction::GetTasks.into()],
    )
    .await;
    single_answer(decisions.map(MustUse::from))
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
