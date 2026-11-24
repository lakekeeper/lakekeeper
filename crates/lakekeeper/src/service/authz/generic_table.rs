use std::collections::HashMap;

use iceberg_ext::catalog::rest::ErrorModel;

use crate::{
    WarehouseId,
    api::RequestMetadata,
    service::{
        ArcResolvedWarehouse, AuthZGenericTableInfo, CachePolicy, CatalogBackendError,
        CatalogStore, GenericTableId, GenericTableIdentOrId, GenericTabularInfo,
        GetTabularInfoError, InternalParseLocationError, InvalidNamespaceIdentifier,
        NamespaceHierarchy, NamespaceId, NamespaceWithParent, ResolvedWarehouse, SecretStore,
        SerializationError, State, TabularListFlags, TabularNotFound, UnexpectedTabularInResponse,
        authz::{
            ActionOnGenericTable, AuthZError, AuthorizationBackendUnavailable,
            AuthorizationCountMismatch, AuthorizationDecision, AuthorizationInternalError,
            Authorizer, AuthzBadRequest, BackendUnavailableOrCountMismatch,
            CannotInspectPermissions, CatalogGenericTableAction, IsAllowedActionError, MustUse,
            UserOrRole,
            access_check::ActingPrincipal,
            load_chain::decide_load_chain,
            tabular::{
                GenericTableKind, are_allowed_actions_in_batch, are_allowed_tabular_actions,
                require_actions_on_tabular,
            },
        },
        events::{
            AuthorizationFailureReason, AuthorizationFailureSource, context::EntityType,
            delegate_authorization_failure_source,
        },
        requested_objects::{
            AwaitingAuthorization, FoundOrMissing, GenericTableDecisionScope, LoadChain,
            MissingObject, ObjectBatchDecisionScope, resolve_generic_table_by_id,
        },
        storage::StoragePermissions,
    },
};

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
    /// The type of the missing parent, if the generic table itself was not reached.
    failure_entity_type: Option<EntityType>,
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
            failure_entity_type: None,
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

    /// "Not found" for a generic table that is missing, or whose warehouse or namespace is
    /// missing. The record names the missing parent.
    #[must_use]
    pub fn new_missing(missing: MissingObject<GenericTableIdentOrId>) -> Self {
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
impl AuthorizationFailureSource for AuthZCannotSeeGenericTable {
    fn into_error_model(self) -> ErrorModel {
        let AuthZCannotSeeGenericTable {
            warehouse_id,
            generic_table,
            internal_resource_not_found: _,
            is_delegated_execution,
            failure_entity_type: _,
        } = self;
        let mut err = TabularNotFound::new(warehouse_id, generic_table);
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
    /// Decides a load of a generic table through `chain`: the generic table's scope, and the
    /// storage permissions its read and write decisions give. The first refused view of the
    /// chain answers "view not found"; a missing entry, or a generic table the principal
    /// cannot see, answers "not found".
    async fn require_generic_table_load(
        &self,
        metadata: &RequestMetadata,
        chain: AwaitingAuthorization<LoadChain>,
    ) -> Result<(GenericTableDecisionScope, Option<StoragePermissions>), AuthZError> {
        decide_load_chain::<GenericTableKind, Self, GenericTabularInfo>(self, metadata, chain).await
    }

    /// Decides, for the caller, `action` on each of `generic_tables`, all of them in the
    /// warehouse of `batch`, such as the generic tables of a page of a listing: one call of
    /// the authorizer. A generic table whose namespace is not in `batch` is refused.
    async fn are_allowed_generic_table_actions_in_batch<T: AuthZGenericTableInfo>(
        &self,
        metadata: &RequestMetadata,
        batch: &ObjectBatchDecisionScope,
        generic_tables: &[T],
        action: impl Into<Self::GenericTableAction> + Send,
    ) -> Result<MustUse<Vec<bool>>, IsAllowedActionError> {
        let action = action.into();
        let generic_tables: Vec<_> = generic_tables
            .iter()
            .map(|generic_table| (generic_table, action.clone()))
            .collect();
        are_allowed_actions_in_batch::<GenericTableKind, Self, T>(
            self,
            metadata,
            batch,
            &generic_tables,
        )
        .await
        .map(MustUse::from)
    }

    /// Requires `action` on the generic table, and in the same call whether the caller can
    /// see it. A refusal names the generic table as the request named it.
    async fn require_generic_table_action(
        &self,
        metadata: &RequestMetadata,
        generic_table: AwaitingAuthorization<GenericTableDecisionScope>,
        action: impl Into<Self::GenericTableAction> + Send,
    ) -> Result<GenericTableDecisionScope, RequireGenericTableActionError> {
        require_actions_on_tabular::<GenericTableKind, Self, GenericTabularInfo>(
            self,
            metadata,
            generic_table,
            &[action.into()],
        )
        .await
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
        are_allowed_tabular_actions::<GenericTableKind, Self, _>(
            self,
            metadata,
            warehouse,
            parent_namespaces,
            actions,
        )
        .await
        .map(MustUse::from)
    }
}

impl<T> AuthZGenericTableOps for T where T: Authorizer {}

/// The generic table `generic_table_id` with its namespace and warehouse, loaded as
/// [`resolve_generic_table_by_id`] loads them, for a route that decides on them with
/// [`AuthZGenericTableOps::are_allowed_generic_table_actions_vec`].
pub(crate) async fn fetch_warehouse_namespace_generic_table_by_id<A, C, S>(
    state: &State<A, C, S>,
    warehouse_id: WarehouseId,
    generic_table_id: GenericTableId,
    table_flags: TabularListFlags,
) -> Result<(ArcResolvedWarehouse, NamespaceHierarchy, GenericTabularInfo), AuthZError>
where
    A: Authorizer + Clone,
    C: CatalogStore,
    S: SecretStore,
{
    let generic_table = resolve_generic_table_by_id(
        state,
        CachePolicy::Use,
        warehouse_id,
        generic_table_id,
        table_flags,
    )
    .await?;
    match generic_table.open_for_decision() {
        FoundOrMissing::Found(scope) => Ok(scope.into_parts()),
        FoundOrMissing::Missing(missing) => {
            Err(AuthZCannotSeeGenericTable::new_missing(missing).into())
        }
    }
}
