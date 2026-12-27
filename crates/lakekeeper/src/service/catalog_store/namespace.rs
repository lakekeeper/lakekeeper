use std::{
    collections::{HashMap, HashSet},
    sync::Arc,
};

use http::StatusCode;
use iceberg::NamespaceIdent;
use iceberg_ext::catalog::rest::{CreateNamespaceRequest, ErrorModel};
use lakekeeper_io::Location;

use crate::{
    WarehouseId,
    api::iceberg::v1::{PaginatedMapping, PaginationQuery, namespace::NamespaceDropFlags},
    service::{
        CachePolicy, CatalogBackendError, CatalogStore, CommittedReads, InternalParseLocationError,
        InvalidPaginationToken, ListNamespacesQuery, NamespaceDeletionBatchId, NamespaceId,
        SerializationError, StateOrTransaction, StateOrTransactionEnum, TableIdent, TabularId,
        Transaction, WarehouseIdNotFound, WriteTransaction,
        cache_invalidation::{CacheDomain, CacheKey},
        define_transparent_error, define_version_newtype,
        events::impl_authorization_failure_source,
        impl_error_stack_methods, impl_from_with_detail,
        namespace_cache::{
            namespace_cache_get_by_id, namespace_cache_get_by_ident,
            namespace_cache_insert_multiple, namespace_id_get_or_load, namespace_ident_get_or_load,
        },
        storage::storage_layout::NamespaceNameContext,
        tasks::TaskId,
    },
};

define_version_newtype!(NamespaceVersion);

#[derive(Debug, PartialEq, Clone)]
pub struct Namespace {
    pub namespace_ident: NamespaceIdent,
    pub protected: bool,
    pub namespace_id: NamespaceId,
    pub warehouse_id: WarehouseId,
    pub properties: Option<std::collections::HashMap<String, String>>,
    pub created_at: chrono::DateTime<chrono::Utc>,
    pub updated_at: Option<chrono::DateTime<chrono::Utc>>,
    pub version: NamespaceVersion,
}

#[derive(Debug, PartialEq, Clone)]
pub struct NamespaceWithParent {
    /// Canonical (stored) namespace data. Always in the case that was used at creation time.
    pub namespace: Arc<Namespace>,
    pub parent: Option<(NamespaceId, NamespaceVersion)>,
    /// User-requested namespace ident for this row. When a caller looks up a namespace
    /// by name (e.g. `foo.bar`), the DB matches case-insensitively (via ICU collation)
    /// but the response should carry the caller's case. This field stores the caller's
    /// case for the leaf AND for any parent levels that were derived from the request.
    ///
    /// When `None`, `requested_namespace_ident()` returns the canonical case. Caches always
    /// store canonical (this field is stripped before insert) so that ID-based lookups
    /// return deterministic case independent of which earlier caller populated the cache.
    pub requested_ident: Option<NamespaceIdent>,
}
impl NamespaceWithParent {
    #[cfg(feature = "test-utils")]
    #[must_use]
    pub fn test_default(namespace_id: NamespaceId, warehouse_id: WarehouseId) -> Self {
        Self {
            namespace: Arc::new(Namespace {
                namespace_ident: iceberg::NamespaceIdent::new("test".to_string()),
                namespace_id,
                warehouse_id,
                protected: false,
                properties: None,
                created_at: chrono::Utc::now(),
                updated_at: Some(chrono::Utc::now()),
                version: 0.into(),
            }),
            parent: None,
            requested_ident: None,
        }
    }
}

pub trait AuthZNamespaceInfo: Send + Sync {
    fn namespace(&self) -> &Namespace;
    fn namespace_id(&self) -> NamespaceId {
        self.namespace().namespace_id
    }
    fn parent(&self) -> Option<(NamespaceId, NamespaceVersion)>;
    fn warehouse_id(&self) -> WarehouseId {
        self.namespace().warehouse_id
    }
}
impl AuthZNamespaceInfo for NamespaceWithParent {
    fn namespace(&self) -> &Namespace {
        &self.namespace
    }
    fn parent(&self) -> Option<(NamespaceId, NamespaceVersion)> {
        self.parent
    }
}

impl NamespaceWithParent {
    #[must_use]
    pub fn namespace_id(&self) -> NamespaceId {
        self.namespace.namespace_id
    }

    /// The ident as the request named it, for answers back to the caller. A request that
    /// names the namespace by id gets it as stored. An authorizer decides on
    /// [`Self::canonical_ident`].
    #[must_use]
    pub fn requested_namespace_ident(&self) -> &NamespaceIdent {
        self.requested_ident
            .as_ref()
            .unwrap_or(&self.namespace.namespace_ident)
    }

    /// Returns the canonical (stored, creation-time) ident, ignoring any user-requested override.
    #[must_use]
    pub fn canonical_ident(&self) -> &NamespaceIdent {
        &self.namespace.namespace_ident
    }

    /// Returns a copy with `requested_ident` set to `ident`. Used to overlay the caller's
    /// case on a canonical entry fetched from the cache.
    #[must_use]
    pub fn with_requested_ident(&self, ident: NamespaceIdent) -> Self {
        Self {
            namespace: self.namespace.clone(),
            parent: self.parent,
            requested_ident: if ident == self.namespace.namespace_ident {
                None
            } else {
                Some(ident)
            },
        }
    }

    #[must_use]
    pub fn warehouse_id(&self) -> WarehouseId {
        self.namespace.warehouse_id
    }

    #[must_use]
    pub fn is_protected(&self) -> bool {
        self.namespace.protected
    }

    #[must_use]
    pub fn properties(&self) -> Option<&HashMap<String, String>> {
        self.namespace.properties.as_ref()
    }

    #[must_use]
    pub fn version(&self) -> NamespaceVersion {
        self.namespace.version
    }

    #[must_use]
    pub fn parent_namespaces_id(&self) -> Option<NamespaceId> {
        self.parent.as_ref().map(|(id, _)| *id)
    }

    #[must_use]
    pub fn updated_at(&self) -> Option<chrono::DateTime<chrono::Utc>> {
        self.namespace.updated_at
    }

    #[must_use]
    pub fn created_at(&self) -> chrono::DateTime<chrono::Utc> {
        self.namespace.created_at
    }

    #[must_use]
    pub fn is_root(&self) -> bool {
        self.parent.is_none()
    }
}

/// Which namespace rows a lookup or list sees.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum NamespaceRowScope {
    /// Live rows only; a soft-deleted namespace is invisible.
    Live,
    /// Live and soft-deleted rows.
    LiveOrDeleted,
    /// Soft-deleted rows only.
    DeletedOnly,
}

impl NamespaceRowScope {
    /// Whether the scope sees soft-deleted rows.
    #[must_use]
    pub fn includes_deleted(self) -> bool {
        matches!(self, Self::LiveOrDeleted | Self::DeletedOnly)
    }

    /// Whether the scope sees only soft-deleted rows.
    #[must_use]
    pub fn only_deleted(self) -> bool {
        matches!(self, Self::DeletedOnly)
    }
}

/// The state of a namespace deletion batch.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum NamespaceDeletionBatchState {
    Pending,
    Expiring,
}

/// The row owning one namespace soft-deletion batch.
#[derive(Debug, Clone, PartialEq)]
pub struct NamespaceDeletionBatch {
    pub batch_id: NamespaceDeletionBatchId,
    pub warehouse_id: WarehouseId,
    pub root_namespace_id: NamespaceId,
    pub root_parent_namespace_id: Option<NamespaceId>,
    pub deleted_at: chrono::DateTime<chrono::Utc>,
    pub expires_at: chrono::DateTime<chrono::Utc>,
    pub purge: bool,
    pub state: NamespaceDeletionBatchState,
    pub task_id: Option<TaskId>,
}

/// The outcome of trying to claim an expired namespace deletion batch for expiry.
#[derive(Debug, Clone, PartialEq)]
pub enum NamespaceBatchClaim {
    Claimed(NamespaceDeletionBatch),
    AlreadyExpiring,
    NotDue,
    Gone,
}

/// The rows an expiry claim of a namespace deletion batch must tear down.
#[derive(Debug, Clone, PartialEq)]
pub struct NamespaceExpiryTargets {
    pub batch: NamespaceDeletionBatch,
    pub namespace_ids: Vec<NamespaceId>,
    pub batch_tabular_ids: Vec<TabularId>,
    pub swept_tabular_ids: Vec<TabularId>,
}

/// A tabular whose data must be purged after its namespace batch expires.
#[derive(Debug, Clone, PartialEq)]
pub struct NamespacePurgeJob {
    pub tabular_id: TabularId,
    pub warehouse_id: WarehouseId,
    pub ident: TableIdent,
    pub location: Location,
}

/// The result of finalizing the expiry of one namespace deletion batch.
#[derive(Debug, Clone, PartialEq)]
pub struct NamespaceExpiryOutcome {
    pub finalized: bool,
    pub namespace_locations: Vec<(NamespaceId, Location)>,
    pub purge_jobs: Vec<NamespacePurgeJob>,
}

/// A soft-deleted namespace with the batch data that describes its recovery window.
#[derive(Debug, Clone)]
pub struct DeletedNamespace {
    pub namespace: Namespace,
    pub batch_id: NamespaceDeletionBatchId,
    pub root_namespace_id: NamespaceId,
    pub deleted_at: chrono::DateTime<chrono::Utc>,
    pub expires_at: chrono::DateTime<chrono::Utc>,
}

/// One namespace row in the deletion-aware reconcile snapshot.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct NamespaceReconcileRow {
    pub namespace_id: NamespaceId,
    pub ident: NamespaceIdent,
    pub parent: Option<NamespaceId>,
    pub deleted: bool,
}

#[derive(Debug, Clone, PartialEq)]
pub struct NamespaceHierarchy {
    /// The target namespace (leaf in the hierarchy)
    pub namespace: NamespaceWithParent,
    /// Parent namespaces ordered from immediate parent to root.
    /// Empty if this namespace is a root namespace (i.e., directly in the warehouse).
    /// Root namespace = a namespace that is directly contained in the warehouse with no parent.
    pub parents: Vec<NamespaceWithParent>,
}

impl NamespaceHierarchy {
    /// The ids of the namespace and of each of its parents up to the root, nearest first.
    pub fn namespace_ids(&self) -> impl Iterator<Item = NamespaceId> + '_ {
        std::iter::once(&self.namespace)
            .chain(&self.parents)
            .map(NamespaceWithParent::namespace_id)
    }

    /// Get the immediate parent namespace, if any.
    /// Returns None if this is a root namespace (directly in the warehouse).
    #[must_use]
    pub fn parent(&self) -> Option<&NamespaceWithParent> {
        self.parents.first()
    }

    /// Get the root namespace (furthest ancestor in the hierarchy).
    /// A root namespace is one that is directly contained in the warehouse.
    /// If this namespace is itself a root namespace, returns itself.
    #[must_use]
    pub fn root(&self) -> &NamespaceWithParent {
        self.parents.last().unwrap_or(&self.namespace)
    }

    /// Check if this is a root namespace (directly in the warehouse, no parents)
    #[must_use]
    pub fn is_root(&self) -> bool {
        self.parents.is_empty()
    }

    /// Get the depth in the hierarchy.
    /// - 0 = root namespace (directly in warehouse)
    /// - 1 = one level deep
    /// - 2 = two levels deep, etc.
    #[must_use]
    pub fn depth(&self) -> usize {
        self.parents.len()
    }

    /// The parents of the namespace, keyed by id, as the authorizer's `*_impl` methods take
    /// them.
    #[must_use]
    pub fn parents_by_id(&self) -> HashMap<NamespaceId, NamespaceWithParent> {
        self.parents
            .iter()
            .map(|parent| (parent.namespace_id(), parent.clone()))
            .collect()
    }

    /// The ident of the namespace as the request named it, for answers back to the caller. A
    /// request that names the namespace by id gets it as stored. An authorizer decides on
    /// [`Self::canonical_ident`].
    #[must_use]
    pub fn requested_namespace_ident(&self) -> &NamespaceIdent {
        self.namespace.requested_namespace_ident()
    }

    /// Returns the canonical (stored) ident, ignoring any user-requested case overlay.
    ///
    /// Use this one whenever the ident is compared against something else:
    /// [`Self::requested_namespace_ident`] carries the case of whichever request produced
    /// this hierarchy.
    #[must_use]
    pub fn canonical_ident(&self) -> &NamespaceIdent {
        self.namespace.canonical_ident()
    }

    /// Returns a copy of this hierarchy with the user's requested case applied to
    /// the leaf and every parent level. Each level gets a prefix of `user_ident`
    /// corresponding to its depth.
    ///
    /// Used when the hierarchy came from the cache (which always stores canonical
    /// case) but we want to return the caller's case. The DB path already sets
    /// `requested_ident` correctly, so this is a no-op for DB-sourced hierarchies
    /// when `user_ident` matches what was passed to the SQL.
    #[must_use]
    pub fn with_user_ident(mut self, user_ident: &NamespaceIdent) -> Self {
        let parts = user_ident.as_ref();
        // Leaf depth equals full length of user_ident.
        if parts.len() == self.namespace.namespace.namespace_ident.len() {
            self.namespace = self.namespace.with_requested_ident(user_ident.clone());
        }
        // Each parent is one level shallower than its child. self.parents[0] is
        // the direct parent of the leaf, self.parents[1] is the grandparent, etc.
        for (i, parent) in self.parents.iter_mut().enumerate() {
            let depth = parts.len().saturating_sub(i + 1);
            if depth == 0 || depth != parent.namespace.namespace_ident.len() {
                // Depth mismatch: don't substitute (shouldn't normally happen).
                continue;
            }
            if let Ok(prefix_ident) = NamespaceIdent::from_vec(parts[..depth].to_vec()) {
                *parent = parent.with_requested_ident(prefix_ident);
            }
        }
        self
    }

    #[must_use]
    pub fn namespace_id(&self) -> NamespaceId {
        self.namespace.namespace_id()
    }

    #[must_use]
    pub fn warehouse_id(&self) -> WarehouseId {
        self.namespace.warehouse_id()
    }

    #[must_use]
    pub fn is_protected(&self) -> bool {
        self.namespace.is_protected()
    }

    #[must_use]
    pub fn properties(&self) -> Option<&HashMap<String, String>> {
        self.namespace.properties()
    }

    #[must_use]
    pub fn version(&self) -> NamespaceVersion {
        self.namespace.version()
    }

    #[must_use]
    pub fn updated_at(&self) -> Option<chrono::DateTime<chrono::Utc>> {
        self.namespace.updated_at()
    }

    #[cfg(feature = "test-utils")]
    #[must_use]
    pub fn new_with_id(warehouse_id: WarehouseId, namespace_id: NamespaceId) -> Self {
        Self {
            namespace: NamespaceWithParent {
                namespace: Arc::new(Namespace {
                    namespace_ident: NamespaceIdent::new(format!("ns-{namespace_id}")),
                    protected: false,
                    namespace_id,
                    warehouse_id,
                    properties: None,
                    created_at: chrono::Utc::now(),
                    updated_at: None,
                    version: 0.into(),
                }),
                parent: None,
                requested_ident: None,
            },
            parents: Vec::new(),
        }
    }
}

impl TryFrom<&NamespaceWithParent> for NamespaceNameContext {
    type Error = ErrorModel;

    fn try_from(value: &NamespaceWithParent) -> Result<Self, Self::Error> {
        Ok(Self {
            // The stored name, so that a location does not depend on how a request spelled it.
            name: value
                .canonical_ident()
                .last()
                .ok_or_else(|| {
                    ErrorModel::internal("Namespace must have a name", "NamespaceNameMissing", None)
                })?
                .clone(),
            uuid: value.namespace_id().into(),
        })
    }
}

#[derive(Debug)]
pub struct CatalogListNamespacesResponse {
    pub parent_namespaces: HashMap<NamespaceId, NamespaceWithParent>,
    pub namespaces: PaginatedMapping<NamespaceId, NamespaceWithParent>,
}

#[derive(Debug)]
pub struct NamespaceDropInfo {
    pub child_namespaces: Vec<NamespaceId>,
    /// Tables, views and generic tables dropped with the namespace, soft-deleted ones included;
    /// staged tables are dropped but not listed.
    pub child_tables: Vec<DroppedTabular>,
    pub open_tasks: Vec<TaskId>,
    /// Locations of the dropped namespace and its dropped children, in no particular order.
    pub namespace_locations: Vec<(NamespaceId, Location)>,
}

/// The result of a hard or force namespace drop.
#[derive(Debug)]
pub struct NamespaceDropOutcome {
    pub info: NamespaceDropInfo,
    /// Namespace expiration tasks of the deletion batches hard-deleted with the subtree.
    pub namespace_batch_tasks: Vec<TaskId>,
}

/// The deletion batch a soft namespace drop created and the rows it placed in it.
#[derive(Debug)]
pub struct SoftDropNamespaceInfo {
    pub batch_id: NamespaceDeletionBatchId,
    pub root: NamespaceWithParent,
    pub root_parent_namespace_id: Option<NamespaceId>,
    pub deleted_at: chrono::DateTime<chrono::Utc>,
    pub expires_at: chrono::DateTime<chrono::Utc>,
    pub namespaces: Vec<NamespaceWithParent>,
    pub tabular_count: u64,
}

/// A namespace deletion batch restored by an undrop.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct UndroppedNamespaceBatch {
    pub batch_id: NamespaceDeletionBatchId,
    pub root_namespace_id: NamespaceId,
    pub root_namespace: NamespaceIdent,
}

/// Outcome of a namespace undrop.
#[derive(Debug)]
pub struct UndropNamespacesInfo {
    pub restored_batches: Vec<UndroppedNamespaceBatch>,
    pub restored_namespaces: Vec<NamespaceWithParent>,
    pub live_targets: Vec<NamespaceId>,
}

/// A table, view or generic table dropped with its namespace.
#[derive(Debug)]
pub struct DroppedTabular {
    pub tabular_id: TabularId,
    pub location: Location,
    pub ident: TableIdent,
    pub state: DroppedTabularState,
}

/// Whether a tabular dropped with its namespace was soft-deleted before.
#[derive(Debug)]
pub enum DroppedTabularState {
    Active,
    /// `task_data` is the payload of its soft-deletion task, read from the task log once the task
    /// has ended; `None` once task-log retention removed it.
    SoftDeleted {
        task_data: Option<serde_json::Value>,
    },
}

macro_rules! define_simple_namespace_err {
    ($error_name:ident, $error_message:literal) => {
        #[derive(thiserror::Error, Debug, PartialEq)]
        #[error($error_message)]
        pub struct $error_name {
            pub warehouse_id: $crate::WarehouseId,
            pub namespace: NamespaceIdentOrId,
            pub stack: Vec<String>,
        }

        impl $error_name {
            #[must_use]
            pub fn new(
                warehouse_id: $crate::WarehouseId,
                namespace: impl Into<NamespaceIdentOrId>,
            ) -> Self {
                Self {
                    warehouse_id,
                    namespace: namespace.into(),
                    stack: Vec::new(),
                }
            }
        }

        impl_error_stack_methods!($error_name);
    };
}

// --------------------------- GENERAL ERROR ---------------------------
#[derive(thiserror::Error, Debug)]
#[error("Error serializing properties of namespace {namespace}: {source}")]
pub struct NamespacePropertiesSerializationError {
    warehouse_id: WarehouseId,
    namespace: NamespaceIdentOrId,
    source: serde_json::Error,
    stack: Vec<String>,
}
impl NamespacePropertiesSerializationError {
    #[must_use]
    pub fn new(
        warehouse_id: WarehouseId,
        namespace: impl Into<NamespaceIdentOrId>,
        source: serde_json::Error,
    ) -> Self {
        Self {
            warehouse_id,
            namespace: namespace.into(),
            source,
            stack: Vec::new(),
        }
    }
}
impl_error_stack_methods!(NamespacePropertiesSerializationError);
impl From<NamespacePropertiesSerializationError> for ErrorModel {
    fn from(err: NamespacePropertiesSerializationError) -> Self {
        let message = err.to_string();
        let NamespacePropertiesSerializationError { stack, source, .. } = err;

        ErrorModel::builder()
            .r#type("NamespacePropertiesSerializationError")
            .code(StatusCode::INTERNAL_SERVER_ERROR.as_u16())
            .message(message)
            .stack(stack)
            .source(Some(Box::new(source)))
            .build()
    }
}

#[derive(thiserror::Error, Debug)]
#[error("Encountered invalid namespace identifier in warehouse {warehouse_id}: {found}")]
pub struct InvalidNamespaceIdentifier {
    warehouse_id: WarehouseId,
    namespace_id: Option<NamespaceId>,
    found: String,
    stack: Vec<String>,
}
impl InvalidNamespaceIdentifier {
    #[must_use]
    pub fn new(warehouse_id: WarehouseId, found: impl Into<String>) -> Self {
        Self {
            warehouse_id,
            namespace_id: None,
            found: found.into(),
            stack: Vec::new(),
        }
    }

    #[must_use]
    pub fn with_id(mut self, namespace_id: NamespaceId) -> Self {
        self.namespace_id = Some(namespace_id);
        self
    }
}
impl_error_stack_methods!(InvalidNamespaceIdentifier);
impl_authorization_failure_source!(InvalidNamespaceIdentifier => InternalCatalogError);
impl From<InvalidNamespaceIdentifier> for ErrorModel {
    fn from(err: InvalidNamespaceIdentifier) -> Self {
        let message = err.to_string();
        let InvalidNamespaceIdentifier { stack, .. } = err;

        ErrorModel::builder()
            .r#type("InvalidNamespaceIdentifier")
            .code(StatusCode::INTERNAL_SERVER_ERROR.as_u16())
            .message(message)
            .stack(stack)
            .build()
    }
}

#[derive(Debug, Clone, PartialEq, Eq, derive_more::From)]
pub enum NamespaceIdentOrId {
    Id(NamespaceId),
    Name(NamespaceIdent),
}
impl std::fmt::Display for NamespaceIdentOrId {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            NamespaceIdentOrId::Id(id) => write!(f, "id '{id}'"),
            NamespaceIdentOrId::Name(name) => write!(f, "name '{name}'"),
        }
    }
}
impl From<&NamespaceIdent> for NamespaceIdentOrId {
    fn from(value: &NamespaceIdent) -> Self {
        value.clone().into()
    }
}

define_simple_namespace_err!(
    NamespaceNotFound,
    "Namespace with {namespace} does not exist in warehouse '{warehouse_id}'"
);
impl From<NamespaceNotFound> for ErrorModel {
    fn from(err: NamespaceNotFound) -> Self {
        ErrorModel::builder()
            .r#type("NoSuchNamespaceException")
            .code(StatusCode::NOT_FOUND.as_u16())
            .message(err.to_string())
            .stack(err.stack)
            .build()
    }
}
impl_authorization_failure_source!(NamespaceNotFound => ResourceNotFound);

// --------------------------- GET ERROR ---------------------------
define_transparent_error! {
    pub enum CatalogGetNamespaceError,
    stack_message: "Error getting namespace in catalog",
    variants: [
        CatalogBackendError,
        InvalidNamespaceIdentifier,
        SerializationError,
    ]
}

// --------------------------- List Error ---------------------------
define_transparent_error! {
    pub enum CatalogListNamespaceError,
    stack_message: "Error listing namespaces in catalog",
    variants: [
        CatalogBackendError,
        InvalidNamespaceIdentifier,
        InvalidPaginationToken,
    ]
}

// --------------------------- List Deleted Namespaces Error ---------------------------
define_transparent_error! {
    pub enum ListDeletedNamespacesError,
    stack_message: "Error listing deleted namespaces in catalog",
    variants: [
        CatalogBackendError,
        InvalidNamespaceIdentifier,
        InvalidPaginationToken,
    ]
}

impl From<ListDeletedNamespacesError> for CatalogListNamespaceError {
    fn from(err: ListDeletedNamespacesError) -> Self {
        match err {
            ListDeletedNamespacesError::CatalogBackendError(e) => Self::from(e),
            ListDeletedNamespacesError::InvalidNamespaceIdentifier(e) => Self::from(e),
            ListDeletedNamespacesError::InvalidPaginationToken(e) => Self::from(e),
        }
    }
}

// --------------------------- Create Error ---------------------------
define_transparent_error! {
    pub enum CatalogCreateNamespaceError,
    stack_message: "Error creating Namespace in catalog",
    variants: [
        NamespaceNotFound, // for parent namespace check
        CatalogBackendError,
        NamespacePropertiesSerializationError,
        NamespaceAlreadyExists,
        WarehouseIdNotFound,
        InvalidNamespaceIdentifier
    ]
}

#[derive(thiserror::Error, Debug, PartialEq)]
#[error("Namespace name '{namespace}' already exist in warehouse '{warehouse_id}'")]
pub struct NamespaceAlreadyExists {
    pub warehouse_id: WarehouseId,
    pub namespace: NamespaceIdent,
    pub stack: Vec<String>,
}
impl NamespaceAlreadyExists {
    #[must_use]
    pub fn new(warehouse_id: WarehouseId, namespace: NamespaceIdent) -> Self {
        Self {
            warehouse_id,
            namespace,
            stack: Vec::new(),
        }
    }
}
impl_error_stack_methods!(NamespaceAlreadyExists);

impl From<NamespaceAlreadyExists> for ErrorModel {
    fn from(err: NamespaceAlreadyExists) -> Self {
        ErrorModel::builder()
            .r#type("AlreadyExistsException")
            .code(StatusCode::CONFLICT.as_u16())
            .message(err.to_string())
            .stack(err.stack)
            .build()
    }
}

// --------------------------- Drop Error ---------------------------
define_transparent_error! {
    pub enum CatalogNamespaceDropError,
    stack_message: "Error dropping Namespace in catalog",
    variants: [
        CatalogBackendError,
        NamespaceNotFound,
        InvalidNamespaceIdentifier,
        NamespaceProtected,
        NamespaceNotEmpty,
        ChildNamespaceProtected,
        ChildTabularProtected,
        NamespaceHasRunningTabularExpirations,
        NamespaceBusy,
        InternalParseLocationError
    ]
}

define_simple_namespace_err!(
    NamespaceProtected,
    "Namespace with {namespace} is protected and force flag not set."
);

impl From<NamespaceProtected> for ErrorModel {
    fn from(err: NamespaceProtected) -> Self {
        ErrorModel::builder()
            .r#type("NamespaceProtected")
            .code(StatusCode::CONFLICT.as_u16())
            .message(err.to_string())
            .stack(err.stack)
            .build()
    }
}

define_simple_namespace_err!(
    ChildNamespaceProtected,
    "Namespace with {namespace} has protected child namespaces and force flag was not specified."
);

impl From<ChildNamespaceProtected> for ErrorModel {
    fn from(err: ChildNamespaceProtected) -> Self {
        ErrorModel::builder()
            .r#type("ChildNamespaceProtected")
            .code(StatusCode::CONFLICT.as_u16())
            .message(err.to_string())
            .stack(err.stack)
            .build()
    }
}

define_simple_namespace_err!(
    ChildTabularProtected,
    "Namespace with {namespace} has protected child tables or views and force flag was not specified."
);

impl From<ChildTabularProtected> for ErrorModel {
    fn from(err: ChildTabularProtected) -> Self {
        ErrorModel::builder()
            .r#type("ChildTabularProtected")
            .code(StatusCode::CONFLICT.as_u16())
            .message(err.to_string())
            .stack(err.stack)
            .build()
    }
}

define_simple_namespace_err!(
    NamespaceNotEmpty,
    "Namespace with {namespace} is not empty."
);

impl From<NamespaceNotEmpty> for ErrorModel {
    fn from(err: NamespaceNotEmpty) -> Self {
        ErrorModel::builder()
            .r#type("NamespaceNotEmptyException")
            .code(StatusCode::CONFLICT.as_u16())
            .message(err.to_string())
            .stack(err.stack)
            .build()
    }
}

// A 503 as for `NamespaceBusy`: the expiration ends by itself, and clients retry a 503.
define_simple_namespace_err!(
    NamespaceHasRunningTabularExpirations,
    "Namespace with {namespace} contains a dropped table, view or generic table whose soft-deletion expiration is running. Retry in a few minutes."
);

impl From<NamespaceHasRunningTabularExpirations> for ErrorModel {
    fn from(err: NamespaceHasRunningTabularExpirations) -> Self {
        ErrorModel::builder()
            .r#type("NamespaceHasRunningTabularExpirations")
            .code(StatusCode::SERVICE_UNAVAILABLE.as_u16())
            .message(err.to_string())
            .stack(err.stack)
            .build()
    }
}

// A 503: clients read any 409 on a namespace drop as "not empty" and never retry it, but they
// retry a 503 on a DELETE.
define_simple_namespace_err!(
    NamespaceBusy,
    "Namespace with {namespace} or its content is busy with other changes. Retry the drop in a few seconds."
);

impl From<NamespaceBusy> for ErrorModel {
    fn from(err: NamespaceBusy) -> Self {
        ErrorModel::builder()
            .r#type("NamespaceBusy")
            .code(StatusCode::SERVICE_UNAVAILABLE.as_u16())
            .message(err.to_string())
            .stack(err.stack)
            .build()
    }
}

define_simple_namespace_err!(NamespaceExpired, "Namespace with {namespace} has expired.");

impl From<NamespaceExpired> for ErrorModel {
    fn from(err: NamespaceExpired) -> Self {
        ErrorModel::builder()
            .r#type("NamespaceExpired")
            .code(StatusCode::CONFLICT.as_u16())
            .message(err.to_string())
            .stack(err.stack)
            .build()
    }
}

define_simple_namespace_err!(
    NamespaceNameTaken,
    "Namespace with {namespace} cannot be restored because its name is taken."
);

impl From<NamespaceNameTaken> for ErrorModel {
    fn from(err: NamespaceNameTaken) -> Self {
        ErrorModel::builder()
            .r#type("NamespaceNameTaken")
            .code(StatusCode::CONFLICT.as_u16())
            .message(err.to_string())
            .stack(err.stack)
            .build()
    }
}

define_simple_namespace_err!(
    NamespaceAncestorNotLive,
    "Namespace with {namespace} cannot be restored because its ancestor is not live."
);

impl From<NamespaceAncestorNotLive> for ErrorModel {
    fn from(err: NamespaceAncestorNotLive) -> Self {
        ErrorModel::builder()
            .r#type("NamespaceAncestorNotLive")
            .code(StatusCode::CONFLICT.as_u16())
            .message(err.to_string())
            .stack(err.stack)
            .build()
    }
}

/// Failure of an atomic namespace undrop.
#[derive(thiserror::Error, Debug)]
pub enum UndropNamespacesError {
    #[error(transparent)]
    CatalogBackendError(CatalogBackendError),
    #[error(transparent)]
    Missing(NamespaceNotFound),
    #[error(transparent)]
    Expired(NamespaceExpired),
    #[error(transparent)]
    NameTaken(NamespaceNameTaken),
    #[error(transparent)]
    AncestorNotLive(NamespaceAncestorNotLive),
    #[error(transparent)]
    Busy(NamespaceBusy),
    #[error(transparent)]
    InvalidNamespaceIdentifier(InvalidNamespaceIdentifier),
}

impl UndropNamespacesError {
    #[must_use]
    pub fn append_detail(mut self, detail: impl Into<String>) -> Self {
        let detail = detail.into();
        match &mut self {
            Self::CatalogBackendError(e) => e.append_detail_mut(detail),
            Self::Missing(e) => e.append_detail_mut(detail),
            Self::Expired(e) => e.append_detail_mut(detail),
            Self::NameTaken(e) => e.append_detail_mut(detail),
            Self::AncestorNotLive(e) => e.append_detail_mut(detail),
            Self::Busy(e) => e.append_detail_mut(detail),
            Self::InvalidNamespaceIdentifier(e) => e.append_detail_mut(detail),
        }
        self
    }
}

impl From<CatalogBackendError> for UndropNamespacesError {
    fn from(e: CatalogBackendError) -> Self {
        Self::CatalogBackendError(e)
    }
}
impl From<NamespaceNotFound> for UndropNamespacesError {
    fn from(e: NamespaceNotFound) -> Self {
        Self::Missing(e)
    }
}
impl From<NamespaceExpired> for UndropNamespacesError {
    fn from(e: NamespaceExpired) -> Self {
        Self::Expired(e)
    }
}
impl From<NamespaceNameTaken> for UndropNamespacesError {
    fn from(e: NamespaceNameTaken) -> Self {
        Self::NameTaken(e)
    }
}
impl From<NamespaceAncestorNotLive> for UndropNamespacesError {
    fn from(e: NamespaceAncestorNotLive) -> Self {
        Self::AncestorNotLive(e)
    }
}
impl From<NamespaceBusy> for UndropNamespacesError {
    fn from(e: NamespaceBusy) -> Self {
        Self::Busy(e)
    }
}
impl From<InvalidNamespaceIdentifier> for UndropNamespacesError {
    fn from(e: InvalidNamespaceIdentifier) -> Self {
        Self::InvalidNamespaceIdentifier(e)
    }
}

impl From<UndropNamespacesError> for ErrorModel {
    fn from(err: UndropNamespacesError) -> Self {
        match err {
            UndropNamespacesError::CatalogBackendError(e) => e.into(),
            UndropNamespacesError::Missing(e) => e.into(),
            UndropNamespacesError::Expired(e) => e.into(),
            UndropNamespacesError::NameTaken(e) => e.into(),
            UndropNamespacesError::AncestorNotLive(e) => e.into(),
            UndropNamespacesError::Busy(e) => e.into(),
            UndropNamespacesError::InvalidNamespaceIdentifier(e) => e.into(),
        }
    }
}

impl From<UndropNamespacesError> for iceberg_ext::catalog::rest::IcebergErrorResponse {
    fn from(err: UndropNamespacesError) -> Self {
        ErrorModel::from(err).into()
    }
}

// --------------------------- Update Properties Error ---------------------------
define_transparent_error! {
    pub enum CatalogUpdateNamespacePropertiesError,
    stack_message: "Error updating Namespace properties in catalog",
    variants: [
        CatalogBackendError,
        NamespacePropertiesSerializationError,
        NamespaceNotFound,
        InvalidNamespaceIdentifier,
    ]
}

// --------------------------- Set Namespace Protected Error ---------------------------
define_transparent_error! {
    pub enum CatalogSetNamespaceProtectedError,
    stack_message: "Error setting Namespace protection in catalog",
    variants: [
        CatalogBackendError,
        NamespaceNotFound,
        InvalidNamespaceIdentifier,
    ]
}

/// Outcome of a [`CatalogStore::update_namespace_properties_impl`] call.
#[derive(Debug, Clone, PartialEq)]
pub struct UpdatedNamespaceProperties {
    /// The namespace as it is after the update.
    pub namespace: NamespaceWithParent,
    /// The stored properties this update replaced, `None` if there were none.
    pub previous_properties: Option<HashMap<String, String>>,
}

/// Outcome of a [`CatalogStore::move_namespace_impl`] call.
///
/// Carries the pre-move identity alongside the new state: the namespace cache has to evict
/// the *old* ident (it stays resolvable otherwise), and the authorizer has to delete the
/// hierarchy tuples pointing at the *old* parent.
#[derive(Debug, Clone, PartialEq)]
pub struct MovedNamespace {
    /// The namespace as it is after the move.
    pub namespace: NamespaceWithParent,
    /// Canonical path the namespace had before the move.
    pub previous_ident: NamespaceIdent,
    /// Parent before the move. `None` if the namespace was top-level.
    pub previous_parent: Option<NamespaceId>,
}

impl MovedNamespace {
    /// Whether the request did not change anything.
    ///
    /// Callers may use this to skip emitting events and rewriting authorization tuples:
    /// there is nothing to announce and nothing to re-parent.
    #[must_use]
    pub fn is_noop(&self) -> bool {
        self.previous_ident == *self.namespace.canonical_ident()
    }

    /// Whether the namespace changed parent, as opposed to being renamed in place.
    #[must_use]
    pub fn changed_parent(&self) -> bool {
        self.previous_parent != self.namespace.parent_namespaces_id()
    }
}

// --------------------------- Move Error ---------------------------
define_transparent_error! {
    pub enum CatalogMoveNamespaceError,
    stack_message: "Error moving Namespace in catalog",
    variants: [
        CatalogBackendError,
        // Either the namespace being moved, or the parent of the destination.
        NamespaceNotFound,
        InvalidNamespaceIdentifier,
        NamespaceProtected,
        NamespaceHasChildren,
        NamespaceAlreadyExists,
        NamespaceCannotMoveIntoSelf,
    ]
}

define_simple_namespace_err!(
    NamespaceHasChildren,
    "Namespace {namespace} has child namespaces. Moving a namespace with children is not supported."
);

impl From<NamespaceHasChildren> for ErrorModel {
    fn from(err: NamespaceHasChildren) -> Self {
        ErrorModel::builder()
            .r#type("NamespaceHasChildren")
            .code(StatusCode::CONFLICT.as_u16())
            .message(err.to_string())
            .stack(err.stack)
            .build()
    }
}

define_simple_namespace_err!(
    NamespaceCannotMoveIntoSelf,
    "Namespace {namespace} cannot be moved into itself."
);

impl From<NamespaceCannotMoveIntoSelf> for ErrorModel {
    fn from(err: NamespaceCannotMoveIntoSelf) -> Self {
        ErrorModel::builder()
            .r#type("NamespaceCannotMoveIntoSelf")
            .code(StatusCode::BAD_REQUEST.as_u16())
            .message(err.to_string())
            .stack(err.stack)
            .build()
    }
}

/// Input must contain full parent chain up to root namespace.
/// Builds the full `NamespaceHierarchy` by following parent IDs using the provided lookup map.
/// Starts from the namespace with the longest ident (deepest in hierarchy).
fn build_namespace_hierarchy_from_vec(
    namespaces: &[NamespaceWithParent],
) -> Option<NamespaceHierarchy> {
    if namespaces.is_empty() {
        return None;
    }

    let parent_lookup = namespaces
        .iter()
        .map(|ns| (ns.namespace_id(), ns.clone()))
        .collect();

    // namespace with longest ident
    let target_namespace = namespaces
        .iter()
        .max_by_key(|ns| ns.canonical_ident().len())?;
    Some(build_namespace_hierarchy(target_namespace, &parent_lookup))
}

/// Builds the hierarchy of `leaf_id` from loaded rows, stopping when a parent is absent. A
/// deleted namespace's root may have an absent parent, so the chain need not reach the
/// warehouse root.
pub(crate) fn build_namespace_hierarchy_for_id(
    namespaces: &HashMap<NamespaceId, NamespaceWithParent>,
    leaf_id: NamespaceId,
) -> Option<NamespaceHierarchy> {
    let leaf = namespaces.get(&leaf_id)?.clone();
    let mut parents = Vec::new();
    let mut seen = HashSet::from([leaf_id]);
    let mut current_parent_id = leaf.parent_namespaces_id();
    while let Some(parent_id) = current_parent_id {
        let Some(parent) = namespaces.get(&parent_id) else {
            break;
        };
        if !seen.insert(parent_id) {
            break;
        }
        parents.push(parent.clone());
        current_parent_id = parent.parent_namespaces_id();
    }
    Some(NamespaceHierarchy {
        namespace: leaf,
        parents,
    })
}

/// Serve a single namespace from cache, applying the caller's case for by-name
/// lookups. The cache stores canonical case; by-name responses overlay the
/// caller's ident so they reflect the request, not whatever case a previous caller
/// used. Returns `None` on a cache miss.
async fn namespace_lookup_cached(
    warehouse_id: WarehouseId,
    namespace: &NamespaceIdentOrId,
) -> Option<NamespaceHierarchy> {
    let cached = match namespace {
        NamespaceIdentOrId::Id(namespace_id) => cached_by_id_in(warehouse_id, *namespace_id).await,
        NamespaceIdentOrId::Name(namespace_ident) => {
            namespace_cache_get_by_ident(namespace_ident, warehouse_id).await
        }
    }?;
    Some(match namespace {
        NamespaceIdentOrId::Name(user_ident) => cached.with_user_ident(user_ident),
        NamespaceIdentOrId::Id(_) => cached,
    })
}

/// The cached namespace `namespace_id` with its parents, if it is in the warehouse
/// `warehouse_id`. The cache is keyed by id alone, so a namespace of another warehouse is a
/// miss: the store's read, which is scoped to the warehouse, answers for it.
async fn cached_by_id_in(
    warehouse_id: WarehouseId,
    namespace_id: NamespaceId,
) -> Option<NamespaceHierarchy> {
    namespace_cache_get_by_id(namespace_id)
        .await
        .filter(|cached| cached.warehouse_id() == warehouse_id)
}

/// Build a `NamespaceHierarchy` from a `NamespaceWithParent` and a lookup map of parent namespaces.
/// This follows the parent chain using `parent_namespaces_id` to look up parents.
/// Returns None if a required parent cannot be found (logs warning in that case).
pub(crate) fn build_namespace_hierarchy(
    namespace: &NamespaceWithParent,
    parent_lookup: &HashMap<NamespaceId, NamespaceWithParent>,
) -> NamespaceHierarchy {
    let mut parents = Vec::new();
    let mut current_parent_id = namespace.parent_namespaces_id();

    while let Some(parent_id) = current_parent_id {
        // Find the parent in the lookup map
        if let Some(parent_ns) = parent_lookup.get(&parent_id) {
            parents.push((*parent_ns).clone());
            current_parent_id = parent_ns.parent_namespaces_id();
        } else {
            // Parent not found - log warning and abort hierarchy build
            #[cfg(debug_assertions)]
            {
                debug_assert!(
                    false,
                    "Parent namespace with id {parent_id} not found in parent_namespaces for namespace {}",
                    namespace.namespace_id()
                );
            }
            tracing::warn!(
                "Parent namespace with id {parent_id} not found in parent_namespaces for namespace {}. Aborting hierarchy build.",
                namespace.namespace_id()
            );
            break;
        }
    }

    let hierarchy = NamespaceHierarchy {
        namespace: namespace.clone(),
        parents,
    };

    #[cfg(debug_assertions)]
    {
        debug_assert!(
            hierarchy.root().canonical_ident().len() == 1,
            "Root namespace should have ident length 1, got {} as root for namespace {}",
            hierarchy.root().canonical_ident(),
            namespace.canonical_ident()
        );
    }

    hierarchy
}

/// Helper function to fetch namespace from database and convert to hierarchy
async fn fetch_namespace<'a, S: CatalogStore, SOT>(
    warehouse_id: WarehouseId,
    namespace: NamespaceIdentOrId,
    state_or_transaction: &mut SOT,
) -> Result<Vec<NamespaceWithParent>, CatalogGetNamespaceError>
where
    SOT: StateOrTransaction<S::State, <S::Transaction as Transaction<S::State>>::Transaction<'a>>,
{
    match namespace {
        NamespaceIdentOrId::Id(namespace_id) => {
            S::get_namespaces_by_id_impl(warehouse_id, &[namespace_id], state_or_transaction).await
        }
        NamespaceIdentOrId::Name(ref namespace_ident) => {
            S::get_namespaces_by_ident_impl(warehouse_id, &[namespace_ident], state_or_transaction)
                .await
        }
    }
}

/// Helper function to check for version conflicts between cached and DB namespaces
/// Returns true if conflicts are detected and a full refetch is needed
fn check_namespace_version_conflicts(
    namespaces_from_cache: &HashMap<NamespaceId, NamespaceWithParent>,
    db_namespaces: &[NamespaceWithParent],
    warehouse_id: WarehouseId,
) -> bool {
    for db_namespace in db_namespaces {
        if let Some(ns_cached) = namespaces_from_cache.get(&db_namespace.namespace_id()) {
            // Check if namespace ident matches
            if db_namespace.canonical_ident() != ns_cached.canonical_ident() {
                tracing::debug!(
                    "Cached Namespace ident mismatch for namespace ID {} in warehouse {warehouse_id}: cached='{}', db='{}'. Refetching all namespaces.",
                    db_namespace.namespace_id(),
                    ns_cached.canonical_ident(),
                    db_namespace.canonical_ident()
                );
                return true;
            }

            // Check if DB version >= cached version
            if db_namespace.version() < ns_cached.version() {
                tracing::debug!(
                    "Cached Namespace version is newer than DB for namespace {} in warehouse {warehouse_id}: cached={:?}, db={:?}. Refetching all namespaces.",
                    db_namespace.canonical_ident(),
                    ns_cached.version(),
                    db_namespace.version()
                );
                return true;
            }
        }
    }
    false
}

/// Helper to add a namespace hierarchy to the cache map
fn add_hierarchy_to_cache_map(
    hierarchy: NamespaceHierarchy,
    cache_map: &mut HashMap<NamespaceId, NamespaceWithParent>,
) {
    cache_map.insert(hierarchy.namespace_id(), hierarchy.namespace);
    hierarchy.parents.into_iter().for_each(|parent_ns| {
        cache_map.insert(parent_ns.namespace_id(), parent_ns);
    });
}

/// Namespaces with their parents, by id, and the id that each requested name found.
#[derive(Debug, Clone, Default)]
pub struct FoundNamespaces {
    /// The namespaces found and their parents, by id. A namespace that several names found
    /// carries one of them as its requested ident.
    pub namespaces: HashMap<NamespaceId, NamespaceWithParent>,
    /// The id of the namespace that each name found. A name that found no namespace is absent.
    pub ids: HashMap<NamespaceIdent, NamespaceId>,
}

impl FoundNamespaces {
    /// The namespace `namespace` names, if it was found.
    #[must_use]
    pub(crate) fn get(&self, namespace: &NamespaceIdentOrId) -> Option<&NamespaceWithParent> {
        match namespace {
            NamespaceIdentOrId::Id(id) => self.namespaces.get(id),
            NamespaceIdentOrId::Name(name) => {
                self.ids.get(name).and_then(|id| self.namespaces.get(id))
            }
        }
    }

    /// Adds `namespace`, in the place of the copy held of it. If the stored path did not
    /// change, `namespace` keeps the requested name of the copy it replaces. If it did, the
    /// names that found the namespace find nothing.
    pub(crate) fn insert(&mut self, namespace: NamespaceWithParent) {
        let namespace_id = namespace.namespace_id();
        let namespace = match self.namespaces.get(&namespace_id) {
            Some(earlier) if earlier.canonical_ident() == namespace.canonical_ident() => {
                namespace.with_requested_ident(earlier.requested_namespace_ident().clone())
            }
            Some(_) => {
                self.ids.retain(|_, found| *found != namespace_id);
                namespace
            }
            None => namespace,
        };
        self.namespaces.insert(namespace_id, namespace);
    }

    /// Adds `other` with [`Self::insert`]. Of two copies of one namespace, the newer one stays:
    /// two reads can see a namespace at different versions, and a cached parent can be older.
    pub(crate) fn merge_keeping_newer(&mut self, other: HashMap<NamespaceId, NamespaceWithParent>) {
        for namespace in other.into_values() {
            let is_older = self
                .namespaces
                .get(&namespace.namespace_id())
                .is_some_and(|held| held.version() > namespace.version());
            if !is_older {
                self.insert(namespace);
            }
        }
    }
}

/// Adds `found` to `namespaces`. A namespace that `key_of` gives one of `keys` for is added to
/// `ids` under that key.
fn add_found<K: Eq + std::hash::Hash>(
    found: impl IntoIterator<Item = NamespaceWithParent>,
    keys: &HashSet<K>,
    key_of: impl Fn(&NamespaceWithParent) -> K,
    namespaces: &mut HashMap<NamespaceId, NamespaceWithParent>,
    ids: &mut HashMap<K, NamespaceId>,
) {
    for namespace in found {
        let key = key_of(&namespace);
        if keys.contains(&key) {
            ids.insert(key, namespace.namespace_id());
        }
        namespaces.insert(namespace.namespace_id(), namespace);
    }
}

/// Generic helper to get namespaces with caching, conflict detection, and optional refetch.
///
/// `apply_user_case_on_cache_hit` overlays the caller's case onto a cache-hit hierarchy
/// using the lookup key. For by-ident lookups it applies the caller's case; for by-id
/// lookups it is the identity function (no case to apply). This keeps cache semantics
/// consistent with the DB path (which sets `requested_ident` via the SQL COALESCE).
///
/// Returns the namespaces found and their parents, by id, and the id that each key found.
/// A cache hit is found under its key. `key_of` gives the key that a namespace read from the
/// store answers to; the store returns a namespace once for each key that found it, so every
/// key keeps its id.
async fn get_namespaces_with_cache<'a, SOT, S, K, F, Apply>(
    warehouse_id: WarehouseId,
    keys: &[K],
    get_from_cache: impl Fn(&K) -> F,
    fetch_from_db: impl for<'b> Fn(
        WarehouseId,
        Vec<K>,
        &'b mut SOT,
    ) -> std::pin::Pin<
        Box<
            dyn std::future::Future<
                    Output = Result<Vec<NamespaceWithParent>, CatalogGetNamespaceError>,
                > + Send
                + 'b,
        >,
    >,
    apply_user_case_on_cache_hit: Apply,
    key_of: impl Fn(&NamespaceWithParent) -> K,
    state_or_transaction: &mut SOT,
) -> Result<
    (
        HashMap<NamespaceId, NamespaceWithParent>,
        HashMap<K, NamespaceId>,
    ),
    CatalogGetNamespaceError,
>
where
    S: CatalogStore,
    K: Clone + Eq + std::hash::Hash,
    F: std::future::Future<Output = Option<NamespaceHierarchy>>,
    Apply: Fn(&K, NamespaceHierarchy) -> NamespaceHierarchy,
    SOT: StateOrTransaction<S::State, <S::Transaction as Transaction<S::State>>::Transaction<'a>>,
{
    let update_cache = state_or_transaction.reads_committed_only();

    // Step 1: Deduplicate and get from cache
    let keys = keys.iter().cloned().collect::<HashSet<_>>();

    let mut namespaces_from_cache = HashMap::new();
    let mut ids = HashMap::new();
    let mut missing_keys = Vec::new();

    for key in &keys {
        match get_from_cache(key).await {
            Some(hierarchy) => {
                // Overlay caller's case onto the canonical cache entry.
                let hierarchy = apply_user_case_on_cache_hit(key, hierarchy);
                ids.insert(key.clone(), hierarchy.namespace_id());
                add_hierarchy_to_cache_map(hierarchy, &mut namespaces_from_cache);
            }
            None => missing_keys.push(key.clone()),
        }
    }

    // Step 2: Fetch missing from DB & Update Cache
    let db_namespaces = if missing_keys.is_empty() {
        Vec::new()
    } else {
        let fetched = fetch_from_db(warehouse_id, missing_keys, state_or_transaction).await?;
        if update_cache {
            namespace_cache_insert_multiple(fetched.clone()).await;
        }
        fetched
    };

    // Step 3: Check for conflicts between cache and DB versions
    let version_conflicts =
        check_namespace_version_conflicts(&namespaces_from_cache, &db_namespaces, warehouse_id);

    // Step 4: If conflicts detected, refetch everything from DB
    if version_conflicts {
        let all_keys = keys.iter().cloned().collect();
        let refetched = fetch_from_db(warehouse_id, all_keys, state_or_transaction).await?;
        if update_cache {
            namespace_cache_insert_multiple(refetched.clone()).await;
        }
        let (mut namespaces, mut ids) = (HashMap::new(), HashMap::new());
        add_found(refetched, &keys, key_of, &mut namespaces, &mut ids);
        Ok((namespaces, ids))
    } else {
        // Merge cached and DB hierarchies, preferring DB versions on conflict
        add_found(
            db_namespaces,
            &keys,
            key_of,
            &mut namespaces_from_cache,
            &mut ids,
        );
        Ok((namespaces_from_cache, ids))
    }
}

/// Record the cache keys of every restored namespace and of each restored batch root's parent
/// path. Live targets were not changed and are not recorded.
pub(crate) fn record_undrop_cache_keys<C: CatalogStore>(
    warehouse_id: WarehouseId,
    info: &UndropNamespacesInfo,
    transaction: &mut WriteTransaction<C>,
) {
    for namespace in &info.restored_namespaces {
        transaction
            .record(CacheKey::Namespace(namespace.namespace_id()))
            .record(CacheKey::NamespaceIdent {
                warehouse_id,
                ident: namespace.canonical_ident().clone(),
            });
    }
    for batch in &info.restored_batches {
        let parts: &[String] = batch.root_namespace.as_ref();
        if parts.len() > 1 {
            let root = info
                .restored_namespaces
                .iter()
                .find(|namespace| namespace.namespace_id() == batch.root_namespace_id);
            if let Some(parent_id) = root.and_then(NamespaceWithParent::parent_namespaces_id) {
                transaction.record(CacheKey::Namespace(parent_id));
            }
            if let Ok(parent_ident) = NamespaceIdent::from_vec(parts[..parts.len() - 1].to_vec()) {
                transaction.record(CacheKey::NamespaceIdent {
                    warehouse_id,
                    ident: parent_ident,
                });
            }
        }
    }
}

#[async_trait::async_trait]
pub trait CatalogNamespaceOps
where
    Self: CatalogStore,
{
    /// Get a namespace by its ID or name.
    async fn get_namespace<'a, SOT>(
        warehouse_id: WarehouseId,
        namespace: impl Into<NamespaceIdentOrId> + Send,
        mut state_or_transaction: SOT,
    ) -> Result<Option<NamespaceHierarchy>, CatalogGetNamespaceError>
    where
        SOT: StateOrTransaction<
                Self::State,
                <Self::Transaction as Transaction<Self::State>>::Transaction<'a>,
            >,
    {
        let namespace = namespace.into();

        // Fast path: serve from cache (with case overlay for by-name lookups).
        if let Some(hierarchy) = namespace_lookup_cached(warehouse_id, &namespace).await {
            return Ok(Some(hierarchy));
        }

        // Miss. Coalesce the chain-fetch ONLY on the pooled-`State` path: a
        // transaction must read through its own connection, so coalescing onto
        // another request's load would violate transaction isolation / the
        // no-nested-connection rule. We therefore single-flight only when given a
        // `State`, and read through the transaction directly otherwise.
        let pooled_state = match state_or_transaction.as_enum_mut() {
            StateOrTransactionEnum::State(state) => Some(state),
            StateOrTransactionEnum::Transaction(_) => None,
        };

        let Some(state) = pooled_state else {
            // Transaction path: read through the active transaction, with no
            // coalescing. A transaction can observe its own uncommitted writes, so
            // only reads that see committed data fill the shared `NAMESPACE_CACHE`.
            let update_cache = state_or_transaction.reads_committed_only();
            let namespaces =
                fetch_namespace::<Self, _>(warehouse_id, namespace, &mut state_or_transaction)
                    .await?;
            if update_cache {
                namespace_cache_insert_multiple(namespaces.clone()).await;
            }
            return Ok(build_namespace_hierarchy_from_vec(&namespaces));
        };

        // Single-flight the cold fetch: concurrent identical misses share one DB
        // load. The hierarchy/case logic is unchanged — coalescing only wraps the
        // existing fetch+insert; every caller then rebuilds via the cache-hit path.
        let found = match &namespace {
            NamespaceIdentOrId::Id(namespace_id) => {
                let namespace_id = *namespace_id;
                namespace_id_get_or_load(namespace_id, async move {
                    let mut state = state;
                    fetch_namespace::<Self, _>(
                        warehouse_id,
                        NamespaceIdentOrId::Id(namespace_id),
                        &mut state,
                    )
                    .await
                })
                .await?
            }
            NamespaceIdentOrId::Name(namespace_ident) => {
                let namespace_ident = namespace_ident.clone();
                let loader_ident = namespace_ident.clone();
                namespace_ident_get_or_load(warehouse_id, &namespace_ident, async move {
                    let mut state = state;
                    fetch_namespace::<Self, _>(
                        warehouse_id,
                        NamespaceIdentOrId::Name(loader_ident),
                        &mut state,
                    )
                    .await
                })
                .await?
                .is_some()
            }
        };

        if !found {
            return Ok(None);
        }

        // Rebuild from the now-cached chain (the normal cache-hit path, incl. the
        // by-name case overlay).
        if let Some(hierarchy) = namespace_lookup_cached(warehouse_id, &namespace).await {
            return Ok(Some(hierarchy));
        }

        // Rare: evicted between insert and re-read. Fall back to a direct fetch+build
        // rather than return a spurious not-found for a namespace that exists.
        let namespaces =
            fetch_namespace::<Self, _>(warehouse_id, namespace, &mut state_or_transaction).await?;
        namespace_cache_insert_multiple(namespaces.clone()).await;
        Ok(build_namespace_hierarchy_from_vec(&namespaces))
    }

    /// Get all namespaces including their parents.
    /// If a namespace is not found, it is not in the returned Vec.
    async fn get_namespaces_by_id<'a, SOT>(
        warehouse_id: WarehouseId,
        namespaces: &[NamespaceId],
        mut state_or_transaction: SOT,
    ) -> Result<HashMap<NamespaceId, NamespaceWithParent>, CatalogGetNamespaceError>
    where
        SOT: StateOrTransaction<
                Self::State,
                <Self::Transaction as Transaction<Self::State>>::Transaction<'a>,
            >,
    {
        get_namespaces_with_cache::<SOT, Self, _, _, _>(
            warehouse_id,
            namespaces,
            |namespace_id| cached_by_id_in(warehouse_id, *namespace_id),
            |wh_id, ns_ids, state| {
                Box::pin(
                    async move { Self::get_namespaces_by_id_impl(wh_id, &ns_ids, state).await },
                )
            },
            // By-id: no user-provided case; return canonical as-is.
            |_, hierarchy| hierarchy,
            NamespaceWithParent::namespace_id,
            &mut state_or_transaction,
        )
        .await
        .map(|(namespaces, _)| namespaces)
    }

    /// Get all namespaces in `scope`, including their parents.
    ///
    /// Only [`NamespaceRowScope::Live`] reads through and fills the shared namespace cache.
    /// Scopes that include soft-deleted rows read from the store directly: a deleted row is
    /// never inserted into the shared cache.
    async fn get_namespaces_by_id_in_scope<'a, SOT>(
        warehouse_id: WarehouseId,
        namespaces: &[NamespaceId],
        scope: NamespaceRowScope,
        mut state_or_transaction: SOT,
    ) -> Result<HashMap<NamespaceId, NamespaceWithParent>, CatalogGetNamespaceError>
    where
        SOT: StateOrTransaction<
                Self::State,
                <Self::Transaction as Transaction<Self::State>>::Transaction<'a>,
            >,
    {
        if scope == NamespaceRowScope::Live {
            return Self::get_namespaces_by_id(warehouse_id, namespaces, state_or_transaction)
                .await;
        }
        let found = Self::get_namespaces_by_id_in_scope_impl(
            warehouse_id,
            namespaces,
            scope,
            &mut state_or_transaction,
        )
        .await?;
        Ok(found
            .into_iter()
            .map(|namespace| (namespace.namespace_id(), namespace))
            .collect())
    }

    /// The namespaces `namespaces` names, with their parents, and the id each name found. A
    /// name that finds no namespace has no id. Several names may find one namespace, such as
    /// `Sales` and `sales`.
    async fn get_namespaces_by_ident<'a, SOT>(
        warehouse_id: WarehouseId,
        namespaces: &[&NamespaceIdent],
        mut state_or_transaction: SOT,
    ) -> Result<FoundNamespaces, CatalogGetNamespaceError>
    where
        SOT: StateOrTransaction<
                Self::State,
                <Self::Transaction as Transaction<Self::State>>::Transaction<'a>,
            >,
    {
        let namespaces: Vec<NamespaceIdent> = namespaces.iter().map(|ns| (*ns).clone()).collect();
        get_namespaces_with_cache::<SOT, Self, _, _, _>(
            warehouse_id,
            &namespaces,
            |namespace_ident| {
                let namespace_ident = namespace_ident.clone();
                async move { namespace_cache_get_by_ident(&namespace_ident, warehouse_id).await }
            },
            |wh_id, ns_ids, state| {
                Box::pin(async move {
                    let ns_ids_refs = ns_ids.iter().collect::<Vec<_>>();
                    Self::get_namespaces_by_ident_impl(wh_id, &ns_ids_refs, state).await
                })
            },
            // By-ident: overlay the caller's case from the lookup key onto the
            // cached canonical hierarchy. This ensures cache-hit responses carry
            // the same case as DB-fetched responses.
            |user_ident, hierarchy| hierarchy.with_user_ident(user_ident),
            // The store returns a namespace once for each spelling that found it.
            |namespace| namespace.requested_namespace_ident().clone(),
            &mut state_or_transaction,
        )
        .await
        .map(|(namespaces, ids)| FoundNamespaces { namespaces, ids })
    }

    /// The namespaces `needed` names by id, with their parents. A cached namespace is used
    /// only at the version `needed` gives it or newer; the others are read in one statement.
    /// A namespace that is not found is not in the map; one the store holds at an older
    /// version is returned as it is.
    async fn get_namespaces_by_id_at_least<'a, SOT>(
        warehouse_id: WarehouseId,
        needed: &HashMap<NamespaceId, NamespaceVersion>,
        mut state_or_transaction: SOT,
    ) -> Result<HashMap<NamespaceId, NamespaceWithParent>, CatalogGetNamespaceError>
    where
        SOT: StateOrTransaction<
                Self::State,
                <Self::Transaction as Transaction<Self::State>>::Transaction<'a>,
            >,
    {
        let namespace_ids: Vec<NamespaceId> = needed.keys().copied().collect();
        get_namespaces_with_cache::<SOT, Self, _, _, _>(
            warehouse_id,
            &namespace_ids,
            |namespace_id| {
                let (namespace_id, version) = (*namespace_id, needed[namespace_id]);
                async move {
                    cached_by_id_in(warehouse_id, namespace_id)
                        .await
                        .filter(|cached| cached.version() >= version)
                }
            },
            |wh_id, ns_ids, state| {
                Box::pin(
                    async move { Self::get_namespaces_by_id_impl(wh_id, &ns_ids, state).await },
                )
            },
            // By-id: no user-provided case; return canonical as-is.
            |_, hierarchy| hierarchy,
            NamespaceWithParent::namespace_id,
            &mut state_or_transaction,
        )
        .await
        .map(|(namespaces, _)| namespaces)
    }

    /// Get a namespace; `cache_policy` decides how the cache is used. Fills the cache only
    /// from reads that see committed data only.
    async fn get_namespace_cache_aware<'a, SOT>(
        warehouse_id: WarehouseId,
        namespace: impl Into<NamespaceIdentOrId> + Send,
        cache_policy: CachePolicy,
        mut state_or_transaction: SOT,
    ) -> Result<Option<NamespaceHierarchy>, CatalogGetNamespaceError>
    where
        SOT: StateOrTransaction<
                Self::State,
                <Self::Transaction as Transaction<Self::State>>::Transaction<'a>,
            >,
    {
        let provided_namespace = namespace.into();
        let update_cache = state_or_transaction.reads_committed_only();
        let namespace = match cache_policy {
            CachePolicy::Skip => {
                // Skip cache entirely
                let namespaces = fetch_namespace::<Self, _>(
                    warehouse_id,
                    provided_namespace,
                    &mut state_or_transaction,
                )
                .await?;
                if update_cache {
                    namespace_cache_insert_multiple(namespaces.clone()).await;
                }
                build_namespace_hierarchy_from_vec(&namespaces)
            }
            CachePolicy::Use => {
                // Use cache if available
                Self::get_namespace(warehouse_id, provided_namespace, state_or_transaction).await?
            }
            CachePolicy::RequireMinimumVersion(require_min_version) => {
                // Check cache first
                let cached = match provided_namespace {
                    NamespaceIdentOrId::Id(namespace_id) => {
                        cached_by_id_in(warehouse_id, namespace_id).await
                    }
                    NamespaceIdentOrId::Name(ref namespace_ident) => {
                        namespace_cache_get_by_ident(namespace_ident, warehouse_id).await
                    }
                };

                if let Some(namespace) = cached {
                    // Determine if cache is valid based on version
                    let cache_is_valid = namespace.version().0 >= require_min_version;

                    if cache_is_valid {
                        Some(namespace)
                    } else {
                        tracing::debug!(
                            "Detected stale cache for namespace {}: cached={:?}, required={:?}. Refreshing.",
                            provided_namespace,
                            namespace.version(),
                            require_min_version
                        );
                        // Cache is stale: fetch fresh data
                        let namespaces = fetch_namespace::<Self, _>(
                            warehouse_id,
                            provided_namespace,
                            &mut state_or_transaction,
                        )
                        .await?;
                        if update_cache {
                            namespace_cache_insert_multiple(namespaces.clone()).await;
                        }
                        build_namespace_hierarchy_from_vec(&namespaces)
                    }
                } else {
                    // No cache entry: fetch fresh data
                    let namespace = fetch_namespace::<Self, _>(
                        warehouse_id,
                        provided_namespace,
                        &mut state_or_transaction,
                    )
                    .await?;
                    if update_cache {
                        namespace_cache_insert_multiple(namespace.clone()).await;
                    }
                    build_namespace_hierarchy_from_vec(&namespace)
                }
            }
        };

        Ok(namespace)
    }

    async fn list_namespaces<'a>(
        warehouse_id: WarehouseId,
        query: &ListNamespacesQuery,
        transaction: CommittedReads<
            <Self::Transaction as Transaction<Self::State>>::Transaction<'a>,
        >,
    ) -> Result<CatalogListNamespacesResponse, CatalogListNamespaceError> {
        let list_response =
            Self::list_namespaces_impl(warehouse_id, query, transaction.into_inner()).await?;

        let namespaces_for_cache = list_response
            .namespaces
            .iter()
            .map(|(_, ns)| ns.clone())
            .collect::<Vec<_>>();
        namespace_cache_insert_multiple(namespaces_for_cache).await;

        Ok(list_response)
    }

    /// Every namespace of the warehouse, live and soft-deleted, with the parent used to place
    /// it in the hierarchy for reconciliation.
    async fn list_namespaces_for_reconcile_snapshot<'a>(
        warehouse_id: WarehouseId,
        transaction: <Self::Transaction as Transaction<Self::State>>::Transaction<'a>,
    ) -> Result<Vec<NamespaceReconcileRow>, CatalogListNamespaceError> {
        Self::list_namespaces_for_reconcile_snapshot_impl(warehouse_id, transaction).await
    }

    /// Soft-deleted namespaces of pending deletion batches that have not expired, ordered by
    /// batch deletion time descending, then namespace ID descending.
    async fn list_deleted_namespaces<'a>(
        warehouse_id: WarehouseId,
        pagination_query: PaginationQuery,
        transaction: <Self::Transaction as Transaction<Self::State>>::Transaction<'a>,
    ) -> Result<PaginatedMapping<NamespaceId, DeletedNamespace>, CatalogListNamespaceError> {
        Self::list_deleted_namespaces_impl(warehouse_id, pagination_query, transaction).await
    }

    async fn create_namespace<'a>(
        warehouse_id: WarehouseId,
        namespace_id: NamespaceId,
        request: CreateNamespaceRequest,
        transaction: <Self::Transaction as Transaction<Self::State>>::Transaction<'a>,
    ) -> Result<NamespaceWithParent, CatalogCreateNamespaceError> {
        Self::create_namespace_impl(warehouse_id, namespace_id, request, transaction).await
    }

    /// Drop a namespace. A recursive drop also drops its children; only the dropped
    /// namespace is recorded as changed, because a cached child is not served without its
    /// cached parents.
    async fn drop_namespace(
        warehouse_id: WarehouseId,
        namespace_id: NamespaceId,
        flags: NamespaceDropFlags,
        transaction: &mut WriteTransaction<Self>,
    ) -> Result<NamespaceDropInfo, CatalogNamespaceDropError> {
        let outcome =
            Self::drop_namespace_with_batches(warehouse_id, namespace_id, flags, transaction)
                .await?;
        Ok(outcome.info)
    }

    /// Drop a namespace and return the namespace batch task IDs that the drop removed.
    ///
    /// Only the dropped namespace is recorded as changed, because a cached child is not served
    /// without its cached parents.
    async fn drop_namespace_with_batches(
        warehouse_id: WarehouseId,
        namespace_id: NamespaceId,
        flags: NamespaceDropFlags,
        transaction: &mut WriteTransaction<Self>,
    ) -> Result<NamespaceDropOutcome, CatalogNamespaceDropError> {
        let outcome = Self::drop_namespace_with_batches_impl(
            warehouse_id,
            namespace_id,
            flags,
            transaction.transaction(),
        )
        .await?;
        transaction.record(CacheKey::Namespace(namespace_id));
        Ok(outcome)
    }

    /// Soft-delete a namespace and its live subtree as one deletion batch.
    ///
    /// Records the cache keys of every dropped namespace and of the root's parent path.
    async fn soft_drop_namespace(
        warehouse_id: WarehouseId,
        namespace_id: NamespaceId,
        flags: NamespaceDropFlags,
        transaction: &mut WriteTransaction<Self>,
    ) -> Result<SoftDropNamespaceInfo, CatalogNamespaceDropError> {
        let info = Self::soft_drop_namespace_impl(
            warehouse_id,
            namespace_id,
            flags,
            transaction.transaction(),
        )
        .await?;
        for namespace in &info.namespaces {
            transaction
                .record(CacheKey::Namespace(namespace.namespace_id()))
                .record(CacheKey::NamespaceIdent {
                    warehouse_id,
                    ident: namespace.canonical_ident().clone(),
                });
        }
        let root_ident = info.root.canonical_ident();
        let parts: &[String] = root_ident.as_ref();
        if parts.len() > 1 {
            if let Some(parent_id) = info.root_parent_namespace_id {
                transaction.record(CacheKey::Namespace(parent_id));
            }
            if let Ok(parent_ident) = NamespaceIdent::from_vec(parts[..parts.len() - 1].to_vec()) {
                transaction.record(CacheKey::NamespaceIdent {
                    warehouse_id,
                    ident: parent_ident,
                });
            }
        }
        Ok(info)
    }

    /// Restore the deletion batches of `namespace_ids` atomically.
    ///
    /// Live targets are no-ops. Records the cache keys of every restored namespace and of each
    /// restored batch root's parent path; live targets are not recorded.
    async fn undrop_namespaces(
        warehouse_id: WarehouseId,
        namespace_ids: &[NamespaceId],
        transaction: &mut WriteTransaction<Self>,
    ) -> Result<UndropNamespacesInfo, UndropNamespacesError> {
        let info =
            Self::undrop_namespaces_impl(warehouse_id, namespace_ids, transaction.transaction())
                .await?;
        record_undrop_cache_keys(warehouse_id, &info, transaction);
        Ok(info)
    }

    /// Move a due pending namespace deletion batch to `expiring` and return it. A batch that
    /// is already expiring, not yet due, or gone is reported without changing it.
    async fn claim_namespace_deletion_batch<'a>(
        warehouse_id: WarehouseId,
        batch_id: NamespaceDeletionBatchId,
        transaction: <Self::Transaction as Transaction<Self::State>>::Transaction<'a>,
    ) -> Result<NamespaceBatchClaim, CatalogBackendError> {
        Self::claim_namespace_deletion_batch_impl(warehouse_id, batch_id, transaction).await
    }

    /// Read the batch and the namespace and tabular rows its expiry tears down.
    async fn read_namespace_expiry_targets<'a>(
        warehouse_id: WarehouseId,
        batch_id: NamespaceDeletionBatchId,
        transaction: <Self::Transaction as Transaction<Self::State>>::Transaction<'a>,
    ) -> Result<Option<NamespaceExpiryTargets>, CatalogBackendError> {
        Self::read_namespace_expiry_targets_impl(warehouse_id, batch_id, transaction).await
    }

    /// Delete the rows of an expired namespace deletion batch, sweep previously soft-deleted
    /// tabulars in its namespaces, and return the empty-directory cleanup locations and purge
    /// jobs for the caller.
    async fn expire_namespace_deletion_batch<'a>(
        warehouse_id: WarehouseId,
        batch_id: NamespaceDeletionBatchId,
        transaction: <Self::Transaction as Transaction<Self::State>>::Transaction<'a>,
    ) -> Result<NamespaceExpiryOutcome, CatalogBackendError> {
        Self::expire_namespace_deletion_batch_impl(warehouse_id, batch_id, transaction).await
    }

    /// Update the properties of a namespace.
    /// See [`CatalogStore::update_namespace_properties_impl`].
    async fn update_namespace_properties(
        warehouse_id: WarehouseId,
        namespace_id: NamespaceId,
        updates: &HashMap<String, String>,
        removals: &[String],
        transaction: &mut WriteTransaction<Self>,
    ) -> Result<UpdatedNamespaceProperties, CatalogUpdateNamespacePropertiesError> {
        let outcome = Self::update_namespace_properties_impl(
            warehouse_id,
            namespace_id,
            updates,
            removals,
            transaction.transaction(),
        )
        .await?;
        transaction.record(CacheKey::Namespace(namespace_id));
        Ok(outcome)
    }

    async fn set_namespace_protected(
        warehouse_id: WarehouseId,
        namespace_id: NamespaceId,
        protect: bool,
        transaction: &mut WriteTransaction<Self>,
    ) -> Result<NamespaceWithParent, CatalogSetNamespaceProtectedError> {
        let namespace = Self::set_namespace_protected_impl(
            warehouse_id,
            namespace_id,
            protect,
            transaction.transaction(),
        )
        .await?;
        transaction.record(CacheKey::Namespace(namespace_id));
        Ok(namespace)
    }

    /// Move a namespace to `destination`. See [`CatalogStore::move_namespace_impl`].
    async fn move_namespace(
        warehouse_id: WarehouseId,
        namespace_id: NamespaceId,
        destination: &NamespaceIdent,
        force: bool,
        transaction: &mut WriteTransaction<Self>,
    ) -> Result<MovedNamespace, CatalogMoveNamespaceError> {
        let moved = Self::move_namespace_impl(
            warehouse_id,
            namespace_id,
            destination,
            force,
            transaction.transaction(),
        )
        .await?;
        if !moved.is_noop() {
            transaction
                .record(CacheKey::Namespace(namespace_id))
                .record(CacheKey::NamespaceIdent {
                    warehouse_id,
                    ident: moved.previous_ident.clone(),
                });
        }
        Ok(moved)
    }

    /// Repair namespace path prefixes stored with the wrong casing, returning the number of rows
    /// changed. See [`CatalogStore::repair_namespace_path_casing_impl`]. Maintenance only — called
    /// from the post-migration hooks, never from a request path.
    async fn repair_namespace_path_casing(
        transaction: &mut WriteTransaction<Self>,
    ) -> Result<u64, CatalogBackendError> {
        let repaired = Self::repair_namespace_path_casing_impl(transaction.transaction()).await?;
        if repaired > 0 {
            transaction.record_whole_domain(CacheDomain::Namespace);
        }
        Ok(repaired)
    }
}

impl<T> CatalogNamespaceOps for T where T: CatalogStore {}

/// Whether two namespace paths are the same **as far as this comparison can tell**.
///
/// Not a statement that they are the same namespace, only that they compare equal ignoring ASCII
/// case — an approximation of how the catalog compares them.
///
/// The catalog matches `namespace_name` under the `case_insensitive` ICU collation
/// (`und-u-ks-level2`, non-deterministic), so paths differing only in case cannot both exist and
/// always name the same row. This comparison folds **ASCII** case only, which is deliberately
/// narrower.
///
/// The direction matters. Callers use this to decide whether a move re-parents a namespace, so
/// saying "same" when the database would say "different" is dangerous: the paths would name
/// different parents and the storage-layout guard would wave through a genuine re-parent. Saying
/// "different" when the database says "same" merely refuses a move that could have been allowed.
///
/// ASCII folding can only err in the safe direction, because a case-insensitive collation
/// necessarily agrees about ASCII case. Richer folding does not: `unicase`, for instance, maps
/// `ß` to `ss` and would call `straße` and `STRASSE` equal, while this collation calls them
/// different — and since it does, both can exist as separate namespaces.
///
/// `test_namespace_path_comparison_is_no_looser_than_the_collation` in
/// `lakekeeper-storage-postgres` pins that direction against the live collation, so a migration
/// that changed it fails there rather than silently weakening the guard.
#[must_use]
pub fn is_same_namespace_path_ignoring_ascii_case(left: &[String], right: &[String]) -> bool {
    left.len() == right.len()
        && left
            .iter()
            .zip(right)
            .all(|(l, r)| l.eq_ignore_ascii_case(r))
}

#[cfg(test)]
mod namespace_path_comparison_tests {
    use super::is_same_namespace_path_ignoring_ascii_case as same_path;

    fn path(parts: &[&str]) -> Vec<String> {
        parts.iter().map(ToString::to_string).collect()
    }

    /// The catalog cannot hold two paths differing only in ASCII case, so such paths always name
    /// the same namespace and this comparison has to agree.
    #[test]
    fn ignores_ascii_case() {
        assert!(same_path(&path(&["parent"]), &path(&["PARENT"])));
        assert!(same_path(&path(&["a", "b", "c"]), &path(&["A", "b", "C"])));
        // Non-ASCII characters are compared as-is, so a name whose only non-ASCII character is
        // identical in both still matches on its ASCII letters.
        assert!(same_path(&path(&["stra\u{df}e"]), &path(&["STRA\u{df}E"])));
    }

    #[test]
    fn separates_different_namespaces() {
        assert!(!same_path(&path(&["parent"]), &path(&["other"])));
        // Different depth is a different place in the hierarchy.
        assert!(!same_path(&path(&["a"]), &path(&["a", "b"])));
        // Prefix-similar but distinct.
        assert!(!same_path(&path(&["child_7"]), &path(&["child_7x"])));
        // Accents are significant under `und-u-ks-level2`, and must be here too.
        assert!(!same_path(&path(&["resume"]), &path(&["r\u{e9}sum\u{e9}"])));
    }

    /// Deliberately conservative: the collation folds non-ASCII case, this does not. Reporting a
    /// difference the catalog does not have only refuses a move that could have been allowed,
    /// whereas the reverse would let a real re-parent past the storage-layout guard.
    #[test]
    fn errs_toward_difference_for_non_ascii_case() {
        assert!(!same_path(&path(&["\u{e4}rger"]), &path(&["\u{c4}RGER"])));
        // The sharp-s case that makes richer folding unsafe here: this collation treats
        // `stra\u{df}e` and `STRASSE` as different namespaces, so they may both exist.
        assert!(!same_path(&path(&["stra\u{df}e"]), &path(&["STRASSE"])));
    }

    #[test]
    fn handles_the_root() {
        assert!(same_path(&[], &[]));
        assert!(!same_path(&[], &path(&["a"])));
    }
}
