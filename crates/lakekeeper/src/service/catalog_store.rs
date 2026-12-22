use std::collections::{HashMap, HashSet};

use chrono::Duration;
use iceberg::spec::ViewMetadata;
use iceberg_ext::catalog::rest::ErrorModel;
pub use iceberg_ext::catalog::rest::{CommitTableResponse, CreateTableRequest};
use lakekeeper_io::Location;
use moka::{
    future::Cache,
    ops::compute::{CompResult, Op},
};
use tracing::Instrument;

use super::{
    GenericTableId, NamespaceId, ProjectId, RoleId, RoleIdent, TableId, TagDefinitionId, TagId,
    ViewId, WarehouseId, storage::StorageProfile,
};
pub use crate::api::iceberg::v1::{
    CreateNamespaceRequest, CreateNamespaceResponse, ListNamespacesQuery, NamespaceIdent, Result,
    TableIdent, UpdateNamespacePropertiesRequest, UpdateNamespacePropertiesResponse,
};
use crate::{
    SecretId,
    api::{
        iceberg::v1::{
            PaginatedMapping, PaginationQuery, namespace::NamespaceDropFlags,
            tables::LoadTableFilters,
        },
        management::v1::{
            DeleteWarehouseQuery, TabularType,
            project::{EndpointStatisticsResponse, TimeWindowSelector, WarehouseFilter},
            role::UpdateRoleSourceSystemRequest,
            task_queue::{GetTaskQueueConfigResponse, SetTaskQueueConfigRequest},
            tasks::ListTasksRequest,
            user::{ListUsersResponse, SearchUserResponse, UserLastUpdatedWith, UserType},
            warehouse::{TabularDeleteProfile, WarehouseStatisticsResponse},
        },
    },
    service::{
        ArcProjectId, RoleProviderId, RoleSourceId, ServerId, TabularId, TabularIdentBorrowed,
        authn::UserId,
        authz::{
            AppliedGrants, GrantCandidate, GrantFilter, GrantResource, GrantRevokeCandidates,
            GrantSpec, ListGrantsResultPage, ListSubtreeGrantsResultPage, SubtreeGrantFilter,
            SubtreeGrantRoot, UserOrRoleId,
        },
        cache_invalidation::{
            BoxedCacheChangeLog, CacheDomain, CacheKey, ChangeSet, evict_locally,
        },
        health::HealthExt,
        task_configs::TaskQueueConfigFilter,
        tasks::{
            CancelTasksFilter, EnqueueOutcome, MaterializedTick, MovedTask, PickTaskRequest,
            ProjectTaskScheduleState, RetryDecision, Task, TaskAttemptId, TaskCheckState,
            TaskDetailsScope, TaskFilter, TaskId, TaskInput, TaskQueueDemand,
            TaskQueueDemandRequest, TaskQueueName, TaskResolveScope, TaskSchedule,
            TaskScheduleFilter, TaskScheduleId, TaskScheduleStoreError, TaskScheduleUpsert,
            TriggerTaskScheduleError, UpsertTaskScheduleError,
        },
    },
};
mod namespace;
pub use namespace::*;
mod tabular;
pub use tabular::*;
pub mod namespace_cache;
pub mod role_cache;
mod warehouse;
pub mod warehouse_cache;
pub use warehouse::*;
mod project;
pub use project::*;
mod server;
pub use server::*;
mod user;
pub use user::*;
mod tasks;
pub use tasks::*;
mod error;
pub use error::*;
mod view;
pub use view::*;
mod table;
pub use table::*;
mod table_health;
pub use table_health::*;
mod role;
pub use role::*;
mod role_assignment;
pub use role_assignment::*;
mod scim;
pub use scim::*;
mod idempotency;
pub(crate) mod role_assignments_cache;
pub mod user_cache;
pub use idempotency::*;
pub mod generic_table;
pub use generic_table::*;
mod tag;
pub use tag::*;
mod grant;
pub use grant::*;

macro_rules! define_version_newtype {
    ($name:ident) => {
        #[derive(Debug, Clone, Copy, PartialOrd, Ord, PartialEq, Eq, derive_more::From)]
        pub struct $name(i64);

        impl $name {
            #[must_use]
            pub fn new(value: i64) -> Self {
                Self(value)
            }
        }

        impl std::fmt::Display for $name {
            fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
                write!(f, "{}", self.0)
            }
        }

        impl std::ops::Deref for $name {
            type Target = i64;

            fn deref(&self) -> &Self::Target {
                &self.0
            }
        }
    };
}

pub(crate) use define_version_newtype;

/// Single-flight read-through for a secondary-index cache `Cache<IdxKey, Id>` that
/// maps a lookup key (name / ident) to a primary-cache id.
///
/// Coalesces concurrent misses for the same `key`: moka serializes the per-key
/// compute, so the loader runs once; the loaded value is primed into the primary
/// cache (`prime`), and every coalesced caller resolves the same `Id`. Returns
/// `None` if the entity does not exist (**not** negative-cached). The loader error
/// is returned by value.
///
/// This is the by-name/by-ident analog of the STC `get_or_load_stc` win: the
/// per-cache differences collapse to the `Loaded` type plus the `id_of`/`prime`
/// closures, so warehouse-by-name, role-by-ident, and namespace-by-ident all share
/// this one implementation. The `StillNone` arm does a final read because moka's
/// snapshot-based `Op::Nop` result cannot surface a concurrent insert (a different
/// lock domain than the compute).
pub(super) async fn secondary_index_get_or_load<IdxKey, Id, Loaded, Fut, E, PrimeFut>(
    enabled: bool,
    index: &Cache<IdxKey, Id>,
    key: IdxKey,
    load: Fut,
    id_of: impl FnOnce(&Loaded) -> Id + Send,
    prime: impl FnOnce(Loaded) -> PrimeFut + Send,
) -> Result<Option<Id>, E>
where
    IdxKey: std::hash::Hash + Eq + Clone + Send + Sync + 'static,
    Id: Clone + Send + Sync + 'static,
    Loaded: Send,
    Fut: std::future::Future<Output = Result<Option<Loaded>, E>> + Send,
    PrimeFut: std::future::Future<Output = ()> + Send,
    E: Send + Sync + 'static,
{
    if !enabled {
        let Some(loaded) = load.await? else {
            return Ok(None);
        };
        let id = id_of(&loaded);
        prime(loaded).await;
        return Ok(Some(id));
    }

    if let Some(id) = index.get(&key).await {
        return Ok(Some(id));
    }

    let lookup_key = key.clone();
    let outcome = index
        .entry(key)
        .and_try_compute_with(|maybe_entry| async move {
            if maybe_entry.is_some() {
                // Resolved by another caller while we waited on the key lock.
                return Ok::<_, E>(Op::Nop);
            }
            let Some(loaded) = load.await? else {
                // Not found — never negative-cached. Coalescing applies only to a
                // found entity; concurrent lookups of a missing one each re-run the
                // loader (rare, no worse than before).
                return Ok(Op::Nop);
            };
            let id = id_of(&loaded);
            // Prime the primary cache (+ this index) so coalesced callers resolve
            // the full entity without another backend round-trip.
            //
            // RESURRECTION RESIDUAL (by-name/by-ident → primary caches): `prime`
            // writes the primary cache by id via a plain `*_cache_insert` — a
            // different lock domain than the by-id `*_cache_invalidate` (`Op::Remove`).
            // The authoritative read above ran under THIS (secondary) key's lock, not
            // the primary id's, so a delete that invalidates during this load isn't
            // serialized against the prime: the stale prime can land after the
            // invalidate and resurrect the deleted entity until TTL. (The by-id
            // read-through is safe because it holds the id lock across its own load;
            // this path structurally cannot.) A full fix needs the prime to revalidate
            // under the id lock — per-key tombstone, or re-resolve via the by-id
            // loader — tracked as follow-up; TTL bounds the window for now.
            prime(loaded).await;
            Ok(Op::Put(id))
        })
        .await?;

    Ok(match outcome {
        CompResult::Inserted(entry)
        | CompResult::ReplacedWith(entry)
        | CompResult::Unchanged(entry) => Some(entry.into_value()),
        // `StillNone` = not found, or a concurrent insert moka's snapshot-based
        // `Op::Nop` cannot surface — a final read disambiguates. `Removed` is
        // unreachable (the closure only returns `Nop`/`Put`).
        CompResult::StillNone(_) | CompResult::Removed(_) => index.get(&lookup_key).await,
    })
}

/// Enum to represent either a State or a Transaction reference
/// This allows functions to accept either for database operations
pub enum StateOrTransactionEnum<'e, S, T> {
    State(S),
    Transaction(&'e mut T),
}

impl<S: std::fmt::Debug, T: std::fmt::Debug> std::fmt::Debug for StateOrTransactionEnum<'_, S, T> {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            StateOrTransactionEnum::State(s) => f.debug_tuple("State").field(s).finish(),
            StateOrTransactionEnum::Transaction(t) => {
                f.debug_tuple("Transaction").field(t).finish()
            }
        }
    }
}

/// Trait that can be implemented by both State and Transaction
/// This allows functions to accept either without changing the call signature
pub trait StateOrTransaction<S, T>: Send {
    /// Convert self into the enum representation
    /// Takes &mut self to allow multiple uses (State will be cloned, Transaction will be borrowed)
    /// The returned enum cannot outlive the borrow lifetime 'b
    fn as_enum_mut(&mut self) -> StateOrTransactionEnum<'_, S, T>;

    /// Whether every read through `self` sees only committed data, so its results may fill
    /// the shared caches: true for a `State` and for [`CommittedReads`].
    fn reads_committed_only(&mut self) -> bool {
        matches!(self.as_enum_mut(), StateOrTransactionEnum::State(_))
    }
}

/// The handle of a [`ReadTransaction`]. Its reads see only committed data.
#[derive(Debug)]
pub struct CommittedReads<T>(T);

impl<T> CommittedReads<T> {
    pub(crate) fn into_inner(self) -> T {
        self.0
    }
}

impl<S, T: Send> StateOrTransaction<S, T> for CommittedReads<T> {
    fn as_enum_mut(&mut self) -> StateOrTransactionEnum<'_, S, T> {
        StateOrTransactionEnum::Transaction(&mut self.0)
    }

    fn reads_committed_only(&mut self) -> bool {
        true
    }
}

/// Run `step` on a task of its own, in the caller's tracing span, and wait for it.
/// A caller dropped while it waits leaves the task running, so a cancelled request
/// cannot separate a commit from the cache updates and events that follow it.
pub(crate) async fn run_to_completion<T: Send + 'static>(
    step: impl std::future::Future<Output = T> + Send + 'static,
) -> T {
    match tokio::spawn(step.in_current_span()).await {
        Ok(output) => output,
        Err(error) => match error.try_into_panic() {
            Ok(panic) => std::panic::resume_unwind(panic),
            // Only a runtime shutdown cancels the task, and it drops this caller too.
            Err(error) => panic!("post-commit step did not finish: {error}"),
        },
    }
}

/// A transaction started with [`Transaction::begin_read`]. It cannot write, so at the default
/// isolation level each of its statements sees only committed data.
pub struct ReadTransaction<C: CatalogStore>(C::Transaction);

impl<C: CatalogStore> std::fmt::Debug for ReadTransaction<C> {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_tuple("ReadTransaction").finish_non_exhaustive()
    }
}

impl<C: CatalogStore> ReadTransaction<C> {
    /// # Errors
    /// Returns an error if the transaction cannot be started.
    pub async fn begin(db_state: C::State) -> Result<Self> {
        C::Transaction::begin_read(db_state).await.map(Self)
    }

    /// # Errors
    /// Returns an error if the commit fails.
    pub async fn commit(self) -> Result<()> {
        self.0.commit().await
    }

    /// The handle for calls that take a transaction.
    pub fn transaction(&mut self) -> <C::Transaction as Transaction<C::State>>::Transaction<'_> {
        self.0.transaction()
    }

    /// The handle for reads whose results may fill the shared caches.
    pub fn committed_reads(
        &mut self,
    ) -> CommittedReads<<C::Transaction as Transaction<C::State>>::Transaction<'_>> {
        CommittedReads(self.0.transaction())
    }
}

/// A transaction started with [`Transaction::begin_write`] that collects the cache keys its
/// writes change. Committing it records them in the change log, from which every instance
/// evicts them, and evicts them from this instance's caches.
pub struct WriteTransaction<C: CatalogStore> {
    transaction: C::Transaction,
    changes: ChangeSet,
    kept_locally: Vec<CacheKey>,
}

impl<C: CatalogStore> std::fmt::Debug for WriteTransaction<C> {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("WriteTransaction")
            .field("changes", &self.changes)
            .field("kept_locally", &self.kept_locally)
            .finish_non_exhaustive()
    }
}

impl<C: CatalogStore> WriteTransaction<C> {
    /// # Errors
    /// Returns an error if the transaction cannot be started.
    pub async fn begin(db_state: C::State) -> Result<Self> {
        Ok(Self {
            transaction: C::Transaction::begin_write(db_state).await?,
            changes: ChangeSet::new(),
            kept_locally: Vec::new(),
        })
    }

    /// The handle for calls that take a transaction.
    pub fn transaction(&mut self) -> <C::Transaction as Transaction<C::State>>::Transaction<'_> {
        self.transaction.transaction()
    }

    /// Record that this transaction changes the cache entry `key`.
    pub fn record(&mut self, key: CacheKey) -> &mut Self {
        self.changes.insert(key);
        self
    }

    /// Record that this transaction changes every entry of `domain`.
    pub fn record_whole_domain(&mut self, domain: CacheDomain) -> &mut Self {
        self.changes.insert_whole_domain(domain);
        self
    }

    /// Leave the recorded entry `key` in this instance's caches when the commit succeeds,
    /// until this instance reads the change from the log: the caller refreshes it from the
    /// state it wrote.
    pub(crate) fn skip_local_eviction(&mut self, key: CacheKey) -> &mut Self {
        self.kept_locally.push(key);
        self
    }

    /// Record the changed keys, commit, and evict the keys from this instance's caches,
    /// also if recording or the commit fails. A successful commit keeps the keys passed to
    /// `skip_local_eviction`. Runs to completion if the caller is dropped.
    ///
    /// # Errors
    /// Returns an error if recording the keys or the commit fails.
    pub async fn commit(self) -> Result<()> {
        let Self {
            mut transaction,
            changes,
            kept_locally,
        } = self;
        run_to_completion(async move {
            let committed = async {
                C::record_cache_changes_impl(&changes, transaction.transaction())
                    .await
                    .map_err(ErrorModel::from)?;
                transaction.commit().await
            }
            .await;
            let kept: &[CacheKey] = if committed.is_ok() {
                &kept_locally
            } else {
                &[]
            };
            evict_locally(&changes, kept).await;
            committed
        })
        .await
    }

    /// Record the changed keys and commit, as another instance does: this instance keeps
    /// its cached entries until its poller reads the change log.
    ///
    /// # Errors
    /// Returns an error if recording the keys or the commit fails.
    #[cfg(any(test, feature = "test-utils"))]
    pub async fn commit_as_another_instance(mut self) -> Result<()> {
        C::record_cache_changes_impl(&self.changes, self.transaction.transaction())
            .await
            .map_err(ErrorModel::from)?;
        self.transaction.commit().await
    }

    /// Roll back. Nothing changed, so nothing is recorded or evicted.
    ///
    /// # Errors
    /// Returns an error if the rollback fails.
    pub async fn rollback(self) -> Result<()> {
        self.transaction.rollback().await
    }
}

/// Error type of a [`Transaction::commit`] that may have been applied.
pub const COMMIT_STATE_UNKNOWN_ERROR_TYPE: &str = "CommitStateUnknownException";

#[async_trait::async_trait]
pub trait Transaction<D>
where
    Self: Sized + Send + Sync,
{
    type Transaction<'a>: Send + Sync + 'a
    where
        Self: 'static;

    async fn begin_write(db_state: D) -> Result<Self>;

    async fn begin_read(db_state: D) -> Result<Self>;

    /// # Errors
    /// An error of type [`COMMIT_STATE_UNKNOWN_ERROR_TYPE`] if the backend cannot tell whether the
    /// transaction was committed. Any other error means it was rolled back.
    async fn commit(self) -> Result<()>;

    async fn rollback(self) -> Result<()>;

    fn transaction(&mut self) -> Self::Transaction<'_>;
}

#[derive(Debug, typed_builder::TypedBuilder)]
pub struct CatalogCreateRoleRequest<'a> {
    pub role_id: RoleId,
    pub role_name: &'a str,
    #[builder(default)]
    pub description: Option<&'a str>,
    pub source_id: &'a RoleSourceId,
    pub provider_id: &'a RoleProviderId,
}

/// Spec for creating a warehouse, passed to
/// [`CatalogWarehouseOps::create_warehouse`](crate::service::CatalogWarehouseOps::create_warehouse).
/// `project_id` is supplied separately (the parent scope), mirroring
/// [`CatalogCreateRoleRequest`]. `format_version_policy` and `managed_by` default
/// (all versions allowed; self-managed) so most callers omit them.
#[derive(Debug, typed_builder::TypedBuilder)]
pub struct CatalogCreateWarehouseRequest {
    pub warehouse_name: String,
    /// ID to create the warehouse under. `None` leaves the choice to the
    /// backend's own default. The management API always supplies one so the ID
    /// is known before the insert; direct callers may omit it.
    #[builder(default)]
    pub warehouse_id: Option<WarehouseId>,
    pub storage_profile: StorageProfile,
    #[builder(default)]
    pub storage_secret_id: Option<SecretId>,
    pub delete_profile: TabularDeleteProfile,
    #[builder(default)]
    pub format_version_policy: WarehouseFormatVersionPolicy,
    #[builder(default)]
    pub managed_by: ManagedBy,
}

/// How [`CatalogStore::create_roles_impl`] should handle a row that already
/// exists with the same `(project_id, provider_id, source_id)`.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Default)]
pub enum OnRoleConflict {
    /// Fail the entire batch with [`crate::service::RoleSourceIdConflict`].
    /// Default — matches the standard customer-facing `POST /role`
    /// semantics.
    #[default]
    Fail,
    /// Upsert: insert if absent, or update the row's mutable metadata
    /// (`name`, `description`) to the requested values. The existing `id`,
    /// `created_at`, and monotonic `version` are preserved (version only
    /// bumps when name/description actually change).
    ///
    /// **Storage-layer primitive — not reachable from the public
    /// service-layer trait.** Production callers seeding catalog-managed
    /// system roles go through
    /// [`crate::service::CatalogRoleOps::upsert_system_roles`], which is
    /// gated by the [`crate::service::SystemRoleSeederCap`] token. This
    /// variant exists only for [`CatalogStore::create_roles_impl`] to
    /// dispatch on, so backend implementors can match the conflict mode
    /// when implementing the trait.
    ///
    /// The SQL's `WHERE ... IS DISTINCT FROM ...` predicate skips no-op
    /// updates entirely, so the returned `Vec<Role>` reflects only rows
    /// that were **inserted or actually changed** — its length may be
    /// less than the request count.
    UpdateMetadata,
}

#[async_trait::async_trait]
pub trait CatalogStore
where
    Self: std::fmt::Debug + Clone + Send + Sync + 'static,
    Self::State: for<'a> StateOrTransaction<
            Self::State,
            <Self::Transaction as Transaction<Self::State>>::Transaction<'a>,
        >,
    for<'a> <Self::Transaction as Transaction<Self::State>>::Transaction<'a>: StateOrTransaction<
            Self::State,
            <Self::Transaction as Transaction<Self::State>>::Transaction<'a>,
        >,
{
    type Transaction: Transaction<Self::State>;
    type State: Clone + std::fmt::Debug + Send + Sync + 'static + HealthExt;

    // ---------------- Server Management ----------------
    /// Get data required for startup validations and server info endpoint
    async fn get_server_info(catalog_state: Self::State) -> Result<ServerInfo, ErrorModel>;

    /// Bootstrap the catalog.
    /// Must return Ok(false) if the catalog is not open for bootstrap.
    /// If bootstrapping succeeds, return Ok(true).
    async fn bootstrap<'a>(
        terms_accepted: bool,
        transaction: <Self::Transaction as Transaction<Self::State>>::Transaction<'a>,
    ) -> Result<bool>;

    /// Operator-only recovery: re-open the catalog so the bootstrap flow
    /// can be run again. Used when switching authorizer backends or
    /// recovering from a misconfigured first bootstrap. Must preserve
    /// `server_id`, `terms_accepted`, and all catalog data; the next
    /// `bootstrap` call will overwrite `terms_accepted`.
    ///
    /// Implementations must error if the catalog is already open for
    /// bootstrap or no server row exists, so the operator notices when
    /// the call is a no-op.
    async fn reopen_for_bootstrap(catalog_state: Self::State) -> Result<ServerId>;

    // ---------------- Cache Invalidation ----------------
    /// Record in `transaction` that it changes the cache entries in `change_set`. An empty
    /// set records nothing, and so does every set while
    /// [`recording_enabled`](crate::service::cache_invalidation::recording_enabled) is off.
    async fn record_cache_changes_impl<'a>(
        change_set: &ChangeSet,
        transaction: <Self::Transaction as Transaction<Self::State>>::Transaction<'a>,
    ) -> std::result::Result<(), CatalogBackendError>;

    /// The change log as the cache poller reads it, from the primary.
    fn cache_change_log(catalog_state: Self::State) -> BoxedCacheChangeLog;

    /// Delete change-log rows older than `retention`. Returns the number of rows deleted,
    /// or `None` when another instance is pruning.
    async fn prune_cache_change_log(
        catalog_state: Self::State,
        retention: std::time::Duration,
    ) -> std::result::Result<Option<u64>, CatalogBackendError>;

    // ---------------- Project Management ----------------
    /// Create a project
    async fn create_project<'a>(
        project_id: &ProjectId,
        project_name: String,
        transaction: <Self::Transaction as Transaction<Self::State>>::Transaction<'a>,
    ) -> Result<()>;

    /// Delete a project. Returns the users whose role-provider sync records the delete
    /// removed. Use [`CatalogProjectOps::delete_project`], which records them.
    async fn delete_project_impl<'a>(
        project_id: &ProjectId,
        transaction: <Self::Transaction as Transaction<Self::State>>::Transaction<'a>,
    ) -> Result<Vec<UserId>>;

    /// Get the project metadata
    async fn get_project<'a>(
        project_id: &ProjectId,
        transaction: <Self::Transaction as Transaction<Self::State>>::Transaction<'a>,
    ) -> Result<Option<GetProjectResponse>>;

    /// Return a list of all project ids in the catalog
    ///
    /// If `project_ids` is None, return all projects, otherwise return only the projects in the set
    async fn list_projects(
        project_ids: Option<HashSet<ProjectId>>,
        transaction: <Self::Transaction as Transaction<Self::State>>::Transaction<'_>,
    ) -> Result<Vec<GetProjectResponse>>;

    /// Rename a project.
    async fn rename_project<'a>(
        project_id: &ProjectId,
        new_name: &str,
        transaction: <Self::Transaction as Transaction<Self::State>>::Transaction<'a>,
    ) -> Result<()>;

    // ---------------- Warehouse Management ----------------
    /// Create a warehouse.
    async fn create_warehouse_impl<'a>(
        project_id: &ProjectId,
        request: CatalogCreateWarehouseRequest,
        transaction: <Self::Transaction as Transaction<Self::State>>::Transaction<'a>,
    ) -> std::result::Result<ResolvedWarehouse, CatalogCreateWarehouseError>;

    /// Delete a warehouse.
    ///
    /// Returns the storage secret the deleted warehouse referenced, if any, so the
    /// caller can clean it up. It must come from the row this call actually
    /// deleted: read outside the transaction it could name a credential a
    /// concurrent rotation has already replaced.
    async fn delete_warehouse_impl<'a>(
        warehouse_id: WarehouseId,
        query: DeleteWarehouseQuery,
        transaction: <Self::Transaction as Transaction<Self::State>>::Transaction<'a>,
    ) -> std::result::Result<DeletedWarehouse, CatalogDeleteWarehouseError>;

    /// Whether the warehouse has a namespace, whatever its status. Takes no lock: a delete asks
    /// before it cancels tasks, and [`Self::delete_warehouse_impl`] still rejects a namespace
    /// created after this check.
    async fn warehouse_has_namespaces_impl<'a>(
        warehouse_id: WarehouseId,
        transaction: <Self::Transaction as Transaction<Self::State>>::Transaction<'a>,
    ) -> std::result::Result<bool, CatalogBackendError>;

    /// Rename a warehouse.
    async fn rename_warehouse_impl<'a>(
        warehouse_id: WarehouseId,
        new_name: &str,
        transaction: <Self::Transaction as Transaction<Self::State>>::Transaction<'a>,
    ) -> std::result::Result<RenamedWarehouse, CatalogRenameWarehouseError>;

    /// Return a list of all warehouse in a project
    async fn list_warehouses_impl(
        project_id: &ProjectId,
        // If None, return only active warehouses
        // If Some, return only warehouses with any of the statuses in the set
        status_filter: Option<Vec<WarehouseStatus>>,
        state: Self::State,
    ) -> std::result::Result<Vec<ResolvedWarehouse>, CatalogListWarehousesError>;

    /// Get the warehouse metadata. Return only active warehouses.
    ///
    /// Return Ok(None) if the warehouse does not exist.
    async fn get_warehouse_by_id_impl<'a>(
        warehouse_id: WarehouseId,
        state: Self::State,
    ) -> std::result::Result<Option<ResolvedWarehouse>, CatalogGetWarehouseByIdError>;

    /// Get the warehouse metadata. Return only active warehouses.
    ///
    /// Return Ok(None) if the warehouse does not exist.
    async fn get_warehouse_by_name_impl(
        warehouse_name: &str,
        project_id: &ProjectId,
        catalog_state: Self::State,
    ) -> Result<Option<ResolvedWarehouse>, CatalogGetWarehouseByNameError>;

    async fn get_warehouse_stats(
        warehouse_id: WarehouseId,
        pagination_query: PaginationQuery,
        state: Self::State,
    ) -> Result<WarehouseStatisticsResponse>;

    /// Set warehouse deletion profile
    async fn set_warehouse_deletion_profile_impl<'a>(
        warehouse_id: WarehouseId,
        deletion_profile: &TabularDeleteProfile,
        transaction: <Self::Transaction as Transaction<Self::State>>::Transaction<'a>,
    ) -> std::result::Result<ResolvedWarehouse, SetWarehouseDeletionProfileError>;

    /// Set the status of a warehouse.
    async fn set_warehouse_status_impl<'a>(
        warehouse_id: WarehouseId,
        status: WarehouseStatus,
        transaction: <Self::Transaction as Transaction<Self::State>>::Transaction<'a>,
    ) -> std::result::Result<ResolvedWarehouse, SetWarehouseStatusError>;

    async fn update_storage_profile_impl<'a>(
        warehouse_id: WarehouseId,
        storage_profile: StorageProfile,
        storage_secret_id: Option<SecretId>,
        transaction: <Self::Transaction as Transaction<Self::State>>::Transaction<'a>,
    ) -> std::result::Result<UpdatedWarehouseStorage, UpdateWarehouseStorageProfileError>;

    async fn set_warehouse_protected_impl(
        warehouse_id: WarehouseId,
        protect: bool,
        transaction: <Self::Transaction as Transaction<Self::State>>::Transaction<'_>,
    ) -> std::result::Result<ResolvedWarehouse, SetWarehouseProtectedError>;

    /// Set the per-warehouse Iceberg table format version policy.
    async fn set_warehouse_format_version_policy_impl(
        warehouse_id: WarehouseId,
        policy: &WarehouseFormatVersionPolicy,
        transaction: <Self::Transaction as Transaction<Self::State>>::Transaction<'_>,
    ) -> std::result::Result<ResolvedWarehouse, SetWarehouseFormatVersionPolicyError>;

    /// Set (or clear) the managed-by marker on a warehouse.
    async fn set_warehouse_managed_by_impl<'a>(
        warehouse_id: WarehouseId,
        managed_by: ManagedBy,
        transaction: <Self::Transaction as Transaction<Self::State>>::Transaction<'a>,
    ) -> std::result::Result<ResolvedWarehouse, SetWarehouseManagedByError>;

    /// Verify within the active write transaction that the warehouse spec may be
    /// mutated by this caller (managed-by lock). See
    /// [`CatalogWarehouseOps::ensure_warehouse_spec_mutable`].
    async fn ensure_warehouse_spec_mutable_impl<'a>(
        warehouse_id: WarehouseId,
        bypass: bool,
        transaction: <Self::Transaction as Transaction<Self::State>>::Transaction<'a>,
    ) -> std::result::Result<(), EnsureWarehouseSpecMutableError>;

    // ---------------- Namespace Management ----------------
    // Should only return namespaces if the warehouse is active.
    async fn list_namespaces_impl<'a>(
        warehouse_id: WarehouseId,
        query: &ListNamespacesQuery,
        transaction: <Self::Transaction as Transaction<Self::State>>::Transaction<'a>,
    ) -> std::result::Result<CatalogListNamespacesResponse, CatalogListNamespaceError>;

    async fn create_namespace_impl<'a>(
        warehouse_id: WarehouseId,
        namespace_id: NamespaceId,
        request: CreateNamespaceRequest,
        transaction: <Self::Transaction as Transaction<Self::State>>::Transaction<'a>,
    ) -> std::result::Result<NamespaceWithParent, CatalogCreateNamespaceError>;

    /// Return the specified namespaces and all parents. A namespace comes back once for each
    /// requested spelling that finds it, carrying that spelling as its requested ident.
    async fn get_namespaces_by_ident_impl<'a, 'b, SOT>(
        warehouse_id: WarehouseId,
        namespaces: &[&NamespaceIdent],
        state_or_transaction: &'b mut SOT,
    ) -> std::result::Result<Vec<NamespaceWithParent>, CatalogGetNamespaceError>
    where
        SOT: StateOrTransaction<
                Self::State,
                <Self::Transaction as Transaction<Self::State>>::Transaction<'a>,
            >,
        'a: 'b;

    // Return the specified namespaces and all parents
    async fn get_namespaces_by_id_impl<'a, 'b, SOT>(
        warehouse_id: WarehouseId,
        namespaces: &[NamespaceId],
        state_or_transaction: &'b mut SOT,
    ) -> std::result::Result<Vec<NamespaceWithParent>, CatalogGetNamespaceError>
    where
        SOT: StateOrTransaction<
                Self::State,
                <Self::Transaction as Transaction<Self::State>>::Transaction<'a>,
            >,
        'a: 'b;

    /// Drops the namespace and, if `recursive`, everything below it.
    ///
    /// `child_tables` lists every dropped tabular except staged tables. Soft-deleted ones carry
    /// their soft-deletion task payload. A create or move into a dropped namespace that
    /// races the drop is listed, makes a plain drop fail as not empty, or fails as not found.
    /// A drop that other changes keep busy fails with `NamespaceBusy`.
    async fn drop_namespace_impl<'a>(
        warehouse_id: WarehouseId,
        namespace_id: NamespaceId,
        flags: NamespaceDropFlags,
        transaction: <Self::Transaction as Transaction<Self::State>>::Transaction<'a>,
    ) -> std::result::Result<NamespaceDropInfo, CatalogNamespaceDropError>;

    /// Remove `removals` from the stored properties of a namespace, then set `updates`.
    /// Other keys keep their stored value.
    ///
    /// Concurrent calls on the same namespace must not lose each other's changes, and the
    /// returned previous properties must be the ones this call replaced.
    async fn update_namespace_properties_impl<'a>(
        warehouse_id: WarehouseId,
        namespace_id: NamespaceId,
        updates: &HashMap<String, String>,
        removals: &[String],
        transaction: <Self::Transaction as Transaction<Self::State>>::Transaction<'a>,
    ) -> std::result::Result<UpdatedNamespaceProperties, CatalogUpdateNamespacePropertiesError>;

    async fn set_namespace_protected_impl(
        warehouse_id: WarehouseId,
        namespace_id: NamespaceId,
        protect: bool,
        transaction: <Self::Transaction as Transaction<Self::State>>::Transaction<'_>,
    ) -> std::result::Result<NamespaceWithParent, CatalogSetNamespaceProtectedError>;

    /// Move a namespace to `destination`, re-parenting and/or renaming it.
    ///
    /// `destination` is the full new path of the namespace. Its last element is the new
    /// name, the preceding elements identify the new parent; an empty prefix moves the
    /// namespace to the warehouse root. Moving within a warehouse only — there is no
    /// cross-warehouse form.
    ///
    /// Callers must validate `destination` (depth, illegal characters, reserved names)
    /// *before* calling. This layer only enforces the invariants that require the
    /// transaction, mirroring how `create_namespace_impl` relies on caller-side
    /// validation.
    ///
    /// Namespaces that have child namespaces cannot be moved: the stored path of every
    /// descendant would have to be rewritten, which is deliberately out of scope for now.
    ///
    /// A `destination` byte-identical to the namespace's current path is a no-op and
    /// returns the unchanged namespace, so that retrying a successful move succeeds
    /// rather than colliding with itself. Callers detect this via
    /// [`MovedNamespace::is_noop`].
    ///
    /// `force` overrides protection, as it does for `drop_namespace_impl`.
    async fn move_namespace_impl(
        warehouse_id: WarehouseId,
        namespace_id: NamespaceId,
        destination: &NamespaceIdent,
        force: bool,
        transaction: <Self::Transaction as Transaction<Self::State>>::Transaction<'_>,
    ) -> std::result::Result<MovedNamespace, CatalogMoveNamespaceError>;

    /// Rewrite any namespace path prefix that disagrees with its parent row's spelling, and
    /// report how many rows were changed.
    ///
    /// Maintenance, not part of any request path: run from the post-migration hooks. A namespace's
    /// path prefix references its parent, so it must carry the parent's stored spelling. Both write
    /// paths now guarantee that (see `lock_parent_namespace`), but rows written before that fix can
    /// disagree — and such a row, plus its whole subtree, can never be served from the namespace
    /// cache, because `is_parent_ident` compares the prefix byte-wise and the reload re-inserts the
    /// same bytes and fails identically.
    ///
    /// Implementations must be idempotent and safe to retry. The caller gates this on the migration
    /// the repair is pinned to having just been applied, so it normally runs once per upgrade — but
    /// `migrate --force-idempotent-post-migration-hooks` re-runs it on demand to recover from an
    /// earlier failure, and re-pinning it to a later migration re-runs it for a newly found hole.
    /// Both rely on repeat runs being harmless, and on what needs repairing being derived from the
    /// data rather than from a stored marker.
    async fn repair_namespace_path_casing_impl(
        transaction: <Self::Transaction as Transaction<Self::State>>::Transaction<'_>,
    ) -> std::result::Result<u64, CatalogBackendError>;

    // ---------------- Tabular Management ----------------
    /// Rewrite any denormalised tabular copy of a namespace path that disagrees with the namespace
    /// row it points at, and report how many rows were changed.
    ///
    /// Maintenance, not part of any request path: run from the post-migration hooks, after
    /// [`CatalogStore::repair_namespace_path_casing_impl`], so that the copies adopt already
    /// corrected namespace paths.
    ///
    /// Implementations must be idempotent and safe to retry, for the reasons given on
    /// [`CatalogStore::repair_namespace_path_casing_impl`].
    async fn repair_tabular_namespace_path_casing_impl(
        transaction: <Self::Transaction as Transaction<Self::State>>::Transaction<'_>,
    ) -> std::result::Result<u64, CatalogBackendError>;

    async fn list_tabulars_impl(
        warehouse_id: WarehouseId,
        namespace_id: Option<NamespaceId>, // Filter by namespace
        list_flags: TabularListFlags,
        transaction: <Self::Transaction as Transaction<Self::State>>::Transaction<'_>,
        typ: Option<TabularType>, // Optional type filter
        pagination_query: PaginationQuery,
    ) -> std::result::Result<PaginatedMapping<TabularId, ViewOrTableDeletionInfo>, ListTabularsError>;

    async fn search_tabular_impl(
        warehouse_id: WarehouseId,
        search_term: &str,
        catalog_state: Self::State,
    ) -> std::result::Result<CatalogSearchTabularResponse, SearchTabularError>;

    async fn set_tabular_protected_impl(
        warehouse_id: WarehouseId,
        tabular_id: TabularId,
        protect: bool,
        transaction: <Self::Transaction as Transaction<Self::State>>::Transaction<'_>,
    ) -> std::result::Result<ViewOrTableInfo, SetTabularProtectionError>;

    /// Dropped tabulars keep their names, so with `include_deleted` several tabulars can match
    /// one identifier. The map then holds the live tabular, or the most recently dropped one if
    /// no live tabular matches. Each tabular carries the stored names in `canonical_ident`.
    async fn get_tabular_infos_by_ident_impl(
        warehouse_id: WarehouseId,
        tabulars: &[TabularIdentBorrowed<'_>],
        list_flags: TabularListFlags,
        catalog_state: Self::State,
    ) -> std::result::Result<HashMap<TableIdent, ViewOrTableInfo>, GetTabularInfoError>;

    async fn get_tabular_infos_by_id_impl(
        warehouse_id: WarehouseId,
        tabulars: &[TabularId],
        list_flags: TabularListFlags,
        catalog_state: Self::State,
    ) -> std::result::Result<Vec<ViewOrTableInfo>, GetTabularInfoError>;

    async fn get_tabular_infos_by_s3_location_impl(
        warehouse_id: WarehouseId,
        location: &Location,
        list_flags: TabularListFlags,
        catalog_state: Self::State,
    ) -> std::result::Result<Option<ViewOrTableInfo>, GetTabularInfoByLocationError>;

    async fn rename_tabular_impl(
        warehouse_id: WarehouseId,
        source_id: TabularId,
        source_namespace_id: NamespaceId,
        destination_namespace_id: NamespaceId,
        source: &TableIdent,
        destination: &TableIdent,
        transaction: <Self::Transaction as Transaction<Self::State>>::Transaction<'_>,
    ) -> std::result::Result<ViewOrTableInfo, RenameTabularError>;

    /// Undrop a table or view.
    ///
    /// Undrops a soft-deleted table. Does not work if the table was hard-deleted.
    /// Returns the task id of the expiration task associated with the soft-deletion.
    async fn clear_tabular_deleted_at_impl(
        tabular_id: &[TabularId],
        warehouse_id: WarehouseId,
        transaction: <Self::Transaction as Transaction<Self::State>>::Transaction<'_>,
    ) -> std::result::Result<Vec<ViewOrTableDeletionInfo>, ClearTabularDeletedAtError>;

    /// Undrop the soft-deleted tabulars among `tabular_ids` whose pending soft-deletion task
    /// is one of `task_ids`. Returns only those; the other tabulars stay unchanged.
    async fn clear_tabular_deleted_at_for_tasks_impl(
        tabular_ids: &[TabularId],
        task_ids: &[TaskId],
        warehouse_id: WarehouseId,
        transaction: <Self::Transaction as Transaction<Self::State>>::Transaction<'_>,
    ) -> std::result::Result<Vec<ViewOrTableDeletionInfo>, ClearTabularDeletedAtError>;

    async fn mark_tabular_as_deleted_impl(
        warehouse_id: WarehouseId,
        tabular_id: TabularId,
        force: bool,
        transaction: <Self::Transaction as Transaction<Self::State>>::Transaction<'_>,
    ) -> std::result::Result<ViewOrTableInfo, MarkTabularAsDeletedError>;

    /// Drops staged and non-staged tables and views, in active and inactive warehouses.
    ///
    /// Returns the table location
    async fn drop_tabular_impl<'a>(
        warehouse_id: WarehouseId,
        tabular_id: TabularId,
        force: bool,
        transaction: <Self::Transaction as Transaction<Self::State>>::Transaction<'a>,
    ) -> std::result::Result<Location, DropTabularError>;

    // ---------------- Table Management ----------------
    async fn create_table_impl<'a>(
        table_creation: TableCreation<'_>,
        transaction: <Self::Transaction as Transaction<Self::State>>::Transaction<'a>,
    ) -> std::result::Result<(TableInfo, Option<StagedTableId>), CreateTableError>;

    /// Load tables by table id.
    /// Returns staged tables too, with no metadata location.
    /// If a table does not exist, it is not included in the response.
    async fn load_tables_impl<'a>(
        warehouse_id: WarehouseId,
        tables: impl IntoIterator<Item = TableId> + Send,
        include_deleted: bool,
        filters: &LoadTableFilters,
        transaction: <Self::Transaction as Transaction<Self::State>>::Transaction<'a>,
    ) -> std::result::Result<Vec<LoadTableResponse>, LoadTableError>;

    /// Commit changes to a table.
    /// The table might be staged or not.
    async fn commit_table_transaction_impl<'a>(
        warehouse_id: WarehouseId,
        commits: impl IntoIterator<Item = TableCommit> + Send,
        transaction: <Self::Transaction as Transaction<Self::State>>::Transaction<'a>,
    ) -> std::result::Result<Vec<TableInfo>, CommitTableTransactionError>;

    // ---------------- Table Health ----------------
    /// Store the result of a health run, see [`CatalogTableHealthOps::write_table_health`].
    async fn write_table_health_impl<'a>(
        write: &crate::service::table_health::TableHealthWrite,
        transaction: <Self::Transaction as Transaction<Self::State>>::Transaction<'a>,
    ) -> Result<crate::service::table_health::TableHealthWriteOutcome>;

    /// A page of the stored health of the Iceberg tables of a warehouse, in the given order.
    async fn list_table_health_impl<'a>(
        warehouse_id: WarehouseId,
        order_by: crate::api::management::v1::table_health::TableHealthOrderBy,
        include_soft_deleted: bool,
        pagination_query: PaginationQuery,
        transaction: <Self::Transaction as Transaction<Self::State>>::Transaction<'a>,
    ) -> Result<
        PaginatedMapping<TableId, crate::api::management::v1::table_health::TableHealthSummary>,
    >;

    /// The stored health of a table. `None` if the table has no result. `task` is not set.
    async fn get_table_health_impl(
        warehouse_id: WarehouseId,
        table_id: TableId,
        state: Self::State,
    ) -> Result<Option<crate::api::management::v1::table_health::GetTableHealthResponse>>;

    /// Health totals of the Iceberg tables of a warehouse.
    async fn get_warehouse_health_totals_impl(
        warehouse_id: WarehouseId,
        state: Self::State,
    ) -> Result<crate::api::management::v1::table_health::GetTableHealthTotalsResponse>;

    /// See [`CatalogTableHealthOps::health_not_before`].
    async fn health_not_before_impl<'a>(
        warehouse_id: WarehouseId,
        table_ids: &[TableId],
        transaction: <Self::Transaction as Transaction<Self::State>>::Transaction<'a>,
    ) -> Result<crate::service::table_health::HealthCommitState>;

    /// See [`CatalogTableHealthOps::delete_table_health`].
    async fn delete_table_health_impl<'a>(
        warehouse_id: WarehouseId,
        table_ids: &[TableId],
        transaction: <Self::Transaction as Transaction<Self::State>>::Transaction<'a>,
    ) -> Result<()>;

    /// See [`CatalogTableHealthOps::list_tables_needing_measurement`].
    async fn list_tables_needing_measurement_impl<'a>(
        warehouse_id: WarehouseId,
        version: i32,
        after: Option<TableId>,
        limit: i64,
        transaction: <Self::Transaction as Transaction<Self::State>>::Transaction<'a>,
    ) -> Result<Vec<crate::service::table_health::TableNeedingMeasurement>>;

    /// See [`CatalogTableHealthOps::set_health_enumerated`].
    async fn set_health_enumerated_impl<'a>(
        warehouse_id: WarehouseId,
        version: i32,
        transaction: <Self::Transaction as Transaction<Self::State>>::Transaction<'a>,
    ) -> Result<()>;

    /// See [`CatalogTableHealthOps::list_warehouses_to_enumerate`].
    async fn list_warehouses_to_enumerate_impl<'a>(
        version: i32,
        transaction: <Self::Transaction as Transaction<Self::State>>::Transaction<'a>,
    ) -> Result<Vec<crate::service::table_health::WarehouseToEnumerate>>;

    /// See [`CatalogTableHealthOps::move_health_measurements_earlier`].
    async fn move_health_measurements_earlier_impl<'a>(
        warehouse_id: WarehouseId,
        measurements: &[crate::service::table_health::EarlierMeasurement],
        transaction: <Self::Transaction as Transaction<Self::State>>::Transaction<'a>,
    ) -> Result<()>;

    // ---------------- View Management ----------------
    async fn create_view_impl<'a>(
        warehouse_id: WarehouseId,
        namespace_id: NamespaceId,
        view_ident: &TableIdent,
        request: &ViewMetadata,
        metadata_location: &Location,
        transaction: <Self::Transaction as Transaction<Self::State>>::Transaction<'a>,
    ) -> std::result::Result<ViewInfo, CreateViewError>;

    async fn load_view_impl<'a>(
        warehouse_id: WarehouseId,
        view: ViewId,
        include_deleted: bool,
        transaction: <Self::Transaction as Transaction<Self::State>>::Transaction<'a>,
    ) -> std::result::Result<CatalogView, LoadViewError>;

    async fn commit_view_impl<'a>(
        commit: ViewCommit<'_>,
        transaction: <Self::Transaction as Transaction<Self::State>>::Transaction<'a>,
    ) -> std::result::Result<ViewInfo, CommitViewError>;

    // ---------------- Generic Table Management ----------------
    async fn create_generic_table_impl<'a>(
        creation: GenericTableCreation,
        transaction: <Self::Transaction as Transaction<Self::State>>::Transaction<'a>,
    ) -> std::result::Result<GenericTableInfo, CreateGenericTableError>;

    async fn load_generic_table_impl<'a>(
        warehouse_id: WarehouseId,
        namespace_id: NamespaceId,
        table_name: &str,
        transaction: <Self::Transaction as Transaction<Self::State>>::Transaction<'a>,
    ) -> std::result::Result<GenericTableInfo, LoadGenericTableError>;

    async fn load_generic_table_by_id_impl<'a>(
        warehouse_id: WarehouseId,
        generic_table_id: GenericTableId,
        transaction: <Self::Transaction as Transaction<Self::State>>::Transaction<'a>,
    ) -> std::result::Result<GenericTableInfo, LoadGenericTableError>;

    async fn list_generic_tables_impl<'a>(
        warehouse_id: WarehouseId,
        namespace_id: NamespaceId,
        page_size: Option<i64>,
        page_token: Option<&str>,
        transaction: <Self::Transaction as Transaction<Self::State>>::Transaction<'a>,
    ) -> std::result::Result<
        PaginatedMapping<GenericTableId, GenericTableListEntry>,
        ListGenericTablesError,
    >;

    async fn drop_generic_table_impl<'a>(
        warehouse_id: WarehouseId,
        namespace_id: NamespaceId,
        table_name: &str,
        transaction: <Self::Transaction as Transaction<Self::State>>::Transaction<'a>,
    ) -> std::result::Result<GenericTableId, DropGenericTableError>;

    // ---------------- Role Management API ----------------
    async fn create_roles_impl<'a>(
        project_id: &ProjectId,
        roles_to_create: Vec<CatalogCreateRoleRequest<'_>>,
        on_conflict: OnRoleConflict,
        transaction: <Self::Transaction as Transaction<Self::State>>::Transaction<'a>,
    ) -> Result<Vec<Role>, CreateRoleError>;

    /// If description is None, the description must be removed.
    async fn update_role_impl<'a>(
        project_id: &ProjectId,
        role_id: RoleId,
        role_name: &str,
        description: Option<&str>,
        transaction: <Self::Transaction as Transaction<Self::State>>::Transaction<'a>,
    ) -> Result<Role, UpdateRoleError>;

    async fn set_role_source_system_impl<'a>(
        project_id: &ProjectId,
        role_id: RoleId,
        request: &UpdateRoleSourceSystemRequest,
        transaction: <Self::Transaction as Transaction<Self::State>>::Transaction<'a>,
    ) -> Result<ReboundRole, UpdateRoleError>;

    async fn list_roles_impl(
        project_id: Option<&ProjectId>,
        filter: CatalogListRolesByIdFilter<'_>,
        pagination: PaginationQuery,
        catalog_state: Self::State,
    ) -> Result<ListRolesResponse, ListRolesError>;

    /// Delete role rows matching `filter`, optionally scoped to a single
    /// project. Mirrors [`Self::list_roles_impl`] so the same filter type
    /// drives both reads and writes. Returns the IDs of deleted rows.
    ///
    /// The implementation must refuse to run when `project_id` is `None`
    /// **and** every filter is `None` — that combination would erase every
    /// role row across every project.
    async fn delete_roles_impl<'a>(
        project_id: Option<&ProjectId>,
        filter: CatalogListRolesByIdFilter<'_>,
        transaction: <Self::Transaction as Transaction<Self::State>>::Transaction<'a>,
    ) -> Result<Vec<RoleId>, CatalogBackendError>;

    /// Lock the role row until the transaction ends and return the number of grants
    /// the role holds. While the lock is held no assignment, membership edge or grant
    /// naming this role can be added, so the count stays exact until commit.
    /// `RoleIdNotFoundInProject` if the role is not in `project_id`.
    async fn lock_role_and_count_grants_impl<'a>(
        project_id: &ProjectId,
        role_id: RoleId,
        transaction: <Self::Transaction as Transaction<Self::State>>::Transaction<'a>,
    ) -> Result<u64, DeleteRoleError>;

    async fn search_role_impl(
        project_id: &ProjectId,
        search_term: &str,
        catalog_state: Self::State,
    ) -> Result<SearchRoleResponse, SearchRolesError>;

    /// Every role in one of `project_ids` whose `(provider_id, source_id)` is exactly one
    /// of `idents`. No pagination. Each role carries its own project.
    async fn list_roles_by_idents_in_projects_impl(
        project_ids: &[&ProjectId],
        idents: &[&RoleIdent],
        catalog_state: Self::State,
    ) -> Result<Vec<Role>, CatalogBackendError>;

    /// The role in `project_id` with `ident`, read inside `transaction`.
    async fn get_role_by_ident_in_transaction_impl<'a>(
        project_id: &ProjectId,
        ident: &RoleIdent,
        transaction: <Self::Transaction as Transaction<Self::State>>::Transaction<'a>,
    ) -> Result<Option<Role>, CatalogBackendError>;

    // ---------------- Grants ----------------
    /// Apply a grant diff in one transaction, returning the grants actually created
    /// and removed. Idempotent: re-granting creates nothing, re-revoking removes
    /// nothing. Deletes are applied before writes, so a diff carrying the same grant
    /// on both sides ends in the granted state.
    async fn apply_grants_impl<'a>(
        writes: &[GrantSpec],
        deletes: &[GrantSpec],
        transaction: <Self::Transaction as Transaction<Self::State>>::Transaction<'a>,
    ) -> Result<AppliedGrants, ApplyGrantsStoreError>;

    /// Insert grants, in the transaction that creates the resource they belong to.
    /// Returns the grants actually created; an identical existing grant is skipped.
    ///
    /// Deliberately not [`Self::apply_grants_impl`] with an empty delete side: that path
    /// serializes concurrent diffs per resource, and sets a transaction-local lock
    /// timeout to do it that would then govern the rest of the caller's transaction.
    /// The serialization exists for diffs that cross — each revoking what the other
    /// adds — so an insert with no delete side has nothing to cross and needs none of it.
    async fn insert_grants_impl<'a>(
        writes: &[GrantSpec],
        transaction: <Self::Transaction as Transaction<Self::State>>::Transaction<'a>,
    ) -> Result<Vec<GrantSpec>, ApplyGrantsStoreError>;

    /// Remove every grant held by a user, returning what was removed.
    ///
    /// Needed because users are soft-deleted, so no foreign key cascade fires for
    /// them, and a returning account would otherwise regain its old grants.
    async fn delete_grants_for_user_impl<'a>(
        user_id: &UserId,
        transaction: <Self::Transaction as Transaction<Self::State>>::Transaction<'a>,
    ) -> Result<Vec<GrantSpec>, ApplyGrantsStoreError>;

    /// List direct grants matching `filter`.
    async fn list_grants_impl(
        filter: &GrantFilter,
        pagination: PaginationQuery,
        catalog_state: Self::State,
    ) -> Result<ListGrantsResultPage, ListGrantsStoreError>;

    /// One page of the direct grants held anywhere under `root`, keyset-paginated on
    /// `(created_at, grant_id)` across every resource kind the root covers.
    ///
    /// No per-row authorization: the caller gates the whole subtree at the root, and one
    /// answer there covers every member of the page.
    async fn list_grants_in_subtree_impl(
        root: SubtreeGrantRoot,
        filter: &SubtreeGrantFilter,
        pagination: PaginationQuery,
        catalog_state: Self::State,
    ) -> Result<ListSubtreeGrantsResultPage, ListGrantsStoreError>;

    /// How many namespaces a namespace-rooted subtree spans, the root included.
    ///
    /// Resolving the subtree is cheap; reading its grants is proportional to it. Callers
    /// bound the expensive half by asking this first, so an oversized subtree is refused
    /// with its actual size instead of running until a timeout.
    async fn count_subtree_namespaces_impl(
        warehouse_id: WarehouseId,
        namespace_id: NamespaceId,
        catalog_state: Self::State,
    ) -> Result<u64, ListGrantsStoreError>;

    /// At most `limit` of the grants under `root` that match `filter`, plus whether more
    /// remain — the read half of a revoke.
    ///
    /// Nothing here is authorized. The caller gates the whole batch at the root — one
    /// content-independent answer covering everything beneath it — and that gate must
    /// pass before this read runs, or a refusal reports what the subtree holds. The read
    /// is split from the delete so no row lock is held across the authorizer call.
    ///
    /// Bounded rather than paginated: removed rows are gone, so re-issuing the same
    /// request is the continuation. Termination is the caller's `created_before` ceiling,
    /// which the store binds to the database's own clock when the caller supplies none
    /// and reports back so the next call can repeat it.
    ///
    /// Grants on soft-deleted tabulars are always candidates, whatever `filter` says
    /// about listing them: an undrop restores a table together with its grants.
    async fn select_subtree_grant_candidates_impl(
        root: SubtreeGrantRoot,
        filter: &SubtreeGrantFilter,
        limit: usize,
        catalog_state: Self::State,
    ) -> Result<GrantRevokeCandidates, ListGrantsStoreError>;

    /// Remove exactly the rows named by `candidates`, returning what actually went.
    ///
    /// Idempotent: a candidate already revoked is simply absent from the result, so a
    /// retry reports the delta rather than repeating it.
    async fn revoke_grant_candidates_impl<'a>(
        root: SubtreeGrantRoot,
        candidates: &[GrantCandidate],
        transaction: <Self::Transaction as Transaction<Self::State>>::Transaction<'a>,
    ) -> Result<Vec<GrantSpec>, RevokeSubtreeGrantsStoreError>;

    /// Every grant held by any of `principals` on any of `resources`.
    ///
    /// The authorization-evaluation fetch: an authorizer that resolves inherited
    /// permissions itself asks for the request's resolved chain — server, project,
    /// warehouse, the target's ancestor namespaces, and the targets — for the
    /// principals the decision runs as. Narrowed on **both** axes, so neither a coarse
    /// resource holding one grant per principal in the deployment nor a principal
    /// holding one grant per table can make the answer large: the result is bounded by
    /// chain size times privileges per level. Unpaginated and unordered.
    ///
    /// `principals` must be the **effective** set: the acting principal plus every role
    /// they hold, transitively. `resources` must name everything that should count,
    /// including [`GrantResource::Server`](crate::service::authz::GrantResource) —
    /// nothing is implied. This resolves nothing itself, so an omitted role or ancestor
    /// costs access rather than granting it. Tag definitions are not part of any
    /// chain: a grant on a tag never bears on a decision about the objects it is
    /// attached to unless the caller asks for that tag explicitly.
    ///
    /// Each returned grant echoes the matching entry of `resources`, so tables, views
    /// and generic tables keep the kind the caller asked with — nothing is re-fetched
    /// to reconstruct it. Entries must therefore be distinct per resource: naming the
    /// same tabular twice with different kinds gets an unspecified one of them echoed.
    /// Like the resource-scoped listing (and unlike the project roll-ups), grants on
    /// soft-deleted tabulars are included.
    ///
    /// Each returned grant's `principal` is the principal that holds it, so one read for
    /// several principals can be split by grantee afterwards.
    async fn list_grants_on_resources_impl(
        principals: &[UserOrRoleId],
        resources: &[GrantResource],
        catalog_state: Self::State,
    ) -> Result<Vec<GrantSpec>, ListGrantsStoreError>;

    /// The entries of `containers` that have a live object strictly below them on which one
    /// of `principals` holds one of `privileges` as a direct grant.
    ///
    /// Below a project are its warehouses and everything in them; below a warehouse, its
    /// namespaces and tabulars; below a namespace, its descendant namespaces and the tabulars
    /// in it and in them. Server, project and tag-definition grants are never below anything.
    /// A grant on a soft-deleted tabular does not count; staged tables and deactivated
    /// warehouses count. Entries other than projects, warehouses and namespaces are never in
    /// the answer.
    ///
    /// `principals` must be the effective set, as for `list_grants_on_resources_impl`.
    /// Privileges are matched by name, never interpreted. Unordered, each entry at most once.
    /// May not yet see a grant written moments before.
    async fn list_containers_with_grants_below_impl(
        principals: &[UserOrRoleId],
        containers: &[GrantResource],
        privileges: &[&str],
        catalog_state: Self::State,
    ) -> Result<Vec<GrantResource>, ListGrantsStoreError>;

    // ---------------- Tag Management ----------------
    async fn create_tag_definition_impl<'a>(
        project_id: &ProjectId,
        request: CatalogCreateTagDefinitionRequest<'_>,
        transaction: <Self::Transaction as Transaction<Self::State>>::Transaction<'a>,
    ) -> Result<TagDefinition, CreateTagDefinitionError>;

    /// Return the tag definition scoped to its project, or `None` if absent (including
    /// when it exists in a different project). Allowed values are fetched separately.
    async fn get_tag_definition_impl(
        project_id: &ProjectId,
        tag_definition_id: TagDefinitionId,
        catalog_state: Self::State,
    ) -> Result<Option<TagDefinition>, CatalogBackendError>;

    /// Case-insensitive name lookup within the project (matches the `lower(name)`
    /// unique index).
    async fn get_tag_definition_by_name_impl(
        project_id: &ProjectId,
        name: &str,
        catalog_state: Self::State,
    ) -> Result<Option<TagDefinition>, CatalogBackendError>;

    async fn list_tag_definitions_impl(
        project_id: &ProjectId,
        pagination: PaginationQuery,
        catalog_state: Self::State,
    ) -> Result<ListTagDefinitionsResponse, ListTagDefinitionsError>;

    /// The permitted values of an enumerated definition, sorted; empty for other kinds.
    async fn get_tag_allowed_values_impl(
        tag_definition_id: TagDefinitionId,
        catalog_state: Self::State,
    ) -> Result<Vec<String>, CatalogBackendError>;

    /// Replace `name`/`description`/`scope` and add (never remove) allowed values.
    /// The widen-only / kind-immutable policy is enforced by the caller. Returns the
    /// definition and its merged allowed values (read in the same transaction, empty
    /// for non-enumerated) so the caller need not re-read after commit.
    async fn update_tag_definition_impl<'a>(
        project_id: &ProjectId,
        tag_definition_id: TagDefinitionId,
        request: UpdateTagDefinitionRequest<'_>,
        transaction: <Self::Transaction as Transaction<Self::State>>::Transaction<'a>,
    ) -> Result<(TagDefinition, Vec<String>), UpdateTagDefinitionError>;

    async fn delete_tag_definition_impl<'a>(
        project_id: &ProjectId,
        tag_definition_id: TagDefinitionId,
        transaction: <Self::Transaction as Transaction<Self::State>>::Transaction<'a>,
    ) -> Result<(), DeleteTagDefinitionError>;

    /// Attach a definition to a target. Idempotent per (target, definition, source):
    /// re-applying updates the value. Value legality is validated by the caller.
    async fn apply_tag_impl<'a>(
        tag_id: TagId,
        tag_definition_id: TagDefinitionId,
        target: TagTarget,
        value: Option<&str>,
        source: TagSource,
        transaction: <Self::Transaction as Transaction<Self::State>>::Transaction<'a>,
    ) -> Result<(Tag, bool), ApplyTagError>;

    async fn remove_tag_impl<'a>(
        tag_id: TagId,
        transaction: <Self::Transaction as Transaction<Self::State>>::Transaction<'a>,
    ) -> Result<(), RemoveTagError>;

    /// Atomically delete the `(target, definition, source)` attachment and return it
    /// (or `None` if absent). Single-statement `DELETE ... RETURNING` in the write
    /// transaction — no replica read, idempotent, and safe under concurrent deletes.
    async fn remove_tag_for_target_impl<'a>(
        target: TagTarget,
        tag_definition_id: TagDefinitionId,
        source: TagSource,
        transaction: <Self::Transaction as Transaction<Self::State>>::Transaction<'a>,
    ) -> Result<Option<Tag>, RemoveTagError>;

    /// The tags directly on `target`, each paired with its definition's name.
    async fn list_tags_for_target_impl(
        target: TagTarget,
        catalog_state: Self::State,
    ) -> Result<Vec<TagWithName>, CatalogBackendError>;

    /// The direct tags of each of `reads`, with the definition's name. A row of a
    /// [`TagsToRead::Target`] echoes that target; a row of a [`TagsToRead::AllColumnsOf`] comes
    /// back as a [`TagTarget::Column`] carrying the kind given there.
    ///
    /// The batched form of [`list_tags_for_target_impl`](Self::list_tags_for_target_impl):
    /// one round trip for a whole containment chain instead of one per object.
    ///
    /// Direct tags only: no ancestors are walked and no children expanded. For inherited
    /// tags, also name each object's ancestors, and fold the rows with
    /// [`resolve_effective_tags_from_chain`], one object at a time. An ancestor left out
    /// silently costs that object the tags it would inherit.
    ///
    /// A tabular carries only its own tags; its columns are separate targets, or are read
    /// all at once with [`TagsToRead::AllColumnsOf`].
    ///
    /// Unpaginated and unordered, with no cap: the row count is the sum over `reads` of the
    /// definitions on each, and definitions are customer data. The caller bounds the batch.
    /// Repeating a read is harmless: each row comes back once. Naming one tabular under two
    /// kinds is not: of two entries of the same shape the later one takes the rows, and a
    /// column named on its own keeps its kind over a [`TagsToRead::AllColumnsOf`] of the same
    /// tabular. A target that does not exist gives no rows, and a soft-deleted tabular keeps
    /// its tags.
    async fn list_tags_on_targets_impl(
        reads: &[TagsToRead],
        catalog_state: Self::State,
    ) -> Result<Vec<TagWithName>, CatalogBackendError>;

    /// All direct column tags on `tabular_id` (every column with a tag), each paired
    /// with its definition's name; the column is carried as the field-id in each
    /// `TagWithName`'s `Column` target. Ordered by field-id for per-column grouping.
    async fn list_column_tags_for_tabular_impl(
        warehouse_id: WarehouseId,
        tabular_id: TabularId,
        catalog_state: Self::State,
    ) -> Result<Vec<TagWithName>, CatalogBackendError>;

    /// Reverse lookup: the targets a definition is directly attached to, narrowed by
    /// `filter` (all criteria combined with AND), keyset-paginated. No hierarchy expansion.
    async fn list_tag_attachments_impl(
        tag_definition_id: TagDefinitionId,
        filter: &TagAttachmentFilter,
        pagination: PaginationQuery,
        catalog_state: Self::State,
    ) -> Result<ListTagAttachmentsResponse, ListTagAttachmentsError>;

    /// Gather candidate effective tags for `target` (direct + ancestor tags with
    /// containment distance and source). Unresolved/unfiltered; caller applies
    /// visibility + most-specific-wins.
    async fn list_effective_tag_candidates_impl(
        target: TagTarget,
        catalog_state: Self::State,
    ) -> Result<Vec<EffectiveTagCandidate>, CatalogBackendError>;

    // ---------------- Role Assignment Management ----------------
    async fn sync_role_members_by_ident_impl<'a>(
        project_id: &ProjectId,
        role: &CatalogRoleForAssignment<'_>,
        members: &[CatalogUserRoleAssignmentUser<'_>],
        transaction: <Self::Transaction as Transaction<Self::State>>::Transaction<'a>,
    ) -> Result<SyncRoleMembersResult, SyncRoleMembersError>;

    async fn sync_user_role_assignments_by_provider_impl<'a>(
        user: &CatalogUserRoleAssignmentUser<'_>,
        sync_for: SyncFor,
        project_id: &ProjectId,
        provider_id: &RoleProviderId,
        roles: &[CatalogRoleForAssignment<'_>],
        transaction: <Self::Transaction as Transaction<Self::State>>::Transaction<'a>,
    ) -> Result<SyncUserRoleAssignmentsResult, SyncUserRoleAssignmentsError>;

    async fn list_role_assignments_for_user_impl(
        user_id: &UserId,
        catalog_state: Self::State,
    ) -> Result<ListUserRoleAssignmentsResult, CatalogBackendError>;

    async fn list_role_assignments_for_role_impl(
        role_id: RoleId,
        catalog_state: Self::State,
    ) -> Result<Option<ListRoleMembersResult>, CatalogBackendError>;

    /// Every role each of `role_ids` is nested inside, transitively.
    ///
    /// Must return an entry for **every** id it was given: a role nested in
    /// nothing maps to an empty vec rather than being absent. A short result is
    /// treated as a backend error, because an omitted role cannot be told apart
    /// from one with no ancestors, and reading it as none silently unscopes
    /// every policy written against a parent role.
    async fn list_role_ancestors_impl(
        role_ids: &[RoleId],
        catalog_state: Self::State,
    ) -> Result<HashMap<RoleId, Vec<AssignedRole>>, CatalogBackendError>;

    /// The roles `user_id` is assigned to directly, in every project, each with its
    /// project. No nesting parents.
    async fn list_direct_role_assignments_for_user_impl(
        user_id: &UserId,
        catalog_state: Self::State,
    ) -> Result<Vec<AssignedRole>, CatalogBackendError>;

    async fn list_role_assignments_for_role_by_ident_impl(
        project_id: &ProjectId,
        role_ident: &RoleIdent,
        catalog_state: Self::State,
    ) -> Result<Option<ListRoleMembersResult>, CatalogBackendError>;

    async fn add_role_members_impl<'a>(
        project_id: &ArcProjectId,
        parent_role_id: RoleId,
        member_role_ids: &[RoleId],
        transaction: <Self::Transaction as Transaction<Self::State>>::Transaction<'a>,
    ) -> Result<AddRoleMembersResult, AddRoleMembersError>;

    async fn remove_role_members_impl<'a>(
        parent_role_id: RoleId,
        member_role_ids: &[RoleId],
        transaction: <Self::Transaction as Transaction<Self::State>>::Transaction<'a>,
    ) -> Result<RemoveRoleMembersResult, RemoveRoleMembersError>;

    /// Additively assign users to a role (user→role `role_assignment` rows).
    /// Idempotent (already-assigned users are skipped). The user→role relation is
    /// bipartite, so unlike `add_role_members_impl` there is no cycle risk and no
    /// advisory lock. Pre-checks user existence → `RoleAssignmentUserNotFound`
    /// (provision-then-assign).
    async fn add_user_role_assignments_impl<'a>(
        project_id: &ArcProjectId,
        role_id: RoleId,
        user_ids: &[UserId],
        transaction: <Self::Transaction as Transaction<Self::State>>::Transaction<'a>,
    ) -> Result<AddUserRoleAssignmentsResult, AddUserRoleAssignmentsError>;

    /// Remove user→role assignments. Idempotent.
    async fn remove_user_role_assignments_impl<'a>(
        role_id: RoleId,
        user_ids: &[UserId],
        transaction: <Self::Transaction as Transaction<Self::State>>::Transaction<'a>,
    ) -> Result<RemoveUserRoleAssignmentsResult, RemoveUserRoleAssignmentsError>;

    async fn list_role_memberships_impl(
        role_id: RoleId,
        direction: RoleMembershipDirection,
        catalog_state: Self::State,
    ) -> Result<Vec<RoleMembershipEntry>, CatalogBackendError>;

    /// Users whose EFFECTIVE roles change when `role_membership` edges with member
    /// endpoints `member_role_ids` are added or removed: every user assigned to any
    /// of those members or to any role in their combined descendant closure. The
    /// whole set is walked in a single query (no per-member fan-out). Runs on the
    /// caller's transaction.
    async fn affected_users_for_membership_edges_impl<'a>(
        member_role_ids: &[RoleId],
        transaction: <Self::Transaction as Transaction<Self::State>>::Transaction<'a>,
    ) -> Result<Vec<UserId>, CatalogBackendError>;

    /// Delete the role-provider sync records of `user_ids` for `provider_id` in
    /// `project_id`, so the provider re-syncs those users on their next request.
    /// Runs on the caller's transaction.
    async fn expire_role_assignment_syncs_impl<'a>(
        project_id: &ProjectId,
        provider_id: &RoleProviderId,
        user_ids: &[UserId],
        transaction: <Self::Transaction as Transaction<Self::State>>::Transaction<'a>,
    ) -> Result<(), CatalogBackendError>;

    // ---------------- Role-membership management API (cold, paginated reads) ----
    //
    // These back the public `/role/{id}/members`, `/role/{id}/member-of` and
    // `/user/{id}/roles` listings on authorizers that do NOT manage assignments
    // (Cedar/AllowAll). They are deliberately separate from the cached, full-set
    // hot-path readers above: paginating those would defeat their cache.

    /// Direct members of `role_id` (user members ∪ member roles) merged into one
    /// keyset-paginated, project-scoped listing. `type_filter` optionally restricts
    /// to one member kind.
    async fn list_direct_role_members_page(
        project_id: &ProjectId,
        role_id: RoleId,
        type_filter: Option<RoleMemberKind>,
        pagination: PaginationQuery,
        catalog_state: Self::State,
    ) -> Result<ListCatalogRoleMembersPage>;

    /// Direct roles `role_id` is a member of, keyset-paginated and project-scoped.
    async fn list_direct_role_member_of_page(
        project_id: &ProjectId,
        role_id: RoleId,
        pagination: PaginationQuery,
        catalog_state: Self::State,
    ) -> Result<ListRolesPage>;

    /// Direct roles a user is assigned to, keyset-paginated and project-scoped.
    ///
    /// `Ok(None)` signals the user does not exist in the catalog (the handler maps
    /// it to 404); `Ok(Some(page))` is a user that exists, whose page may be empty.
    /// Backends that cannot prove non-existence (e.g. OpenFGA-only users) return
    /// `Some`.
    async fn list_direct_user_roles_page(
        project_id: &ProjectId,
        user_id: &UserId,
        pagination: PaginationQuery,
        catalog_state: Self::State,
    ) -> Result<Option<ListRolesPage>>;

    /// Transitive members of `role_id` — every user assigned to the role or any
    /// role in its downward membership closure, plus every role in that closure
    /// (root excluded) — merged into one keyset-paginated, project-scoped listing.
    /// `type_filter` optionally restricts to one member kind. Rows carry
    /// `created_at = None` (a transitive member has no single defining edge).
    async fn list_transitive_role_members_page(
        project_id: &ProjectId,
        role_id: RoleId,
        type_filter: Option<RoleMemberKind>,
        pagination: PaginationQuery,
        catalog_state: Self::State,
    ) -> Result<ListCatalogRoleMembersPage>;

    /// The full effective (transitive) role set a user holds — direct assignments
    /// plus every role reachable upward through membership — keyset-paginated and
    /// project-scoped. `Ok(None)` signals the user does not exist (handler → 404);
    /// `Ok(Some(page))` is an existing user, whose page may be empty.
    async fn list_transitive_user_roles_page(
        project_id: &ProjectId,
        user_id: &UserId,
        pagination: PaginationQuery,
        catalog_state: Self::State,
    ) -> Result<Option<ListRolesPage>>;

    /// The full transitive member-of set of `role_id` — every role it effectively
    /// belongs to, reachable upward through membership (root excluded) — keyset-
    /// paginated and project-scoped. Rows carry `created_at = None` (a transitive
    /// ancestor has no single defining edge).
    async fn list_transitive_role_member_of_page(
        project_id: &ProjectId,
        role_id: RoleId,
        pagination: PaginationQuery,
        catalog_state: Self::State,
    ) -> Result<ListRolesPage>;

    /// Fetch raw membership identity for `user_ids` (nullable name/email + type),
    /// in any order. Unknown ids are simply absent — an assignment-managing
    /// authorizer may reference a not-yet-provisioned user, which the API layer
    /// then hydrates to id-only. Reads the raw `users.name`, NOT the
    /// `display_user_name` placeholder, so a nameless user surfaces with
    /// `name = None`. Used to hydrate the authorizer-arm members listing.
    async fn list_user_membership_entries(
        user_ids: &[UserId],
        catalog_state: Self::State,
    ) -> Result<Vec<UserMembershipEntry>>;

    // ---------------- User Management API ----------------
    /// Insert or update a user. `mode` controls whether an existing row is
    /// overwritten unconditionally ([`UserUpsertMode::Overwrite`], the explicit
    /// create/update endpoints) or only an un-named role-provider stub is
    /// backfilled ([`UserUpsertMode::BackfillUnnamedStub`], the first-login hook).
    /// The backfill guard is applied atomically, so a row that already carries a
    /// real name is never clobbered, even by a concurrent role-provider sync.
    async fn create_or_update_user<'a>(
        user_id: &UserId,
        name: &str,
        // If None, set the email to None.
        email: Option<&str>,
        last_updated_with: UserLastUpdatedWith,
        user_type: UserType,
        mode: UserUpsertMode,
        transaction: <Self::Transaction as Transaction<Self::State>>::Transaction<'a>,
    ) -> Result<CreateOrUpdateUserResponse>;

    async fn search_user(
        search_term: &str,
        catalog_state: Self::State,
    ) -> Result<SearchUserResponse>;

    /// Return Ok(vec[]) if the user does not exist.
    async fn list_user(
        filter_user_id: Option<Vec<UserId>>,
        filter_name: Option<String>,
        pagination: PaginationQuery,
        catalog_state: Self::State,
    ) -> Result<ListUsersResponse>;

    /// Soft-deletes the user and removes their role assignments and provider sync
    /// records (so a deleted user is not a member of any role, matching the OpenFGA
    /// authorizer). Returns `None` if no active user has this id, else the row as it
    /// was before the delete and the roles the user was assigned to. Use
    /// [`CatalogUserOps::delete_user`], which records the user's assignments.
    async fn delete_user_impl<'a>(
        user_id: UserId,
        transaction: <Self::Transaction as Transaction<Self::State>>::Transaction<'a>,
    ) -> Result<Option<DeletedUser>>;

    // ---------------- SCIM ----------------
    async fn scim_list_users_impl(
        filter: Option<ScimUserFilter>,
        offset: i64,
        limit: i64,
        state: Self::State,
    ) -> std::result::Result<(Vec<ScimUser>, i64), CatalogBackendError>;

    async fn scim_get_user_impl(
        id: uuid::Uuid,
        state: Self::State,
    ) -> std::result::Result<Option<ScimUser>, CatalogBackendError>;

    async fn scim_get_user_in_transaction_impl<'a>(
        id: uuid::Uuid,
        transaction: <Self::Transaction as Transaction<Self::State>>::Transaction<'a>,
    ) -> std::result::Result<Option<ScimUser>, CatalogBackendError>;

    async fn scim_lock_user_impl<'a>(
        id: uuid::Uuid,
        transaction: <Self::Transaction as Transaction<Self::State>>::Transaction<'a>,
    ) -> std::result::Result<Option<ScimUser>, CatalogBackendError>;

    async fn scim_get_user_by_user_id_impl(
        user_id: &UserId,
        state: Self::State,
    ) -> std::result::Result<Option<ScimUser>, CatalogBackendError>;

    async fn scim_create_user_impl<'a>(
        id: uuid::Uuid,
        new: &NewScimUser<'_>,
        transaction: <Self::Transaction as Transaction<Self::State>>::Transaction<'a>,
    ) -> std::result::Result<ScimUser, ScimStoreError>;

    async fn scim_update_user_impl<'a>(
        id: uuid::Uuid,
        update: &ScimUserUpdate<'_>,
        transaction: <Self::Transaction as Transaction<Self::State>>::Transaction<'a>,
    ) -> std::result::Result<Option<ScimUser>, ScimStoreError>;

    async fn scim_delete_user_impl<'a>(
        id: uuid::Uuid,
        transaction: <Self::Transaction as Transaction<Self::State>>::Transaction<'a>,
    ) -> std::result::Result<bool, CatalogBackendError>;

    async fn scim_list_groups_impl(
        project_id: &ProjectId,
        provider_id: &RoleProviderId,
        filter: Option<ScimGroupFilter>,
        offset: i64,
        limit: i64,
        state: Self::State,
    ) -> std::result::Result<(Vec<ScimGroup>, i64), CatalogBackendError>;

    async fn scim_get_group_impl(
        id: uuid::Uuid,
        state: Self::State,
    ) -> std::result::Result<Option<ScimGroup>, CatalogBackendError>;

    async fn scim_lock_group_impl<'a>(
        id: uuid::Uuid,
        transaction: <Self::Transaction as Transaction<Self::State>>::Transaction<'a>,
    ) -> std::result::Result<Option<ScimGroup>, CatalogBackendError>;

    async fn scim_get_group_by_ident_impl(
        project_id: &ProjectId,
        provider_id: &RoleProviderId,
        source_id: &RoleSourceId,
        state: Self::State,
    ) -> std::result::Result<Option<ScimGroup>, CatalogBackendError>;

    async fn scim_create_group_impl<'a>(
        group: &NewScimGroup<'_>,
        transaction: <Self::Transaction as Transaction<Self::State>>::Transaction<'a>,
    ) -> std::result::Result<ScimGroup, ScimStoreError>;

    async fn scim_update_group_impl<'a>(
        id: uuid::Uuid,
        display_name: &str,
        external_id: Option<&str>,
        transaction: <Self::Transaction as Transaction<Self::State>>::Transaction<'a>,
    ) -> std::result::Result<Option<ScimGroup>, ScimStoreError>;

    async fn scim_delete_group_impl<'a>(
        id: uuid::Uuid,
        transaction: <Self::Transaction as Transaction<Self::State>>::Transaction<'a>,
    ) -> std::result::Result<bool, CatalogBackendError>;

    async fn scim_group_members_impl(
        group: &ScimGroup,
        state: Self::State,
    ) -> std::result::Result<Vec<ScimUser>, CatalogBackendError>;

    async fn scim_group_members_in_transaction_impl<'a>(
        group: &ScimGroup,
        transaction: <Self::Transaction as Transaction<Self::State>>::Transaction<'a>,
    ) -> std::result::Result<Vec<ScimUser>, CatalogBackendError>;

    async fn scim_record_user_cleanup_impl<'a>(
        user_id: &UserId,
        scim_id: uuid::Uuid,
        transaction: <Self::Transaction as Transaction<Self::State>>::Transaction<'a>,
    ) -> std::result::Result<(), CatalogBackendError>;

    async fn scim_get_pending_user_cleanup_by_user_id_impl(
        user_id: &UserId,
        state: Self::State,
    ) -> std::result::Result<Option<PendingScimUserCleanup>, CatalogBackendError>;

    async fn scim_get_pending_user_cleanup_by_user_id_in_transaction_impl<'a>(
        user_id: &UserId,
        transaction: <Self::Transaction as Transaction<Self::State>>::Transaction<'a>,
    ) -> std::result::Result<Option<PendingScimUserCleanup>, CatalogBackendError>;

    async fn scim_get_pending_user_cleanup_by_scim_id_impl(
        scim_id: uuid::Uuid,
        state: Self::State,
    ) -> std::result::Result<Option<PendingScimUserCleanup>, CatalogBackendError>;

    async fn scim_delete_pending_user_cleanup_impl<'a>(
        user_id: &UserId,
        generation: i64,
        transaction: <Self::Transaction as Transaction<Self::State>>::Transaction<'a>,
    ) -> std::result::Result<bool, CatalogBackendError>;

    // ---------------- Endpoint Statistics ----------------
    /// Get endpoint statistics for the project
    ///
    /// We'll return statistics for the time-frame end - interval until end.
    /// If `status_codes` is None, return all status codes.
    async fn get_endpoint_statistics(
        project_id: ArcProjectId,
        warehouse_id: WarehouseFilter,
        range_specifier: TimeWindowSelector,
        status_codes: Option<&[u16]>,
        catalog_state: Self::State,
    ) -> Result<EndpointStatisticsResponse>;

    // ------------- Tasks -------------
    async fn pick_new_task_impl(
        request: PickTaskRequest<'_>,
        state: Self::State,
    ) -> Result<Option<Task>>;

    async fn task_queue_demand_impl(
        request: TaskQueueDemandRequest<'_>,
        state: Self::State,
    ) -> std::result::Result<TaskQueueDemand, CatalogBackendError>;

    async fn task_queue_oldest_due_impl(
        request: TaskQueueDemandRequest<'_>,
        state: Self::State,
    ) -> std::result::Result<Option<chrono::DateTime<chrono::Utc>>, CatalogBackendError>;

    async fn resolve_tasks_impl(
        scope: TaskResolveScope,
        task_ids: &[TaskId],
        state: Self::State,
    ) -> Result<Vec<ResolvedTask>, ResolveTasksError>;

    async fn record_task_success_impl(
        id: TaskAttemptId,
        message: Option<&str>,
        transaction: &mut <Self::Transaction as Transaction<Self::State>>::Transaction<'_>,
    ) -> Result<()>;

    async fn record_task_failure_impl(
        id: TaskAttemptId,
        error_details: &str,
        max_retries: i32, // Max retries from task config, used to determine if we should mark the task as failed or retry
        retry_decision: &RetryDecision, // What follows the attempt; a retry is ignored after max_retries
        transaction: &mut <Self::Transaction as Transaction<Self::State>>::Transaction<'_>,
    ) -> Result<()>;

    /// Get task details by task id.
    /// Return Ok(None) if the task does not exist.
    async fn get_task_details_impl(
        task_id: TaskId,
        scope: TaskDetailsScope,
        num_attempts: u16, // Number of attempts to retrieve in the task details
        state: Self::State,
    ) -> Result<Option<TaskDetails>, GetTaskDetailsError>;

    /// List tasks
    async fn list_tasks_impl(
        filter: &TaskFilter,
        query: &ListTasksRequest,
        transaction: <Self::Transaction as Transaction<Self::State>>::Transaction<'_>,
    ) -> Result<TaskList>;

    /// Enqueue a batch of tasks to a task queue.
    ///
    /// There can only be a single task running or pending for a (`entity_id`, `queue_name`) tuple.
    /// Any resubmitted pending/running task will be omitted from the returned task ids.
    ///
    /// CAUTION: `tasks` may be longer than the returned `Vec<TaskId>`.
    async fn enqueue_tasks_impl(
        queue_name: &'static TaskQueueName,
        tasks: Vec<TaskInput>,
        transaction: <Self::Transaction as Transaction<Self::State>>::Transaction<'_>,
    ) -> Result<Vec<TaskId>>;

    /// Enqueue a single task. Reports the active task with the same key if there is one.
    async fn enqueue_task_impl(
        queue_name: &'static TaskQueueName,
        task: TaskInput,
        transaction: <Self::Transaction as Transaction<Self::State>>::Transaction<'_>,
    ) -> Result<EnqueueOutcome>;

    async fn reparent_pending_task_impl(
        queue_name: &TaskQueueName,
        legacy_queue_names: &[&TaskQueueName],
        task_id: TaskId,
        new_parent: TaskId,
        task_data: serde_json::Value,
        transaction: <Self::Transaction as Transaction<Self::State>>::Transaction<'_>,
    ) -> Result<bool>;

    // ------------- Task schedules -------------
    /// The interval is already validated.
    async fn upsert_task_schedule_impl(
        schedule: TaskScheduleUpsert,
        transaction: <Self::Transaction as Transaction<Self::State>>::Transaction<'_>,
    ) -> Result<TaskSchedule, UpsertTaskScheduleError>;

    async fn list_task_schedules_impl(
        filter: &TaskScheduleFilter,
        transaction: <Self::Transaction as Transaction<Self::State>>::Transaction<'_>,
    ) -> Result<Vec<TaskSchedule>, TaskScheduleStoreError>;

    async fn delete_task_schedule_impl(
        schedule_id: TaskScheduleId,
        transaction: <Self::Transaction as Transaction<Self::State>>::Transaction<'_>,
    ) -> Result<bool, TaskScheduleStoreError>;

    async fn list_project_task_schedule_states_impl(
        queue_name: &TaskQueueName,
        schedule_key: &str,
        transaction: <Self::Transaction as Transaction<Self::State>>::Transaction<'_>,
    ) -> Result<Vec<ProjectTaskScheduleState>, TaskScheduleStoreError>;

    async fn delete_warehouse_task_schedules_impl(
        warehouse_id: WarehouseId,
        transaction: <Self::Transaction as Transaction<Self::State>>::Transaction<'_>,
    ) -> Result<(), TaskScheduleStoreError>;

    async fn trigger_task_schedule_impl(
        schedule_id: TaskScheduleId,
        transaction: <Self::Transaction as Transaction<Self::State>>::Transaction<'_>,
    ) -> Result<EnqueueOutcome, TriggerTaskScheduleError>;

    async fn materialize_due_task_schedules_impl(
        limit: i64,
        transaction: <Self::Transaction as Transaction<Self::State>>::Transaction<'_>,
    ) -> Result<Vec<MaterializedTick>, TaskScheduleStoreError>;

    /// Cancel scheduled tasks matching the filter.
    ///
    /// If `cancel_running_and_should_stop` is true, also cancel tasks in the `running` and `should-stop` states.
    /// If `queue_name` is `None`, cancel tasks in all queues.
    async fn cancel_scheduled_tasks_impl(
        queue_name: Option<&TaskQueueName>,
        legacy_queue_names: &[&TaskQueueName],
        filter: CancelTasksFilter,
        cancel_running_and_should_stop: bool,
        transaction: <Self::Transaction as Transaction<Self::State>>::Transaction<'_>,
    ) -> Result<()>;

    /// Report progress and heartbeat the task. Also checks whether the task should continue to run.
    async fn check_and_heartbeat_task_impl(
        id: TaskAttemptId,
        transaction: <Self::Transaction as Transaction<Self::State>>::Transaction<'_>,
        progress: f32,
        execution_details: Option<serde_json::Value>,
    ) -> Result<TaskCheckState>;

    /// Sends stop signals to the tasks.
    /// Only affects tasks in the `running` state.
    ///
    /// It is up to the task handler to decide if it can stop.
    async fn stop_tasks_impl(
        task_ids: &[TaskId],
        transaction: <Self::Transaction as Transaction<Self::State>>::Transaction<'_>,
    ) -> Result<()>;

    /// Reschedule tasks to run at a specific time by setting `scheduled_for` to the provided timestamp.
    /// If `scheduled_for` is `None`, the tasks run now.
    /// Only affects tasks in the `Scheduled` or `Stopping` state. Returns each moved task by id,
    /// with its queue name as stored and the time it was scheduled for before the move.
    async fn run_tasks_at_impl(
        task_ids: &[TaskId],
        scheduled_for: Option<chrono::DateTime<chrono::Utc>>,
        transaction: <Self::Transaction as Transaction<Self::State>>::Transaction<'_>,
    ) -> Result<HashMap<TaskId, MovedTask>>;

    async fn set_task_queue_config_impl(
        project_id: ArcProjectId,
        warehouse_id: Option<WarehouseId>,
        queue_name: &TaskQueueName,
        config: &SetTaskQueueConfigRequest,
        transaction: <Self::Transaction as Transaction<Self::State>>::Transaction<'_>,
    ) -> Result<()>;

    async fn get_task_queue_config_impl(
        filter: &TaskQueueConfigFilter,
        queue_name: &TaskQueueName,
        state: Self::State,
    ) -> Result<Option<GetTaskQueueConfigResponse>>;

    async fn cleanup_task_logs_older_than(
        transaction: <Self::Transaction as Transaction<Self::State>>::Transaction<'_>,
        retention_period: Duration,
        project_id: &ProjectId,
    ) -> Result<()>;

    // ---------------- Idempotency ----------------
    /// Check if an idempotency key exists (SELECT on write pool).
    async fn check_idempotency_key_impl(
        warehouse_id: WarehouseId,
        key: &crate::service::idempotency::IdempotencyKey,
        endpoint: crate::api::endpoints::EndpointFlat,
        state: Self::State,
    ) -> Result<crate::service::idempotency::IdempotencyCheck>;

    /// Insert an idempotency key inside a transaction (INSERT ... ON CONFLICT DO NOTHING).
    /// Returns `true` if inserted, `false` if conflict.
    async fn try_insert_idempotency_key_impl<'a>(
        warehouse_id: WarehouseId,
        info: &crate::service::idempotency::IdempotencyInfo,
        transaction: <Self::Transaction as Transaction<Self::State>>::Transaction<'a>,
    ) -> Result<bool>;
}
