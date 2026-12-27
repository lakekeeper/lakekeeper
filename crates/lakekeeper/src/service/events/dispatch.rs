use std::{
    fmt::{Debug, Display},
    future::Future,
    sync::{
        Arc,
        atomic::{AtomicUsize, Ordering},
    },
    time::Instant,
};

use axum_prometheus::metrics;
use futures::FutureExt;
use tokio::sync::{Notify, RwLock};

use super::types;
use crate::{api::ArcRequestMetadata, service::UserWrite};

pub(crate) const METRIC_EVENT_LISTENER_DURATION_SECONDS: &str =
    "lakekeeper_event_listener_duration_seconds";
pub(crate) const METRIC_EVENT_TYPE_LABEL: &str = "event_type";
pub(crate) const METRIC_LISTENER_LABEL: &str = "listener";

/// Prometheus histogram for event listener execution duration. Registered
/// lazily on first use.
pub(crate) static LISTENER_DURATION_HISTOGRAM: std::sync::LazyLock<()> =
    std::sync::LazyLock::new(|| {
        metrics::describe_histogram!(
            METRIC_EVENT_LISTENER_DURATION_SECONDS,
            "Duration of event listener execution in seconds"
        );
    });

fn record_listener_duration(
    event_type: &'static str,
    listener_name: String,
    elapsed: std::time::Duration,
) {
    metrics::histogram!(
        METRIC_EVENT_LISTENER_DURATION_SECONDS,
        METRIC_EVENT_TYPE_LABEL => event_type,
        METRIC_LISTENER_LABEL => listener_name,
    )
    .record(elapsed.as_secs_f64());
}

/// Macro to dispatch events to all listeners with error logging.
///
/// Snapshots the listener list (acquiring + releasing the read lock) *before*
/// awaiting any futures, so no lock guard is held across an `.await` point.
///
/// Each listener call is timed and recorded in
/// [`METRIC_EVENT_LISTENER_DURATION_SECONDS`]. Listeners are timed concurrently
/// within a single task (`join_all` does not spawn), so the duration recorded
/// for each listener is its wall-clock *contribution to the response latency*,
/// not its isolated execution time. A listener that blocks the executor —
/// synchronous CPU work or a blocking call instead of `.await` — stalls its
/// siblings' polling and inflates their recorded durations too. This is
/// acceptable: such a listener violates the light-weight [`EventListener`]
/// contract, and the per-listener `warn!` still names the offender.
macro_rules! dispatch_event {
    ($self:ident, $method:ident, $event:expr) => {{
        // Ensure the histogram metric description is registered.
        let _ = &*$crate::service::events::dispatch::LISTENER_DURATION_HISTOGRAM;

        // Snapshot under the lock, then drop the guard before any await. Unconstrained, so the
        // coop budget never defers the snapshot: with the lock free, it is taken on the first
        // poll and the event reaches the listeners registered when it was dispatched.
        let listeners: Vec<Arc<dyn EventListener>> =
            tokio::task::unconstrained($self.0.read()).await.clone();
        let event_type = stringify!($method);
        futures::future::join_all(listeners.iter().map(|listener| {
            let start = Instant::now();
            let listener_name = listener.to_string();
            listener.$method($event.clone()).map(move |result| {
                let elapsed = start.elapsed();
                if let Err(e) = &result {
                    tracing::warn!(
                        "Listener '{}' encountered error on {} (took {:.1?}): {e:?}",
                        listener_name,
                        event_type,
                        elapsed,
                    );
                }
                $crate::service::events::dispatch::record_listener_duration(
                    event_type,
                    listener_name,
                    elapsed,
                );
            })
        }))
        .await;
    }};
}

/// Run `dispatch` up to its first `Pending`, here on the caller's path, and spawn the rest.
///
/// [`dispatch_event!`] polls every listener on its first poll, so a listener that keeps the
/// [`EventListener`] contract has finished when this returns: its record is written before the
/// caller answers the request. A listener that is still waiting continues on a spawned task
/// with the caller's span, so it never delays the caller.
///
/// # Panics
///
/// If `dispatch` does not finish on its first poll and no Tokio runtime is running.
pub(crate) fn dispatch_inline_or_spawn(dispatch: impl Future<Output = ()> + Send + 'static) {
    use tracing::Instrument as _;

    let mut dispatch = Box::pin(dispatch.instrument(tracing::Span::current()));
    if dispatch.as_mut().now_or_never().is_none() {
        tokio::spawn(dispatch);
    }
}

/// Collection of event listeners invoked after successful operations.
///
/// Cloning an `EventDispatcher` produces a second handle that shares the same
/// underlying listener list — listeners appended to either handle are visible
/// to both. This allows a sub-system (e.g. `CachedRoleProvider`) to receive a
/// clone *before* the full listener set is assembled, and still dispatch to
/// every listener that is registered later.
#[derive(Clone, Default)]
struct PendingDispatches {
    count: Arc<AtomicUsize>,
    idle: Arc<Notify>,
}

#[derive(Clone)]
pub struct EventDispatcher(
    pub(crate) Arc<RwLock<Vec<Arc<dyn EventListener>>>>,
    Arc<PendingDispatches>,
);

impl core::fmt::Debug for EventDispatcher {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        // Avoid blocking in Debug; show pointer identity instead of contents.
        f.debug_tuple("EventDispatcher")
            .field(&Arc::as_ptr(&self.0))
            .finish()
    }
}

impl EventDispatcher {
    #[must_use]
    pub fn new(listeners: Vec<Arc<dyn EventListener>>) -> Self {
        Self(
            Arc::new(RwLock::new(listeners)),
            Arc::new(PendingDispatches::default()),
        )
    }

    /// Register an additional listener.
    ///
    /// Because all clones share the same inner list, this is visible to every
    /// clone of this dispatcher regardless of when the clone was made.
    pub async fn append(&self, listener: Arc<dyn EventListener>) {
        self.0.write().await.push(listener);
    }

    /// Dispatch `dispatch` on a spawned task tracked by the pending-dispatch barrier.
    pub(crate) fn spawn_detached(&self, dispatch: impl Future<Output = ()> + Send + 'static) {
        struct PendingGuard(Arc<PendingDispatches>);

        impl Drop for PendingGuard {
            fn drop(&mut self) {
                if self.0.count.fetch_sub(1, Ordering::AcqRel) == 1 {
                    self.0.idle.notify_one();
                }
            }
        }

        let pending = Arc::clone(&self.1);
        pending.count.fetch_add(1, Ordering::AcqRel);
        tokio::spawn(async move {
            let _guard = PendingGuard(pending);
            dispatch.await;
        });
    }

    /// Wait until every dispatch spawned through [`Self::spawn_detached`] has finished.
    ///
    /// Test helper to establish a barrier before attaching a listener: the dispatcher is
    /// shared by clones, so a task still pending when a listener is registered would
    /// otherwise deliver an event recorded before the listener existed.
    #[cfg(any(test, feature = "test-utils"))]
    pub async fn wait_for_pending_dispatches(&self) {
        while self.1.count.load(Ordering::Acquire) != 0 {
            self.1.idle.notified().await;
        }
        self.1.idle.notify_one();
    }
}

impl Display for EventDispatcher {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        // Best-effort non-blocking display; skip listing if lock is contended.
        match self.0.try_read() {
            Ok(listeners) => {
                write!(f, "EventDispatcher with [")?;
                for (idx, hook) in listeners.iter().enumerate() {
                    if idx > 0 {
                        write!(f, ", ")?;
                    }
                    write!(f, "{hook}")?;
                }
                write!(f, "]")
            }
            Err(_) => write!(f, "EventDispatcher(locked)"),
        }
    }
}

impl EventDispatcher {
    pub(crate) async fn transaction_committed(&self, event: types::CommitTransactionEvent) {
        dispatch_event!(self, transaction_committed, event);
    }

    pub(crate) async fn table_dropped(&self, event: types::DropTableEvent) {
        dispatch_event!(self, table_dropped, event);
    }

    pub(crate) async fn table_registered(&self, event: types::RegisterTableEvent) {
        dispatch_event!(self, table_registered, event);
    }

    pub(crate) async fn table_created(&self, event: types::CreateTableEvent) {
        dispatch_event!(self, table_created, event);
    }

    pub(crate) async fn table_renamed(&self, event: types::RenameTableEvent) {
        dispatch_event!(self, table_renamed, event);
    }

    pub(crate) async fn table_loaded(&self, event: types::LoadTableEvent) {
        dispatch_event!(self, table_loaded, event);
    }

    pub(crate) async fn view_created(&self, event: types::CreateViewEvent) {
        dispatch_event!(self, view_created, event);
    }

    pub(crate) async fn view_registered(&self, event: types::RegisterViewEvent) {
        dispatch_event!(self, view_registered, event);
    }

    pub(crate) async fn view_committed(&self, event: types::CommitViewEvent) {
        dispatch_event!(self, view_committed, event);
    }

    pub(crate) async fn view_dropped(&self, event: types::DropViewEvent) {
        dispatch_event!(self, view_dropped, event);
    }

    pub(crate) async fn view_renamed(&self, event: types::RenameViewEvent) {
        dispatch_event!(self, view_renamed, event);
    }

    pub(crate) async fn view_loaded(&self, event: types::LoadViewEvent) {
        dispatch_event!(self, view_loaded, event);
    }

    pub(crate) async fn generic_table_created(&self, event: types::CreateGenericTableEvent) {
        dispatch_event!(self, generic_table_created, event);
    }

    pub(crate) async fn generic_table_dropped(&self, event: types::DropGenericTableEvent) {
        dispatch_event!(self, generic_table_dropped, event);
    }

    pub(crate) async fn generic_table_loaded(&self, event: types::LoadGenericTableEvent) {
        dispatch_event!(self, generic_table_loaded, event);
    }

    pub(crate) async fn generic_table_renamed(&self, event: types::RenameGenericTableEvent) {
        dispatch_event!(self, generic_table_renamed, event);
    }

    pub(crate) async fn tabular_undropped(&self, event: types::UndropTabularEvent) {
        dispatch_event!(self, tabular_undropped, event);
    }

    pub(crate) async fn project_created(&self, event: types::CreateProjectEvent) {
        dispatch_event!(self, project_created, event);
    }

    pub(crate) async fn warehouse_created(&self, event: types::CreateWarehouseEvent) {
        dispatch_event!(self, warehouse_created, event);
    }

    pub(crate) async fn warehouse_deleted(&self, event: types::DeleteWarehouseEvent) {
        dispatch_event!(self, warehouse_deleted, event);
    }

    pub(crate) async fn warehouse_protection_set(&self, event: types::SetWarehouseProtectionEvent) {
        dispatch_event!(self, warehouse_protection_set, event);
    }

    pub(crate) async fn warehouse_managed_by_set(&self, event: types::SetWarehouseManagedByEvent) {
        dispatch_event!(self, warehouse_managed_by_set, event);
    }

    pub(crate) async fn warehouse_renamed(&self, event: types::RenameWarehouseEvent) {
        dispatch_event!(self, warehouse_renamed, event);
    }

    pub(crate) async fn warehouse_delete_profile_updated(
        &self,
        event: types::UpdateWarehouseDeleteProfileEvent,
    ) {
        dispatch_event!(self, warehouse_delete_profile_updated, event);
    }

    pub(crate) async fn warehouse_format_version_policy_updated(
        &self,
        event: types::UpdateWarehouseFormatVersionPolicyEvent,
    ) {
        dispatch_event!(self, warehouse_format_version_policy_updated, event);
    }

    pub(crate) async fn warehouse_storage_updated(
        &self,
        event: types::UpdateWarehouseStorageEvent,
    ) {
        dispatch_event!(self, warehouse_storage_updated, event);
    }

    pub(crate) async fn warehouse_storage_credential_updated(
        &self,
        event: types::UpdateWarehouseStorageCredentialEvent,
    ) {
        dispatch_event!(self, warehouse_storage_credential_updated, event);
    }

    pub(crate) async fn task_queue_config_set(&self, event: types::SetTaskQueueConfigEvent) {
        dispatch_event!(self, task_queue_config_set, event);
    }

    pub(crate) async fn namespace_protection_set(&self, event: types::SetNamespaceProtectionEvent) {
        dispatch_event!(self, namespace_protection_set, event);
    }

    pub(crate) async fn namespace_created(&self, event: types::CreateNamespaceEvent) {
        dispatch_event!(self, namespace_created, event);
    }

    pub(crate) async fn namespace_dropped(&self, event: types::DropNamespaceEvent) {
        dispatch_event!(self, namespace_dropped, event);
    }

    pub(crate) async fn namespace_moved(&self, event: types::MoveNamespaceEvent) {
        dispatch_event!(self, namespace_moved, event);
    }

    pub(crate) async fn namespace_properties_updated(
        &self,
        event: types::UpdateNamespacePropertiesEvent,
    ) {
        dispatch_event!(self, namespace_properties_updated, event);
    }

    pub(crate) async fn authorization_failed(&self, event: types::AuthorizationFailedEvent) {
        dispatch_event!(self, authorization_failed, event);
    }

    pub(crate) async fn authorization_succeeded(&self, event: types::AuthorizationSucceededEvent) {
        dispatch_event!(self, authorization_succeeded, event);
    }

    pub(crate) async fn idempotent_replay_served(&self, event: types::IdempotentReplayEvent) {
        dispatch_event!(self, idempotent_replay_served, event);
    }

    /// Hand an operation record to every listener.
    ///
    /// Public, so an extension can dispatch its own records: build an
    /// [`OperationRecord`](crate::audit::OperationRecord) and call its `dispatch`, which
    /// calls this while records are built (see [`crate::audit::enabled`]). A listener error
    /// is logged, not returned.
    pub async fn operation_recorded(&self, event: types::OperationRecordedEvent) {
        dispatch_event!(self, operation_recorded, event);
    }

    // ===== Role Events =====

    pub(crate) async fn role_created(&self, event: types::CreateRoleEvent) {
        dispatch_event!(self, role_created, event);
    }

    pub(crate) async fn role_deleted(&self, event: types::DeleteRoleEvent) {
        dispatch_event!(self, role_deleted, event);
    }

    pub(crate) async fn role_updated(&self, event: types::UpdateRoleEvent) {
        dispatch_event!(self, role_updated, event);
    }

    // ===== User Events =====
    //
    // A request never awaits a user event: the only entry points spawn. The per-event
    // methods are private to this module, so no caller can await one by mistake.

    async fn user_created(&self, event: types::UserCreatedEvent) {
        dispatch_event!(self, user_created, event);
    }

    async fn user_updated(&self, event: types::UserUpdatedEvent) {
        dispatch_event!(self, user_updated, event);
    }

    async fn user_deleted(&self, event: types::UserDeletedEvent) {
        dispatch_event!(self, user_deleted, event);
    }

    /// Dispatch the events of `writes`, in order, on a spawned task. Call after the
    /// write committed.
    pub(crate) fn users_written_async(
        &self,
        writes: impl IntoIterator<Item = UserWrite>,
        request_metadata: Option<&ArcRequestMetadata>,
    ) {
        let events: Vec<_> = writes
            .into_iter()
            .map(|write| types::UserWrittenEvent::new(write, request_metadata.cloned()))
            .collect();
        if events.is_empty() {
            return;
        }
        let dispatcher = self.clone();
        tokio::spawn(async move {
            for event in events {
                // A yield point per event, so a large role sync shares the worker thread.
                tokio::task::consume_budget().await;
                match event {
                    types::UserWrittenEvent::Created(event) => {
                        dispatcher.user_created(event).await;
                    }
                    types::UserWrittenEvent::Updated(event) => {
                        dispatcher.user_updated(event).await;
                    }
                }
            }
        });
    }

    /// Dispatch `event` on a spawned task. Call after the delete committed.
    pub(crate) fn user_deleted_async(&self, event: types::UserDeletedEvent) {
        let dispatcher = self.clone();
        tokio::spawn(async move {
            dispatcher.user_deleted(event).await;
        });
    }

    // ===== Tag Definition Events =====

    pub(crate) async fn tag_definition_created(&self, event: types::CreateTagDefinitionEvent) {
        dispatch_event!(self, tag_definition_created, event);
    }

    pub(crate) async fn tag_definition_updated(&self, event: types::UpdateTagDefinitionEvent) {
        dispatch_event!(self, tag_definition_updated, event);
    }

    pub(crate) async fn tag_definition_deleted(&self, event: types::DeleteTagDefinitionEvent) {
        dispatch_event!(self, tag_definition_deleted, event);
    }

    // ===== Tag Attachment Events =====

    pub(crate) async fn tag_applied(&self, event: types::TagAppliedEvent) {
        dispatch_event!(self, tag_applied, event);
    }

    pub(crate) async fn tag_removed(&self, event: types::TagRemovedEvent) {
        dispatch_event!(self, tag_removed, event);
    }

    // ===== Grant Events =====

    // Emitted once per request, carrying everything it created and removed. Emitters:
    // the grant apply endpoints, and the cascade when a user is deleted.
    pub(crate) async fn grants_changed(&self, event: types::GrantsChangedEvent) {
        dispatch_event!(self, grants_changed, event);
    }

    // ===== Role Assignment Sync Events =====

    pub(crate) async fn role_members_synced(&self, event: types::RoleMembersSyncedEvent) {
        dispatch_event!(self, role_members_synced, event);
    }

    pub(crate) async fn user_role_assignments_synced(
        &self,
        event: types::UserRoleAssignmentsSyncedEvent,
    ) {
        dispatch_event!(self, user_role_assignments_synced, event);
    }

    pub(crate) async fn namespace_metadata_loaded(
        &self,
        event: types::NamespaceMetadataLoadedEvent,
    ) {
        dispatch_event!(self, namespace_metadata_loaded, event);
    }
}

/// `EventListener` is a trait that allows for custom listeners to be executed after successful
/// completion of various operations.
///
/// # Naming Convention
///
/// All listener methods use past-tense verbs to indicate they fire after successful operations:
/// - `table_created` - fires after a table has been successfully created
/// - `table_dropped` - fires after a table has been successfully dropped
/// - etc.
///
/// This naming pattern enables future extension with additional lifecycle phases:
/// - Error listeners: `table_create_failed`, `table_drop_failed`
/// - Pre-operation listeners: `before_table_create`, `before_table_drop`
/// - Read listeners: `table_loaded`, `table_listed`
///
/// # Implementation Guidelines
///
/// The default implementation of every listener method does nothing. Override any function if you want to
/// implement it.
///
/// An implementation should be light-weight, ideally every longer running task is deferred to a
/// background task via a channel or is spawned as a tokio task.
///
/// `EventListener` implementations are passed into the services via the [`EventDispatcher`]. If you want
/// to provide your own implementation, you'll have to fork and modify the main function to include
/// your listeners.
///
/// If the listener fails, it will be logged, but the request will continue to process. This is to ensure
/// that the request is not blocked by a listener failure.
#[async_trait::async_trait]
pub trait EventListener: Send + Sync + Debug + Display {
    // ===== Table Events =====

    /// Invoked after a transaction with multiple table changes has been successfully committed
    ///
    /// Lakekeeper does not call `transaction_committed` for a table commit that changes nothing.
    async fn transaction_committed(
        &self,
        _event: types::CommitTransactionEvent,
    ) -> anyhow::Result<()> {
        Ok(())
    }

    /// Invoked after a table has been successfully dropped
    async fn table_dropped(&self, _event: types::DropTableEvent) -> anyhow::Result<()> {
        Ok(())
    }

    /// Invoked after a table has been successfully registered (imported with existing metadata)
    async fn table_registered(&self, _event: types::RegisterTableEvent) -> anyhow::Result<()> {
        Ok(())
    }

    /// Invoked after a table has been successfully created
    async fn table_created(&self, _event: types::CreateTableEvent) -> anyhow::Result<()> {
        Ok(())
    }

    /// Invoked after a table has been successfully renamed
    async fn table_renamed(&self, _event: types::RenameTableEvent) -> anyhow::Result<()> {
        Ok(())
    }

    async fn table_loaded(&self, _event: types::LoadTableEvent) -> anyhow::Result<()> {
        Ok(())
    }

    // ===== View Events =====

    /// Invoked after a view has been successfully created
    async fn view_created(&self, _event: types::CreateViewEvent) -> anyhow::Result<()> {
        Ok(())
    }

    /// Invoked after a view has been successfully registered (adopted from an existing
    /// metadata file). A registered view emits no `view_created`.
    async fn view_registered(&self, _event: types::RegisterViewEvent) -> anyhow::Result<()> {
        Ok(())
    }

    /// Invoked after a view has been successfully committed (updated)
    async fn view_committed(&self, _event: types::CommitViewEvent) -> anyhow::Result<()> {
        Ok(())
    }

    /// Invoked after a view has been successfully dropped
    async fn view_dropped(&self, _event: types::DropViewEvent) -> anyhow::Result<()> {
        Ok(())
    }

    /// Invoked after a view has been successfully renamed
    async fn view_renamed(&self, _event: types::RenameViewEvent) -> anyhow::Result<()> {
        Ok(())
    }

    /// Invoked after a view's metadata has been successfully loaded
    async fn view_loaded(&self, _event: types::LoadViewEvent) -> anyhow::Result<()> {
        Ok(())
    }

    // ===== Generic Table Events =====

    /// Invoked after a generic table has been successfully created
    async fn generic_table_created(
        &self,
        _event: types::CreateGenericTableEvent,
    ) -> anyhow::Result<()> {
        Ok(())
    }

    /// Invoked after a generic table has been successfully dropped
    async fn generic_table_dropped(
        &self,
        _event: types::DropGenericTableEvent,
    ) -> anyhow::Result<()> {
        Ok(())
    }

    /// Invoked after a generic table's metadata has been successfully loaded
    async fn generic_table_loaded(
        &self,
        _event: types::LoadGenericTableEvent,
    ) -> anyhow::Result<()> {
        Ok(())
    }

    /// Invoked after a generic table has been successfully renamed
    async fn generic_table_renamed(
        &self,
        _event: types::RenameGenericTableEvent,
    ) -> anyhow::Result<()> {
        Ok(())
    }

    // ===== Tabular Events =====

    /// Invoked after tables or views have been successfully undeleted
    async fn tabular_undropped(&self, _event: types::UndropTabularEvent) -> anyhow::Result<()> {
        Ok(())
    }

    // ===== Project Events =====

    /// Invoked after a project has been successfully created
    async fn project_created(&self, _event: types::CreateProjectEvent) -> anyhow::Result<()> {
        Ok(())
    }

    // ===== Warehouse Events =====

    /// Invoked after a warehouse has been successfully created
    async fn warehouse_created(&self, _event: types::CreateWarehouseEvent) -> anyhow::Result<()> {
        Ok(())
    }

    /// Invoked after a warehouse has been successfully deleted
    async fn warehouse_deleted(&self, _event: types::DeleteWarehouseEvent) -> anyhow::Result<()> {
        Ok(())
    }

    /// Invoked after warehouse protection status has been successfully changed
    async fn warehouse_protection_set(
        &self,
        _event: types::SetWarehouseProtectionEvent,
    ) -> anyhow::Result<()> {
        Ok(())
    }

    /// Invoked after the warehouse managed-by marker has been successfully changed
    async fn warehouse_managed_by_set(
        &self,
        _event: types::SetWarehouseManagedByEvent,
    ) -> anyhow::Result<()> {
        Ok(())
    }

    /// Invoked after a warehouse has been successfully renamed
    async fn warehouse_renamed(&self, _event: types::RenameWarehouseEvent) -> anyhow::Result<()> {
        Ok(())
    }

    /// Invoked after warehouse delete profile has been successfully updated
    async fn warehouse_delete_profile_updated(
        &self,
        _event: types::UpdateWarehouseDeleteProfileEvent,
    ) -> anyhow::Result<()> {
        Ok(())
    }

    /// Invoked after warehouse format version policy has been successfully updated
    async fn warehouse_format_version_policy_updated(
        &self,
        _event: types::UpdateWarehouseFormatVersionPolicyEvent,
    ) -> anyhow::Result<()> {
        Ok(())
    }

    /// Invoked after warehouse storage configuration has been successfully updated
    async fn warehouse_storage_updated(
        &self,
        _event: types::UpdateWarehouseStorageEvent,
    ) -> anyhow::Result<()> {
        Ok(())
    }

    /// Invoked after warehouse storage credentials have been successfully updated
    async fn warehouse_storage_credential_updated(
        &self,
        _event: types::UpdateWarehouseStorageCredentialEvent,
    ) -> anyhow::Result<()> {
        Ok(())
    }

    /// Invoked after a warehouse task queue config has been successfully set
    async fn task_queue_config_set(
        &self,
        _event: types::SetTaskQueueConfigEvent,
    ) -> anyhow::Result<()> {
        Ok(())
    }

    // ===== Namespace Events =====

    /// Invoked after namespace protection status has been successfully changed
    async fn namespace_protection_set(
        &self,
        _event: types::SetNamespaceProtectionEvent,
    ) -> anyhow::Result<()> {
        Ok(())
    }

    /// Invoked after a namespace has been successfully created
    async fn namespace_created(&self, _event: types::CreateNamespaceEvent) -> anyhow::Result<()> {
        Ok(())
    }

    /// Invoked after a namespace has been successfully dropped
    async fn namespace_dropped(&self, _event: types::DropNamespaceEvent) -> anyhow::Result<()> {
        Ok(())
    }

    /// Invoked after a namespace has been successfully moved (re-parented and/or renamed)
    ///
    /// Not invoked when the request changed nothing. The event carries the namespace's
    /// previous ident and parent, which listeners mirroring the hierarchy need in order to
    /// retire the old path.
    async fn namespace_moved(&self, _event: types::MoveNamespaceEvent) -> anyhow::Result<()> {
        Ok(())
    }

    /// Invoked after namespace properties have been successfully updated
    async fn namespace_properties_updated(
        &self,
        _event: types::UpdateNamespacePropertiesEvent,
    ) -> anyhow::Result<()> {
        Ok(())
    }

    async fn namespace_metadata_loaded(
        &self,
        _event: types::NamespaceMetadataLoadedEvent,
    ) -> anyhow::Result<()> {
        Ok(())
    }

    // ===== Authorization Hooks =====

    /// Invoked when an authorization check fails during request processing
    ///
    /// This hook enables audit trails for security monitoring and compliance,
    /// capturing who attempted what action and why it was denied. Unlike other
    /// hooks which fire after successful operations, this hook fires when an
    /// operation is denied due to authorization failures.
    ///
    /// # Use Cases
    /// - Security audit logs
    /// - Compliance monitoring (SOC2, GDPR, etc.)
    /// - Anomaly detection (repeated failed access attempts)
    /// - User permission debugging
    async fn authorization_failed(
        &self,
        _event: types::authorization::AuthorizationFailedEvent,
    ) -> anyhow::Result<()> {
        Ok(())
    }

    /// Invoked when an authorization check succeeds during request processing
    ///
    /// This hook enables audit trails for security monitoring and compliance,
    /// capturing who accessed what action.
    ///
    /// # Use Cases
    /// - Security audit logs
    /// - Compliance monitoring (SOC2, GDPR, etc.)
    /// - Anomaly detection (repeated failed access attempts)
    /// - User permission debugging
    async fn authorization_succeeded(
        &self,
        _event: types::authorization::AuthorizationSucceededEvent,
    ) -> anyhow::Result<()> {
        Ok(())
    }

    /// Invoked when a request carrying an `Idempotency-Key` was answered from a
    /// stored record instead of being executed.
    ///
    /// An audit hook, not a change feed: nothing changed, and the original
    /// request already announced whatever it did. A listener that forwards state
    /// downstream must leave this at its default or consumers will process the
    /// same mutation twice.
    async fn idempotent_replay_served(
        &self,
        _event: types::IdempotentReplayEvent,
    ) -> anyhow::Result<()> {
        Ok(())
    }

    /// Invoked for every operation record: something the system did that touches identity
    /// or access, with no permission decision of its own, such as an admission rejection or
    /// a record an extension dispatched.
    ///
    /// Fires only while records are built (see [`crate::audit::enabled`]). Grant records are
    /// not delivered here:
    /// every listener receives the same grants through
    /// [`grants_changed`](Self::grants_changed).
    async fn operation_recorded(
        &self,
        _event: types::OperationRecordedEvent,
    ) -> anyhow::Result<()> {
        Ok(())
    }

    // ===== Role Events =====

    /// Invoked after a role has been successfully created
    async fn role_created(&self, _event: types::CreateRoleEvent) -> anyhow::Result<()> {
        Ok(())
    }

    /// Invoked after a role has been successfully deleted
    async fn role_deleted(&self, _event: types::DeleteRoleEvent) -> anyhow::Result<()> {
        Ok(())
    }

    /// Invoked after a role has been successfully updated
    async fn role_updated(&self, _event: types::UpdateRoleEvent) -> anyhow::Result<()> {
        Ok(())
    }

    // ===== User Events =====

    /// Invoked after a user was created, from every write path: the management API,
    /// first-touch self-provisioning, bootstrap, and role-provider syncs
    async fn user_created(&self, _event: types::UserCreatedEvent) -> anyhow::Result<()> {
        Ok(())
    }

    /// Invoked after a user's name, email or type changed, or a deleted user was
    /// created again
    async fn user_updated(&self, _event: types::UserUpdatedEvent) -> anyhow::Result<()> {
        Ok(())
    }

    /// Invoked after a user was deleted
    async fn user_deleted(&self, _event: types::UserDeletedEvent) -> anyhow::Result<()> {
        Ok(())
    }

    // ===== Tag Definition Events =====

    /// Invoked after a tag definition has been successfully created
    async fn tag_definition_created(
        &self,
        _event: types::CreateTagDefinitionEvent,
    ) -> anyhow::Result<()> {
        Ok(())
    }

    /// Invoked after a tag definition has been successfully updated
    async fn tag_definition_updated(
        &self,
        _event: types::UpdateTagDefinitionEvent,
    ) -> anyhow::Result<()> {
        Ok(())
    }

    /// Invoked after a tag definition has been successfully deleted
    async fn tag_definition_deleted(
        &self,
        _event: types::DeleteTagDefinitionEvent,
    ) -> anyhow::Result<()> {
        Ok(())
    }

    // ===== Tag Attachment Events =====

    /// Invoked after a tag has been successfully applied to a target
    async fn tag_applied(&self, _event: types::TagAppliedEvent) -> anyhow::Result<()> {
        Ok(())
    }

    /// Invoked after a tag has been successfully removed from a target
    async fn tag_removed(&self, _event: types::TagRemovedEvent) -> anyhow::Result<()> {
        Ok(())
    }

    // ===== Grant Events =====

    /// Invoked once after a request has successfully changed grants, with everything it
    /// created and everything it removed. Either list may be empty — revoking only, or
    /// deleting a user, emits removals alone.
    async fn grants_changed(&self, _event: types::GrantsChangedEvent) -> anyhow::Result<()> {
        Ok(())
    }

    // ===== Role Assignment Sync Events =====

    /// Invoked after a role's member list has been successfully synced by an
    /// external provider.
    ///
    /// Use this hook for cache invalidation, audit trails, and observability.
    async fn role_members_synced(
        &self,
        _event: types::RoleMembersSyncedEvent,
    ) -> anyhow::Result<()> {
        Ok(())
    }

    /// Invoked after a user's role assignments have been successfully synced
    /// by an external provider for one `(project_id, provider_id)` scope.
    ///
    /// Use this hook for cache invalidation, audit trails, and observability.
    async fn user_role_assignments_synced(
        &self,
        _event: types::UserRoleAssignmentsSyncedEvent,
    ) -> anyhow::Result<()> {
        Ok(())
    }
}

#[cfg(test)]
mod tests {
    use std::sync::atomic::{AtomicUsize, Ordering};

    use super::*;
    use crate::request_metadata::RequestMetadata;

    #[derive(Debug, Default)]
    struct CountingListener(AtomicUsize);

    impl Display for CountingListener {
        fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
            write!(f, "CountingListener")
        }
    }

    #[async_trait::async_trait]
    impl EventListener for CountingListener {
        async fn grants_changed(&self, _event: types::GrantsChangedEvent) -> anyhow::Result<()> {
            self.0.fetch_add(1, Ordering::SeqCst);
            Ok(())
        }
    }

    /// A task that used up its coop budget dispatches to the listeners registered at that
    /// moment, so a listener appended afterwards does not receive the event.
    #[tokio::test]
    async fn an_event_reaches_only_the_listeners_registered_when_it_is_dispatched() {
        let registered = Arc::new(CountingListener::default());
        let dispatcher = EventDispatcher::new(vec![registered.clone()]);
        let late = Arc::new(CountingListener::default());

        while tokio::task::coop::has_budget_remaining() {
            tokio::task::coop::consume_budget().await;
        }
        let event = types::GrantsChangedEvent::new(
            Vec::new(),
            Vec::new(),
            Arc::new(RequestMetadata::new_unauthenticated()),
        );
        let events = dispatcher.clone();
        dispatch_inline_or_spawn(async move { events.grants_changed(event).await });
        tokio::task::unconstrained(dispatcher.append(late.clone())).await;
        // Lets a dispatch that was moved to a spawned task run before the counts are read.
        tokio::time::sleep(std::time::Duration::from_millis(50)).await;

        assert_eq!(
            (
                registered.0.load(Ordering::SeqCst),
                late.0.load(Ordering::SeqCst)
            ),
            (1, 0)
        );
    }
}
