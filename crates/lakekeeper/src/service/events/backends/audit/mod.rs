use std::{
    collections::{HashMap, HashSet},
    fmt::Display,
};

use crate::audit::audit_part;

pub mod assemble;
pub mod emitter;
pub mod enrichment;
pub mod identity;
pub mod part;
pub mod parts;
pub mod render;
#[cfg(any(test, feature = "test-utils"))]
pub mod schema;
pub mod shapes;
pub mod sink;
pub mod snapshots;
#[cfg(any(test, feature = "test-utils"))]
pub mod validate;

use std::sync::Arc;

pub use emitter::{AuditEmitter, EmitterStamp, is_emitter_name};
use enrichment::Enrichment;
pub use enrichment::principal_with_known_email;
pub use part::{
    AUDIT_TARGET, AnyWireStr, AuditPart, Kind, OperationValues, OutcomeValues, RecordContextKey,
    Registration, Vocabulary, Wire, WireKey, WireName, enabled, log_enabled,
    warn_on_retired_audit_filter,
};
use parts::include_user_email;
pub use parts::{
    ActionRecord, ActorRecord, AssumedRoleRecord, DecisionRecord, EntityFields, EntityRecord,
    ErrorRecord, GrantContextRecord, HandlerContext, ResourceChangeContextRecord,
    RoleChangeContextRecord, RoleMembershipContextRecord, RoleSubjectRecord, SubjectRecord,
    UserChangeContextRecord, UserSubjectRecord,
};
pub use render::{AuditJson, log_format};
pub use shapes::{
    ArcAuditFields, AuditFields, AuthorizationRecord, OperationRecord, RecordOrigin, ReplayRecord,
};
pub use snapshots::{IdentitySnapshotRecord, ResourceSnapshotRecord};

use self::sink::AuditDispatch;
use crate::{
    request_metadata::RequestMetadata,
    service::{
        Actor, RoleId,
        authz::{GrantResource, ResourceType, UserOrRoleId},
        events::{
            AuthorizationFailedEvent, AuthorizationSucceededEvent, EventCatalog, EventListener,
            GrantsChangeIdentities, GrantsChangedEvent, IdempotentReplayEvent,
            OperationRecordedEvent,
        },
    },
};

/// The `MAJOR.MINOR` version of the audit record's shape, carried on every
/// `event_source = "audit"` record as `audit_format`.
///
/// Derived from `audit-format/` by the format checker; never edit it, write a fragment. See
/// the audit log section of `docs/docs/developer-guide.md`.
pub const AUDIT_FORMAT: &str = "1.2";

/// The `event_source` every audit record carries: what marks a log line as one.
pub const EVENT_SOURCE: &str = "audit";

/// Whether `s` is exactly `MAJOR.MINOR`. Hand-rolled over bytes because `==` on `&str` is
/// not const-evaluable (rust-lang/rust#143874).
#[must_use]
pub const fn is_major_minor(s: &str) -> bool {
    let b = s.as_bytes();
    let mut dots = 0usize;
    let mut digits_in_part = 0usize;
    let mut i = 0usize;
    while i < b.len() {
        match b[i] {
            // A dot with no digits before it (".0") or a second dot ("1.0.0") is
            // not `MAJOR.MINOR`.
            b'.' => {
                if digits_in_part == 0 || dots == 1 {
                    return false;
                }
                dots += 1;
                digits_in_part = 0;
            }
            b'0'..=b'9' => digits_in_part += 1,
            _ => return false,
        }
        i += 1;
    }
    // Exactly one dot, and the minor part is non-empty ("1." is rejected).
    dots == 1 && digits_in_part > 0
}

// Pins the shape of the version string, not its value — correctness is the fixtures' job.
const _: () = assert!(
    is_major_minor(AUDIT_FORMAT),
    "AUDIT_FORMAT must be `MAJOR.MINOR`, e.g. \"1.0\""
);

/// The `actor_type` value on every audit record.
#[audit_part(field = "actor_type")]
#[derive(Clone, Copy, Debug, PartialEq, Eq, strum_macros::VariantNames)]
#[strum(serialize_all = "snake_case")]
pub enum ActorType {
    Anonymous,
    Principal,
    AssumedRole,
    LakekeeperInternal,
}

/// The `record_type` value: which shape a record has. Consumers route on this field alone.
#[audit_part(field = "record_type")]
#[derive(Clone, Copy, Debug, PartialEq, Eq, strum_macros::VariantNames)]
#[strum(serialize_all = "snake_case")]
pub enum RecordType {
    /// Was this caller permitted to do these actions on these entities?
    Authorization,
    /// A retry answered from an idempotency record, so no authorization ran.
    Replay,
    /// Something the system did that touches identity or access.
    Operation,
}

/// The `decision` value on an authorization record.
#[audit_part(field = "decision", closed)]
#[derive(Clone, Copy, Debug, PartialEq, Eq, strum_macros::VariantNames)]
#[strum(serialize_all = "snake_case")]
pub enum Decision {
    Allowed,
    Denied,
}

/// The `operation` value on the operational records this crate emits.
///
/// Not the whole `operation` space: [`OperationRecord`] takes a value from any operation
/// vocabulary of its emitter, so another crate declares its own operations (see the audit log
/// section of `docs/docs/developer-guide.md`). This enum puts Lakekeeper's own operations
/// under the rename check.
#[audit_part(field = "operation")]
#[derive(Clone, Copy, Debug, PartialEq, Eq, strum_macros::VariantNames)]
#[strum(serialize_all = "snake_case")]
pub enum AuditOperation {
    AdmissionDecided,
    GrantCreated,
    GrantRevoked,
    /// A user or role was added to a role's members.
    RoleMemberAdded,
    /// A user or role was removed from a role's members.
    RoleMemberRemoved,
    /// A project was created.
    ProjectCreated,
    /// A project was renamed.
    ProjectRenamed,
    /// A project was deleted.
    ProjectDeleted,
    /// A warehouse was created.
    WarehouseCreated,
    /// A warehouse was deleted.
    WarehouseDeleted,
    /// A warehouse was renamed.
    WarehouseRenamed,
    /// A warehouse was activated.
    WarehouseActivated,
    /// A warehouse was deactivated.
    WarehouseDeactivated,
    /// A warehouse's configuration was updated.
    WarehouseUpdated,
    /// A namespace was created.
    NamespaceCreated,
    /// A namespace was deleted.
    NamespaceDeleted,
    /// A namespace was moved.
    NamespaceMoved,
    /// A namespace's properties were updated.
    NamespaceUpdated,
    /// A table was created.
    TableCreated,
    /// A table was registered.
    TableRegistered,
    /// A table was dropped or deleted.
    TableDeleted,
    /// A table was renamed.
    TableRenamed,
    /// A table was moved.
    TableMoved,
    /// A table was restored from soft deletion.
    TableRestored,
    /// A view was created.
    ViewCreated,
    /// A view was registered.
    ViewRegistered,
    /// A view was deleted.
    ViewDeleted,
    /// A view was renamed.
    ViewRenamed,
    /// A view was moved.
    ViewMoved,
    /// A view was restored from soft deletion.
    ViewRestored,
    /// A generic table was created.
    GenericTableCreated,
    /// A generic table was deleted.
    GenericTableDeleted,
    /// A generic table was renamed.
    GenericTableRenamed,
    /// A generic table was moved.
    GenericTableMoved,
    /// A generic table was restored from soft deletion.
    GenericTableRestored,
    /// A tag definition was created.
    TagDefinitionCreated,
    /// A tag definition was updated.
    TagDefinitionUpdated,
    /// A tag definition was deleted.
    TagDefinitionDeleted,
    /// A role was created.
    RoleCreated,
    /// A role was updated.
    RoleUpdated,
    /// A role was deleted.
    RoleDeleted,
    /// A user was created.
    UserCreated,
    /// A user was updated.
    UserUpdated,
    /// A user was deleted.
    UserDeleted,
}

/// The `outcome` value on the operational records this crate emits. Open to other crates in
/// the same way [`AuditOperation`] is.
#[audit_part(field = "outcome")]
#[derive(Clone, Copy, Debug, PartialEq, Eq, strum_macros::VariantNames)]
#[strum(serialize_all = "snake_case")]
pub enum AuditOutcome {
    /// The operation completed.
    Success,
    /// An admission gate denied the caller authoritatively.
    Forbidden,
    /// An admission gate could not reach an upstream it needs and failed closed: an outage,
    /// not a denial.
    Unavailable,
}

// `TableUpdateKind` reaches the wire as the `update_kinds` field of a commit action's
// context. It lives in `iceberg-ext`, which cannot carry the attribute: the expansion names
// `::lakekeeper`, which depends on `iceberg-ext`. Registered here by hand from its
// `VariantNames`, so a renamed variant still fails the format check.
//
// The values are the Iceberg REST specification's table-update action names, so they are
// external and keep that spelling.
#[cfg(debug_assertions)]
const UPDATE_KIND_TEXTS: &[&str] =
    <iceberg_ext::catalog::TableUpdateKind as strum::VariantNames>::VARIANTS;
#[cfg(debug_assertions)]
const UPDATE_KIND_COUNT: usize = UPDATE_KIND_TEXTS.len();
#[cfg(debug_assertions)]
static UPDATE_KIND_NAMES: [crate::audit::WireName; UPDATE_KIND_COUNT] =
    crate::audit::WireName::from_texts(UPDATE_KIND_TEXTS);

#[cfg(debug_assertions)]
crate::__private::inventory::submit! {
    Registration {
        kind: Kind::Values {
            field: "update_kinds",
            names: &UPDATE_KIND_NAMES,
            closed: false,
        },
        type_name: || core::any::type_name::<iceberg_ext::catalog::TableUpdateKind>(),
        emitter: EmitterStamp::of::<crate::Lakekeeper>(),
        defining_crate: env!("CARGO_PKG_NAME"),
        external_values: true,
        def_name: || std::borrow::Cow::Borrowed("TableUpdateKind"),
        schema: None,
    }
}

// A vocabulary by hand, since its crate cannot carry the attribute. `VariantNames` lists the
// names in declaration order, which is also the order of the discriminants.
impl Vocabulary for iceberg_ext::catalog::TableUpdateKind {
    type Emitter = crate::Lakekeeper;
    const SCHEMA_NAME: &'static str = "TableUpdateKind";
    fn wire(&self) -> Wire<Self> {
        Wire::new(<Self as strum::VariantNames>::VARIANTS[*self as usize])
    }
}

/// The audit backend: renders events into audit records and hands them to its sinks.
///
/// One method per event kind it records. Each asks [`crate::audit::enabled`] before it does
/// any work, then assembles the record's shape from the event ([`assemble`]).
///
/// The gate is asked first because assembly is the expensive half: it enriches the event and
/// serializes every nested object. With the audit trail switched off, a request pays nothing.
#[derive(Debug, Clone)]
pub struct AuditEventListener {
    /// Read access to the catalog, set once at startup and never changed: records read the
    /// emails of user principals the token does not cover, and the sources of the roles
    /// they name, from it. `None` puts only the token's email and an assumed role's own
    /// source on a record.
    catalog: Option<Arc<dyn EventCatalog>>,
    /// The sinks its records go to: the log while the log sink is active, unless replaced
    /// with [`Self::with_dispatch`].
    dispatch: AuditDispatch,
}

impl AuditEventListener {
    /// A listener that puts only the token's email on a record. It writes to the log while
    /// the log sink is active.
    #[must_use]
    pub fn new() -> Self {
        Self {
            catalog: None,
            dispatch: sink::default_dispatch(),
        }
    }

    /// A listener that reads from `catalog`, such as the emails of user principals when the
    /// operator enabled them. It writes to the log while the log sink is active.
    #[must_use]
    pub fn with_catalog(catalog: Arc<dyn EventCatalog>) -> Self {
        Self {
            catalog: Some(catalog),
            dispatch: sink::default_dispatch(),
        }
    }

    /// This listener, handing its records to `dispatch`.
    #[cfg(any(feature = "router", test))]
    #[must_use]
    pub(crate) fn with_dispatch(mut self, dispatch: AuditDispatch) -> Self {
        self.dispatch = dispatch;
        self
    }

    async fn enrichment<'a>(
        &self,
        request_metadata: &'a RequestMetadata,
        named: &'a assemble::NamedPrincipals<'a>,
        include_assumed_role: bool,
    ) -> Enrichment<'a> {
        let assumed_role = if include_assumed_role {
            assumed_role_id(request_metadata)
        } else {
            None
        };
        Enrichment::resolve(
            self.catalog.as_deref(),
            request_metadata,
            named.users.iter().copied(),
            named.roles.iter().chain(assumed_role),
        )
        .await
    }
}

/// The id of the role the caller acts as, when the actor is an assumed role.
fn assumed_role_id(request_metadata: &RequestMetadata) -> Option<&RoleId> {
    match request_metadata.actor() {
        Actor::Role { assumed_role, .. } => Some(&assumed_role.id),
        _ => None,
    }
}

impl Default for AuditEventListener {
    fn default() -> Self {
        Self::new()
    }
}

impl Display for AuditEventListener {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(f, "AuditEventListener")
    }
}

/// Principal overrides keyed by principal id: each is authoritative for its principal.
fn grant_principal_overrides(
    identities: &GrantsChangeIdentities,
) -> HashMap<UserOrRoleId, SubjectRecord<'static>> {
    identities
        .principals
        .iter()
        .filter_map(|identity| match identity {
            IdentitySnapshotRecord::User(user) => Some((
                UserOrRoleId::User(user.user.as_ref().clone()),
                SubjectRecord::User(user.clone()),
            )),
            IdentitySnapshotRecord::Role(role) => Some((
                UserOrRoleId::Role(role.role),
                SubjectRecord::Role(role.clone()),
            )),
            IdentitySnapshotRecord::Resource(_) => None,
        })
        .collect()
}

/// The first resource snapshot matching `resource` by type, id and warehouse id; the server
/// matches by type only.
fn resource_snapshot_for<'a>(
    snapshots: &'a [ResourceSnapshotRecord],
    resource: &GrantResource,
) -> Option<&'a ResourceSnapshotRecord> {
    let resource_type = resource.resource_type();
    let expected_id = match resource {
        GrantResource::Server => None,
        GrantResource::Project(project_id) => Some(project_id.to_string()),
        GrantResource::Warehouse(warehouse_id) => Some(warehouse_id.to_string()),
        GrantResource::Namespace { namespace_id, .. } => Some(namespace_id.to_string()),
        GrantResource::Table { table_id, .. } => Some(table_id.to_string()),
        GrantResource::View { view_id, .. } => Some(view_id.to_string()),
        GrantResource::GenericTable {
            generic_table_id, ..
        } => Some(generic_table_id.to_string()),
        GrantResource::Tag(tag_definition_id) => Some(tag_definition_id.to_string()),
    };
    let expected_warehouse = resource.warehouse_id().map(|id| id.to_string());
    snapshots.iter().find(|snapshot| {
        ResourceType::parse(snapshot.resource_type.text()) == Some(resource_type)
            && (resource_type == ResourceType::Server
                || (snapshot.resource_id == expected_id
                    && snapshot.warehouse_id == expected_warehouse))
    })
}

/// One grant record per triple, not one per request: the batch is a dispatch optimisation,
/// while the audit trail is answered per grant.
fn emit_grant_records(
    dispatch: &AuditDispatch,
    event: &GrantsChangedEvent,
    enrichment: &Enrichment<'_>,
) {
    let overrides = grant_principal_overrides(&event.identities);
    let actor = || assemble::actor(&event.request_metadata, enrichment);
    for (specs, operation, message) in [
        (
            &event.removed,
            AuditOperation::GrantRevoked,
            "Grant revoked",
        ),
        (
            &event.created,
            AuditOperation::GrantCreated,
            "Grant created",
        ),
    ] {
        for spec in specs {
            let principal = match overrides.get(&spec.principal) {
                Some(subject) => subject.reborrow(),
                None => assemble::subject(&spec.principal, enrichment),
            };
            let context = GrantContextRecord::new(principal, &spec.privilege, &spec.resource);
            let context = match resource_snapshot_for(&event.identities.resources, &spec.resource) {
                Some(snapshot) => context.with_resource(snapshot.clone()),
                None => context,
            };
            let record = OperationRecord::new(
                operation.as_wire(),
                RecordOrigin::of_request(&event.request_metadata, actor()),
                AuditOutcome::Success.as_wire(),
            )
            .context(context)
            .message(message)
            .into_event();
            let (record, message) = shapes::OperationWire::from_event(record);
            dispatch.deliver(record.into_fields(), message);
        }
    }
}

#[async_trait::async_trait]
impl EventListener for AuditEventListener {
    async fn authorization_failed(&self, event: AuthorizationFailedEvent) -> anyhow::Result<()> {
        if !enabled() {
            return Ok(());
        }
        let named = assemble::NamedPrincipals::of(&event.actions, &event.authorizations);
        let enrichment = self
            .enrichment(
                &event.request_metadata,
                &named,
                assemble::names_assumed_role(&event.actions, &event.authorizations),
            )
            .await;
        let record = assemble::authorization_failed(&event, &enrichment);
        self.dispatch
            .deliver(record.into_fields(), "Authorization failed event");
        Ok(())
    }

    /// The grants that actually landed.
    ///
    /// The authorization event records the *attempt*, with principals and privileges in
    /// separate deduplicated lists, so it cannot say which principal received which
    /// privilege. This records the confirmed triples. A revoked grant is hard-deleted, so its
    /// record here is the only remaining evidence the access existed.
    ///
    /// The grant endpoints wait for this listener, so a record that needs a lookup moves,
    /// with the lookup, to a task of its own: with emails enabled and the actor lacking a
    /// profile, for an uncovered user or role principal, or for an assumed-role actor.
    /// Principals overridden by [`GrantsChangeIdentities`] are authoritative and never
    /// looked up. The records of a deleted user's grants carry no email for that user: the
    /// delete cleared it before they are written.
    async fn grants_changed(&self, event: GrantsChangedEvent) -> anyhow::Result<()> {
        if !enabled() {
            return Ok(());
        }
        let overrides = grant_principal_overrides(&event.identities);
        let actor = ActorRecord::from_request(&event.request_metadata);
        let grant_principals = || {
            event
                .removed
                .iter()
                .chain(&event.created)
                .map(|spec| &spec.principal)
        };
        let needs_lookup = (include_user_email()
            && (actor.lacks_email()
                || actor.lacks_display_name()
                || grant_principals().any(|principal| {
                    matches!(principal, UserOrRoleId::User(_)) && !overrides.contains_key(principal)
                })))
            || grant_principals().any(|principal| {
                matches!(principal, UserOrRoleId::Role(_)) && !overrides.contains_key(principal)
            })
            || assumed_role_id(&event.request_metadata).is_some();
        let Some(catalog) = self.catalog.clone().filter(|_| needs_lookup) else {
            emit_grant_records(&self.dispatch, &event, &Enrichment::default());
            return Ok(());
        };
        let overridden: HashSet<UserOrRoleId> = overrides.into_keys().collect();
        let dispatch = self.dispatch.clone();
        tokio::spawn(async move {
            let named = assemble::NamedPrincipals::of_grants(
                event
                    .removed
                    .iter()
                    .chain(&event.created)
                    .map(|spec| &spec.principal)
                    .filter(|principal| !overridden.contains(*principal)),
            );
            let enrichment = Enrichment::resolve(
                Some(catalog.as_ref()),
                &event.request_metadata,
                named.users.iter().copied(),
                named
                    .roles
                    .iter()
                    .chain(assumed_role_id(&event.request_metadata)),
            )
            .await;
            emit_grant_records(&dispatch, &event, &enrichment);
        });
        Ok(())
    }

    async fn authorization_succeeded(
        &self,
        event: AuthorizationSucceededEvent,
    ) -> anyhow::Result<()> {
        if !enabled() {
            return Ok(());
        }
        let mut named = assemble::NamedPrincipals::of(&event.actions, &event.authorizations);
        named.push_identities(&event.identities);
        let enrichment = self
            .enrichment(
                &event.request_metadata,
                &named,
                assemble::names_assumed_role(&event.actions, &event.authorizations),
            )
            .await;
        let record = assemble::authorization_succeeded(&event, &enrichment);
        self.dispatch
            .deliver(record.into_fields(), "Authorization succeeded event");
        Ok(())
    }

    /// A retry answered from an idempotency record.
    ///
    /// Carries `actions` and `entities` in the same shape as an authorization record, so one
    /// query finds the original request and every replay of it. No `decision`: no
    /// authorization ran, the mutation had already happened.
    async fn idempotent_replay_served(&self, event: IdempotentReplayEvent) -> anyhow::Result<()> {
        if !enabled() {
            return Ok(());
        }
        let named = assemble::NamedPrincipals::of(&event.actions, &[]);
        let enrichment = self
            .enrichment(&event.request_metadata, &named, false)
            .await;
        let record = assemble::replay(&event, &enrichment);
        self.dispatch
            .deliver(record.into_fields(), "Idempotent replay served");
        Ok(())
    }

    /// An operation record, written as it was built: it needs no enrichment.
    async fn operation_recorded(&self, event: OperationRecordedEvent) -> anyhow::Result<()> {
        if !enabled() {
            return Ok(());
        }
        let (record, message) = shapes::OperationWire::from_event(event);
        self.dispatch.deliver(record.into_fields(), message);
        Ok(())
    }
}

#[cfg(test)]
mod tests;
