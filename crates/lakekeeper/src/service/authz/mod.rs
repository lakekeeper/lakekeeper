use std::{
    collections::{BTreeMap, BTreeSet, HashMap},
    sync::{Arc, LazyLock},
};

use axum::Router;
pub use iceberg_ext::catalog::TableUpdateKind;
use serde::{Deserialize, Deserializer, Serialize};
use strum::{EnumIter, VariantArray};
use strum_macros::EnumString;

use super::{
    CatalogStore, GenericTableId, NamespaceId, ProjectId, RoleId, RoleProviderId, RoleSourceId,
    SecretStore, State, TableId, TabularId, TagDefinition, TagDefinitionId, ViewId, WarehouseId,
    health::HealthExt,
};
use crate::{
    api::{
        iceberg::v1::{PaginationQuery, Result},
        management::v1::check::UserOrRole as AuthzUserOrRole,
    },
    audit::{AnyWireStr, audit_part},
    request_metadata::RequestMetadata,
    service::{
        Actor, ArcProjectId, ArcRole, AuthZGenericTableInfo, AuthZNamespaceInfo, AuthZTableInfo,
        AuthZViewInfo, NamespaceWithParent, ResolvedWarehouse, Role, ServerId, TableInfo,
        events::{backends::audit::SubjectRecord, context::ActionContextKey},
        requested_objects::TagsOfRequestedObjects,
    },
};

mod access_check;
pub(crate) use access_check::is_another_principal;
pub use access_check::{ActingPrincipal, AuthorizerQuestion, DecisionConsistency};
mod batch_check;
pub(crate) use batch_check::{CheckAnswers, ChecksToAnswer, answer_checks, view_commit};
pub use batch_check::{
    CheckedAction, ChecksInWarehouse, PrincipalChecks, ViewCheck, objects_of_checks,
};
mod decision_log;
pub use decision_log::{AskedAction, DecidingRequest, DecisionLog, DecisionRole};
pub(crate) use decision_log::{ListedPage, LoggedDecision, entry};
mod decision;
pub use decision::*;
mod error;
pub mod implementations;
pub use error::*;
mod grant;
pub use grant::*;
mod guard;
pub(crate) use guard::{behind_gate, both_allowed, single_answer};
mod hiding_rules;
pub use hiding_rules::ReadsGrants;
mod instance_admin;
mod introspection;
pub(crate) use introspection::{Introspection, allowed_actions, as_response};
mod load_chain;
mod tabular;
pub use instance_admin::*;
mod warehouse;
pub use implementations::allow_all::AllowAllAuthorizer;
pub use warehouse::*;
mod namespace;
pub use namespace::*;
mod role;
pub use role::*;
mod tag;
pub use tag::*;
mod table;
pub use table::*;
mod view;
pub use view::*;
mod generic_table;
pub use generic_table::*;
mod project;
pub use project::*;
mod server;
pub use server::*;
mod user;
pub use user::*;

use crate::{api::ApiContext, service::authn::UserId};

/// Custom deserializer that converts various JSON values to strings
fn deserialize_string_map<'de, D>(
    deserializer: D,
) -> Result<Arc<BTreeMap<String, String>>, D::Error>
where
    D: Deserializer<'de>,
{
    let value_map: BTreeMap<String, serde_json::Value> = BTreeMap::deserialize(deserializer)?;
    let string_map = value_map
        .into_iter()
        .map(|(k, v)| {
            let string_val = match v {
                serde_json::Value::String(s) => s,
                serde_json::Value::Number(n) => n.to_string(),
                serde_json::Value::Bool(b) => b.to_string(),
                serde_json::Value::Null => "null".to_string(),
                _ => v.to_string(),
            };
            (k, string_val)
        })
        .collect();
    Ok(Arc::new(string_map))
}

/// `serde` `skip_serializing_if` helper for `bool` fields that default to `false`.
#[allow(clippy::trivially_copy_pass_by_ref)]
fn is_false(b: &bool) -> bool {
    !*b
}

#[derive(Debug, Clone, PartialEq, Eq)]
/// Assignees to a role
pub struct RoleAssignee(ArcRole);

impl RoleAssignee {
    #[must_use]
    pub fn from_role(role: ArcRole) -> Self {
        RoleAssignee(role)
    }

    #[must_use]
    pub fn role(&self) -> &Role {
        &self.0
    }

    #[must_use]
    pub fn role_arc(&self) -> ArcRole {
        self.0.clone()
    }
}

impl Actor {
    #[must_use]
    pub fn to_user_or_role(&self) -> Option<UserOrRole> {
        match self {
            Actor::Principal(user) => Some(UserOrRole::User(user.clone())),
            Actor::Role {
                assumed_role,
                principal: _,
            } => Some(UserOrRole::Role(RoleAssignee::from_role(
                assumed_role.clone(),
            ))),
            Actor::Anonymous => None,
        }
    }

    #[must_use]
    pub fn api_user_or_role(&self) -> Option<AuthzUserOrRole> {
        match self {
            Actor::Principal(user) => Some(AuthzUserOrRole::User(user.clone())),
            Actor::Role {
                assumed_role,
                principal: _,
            } => Some(AuthzUserOrRole::Role(assumed_role.id().into_api_assignee())),
            Actor::Anonymous => None,
        }
    }
}

#[derive(Eq, Debug, Clone, PartialEq, derive_more::From)]
/// Identifies a user or a role
pub enum UserOrRole {
    /// Id of the user
    User(UserId),
    /// User acting in a role.
    Role(RoleAssignee),
}

/// Identifier-only sibling of [`UserOrRole`].
///
/// Carries just the principal id (no resolved `ArcRole`), so it's cheap to
/// construct from request payloads where only the role's UUID is known and
/// safe to embed in audit events without forcing a Role lookup. Both the
/// service-level [`UserOrRole`] and API-level `UserOrRole` types convert into
/// it via `From` impls.
#[derive(Clone, Debug, PartialEq, Eq, Hash)]
pub enum UserOrRoleId {
    User(UserId),
    Role(RoleId),
}

impl From<&UserOrRole> for UserOrRoleId {
    fn from(value: &UserOrRole) -> Self {
        match value {
            UserOrRole::User(id) => UserOrRoleId::User(id.clone()),
            UserOrRole::Role(assignee) => UserOrRoleId::Role(assignee.role().id()),
        }
    }
}

/// Filter for listing role assignments by subject or by target role.
#[derive(Debug, Clone)]
pub enum RoleAssignmentFilter {
    /// All assignments of the given subject (a user or a member role).
    ByAssignee(UserOrRoleId),
    /// All assignees (users and member roles) of the given role.
    ByRole(RoleId),
}

/// One row of a role-assignment listing. `subject` is a user or a member role.
#[derive(Debug, Clone)]
pub struct RoleAssignmentRow {
    pub subject: UserOrRoleId,
    pub role_id: RoleId,
    /// When the assignment was created, if the source can supply it.
    /// `None` means the backend did not return a usable creation timestamp —
    /// NOT that the backend has no notion of time. (OpenFGA, for instance, does
    /// populate this from the tuple's write timestamp; `None` there indicates a
    /// missing/unparseable timestamp.)
    pub created_at: Option<chrono::DateTime<chrono::Utc>>,
}

/// One page of a role-assignment listing, with an opaque continuation token.
#[derive(Debug, Clone)]
pub struct ListRoleAssignmentsResultPage {
    pub assignments: Vec<RoleAssignmentRow>,
    pub next_page_token: Option<String>,
}

/// Authorizers that are the source of truth for role assignments (e.g. OpenFGA)
/// implement this and expose it via [`Authorizer::role_assignments`]. When an
/// authorizer does not manage assignments, Lakekeeper persists them to the
/// catalog tables instead and this facet is absent.
///
/// Cycle prevention is a catalog-layer concern (see `add_role_members`), not the
/// authorizer's: OpenFGA tolerates cyclic `role#assignee` tuples and resolves
/// them safely, so this facet only persists tuples.
#[async_trait::async_trait]
pub trait ManagesRoleAssignments: Send + Sync {
    /// Persist `(subject, role)` assignments. Idempotent. Subject may be a user or a member role.
    ///
    /// Subjects are id-only ([`UserOrRoleId`]): managing authorizers reference a
    /// subject by id (e.g. OpenFGA writes a `<role>#assignee` userset) and never
    /// need the resolved [`Role`], so callers must not resolve one just to call this
    /// (a resolve would also wrongly 404 an assignment to an as-yet-unprovisioned
    /// member, which these backends tolerate by design).
    ///
    /// OpenFGA only fails here with a backend-unavailable error. Authorizers that
    /// enforce assignment integrity may also reject an assignment that would create
    /// a role-membership cycle — see [`AddRoleAssignmentsError`].
    async fn add_role_assignments(
        &self,
        metadata: &RequestMetadata,
        project_id: ArcProjectId,
        assignments: &[(UserOrRoleId, RoleId)],
    ) -> std::result::Result<(), AddRoleAssignmentsError>;

    /// Remove `(subject, role)` assignments. Idempotent. Subject may be a user or a member role.
    ///
    /// Subjects are id-only ([`UserOrRoleId`]) — see [`Self::add_role_assignments`].
    /// In particular this keeps removal idempotent even when the member role no
    /// longer exists: a dangling `<role>#assignee` tuple must still be removable.
    ///
    /// Removing an edge can never create a cycle, so this is backend-only; the only
    /// failure mode is the backend being unavailable.
    async fn remove_role_assignments(
        &self,
        metadata: &RequestMetadata,
        project_id: ArcProjectId,
        assignments: &[(UserOrRoleId, RoleId)],
    ) -> std::result::Result<(), AuthorizationBackendUnavailable>;

    /// List role assignments held in the authorizer's store. Fails if the backend
    /// is unavailable (503) or returns a tuple that cannot be parsed (500) — the two
    /// are distinct; see [`ListRoleAssignmentsError`].
    async fn list_role_assignments(
        &self,
        metadata: &RequestMetadata,
        project_id: ArcProjectId,
        filter: RoleAssignmentFilter,
        pagination: PaginationQuery,
    ) -> std::result::Result<ListRoleAssignmentsResultPage, ListRoleAssignmentsError>;
}

/// An action an event can name: one a handler asks for, carried by the events every
/// [`EventListener`](crate::service::events::EventListener) receives.
///
/// Its descriptor is a declared wire name plus typed context keys, so only an enum with
/// `#[audit_part(field = "action_name")]` can implement it. An authorizer's own action types
/// do not; they implement `Display` for error text.
pub trait EventAction
where
    Self: std::fmt::Debug + Send + Sync + 'static,
{
    fn action_descriptor(&self) -> ActionDescriptor;
}

/// How an action reads in a log line or an error message: `drop(force=false, purge=true)`.
#[must_use]
pub fn log_string(action: &impl EventAction) -> String {
    action.action_descriptor().log_string()
}

/// `Display` for a Lakekeeper action enum: its [`log_string`]. Errors use it when the enum is
/// the authorizer's own action type, as with allow-all.
macro_rules! display_as_log_string {
    ($($ty:ty),* $(,)?) => {$(
        impl std::fmt::Display for $ty {
            fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
                f.write_str(&log_string(self))
            }
        }
    )*};
}

display_as_log_string!(
    CatalogServerAction,
    CatalogProjectAction,
    CatalogRoleAction,
    CatalogWarehouseAction,
    CatalogNamespaceAction,
    CatalogTableAction,
    CatalogViewAction,
    CatalogGenericTableAction,
    CatalogTagAction,
);

#[derive(Clone, Debug, PartialEq, Eq, typed_builder::TypedBuilder)]
#[builder(mutators(
    /// Add one context key, holding its value.
    #[allow(unreachable_pub)]
    pub fn context(&mut self, entry: ActionContextKey) {
        self.context.push(entry);
    }
    /// Add the context a value describes about itself.
    #[allow(unreachable_pub)]
    pub fn contexts(&mut self, entries: impl IntoIterator<Item = ActionContextKey>) {
        self.context.extend(entries);
    }
))]
pub struct ActionDescriptor {
    /// The wire value of the action: a variant of a vocabulary enum declared with
    /// `#[audit_part(field = "action_name")]`, from any emitter.
    #[builder(setter(into))]
    pub action_name: AnyWireStr,
    /// The action's context keys, each holding its value, in the order they were added.
    #[builder(via_mutators)]
    pub context: Vec<ActionContextKey>,
}

impl ActionDescriptor {
    /// Format as a log-friendly string.
    ///
    /// Examples:
    /// - `"list_tables"`
    /// - `"create_namespace(properties={location: s3://bucket, foo: bar})"`
    /// - `"update_namespace(updated={foo: new}, removed=[bar, baz])"`
    #[must_use]
    pub fn log_string(&self) -> String {
        format_action(self.action_name.text(), &self.context)
    }
}

/// An action and its context as one line of text: `name` alone, or `name(key=value, ...)`.
///
/// The one spelling of an action in error messages and log lines, whether the action comes
/// from a descriptor or from an authorizer's own type.
#[must_use]
pub fn format_action(name: &str, context: &[ActionContextKey]) -> String {
    if context.is_empty() {
        name.to_string()
    } else {
        let params = context
            .iter()
            .map(|key| format!("{}={}", key.as_str(), format_value(&key.value())))
            .collect::<Vec<_>>()
            .join(", ");
        format!("{name}({params})")
    }
}

/// A context value as a log line or an error message prints it: a string bare, a list as
/// `[a, b]`, an object as `{key: value}`, anything else as JSON.
#[must_use]
pub fn format_value(value: &serde_json::Value) -> String {
    LogValue(value).to_string()
}

struct LogValue<'a>(&'a serde_json::Value);

impl std::fmt::Display for LogValue<'_> {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self.0 {
            serde_json::Value::String(s) => f.write_str(s),
            serde_json::Value::Array(items) => {
                let items = items.iter().map(|item| LogValue(item).to_string());
                write!(f, "[{}]", items.collect::<Vec<_>>().join(", "))
            }
            serde_json::Value::Object(map) => {
                let entries = map.iter().map(|(k, v)| format!("{k}: {}", LogValue(v)));
                write!(f, "{{{}}}", entries.collect::<Vec<_>>().join(", "))
            }
            other => write!(f, "{other}"),
        }
    }
}

#[audit_part(field = "action_name")]
#[derive(
    Debug,
    Clone,
    Copy,
    Eq,
    PartialEq,
    strum_macros::Display,
    EnumIter,
    EnumString,
    Serialize,
    Deserialize,
    VariantArray,
    strum_macros::EnumCount,
    strum_macros::VariantNames,
)]
#[cfg_attr(feature = "open-api", derive(utoipa::ToSchema))]
#[cfg_attr(feature = "open-api", schema(as=LakekeeperUserAction))]
#[strum(serialize_all = "snake_case")]
#[serde(rename_all = "snake_case", tag = "action")]
pub enum CatalogUserAction {
    /// Can get all details of the user given its id
    Read,
    /// Can update the user.
    Update,
    /// Can delete this user
    Delete,
    /// Can list the role assignments held by this user.
    ReadRoleAssignments,
}

impl EventAction for CatalogUserAction {
    fn action_descriptor(&self) -> ActionDescriptor {
        ActionDescriptor::builder()
            .action_name(self.as_wire())
            .build()
    }
}

#[audit_part(field = "action_name")]
#[derive(
    Debug,
    Hash,
    Clone,
    Eq,
    PartialEq,
    Serialize,
    Deserialize,
    strum_macros::EnumCount,
    strum_macros::VariantNames,
)]
#[cfg_attr(feature = "open-api", derive(utoipa::ToSchema))]
#[cfg_attr(feature = "open-api", schema(as=LakekeeperServerAction))]
#[strum(serialize_all = "snake_case")]
#[serde(rename_all = "snake_case", tag = "action")]
pub enum CatalogServerAction {
    /// Can create items inside the server (can create Warehouses).
    CreateProject {
        /// Name of the project to create.
        #[serde(default, skip_serializing_if = "Option::is_none")]
        name: Option<String>,
        /// Project ID, if externally provided.
        #[serde(default, skip_serializing_if = "Option::is_none")]
        #[cfg_attr(feature = "open-api", schema(value_type = Option<String>))]
        project_id: Option<ProjectId>,
    },
    /// Can update all users on this server.
    UpdateUsers,
    /// Can delete all users on this server.
    DeleteUsers,
    /// Can List all users on this server.
    ListUsers,
    /// Can provision user
    ProvisionUsers,
    /// Can list the grants held on this server.
    ReadGrants,
}
static SERVER_ACTION_VARIANTS: LazyLock<[CatalogServerAction; 6]> = LazyLock::new(|| {
    [
        CatalogServerAction::CreateProject {
            name: None,
            project_id: None,
        },
        CatalogServerAction::UpdateUsers,
        CatalogServerAction::DeleteUsers,
        CatalogServerAction::ListUsers,
        CatalogServerAction::ProvisionUsers,
        CatalogServerAction::ReadGrants,
    ]
});
impl CatalogServerAction {
    #[must_use]
    pub fn variants() -> &'static [CatalogServerAction; 6] {
        &SERVER_ACTION_VARIANTS
    }
}
impl EventAction for CatalogServerAction {
    fn action_descriptor(&self) -> ActionDescriptor {
        let mut b = ActionDescriptor::builder().action_name(self.as_wire());
        if let Self::CreateProject { name, project_id } = self {
            if let Some(n) = name {
                b = b.context(ActionContextKey::Name(n.clone()));
            }
            if let Some(pid) = project_id {
                b = b.context(ActionContextKey::ProjectId(pid.to_string()));
            }
        }
        b.build()
    }
}

#[audit_part(field = "action_name")]
#[derive(
    Debug,
    Hash,
    Clone,
    Eq,
    PartialEq,
    Serialize,
    Deserialize,
    strum_macros::EnumCount,
    strum_macros::VariantNames,
)]
#[cfg_attr(feature = "open-api", derive(utoipa::ToSchema))]
#[cfg_attr(feature = "open-api", schema(as=LakekeeperProjectAction))]
#[strum(serialize_all = "snake_case")]
#[serde(rename_all = "snake_case", tag = "action")]
pub enum CatalogProjectAction {
    CreateWarehouse {
        /// Name of the warehouse to create.
        #[serde(default, skip_serializing_if = "Option::is_none")]
        name: Option<String>,
    },
    Delete,
    Rename,
    GetMetadata,
    ListWarehouses,
    IncludeInList,
    CreateRole {
        /// Name of the role to create.
        #[serde(default, skip_serializing_if = "Option::is_none")]
        name: Option<String>,
        /// External identity (provider + source id) the request binds the new role
        /// to. Absent when the request names none, in which case the role is created
        /// in the `lakekeeper` provider with a generated source id.
        #[serde(default, skip_serializing_if = "Option::is_none")]
        #[audit(expands_to = "requested_provider_id, requested_source_id")]
        source_system: Option<RoleSourceSystem>,
    },
    ListRoles,
    SearchRoles,
    GetEndpointStatistics,
    ModifyTaskQueueConfig,
    GetTaskQueueConfig,
    GetProjectTasks,
    ControlProjectTasks,
    /// Create a new governance tag definition in this project.
    CreateTag {
        /// Name of the tag to create.
        #[serde(default, skip_serializing_if = "Option::is_none")]
        name: Option<String>,
    },
    /// List tag definitions in this project.
    ListTags,
    /// Can list the grants held on this project.
    ReadGrants,
    /// Can list every grant one principal holds anywhere in this project: on the project,
    /// its warehouses, namespaces, tables, views, generic tables and tag definitions.
    /// Covers more than `read_grants`, which covers the project's own grants. Not listed in
    /// project actions where the authorizer keeps its own grants (OpenFGA), because the
    /// listing is not available there.
    ///
    /// `scope` states what the listing covers, on the same terms as the warehouse's
    /// `read_subtree_grants`. Every enforced check carries it; an absent scope is the
    /// base-capability question permission introspection asks.
    ReadSubtreeGrants {
        #[audit(
            expands_to = "dry_run, narrowed_privileges, principal, principal_scope, privilege_scope, resource_types, root_level"
        )]
        scope: Option<SubtreeGrantScope>,
    },
}
static PROJECT_ACTION_VARIANTS: LazyLock<[CatalogProjectAction; 18]> = LazyLock::new(|| {
    [
        CatalogProjectAction::CreateWarehouse { name: None },
        CatalogProjectAction::Delete,
        CatalogProjectAction::Rename,
        CatalogProjectAction::GetMetadata,
        CatalogProjectAction::ListWarehouses,
        CatalogProjectAction::IncludeInList,
        CatalogProjectAction::CreateRole {
            name: None,
            source_system: None,
        },
        CatalogProjectAction::ListRoles,
        CatalogProjectAction::SearchRoles,
        CatalogProjectAction::GetEndpointStatistics,
        CatalogProjectAction::ModifyTaskQueueConfig,
        CatalogProjectAction::GetTaskQueueConfig,
        CatalogProjectAction::GetProjectTasks,
        CatalogProjectAction::ControlProjectTasks,
        CatalogProjectAction::CreateTag { name: None },
        CatalogProjectAction::ListTags,
        CatalogProjectAction::ReadGrants,
        CatalogProjectAction::ReadSubtreeGrants { scope: None },
    ]
});
impl CatalogProjectAction {
    #[must_use]
    pub fn variants() -> &'static [CatalogProjectAction; 18] {
        &PROJECT_ACTION_VARIANTS
    }
}
impl EventAction for CatalogProjectAction {
    // A wildcard arm here would silently accept a future variant and emit nothing for
    // it, which is the whole failure this listing exists to prevent. Denied rather than
    // left to review: see the audit log section of docs/docs/developer-guide.md.
    #[deny(clippy::wildcard_enum_match_arm)]
    fn action_descriptor(&self) -> ActionDescriptor {
        let mut b = ActionDescriptor::builder().action_name(self.as_wire());
        match self {
            Self::CreateWarehouse { name: Some(n) } | Self::CreateTag { name: Some(n) } => {
                b = b.context(ActionContextKey::Name(n.clone()));
            }
            Self::CreateRole {
                name,
                source_system,
            } => {
                if let Some(n) = name {
                    b = b.context(ActionContextKey::Name(n.clone()));
                }
                if let Some(source_system) = source_system {
                    b = b.contexts(source_system.requested_context());
                }
            }
            Self::ReadSubtreeGrants { scope } => {
                b = b.contexts(
                    scope
                        .as_ref()
                        .map(SubtreeGrantScope::context)
                        .unwrap_or_default(),
                );
            }
            // Contribute no audit context. Listed, not `_`, so a new variant cannot be missed.
            Self::CreateTag { .. }
            | Self::CreateWarehouse { .. }
            | Self::Delete { .. }
            | Self::Rename { .. }
            | Self::GetMetadata { .. }
            | Self::ListWarehouses { .. }
            | Self::IncludeInList { .. }
            | Self::ListRoles { .. }
            | Self::SearchRoles { .. }
            | Self::GetEndpointStatistics { .. }
            | Self::ModifyTaskQueueConfig { .. }
            | Self::GetTaskQueueConfig { .. }
            | Self::GetProjectTasks { .. }
            | Self::ControlProjectTasks { .. }
            | Self::ListTags { .. }
            | Self::ReadGrants { .. } => {}
        }
        b.build()
    }
}

// Both parts in one type make a partial binding unrepresentable. Used as the
// requested identity in `CatalogProjectAction::CreateRole` and as the rebind
// destination in `CatalogRoleAction::UpdateSourceSystem`.
/// The external identity (source system) a role is bound to: a provider and the
/// role's identifier within that provider, always given together.
#[derive(Debug, Hash, Clone, Eq, PartialEq, Serialize, Deserialize)]
#[cfg_attr(feature = "open-api", derive(utoipa::ToSchema))]
#[serde(rename_all = "snake_case")]
pub struct RoleSourceSystem {
    /// Provider that owns the role (e.g. `oidc`, `ldap`).
    #[cfg_attr(feature = "open-api", schema(value_type = String))]
    pub provider_id: RoleProviderId,
    /// Identifier of the role within the provider.
    #[cfg_attr(feature = "open-api", schema(value_type = String))]
    pub source_id: RoleSourceId,
}

impl RoleSourceSystem {
    /// The action context this identity contributes as a client-requested value:
    /// `requested_provider_id` and `requested_source_id`.
    #[must_use]
    pub fn requested_context(&self) -> [ActionContextKey; 2] {
        [
            ActionContextKey::RequestedProviderId(self.provider_id.to_string()),
            ActionContextKey::RequestedSourceId(self.source_id.to_string()),
        ]
    }
}

/// The destination of a [`CatalogRoleAction::UpdateSourceSystem`] rebind.
///
/// `To` names a concrete external identity (the real authorization check); `Any`
/// is the destination-less base-capability marker used for permission
/// introspection and "can this principal rebind at all?" queries. Keeping the base
/// case an explicit, named variant — rather than an absent/`None` value — means an
/// authorizer is never silently asked to allow an unspecified rebind: a
/// per-destination policy gates the concrete `To` target and never matches `Any`.
#[derive(Debug, Clone, Eq, PartialEq, Serialize, Deserialize)]
#[cfg_attr(feature = "open-api", derive(utoipa::ToSchema))]
#[serde(rename_all = "snake_case")]
pub enum SourceSystemTarget {
    /// Concrete rebind destination.
    To(RoleSourceSystem),
    /// No specific destination — base-capability / introspection marker.
    Any,
}

#[audit_part(field = "action_name")]
#[derive(
    Debug,
    Clone,
    Eq,
    PartialEq,
    Serialize,
    Deserialize,
    strum_macros::EnumCount,
    strum_macros::VariantNames,
)]
#[cfg_attr(feature = "open-api", derive(utoipa::ToSchema))]
#[cfg_attr(feature = "open-api", schema(as=LakekeeperRoleAction))]
#[strum(serialize_all = "snake_case")]
#[serde(rename_all = "snake_case", tag = "action")]
pub enum CatalogRoleAction {
    Read,
    // Read high level metadata about the role (name & project_id).
    // Meant for cross-project role listing of assignments.
    ReadMetadata,
    Delete {
        /// Whether the refusal that protects a role still holding catalog-stored grants
        /// is bypassed. Forcing the delete revokes those grants.
        #[serde(default, skip_serializing_if = "is_false")]
        force: bool,
    },
    Update,
    /// Can add/remove members (user or role) of this role.
    ManageRoleAssignments,
    /// Can list members / parents / assignments of this role.
    ReadRoleAssignments,
    /// Can rebind this role's external identity (provider + source id) to a
    /// different source system. `target` is the rebind destination, surfaced as
    /// action context (`requested_provider_id` / `requested_source_id`) so policy-based
    /// authorizers can gate it (e.g. forbid moving a role onto a particular
    /// provider). The built-in authorizer treats this the same as
    /// `manage_role_assignments`.
    ///
    /// A real rebind names the target provider and source id. Permission introspection
    /// (`GET /role/{id}/actions`) and any "may this principal rebind at all?" query name
    /// `any`. `any` is a base-capability marker, not a permissive default: a policy written
    /// against a concrete destination never matches `any`, and a `/check` caller chooses
    /// between the two.
    UpdateSourceSystem {
        #[audit(expands_to = "requested_provider_id, requested_source_id")]
        target: SourceSystemTarget,
    },
}
/// The role actions enumerated for permission introspection (`GET
/// /role/{id}/actions`). `UpdateSourceSystem` is enumerated with the
/// destination-less [`SourceSystemTarget::Any`] marker (the base-capability form).
static ROLE_ACTION_VARIANTS: LazyLock<[CatalogRoleAction; 7]> = LazyLock::new(|| {
    [
        CatalogRoleAction::Read,
        CatalogRoleAction::ReadMetadata,
        CatalogRoleAction::Delete { force: false },
        CatalogRoleAction::Update,
        CatalogRoleAction::ManageRoleAssignments,
        CatalogRoleAction::ReadRoleAssignments,
        CatalogRoleAction::UpdateSourceSystem {
            target: SourceSystemTarget::Any,
        },
    ]
});
impl CatalogRoleAction {
    /// Introspectable role actions — see [`ROLE_ACTION_VARIANTS`].
    #[must_use]
    pub fn variants() -> &'static [CatalogRoleAction; 7] {
        &ROLE_ACTION_VARIANTS
    }
}
impl EventAction for CatalogRoleAction {
    fn action_descriptor(&self) -> ActionDescriptor {
        let mut b = ActionDescriptor::builder().action_name(self.as_wire());
        if let Self::UpdateSourceSystem {
            target: SourceSystemTarget::To(target),
        } = self
        {
            b = b.contexts(target.requested_context());
        }
        if let Self::Delete { force } = self {
            b = b.context(ActionContextKey::Force(*force));
        }
        b.build()
    }
}

/// Whether a subtree grant operation extends to the addressed resource itself, alongside
/// everything below it. Set from the request's `include-root-level`.
#[derive(
    Debug,
    Hash,
    Clone,
    Copy,
    Eq,
    PartialEq,
    Serialize,
    Deserialize,
    strum_macros::EnumCount,
    strum_macros::IntoStaticStr,
    strum_macros::VariantNames,
)]
#[cfg_attr(feature = "open-api", derive(utoipa::ToSchema))]
#[crate::audit::audit_part(field = "root_level", closed)]
#[serde(rename_all = "snake_case")]
#[strum(serialize_all = "snake_case")]
pub enum RootLevelGrants {
    /// The request's range extends to the addressed resource itself. The kinds it
    /// actually reaches are in `resource_types`; a kind filter can still exclude the
    /// root's own kind.
    Included,
    /// Only grants held below the addressed resource are in range.
    Excluded,
}

impl From<bool> for RootLevelGrants {
    fn from(included: bool) -> Self {
        if included {
            Self::Included
        } else {
            Self::Excluded
        }
    }
}

/// A subtree scope that named no resource kind.
#[derive(Debug, thiserror::Error)]
#[error("A subtree scope must name at least one resource type")]
pub struct NoSubtreeResourceTypes;

/// The resource kinds a subtree grant operation reaches. Always at least one, and always
/// a subset of the kinds the addressed resource covers.
// A newtype with a private set so the empty case is unconstructable, and `try_from` so a
// `/check` body cannot introduce it either: an empty list reads as "no kinds" to a policy
// while meaning "every kind" to the store — an inverted fence on the widest request there
// is.
#[derive(Debug, Hash, Clone, Eq, PartialEq, Serialize, Deserialize)]
#[serde(try_from = "BTreeSet<ResourceType>", into = "BTreeSet<ResourceType>")]
pub struct SubtreeResourceTypes(BTreeSet<ResourceType>);

impl SubtreeResourceTypes {
    /// The kinds in scope.
    ///
    /// # Errors
    /// When `kinds` is empty.
    pub fn new(kinds: BTreeSet<ResourceType>) -> std::result::Result<Self, NoSubtreeResourceTypes> {
        if kinds.is_empty() {
            return Err(NoSubtreeResourceTypes);
        }
        Ok(Self(kinds))
    }

    /// The kinds, in a stable order.
    #[must_use]
    pub fn as_set(&self) -> &BTreeSet<ResourceType> {
        &self.0
    }
}

impl TryFrom<BTreeSet<ResourceType>> for SubtreeResourceTypes {
    type Error = NoSubtreeResourceTypes;

    fn try_from(kinds: BTreeSet<ResourceType>) -> std::result::Result<Self, Self::Error> {
        Self::new(kinds)
    }
}

impl From<SubtreeResourceTypes> for BTreeSet<ResourceType> {
    fn from(kinds: SubtreeResourceTypes) -> Self {
        kinds.0
    }
}

/// A narrowed privilege set that named no privilege.
#[derive(Debug, thiserror::Error)]
#[error("A narrowed subtree scope must name at least one privilege")]
pub struct NoSubtreePrivileges;

/// The privileges a narrowed subtree grant operation reaches. Always at least one.
// The same newtype guard as the resource kinds: an empty list means "every privilege" to
// the store, and a policy reading it as "no privilege" would let the widest request past.
#[derive(Debug, Hash, Clone, Eq, PartialEq, Serialize, Deserialize)]
#[serde(try_from = "BTreeSet<String>", into = "BTreeSet<String>")]
pub struct SubtreePrivilegeNames(BTreeSet<String>);

impl SubtreePrivilegeNames {
    /// The privileges in scope.
    ///
    /// # Errors
    /// When `privileges` is empty.
    pub fn new(privileges: BTreeSet<String>) -> std::result::Result<Self, NoSubtreePrivileges> {
        if privileges.is_empty() {
            return Err(NoSubtreePrivileges);
        }
        Ok(Self(privileges))
    }

    /// The privileges, in a stable order.
    #[must_use]
    pub fn as_set(&self) -> &BTreeSet<String> {
        &self.0
    }
}

impl TryFrom<BTreeSet<String>> for SubtreePrivilegeNames {
    type Error = NoSubtreePrivileges;

    fn try_from(privileges: BTreeSet<String>) -> std::result::Result<Self, Self::Error> {
        Self::new(privileges)
    }
}

impl From<SubtreePrivilegeNames> for BTreeSet<String> {
    fn from(privileges: SubtreePrivilegeNames) -> Self {
        privileges.0
    }
}

/// Which privileges a subtree grant operation covers.
// Both cases are named for the reason the principal's are: the widest case has to be a
// value a policy reads, never an absence it infers.
#[derive(Debug, Hash, Clone, Eq, PartialEq, Serialize, Deserialize)]
#[cfg_attr(feature = "open-api", derive(utoipa::ToSchema))]
#[serde(rename_all = "snake_case")]
pub enum SubtreeGrantPrivileges {
    /// Every privilege a matching grant can carry, including privileges this server's
    /// authorizer no longer publishes. A request naming none takes this form.
    #[cfg_attr(feature = "open-api", schema(title = "SubtreeGrantPrivilegesEvery"))]
    Every {},
    /// Only the privileges named here.
    #[cfg_attr(feature = "open-api", schema(title = "SubtreeGrantPrivilegesOnly"))]
    Only {
        /// Every privilege the request reaches, and never empty. Spelled `names` so the
        /// wire form does not read `privileges.only.privileges`.
        #[cfg_attr(feature = "open-api", schema(value_type = Vec<String>, min_items = 1))]
        names: SubtreePrivilegeNames,
    },
}

/// The `privilege_scope` label: whether a subtree request reaches every privilege or only
/// the ones it narrows to.
// An enum, so both values reach the audit schema and a rename fails `check-audit-format`,
// as with `RootLevelGrants` for `root_level`.
#[derive(
    Debug,
    Clone,
    Copy,
    Eq,
    PartialEq,
    strum_macros::EnumCount,
    strum_macros::IntoStaticStr,
    strum_macros::VariantNames,
)]
#[crate::audit::audit_part(field = "privilege_scope", closed)]
#[strum(serialize_all = "snake_case")]
pub enum PrivilegeScope {
    Every,
    Only,
}

/// The `principal_scope` label: whether a subtree request reaches the grants of every
/// principal or of one.
// An enum, so both values reach the audit schema and a rename fails `check-audit-format`,
// as with `PrivilegeScope` for `privilege_scope`.
#[derive(
    Debug,
    Clone,
    Copy,
    Eq,
    PartialEq,
    strum_macros::EnumCount,
    strum_macros::IntoStaticStr,
    strum_macros::VariantNames,
)]
#[crate::audit::audit_part(field = "principal_scope", closed)]
#[strum(serialize_all = "snake_case")]
pub enum PrincipalScope {
    Every,
    One,
}

impl SubtreeGrantPrivileges {
    /// Which of the two cases this is, as the label the action context carries.
    #[must_use]
    pub fn scope(&self) -> PrivilegeScope {
        match self {
            Self::Every {} => PrivilegeScope::Every,
            Self::Only { .. } => PrivilegeScope::Only,
        }
    }
}

/// Which principals' grants a subtree operation covers.
// Both cases are named and one of them is always on the wire: an omitted field would
// encode the widest case as an absence, and a policy engine that errors on a missing
// attribute skips the rule that reads it — which turns a `forbid` into an allow.
#[derive(Debug, Hash, Clone, Eq, PartialEq, Serialize, Deserialize)]
#[cfg_attr(feature = "open-api", derive(utoipa::ToSchema))]
#[serde(rename_all = "snake_case")]
pub enum SubtreeGrantPrincipal {
    /// Every principal holding a grant in range.
    #[cfg_attr(feature = "open-api", schema(title = "SubtreeGrantPrincipalEvery"))]
    Every {},
    /// The single principal the request is narrowed to.
    #[cfg_attr(feature = "open-api", schema(title = "SubtreeGrantPrincipalOne"))]
    One(AuthzUserOrRole),
}

/// The scope of a concrete subtree grant request: what it reaches, how far, and whether
/// the call only rehearses.
#[derive(Debug, Hash, Clone, Eq, PartialEq, Serialize, Deserialize)]
#[cfg_attr(feature = "open-api", derive(utoipa::ToSchema))]
#[serde(rename_all = "snake_case")]
pub struct SubtreeGrantScope {
    /// Every resource kind whose grants the request reaches. Never empty, and always a
    /// subset of the kinds the addressed resource covers: a request naming no kinds
    /// carries that full set, so this always states what the operation actually touches.
    #[cfg_attr(feature = "open-api", schema(value_type = Vec<ResourceType>, min_items = 1))]
    pub resource_types: SubtreeResourceTypes,
    /// Whether the request's range extends to the addressed resource itself.
    pub root_level: RootLevelGrants,
    /// Which privileges the request reaches: every privilege a matching grant can carry,
    /// or the named set it is narrowed to. A revoke removes only what this covers, so a
    /// policy can leave an administrative privilege standing while clearing the rest.
    pub privileges: SubtreeGrantPrivileges,
    /// Whether the request covers every principal, or one named principal.
    pub principal: SubtreeGrantPrincipal,
    /// Whether the call this check belongs to only reports what it would do. A dry run
    /// reads the same grants as the live call and changes nothing, so a policy can allow
    /// a rehearsal and still refuse the revoke, which then removes nothing. Both checks a
    /// revoke makes carry the same value, so the grant-read check sees the rehearsal too.
    /// A listing carries `false`, the value of a call that runs for real.
    pub dry_run: bool,
}

impl SubtreeGrantScope {
    /// The scope as action context. Every member is stated, so an authorizer reading one
    /// never has to infer the widest case from a value it did not find.
    ///
    /// Public because an authorizer that builds its own request context reads the scope
    /// directly.
    #[must_use]
    pub fn context(&self) -> Vec<ActionContextKey> {
        let mut context = vec![
            ActionContextKey::DryRun(self.dry_run),
            ActionContextKey::ResourceTypes(
                self.resource_types
                    .as_set()
                    .iter()
                    .map(ResourceType::as_wire)
                    .collect(),
            ),
            ActionContextKey::RootLevel(self.root_level.as_wire()),
            // Like the privileges below: the scope always says which case applies, and the
            // one principal is added after it when there is one.
            ActionContextKey::PrincipalScope(
                match &self.principal {
                    SubtreeGrantPrincipal::Every {} => PrincipalScope::Every,
                    SubtreeGrantPrincipal::One(_) => PrincipalScope::One,
                }
                .as_wire(),
            ),
            // Unlike the members above, the widest privilege case cannot be written out:
            // an empty filter matches privileges this authorizer no longer publishes, so
            // there is no list to expand it into. `privilege_scope` carries it instead,
            // and the set below is named for what it holds — the narrowing, empty when
            // there is none — so that reading it alone cannot pass for the whole answer.
            ActionContextKey::PrivilegeScope(self.privileges.scope().as_wire()),
            ActionContextKey::NarrowedPrivileges(match &self.privileges {
                SubtreeGrantPrivileges::Every {} => Vec::new(),
                SubtreeGrantPrivileges::Only { names } => names.as_set().iter().cloned().collect(),
            }),
        ];
        if let SubtreeGrantPrincipal::One(principal) = &self.principal {
            context.push(ActionContextKey::Principal(SubjectRecord::from_id(
                &UserOrRoleId::from(principal),
            )));
        }
        context
    }
}

#[audit_part(field = "action_name")]
#[derive(
    Debug,
    Hash,
    Clone,
    Eq,
    PartialEq,
    Serialize,
    Deserialize,
    strum_macros::EnumCount,
    strum_macros::VariantNames,
)]
#[cfg_attr(feature = "open-api", derive(utoipa::ToSchema))]
#[cfg_attr(feature = "open-api", schema(as=LakekeeperWarehouseAction))]
#[serde(rename_all = "snake_case", tag = "action")]
#[strum(serialize_all = "snake_case")]
pub enum CatalogWarehouseAction {
    CreateNamespace {
        /// Name of the namespace to create.
        #[serde(default, skip_serializing_if = "Option::is_none")]
        name: Option<String>,
        #[serde(default, skip_serializing_if = "BTreeMap::is_empty")]
        #[serde(deserialize_with = "deserialize_string_map")]
        properties: Arc<BTreeMap<String, String>>,
    },
    Delete {
        /// Whether protection is bypassed, so a warehouse marked protected can be deleted. The
        /// warehouse must still be empty, and unfinished tasks still block the delete, except
        /// tasks of queues that are cancelled when their warehouse is deleted.
        #[serde(default, skip_serializing_if = "is_false")]
        force: bool,
    },
    /// Change the warehouse's storage profile, or validate the storage the warehouse uses. A
    /// change either sets settings of the profile and keeps the credential, or replaces the whole
    /// profile. Replacing the profile, or validating a replacement, also requires
    /// `update_storage_credential`, because replacing the profile replaces or clears the
    /// credential.
    UpdateStorage,
    /// Replace or clear the warehouse's storage credential, or validate a replacement, leaving
    /// the storage profile as it is.
    UpdateStorageCredential,
    GetMetadata,
    GetConfig,
    ListNamespaces,
    ListEverything,
    Use,
    IncludeInList,
    Deactivate,
    Activate,
    Rename,
    ListDeletedTabulars,
    ModifySoftDeletion,
    GetTaskQueueConfig,
    ModifyTaskQueueConfig,
    GetAllTasks,
    ControlAllTasks,
    SetProtection,
    SetFormatVersionPolicy,
    GetEndpointStatistics,
    /// List the health of every table in the warehouse, ranked, with the tables' sizes.
    ListTableHealth,
    /// Get the sizes of all tables in the warehouse, summed.
    GetTableHealthTotals,
    /// Register files that are already in the warehouse's storage, for example orphaned files
    /// of a dropped table: register a table from an existing metadata file, or create a
    /// generic table on a location that holds files.
    /// Asked together with the create action on the namespace. The files may be anywhere in
    /// the warehouse's storage, so it is a right on the warehouse.
    RegisterTable,
    /// Register a view from a view metadata file that is already in the warehouse's storage.
    /// Asked together with `CreateView` on the namespace. The file may be anywhere in the
    /// warehouse's storage, so it is a right on the warehouse. Separate from `RegisterTable`, so
    /// that an authorizer can allow one without the other.
    RegisterView,
    /// Attach/detach governance tags on this warehouse.
    ManageTags,
    /// Accept a namespace being moved in from elsewhere as a child of this entity.
    ///
    /// Distinct from `create_namespace`: creating adds an *empty* child, so exposing it to
    /// this subtree's grantees exposes nothing. A move arrives carrying existing contents
    /// and their direct grants, so an authorizer may require grant authority here in
    /// addition to `create`. OpenFGA does when this entity is under managed access.
    AcceptMovedNamespace {
        /// Path the namespace is being moved from.
        #[serde(default, skip_serializing_if = "Vec::is_empty")]
        source: Arc<Vec<String>>,
    },
    /// Can list the grants held on this warehouse.
    ReadGrants,
    /// Can list and read every grant in the warehouse: the warehouse's own and those on
    /// every namespace and tabular inside it. Strictly stronger than `read_grants`, which
    /// covers this one resource; granted separately because it enumerates the subtree.
    ///
    /// `scope` states what the listing covers — the resource kinds it reaches, how far its
    /// range extends, the privileges it covers, and the principal it is narrowed to — so a
    /// policy can allow a narrow access review and still refuse a full enumeration.
    ///
    /// Every enforced check carries it: Lakekeeper authorizes a real subtree listing or
    /// revoke only with a scope. An absent scope is the base-capability question that
    /// permission introspection asks, so an authorizer may answer the two separately —
    /// refusing the base question drops the action from
    /// `GET /{warehouse,namespace}/{id}/actions` and leaves real calls untouched.
    ReadSubtreeGrants {
        #[audit(
            expands_to = "dry_run, narrowed_privileges, principal, principal_scope, privilege_scope, resource_types, root_level"
        )]
        scope: Option<SubtreeGrantScope>,
    },
    /// Can revoke any grant in the warehouse, asked once at the warehouse for the whole
    /// batch. An authorizer must answer it as authority over everything beneath — or
    /// refuse the subtree routes.
    ///
    /// `scope` states what the revoke covers, on the same terms as `read_subtree_grants`.
    RevokeSubtreeGrants {
        #[audit(
            expands_to = "dry_run, narrowed_privileges, principal, principal_scope, privilege_scope, resource_types, root_level"
        )]
        scope: Option<SubtreeGrantScope>,
    },
}
/// The warehouse actions enumerated for permission introspection (`GET
/// /warehouse/{id}/actions`). The subtree grant actions are enumerated with the
/// absent scope (the base-capability form).
static WAREHOUSE_ACTION_VARIANTS: LazyLock<[CatalogWarehouseAction; 31]> = LazyLock::new(|| {
    [
        CatalogWarehouseAction::CreateNamespace {
            name: None,
            properties: Arc::new(BTreeMap::new()),
        },
        CatalogWarehouseAction::Delete { force: false },
        CatalogWarehouseAction::UpdateStorage,
        CatalogWarehouseAction::UpdateStorageCredential,
        CatalogWarehouseAction::GetMetadata,
        CatalogWarehouseAction::GetConfig,
        CatalogWarehouseAction::ListNamespaces,
        CatalogWarehouseAction::ListEverything,
        CatalogWarehouseAction::Use,
        CatalogWarehouseAction::IncludeInList,
        CatalogWarehouseAction::Deactivate,
        CatalogWarehouseAction::Activate,
        CatalogWarehouseAction::Rename,
        CatalogWarehouseAction::ListDeletedTabulars,
        CatalogWarehouseAction::ModifySoftDeletion,
        CatalogWarehouseAction::GetTaskQueueConfig,
        CatalogWarehouseAction::ModifyTaskQueueConfig,
        CatalogWarehouseAction::GetAllTasks,
        CatalogWarehouseAction::ControlAllTasks,
        CatalogWarehouseAction::SetProtection,
        CatalogWarehouseAction::SetFormatVersionPolicy,
        CatalogWarehouseAction::GetEndpointStatistics,
        CatalogWarehouseAction::ListTableHealth,
        CatalogWarehouseAction::GetTableHealthTotals,
        CatalogWarehouseAction::RegisterTable,
        CatalogWarehouseAction::RegisterView,
        CatalogWarehouseAction::ManageTags,
        CatalogWarehouseAction::AcceptMovedNamespace {
            source: Arc::new(Vec::new()),
        },
        CatalogWarehouseAction::ReadGrants,
        CatalogWarehouseAction::ReadSubtreeGrants { scope: None },
        CatalogWarehouseAction::RevokeSubtreeGrants { scope: None },
    ]
});
impl CatalogWarehouseAction {
    /// Introspectable warehouse actions — see [`WAREHOUSE_ACTION_VARIANTS`].
    #[must_use]
    pub fn variants() -> &'static [CatalogWarehouseAction; 31] {
        &WAREHOUSE_ACTION_VARIANTS
    }

    /// Whether this action mutates the warehouse *spec* and is therefore subject
    /// to the `managed_by` lock (see [`crate::service::ManagedBy`]). Child-resource,
    /// read, and data-plane actions are not locked.
    ///
    /// This is the single source of truth for what the lock covers:
    /// `CatalogWarehouseOps::ensure_warehouse_spec_mutable` consults it to decide
    /// whether to enforce the marker. Exhaustive on purpose — adding a new action
    /// forces a compile-time decision about whether it is lockable.
    #[must_use]
    pub fn is_spec_mutation(&self) -> bool {
        match self {
            CatalogWarehouseAction::Delete { .. }
            | CatalogWarehouseAction::UpdateStorage
            | CatalogWarehouseAction::UpdateStorageCredential
            | CatalogWarehouseAction::Deactivate
            | CatalogWarehouseAction::Activate
            | CatalogWarehouseAction::Rename
            | CatalogWarehouseAction::SetProtection => true,
            // Soft deletion, format versions and task-queue tuning are the owners' choice.
            // None of them changes where or how the warehouse stores data.
            CatalogWarehouseAction::ModifySoftDeletion
            | CatalogWarehouseAction::SetFormatVersionPolicy
            | CatalogWarehouseAction::ModifyTaskQueueConfig
            | CatalogWarehouseAction::CreateNamespace { .. }
            | CatalogWarehouseAction::AcceptMovedNamespace { .. }
            | CatalogWarehouseAction::GetMetadata
            | CatalogWarehouseAction::GetConfig
            | CatalogWarehouseAction::ListNamespaces
            | CatalogWarehouseAction::ListEverything
            | CatalogWarehouseAction::Use
            | CatalogWarehouseAction::IncludeInList
            | CatalogWarehouseAction::ListDeletedTabulars
            | CatalogWarehouseAction::GetTaskQueueConfig
            | CatalogWarehouseAction::GetAllTasks
            | CatalogWarehouseAction::ControlAllTasks
            | CatalogWarehouseAction::GetEndpointStatistics
            | CatalogWarehouseAction::ListTableHealth
            | CatalogWarehouseAction::GetTableHealthTotals
            // Adds a table or a view, does not change the warehouse.
            | CatalogWarehouseAction::RegisterTable
            | CatalogWarehouseAction::RegisterView
            // Governance tag attachment is metadata, not part of the reconciled spec.
            | CatalogWarehouseAction::ManageTags
            // Grant administration is not part of the reconciled spec.
            | CatalogWarehouseAction::ReadGrants
            | CatalogWarehouseAction::ReadSubtreeGrants { .. }
            | CatalogWarehouseAction::RevokeSubtreeGrants { .. } => false,
        }
    }
}
impl EventAction for CatalogWarehouseAction {
    #[deny(clippy::wildcard_enum_match_arm)]
    fn action_descriptor(&self) -> ActionDescriptor {
        let mut b = ActionDescriptor::builder().action_name(self.as_wire());
        match self {
            Self::CreateNamespace { name, properties } => {
                if let Some(n) = name {
                    b = b.context(ActionContextKey::Name(n.clone()));
                }
                b = b.context(ActionContextKey::Properties(properties.as_ref().clone()));
            }
            Self::AcceptMovedNamespace { source } => {
                b = b.context(ActionContextKey::Source(source.as_ref().clone()));
            }
            Self::ReadSubtreeGrants { scope } | Self::RevokeSubtreeGrants { scope } => {
                b = b.contexts(
                    scope
                        .as_ref()
                        .map(SubtreeGrantScope::context)
                        .unwrap_or_default(),
                );
            }
            Self::Delete { force } => {
                b = b.context(ActionContextKey::Force(*force));
            }
            // Contribute no audit context. Listed, not `_`, so a new variant cannot be missed.
            Self::UpdateStorage { .. }
            | Self::UpdateStorageCredential { .. }
            | Self::GetMetadata { .. }
            | Self::GetConfig { .. }
            | Self::ListNamespaces { .. }
            | Self::ListEverything { .. }
            | Self::Use { .. }
            | Self::IncludeInList { .. }
            | Self::Deactivate { .. }
            | Self::Activate { .. }
            | Self::Rename { .. }
            | Self::ListDeletedTabulars { .. }
            | Self::ModifySoftDeletion { .. }
            | Self::GetTaskQueueConfig { .. }
            | Self::ModifyTaskQueueConfig { .. }
            | Self::GetAllTasks { .. }
            | Self::ControlAllTasks { .. }
            | Self::SetProtection { .. }
            | Self::SetFormatVersionPolicy { .. }
            | Self::GetEndpointStatistics { .. }
            | Self::ListTableHealth { .. }
            | Self::GetTableHealthTotals { .. }
            | Self::RegisterTable { .. }
            | Self::RegisterView { .. }
            | Self::ManageTags { .. }
            | Self::ReadGrants { .. } => {}
        }
        b.build()
    }
}

#[audit_part(field = "action_name")]
#[derive(
    Debug,
    Hash,
    Clone,
    Eq,
    PartialEq,
    Serialize,
    Deserialize,
    strum_macros::EnumCount,
    strum_macros::VariantNames,
)]
#[cfg_attr(feature = "open-api", derive(utoipa::ToSchema))]
#[cfg_attr(feature = "open-api", schema(as=LakekeeperNamespaceAction))]
#[serde(rename_all = "snake_case", tag = "action")]
#[strum(serialize_all = "snake_case")]
pub enum CatalogNamespaceAction {
    CreateTable {
        /// Name of the table to create.
        #[serde(default, skip_serializing_if = "Option::is_none")]
        name: Option<String>,
        /// Table ID, if externally provided (e.g. via register).
        #[serde(default, skip_serializing_if = "Option::is_none")]
        #[cfg_attr(feature = "open-api", schema(value_type = Option<Uuid>))]
        table_id: Option<TableId>,
        #[serde(default, skip_serializing_if = "BTreeMap::is_empty")]
        #[serde(deserialize_with = "deserialize_string_map")]
        properties: Arc<BTreeMap<String, String>>,
    },
    CreateView {
        /// Name of the view to create.
        #[serde(default, skip_serializing_if = "Option::is_none")]
        name: Option<String>,
        /// View ID from the metadata file of a register. Absent on a create or a rename.
        #[serde(default, skip_serializing_if = "Option::is_none")]
        #[cfg_attr(feature = "open-api", schema(value_type = Option<Uuid>))]
        view_id: Option<ViewId>,
        #[serde(default, skip_serializing_if = "BTreeMap::is_empty")]
        #[serde(deserialize_with = "deserialize_string_map")]
        properties: Arc<BTreeMap<String, String>>,
    },
    CreateNamespace {
        /// Name of the namespace to create.
        #[serde(default, skip_serializing_if = "Option::is_none")]
        name: Option<String>,
        #[serde(default, skip_serializing_if = "BTreeMap::is_empty")]
        #[serde(deserialize_with = "deserialize_string_map")]
        properties: Arc<BTreeMap<String, String>>,
    },
    Delete {
        /// Whether protection is skipped: of the namespace, and with `recursive` of everything
        /// below it. A recursive delete in a warehouse with soft deletion requires it: namespaces
        /// have no soft-deleted state, so every table, view and generic table below is
        /// hard-deleted at once, dropped ones included.
        #[serde(default, skip_serializing_if = "is_false")]
        force: bool,
        /// Whether the underlying data/metadata files are physically purged.
        #[serde(default, skip_serializing_if = "is_false")]
        purge: bool,
        /// Whether the drop recurses into child namespaces, tables and views,
        /// deleting the entire subtree rooted at this namespace.
        #[serde(default, skip_serializing_if = "is_false")]
        recursive: bool,
    },
    UpdateProperties {
        #[serde(default, skip_serializing_if = "Vec::is_empty")]
        removed_properties: Arc<Vec<String>>,
        #[serde(default, skip_serializing_if = "BTreeMap::is_empty")]
        #[serde(deserialize_with = "deserialize_string_map")]
        updated_properties: Arc<BTreeMap<String, String>>,
    },
    GetMetadata,
    ListTables,
    ListViews,
    ListNamespaces,
    ListEverything,
    SetProtection,
    IncludeInList,
    CreateGenericTable {
        /// Name of the generic table to create.
        #[serde(default, skip_serializing_if = "Option::is_none")]
        name: Option<String>,
        /// Generic table ID, if externally provided.
        #[serde(default, skip_serializing_if = "Option::is_none")]
        #[cfg_attr(feature = "open-api", schema(value_type = Option<Uuid>))]
        generic_table_id: Option<GenericTableId>,
        /// Generic table format (e.g. "lance", "delta") — primary lever for
        /// format-based authorization policy.
        #[serde(default, skip_serializing_if = "Option::is_none")]
        format: Option<String>,
        /// User-supplied base location override — primary lever for
        /// path-based authorization policy.
        #[serde(default, skip_serializing_if = "Option::is_none")]
        base_location: Option<String>,
        #[serde(default, skip_serializing_if = "BTreeMap::is_empty")]
        #[serde(deserialize_with = "deserialize_string_map")]
        properties: Arc<BTreeMap<String, String>>,
    },
    ListGenericTables,
    /// Attach/detach governance tags on this namespace.
    ManageTags,
    /// Move this namespace to a new path, re-parenting and/or renaming it.
    ///
    /// Gated on grant-level authority *in addition to* plain write access. Re-parenting a
    /// namespace re-issues every privilege the destination subtree confers onto the
    /// namespace's contents, with no assignment record anywhere — so the actor must
    /// already be able to grant on the namespace being moved. Inside a `managed_access`
    /// subtree ownership does not confer that, which is precisely the case where moving
    /// out would otherwise defeat the control.
    ///
    /// Only the source half of a move's authorization; the destination is gated by
    /// `CreateNamespace` plus `AcceptMovedNamespace`.
    Move {
        /// Full destination path, including the new leaf name.
        destination: Arc<Vec<String>>,
        /// Whether protection is overridden, as for `Delete`.
        #[serde(default, skip_serializing_if = "is_false")]
        force: bool,
    },
    /// Accept a namespace being moved in from elsewhere as a child of this entity.
    ///
    /// Distinct from `create_namespace`: creating adds an *empty* child, so exposing it to
    /// this subtree's grantees exposes nothing. A move arrives carrying existing contents
    /// and their direct grants, so an authorizer may require grant authority here in
    /// addition to `create`. OpenFGA does when this entity is under managed access.
    AcceptMovedNamespace {
        /// Path the namespace is being moved from.
        #[serde(default, skip_serializing_if = "Vec::is_empty")]
        source: Arc<Vec<String>>,
    },
    /// Accept a table, view or generic table being moved in from another namespace.
    ///
    /// The tabular counterpart of `accept_moved_namespace`, asked together with the matching
    /// `create_*` action: a moved tabular arrives carrying its direct grants.
    AcceptMovedTabular {
        /// Namespace the tabular is being moved from.
        #[serde(default, skip_serializing_if = "Vec::is_empty")]
        source: Arc<Vec<String>>,
    },
    /// Can list the grants held on this namespace.
    ReadGrants,
    /// Can list and read every grant in the subtree rooted here: the namespace's own and
    /// those on every descendant namespace and tabular. Strictly stronger than
    /// `read_grants`, which covers this one resource; granted separately because it
    /// enumerates the subtree.
    ///
    /// `scope` states what the listing covers — the resource kinds it reaches, how far its
    /// range extends, the privileges it covers, and the principal it is narrowed to — so a
    /// policy can allow a narrow access review and still refuse a full enumeration.
    ///
    /// Every enforced check carries it: Lakekeeper authorizes a real subtree listing or
    /// revoke only with a scope. An absent scope is the base-capability question that
    /// permission introspection asks, so an authorizer may answer the two separately —
    /// refusing the base question drops the action from
    /// `GET /{warehouse,namespace}/{id}/actions` and leaves real calls untouched.
    ReadSubtreeGrants {
        #[audit(
            expands_to = "dry_run, narrowed_privileges, principal, principal_scope, privilege_scope, resource_types, root_level"
        )]
        scope: Option<SubtreeGrantScope>,
    },
    /// Can revoke any grant in the subtree rooted here, asked once at this namespace for
    /// the whole batch. An authorizer must answer it as authority over everything
    /// beneath — or refuse the subtree routes.
    ///
    /// `scope` states what the revoke covers, on the same terms as `read_subtree_grants`.
    RevokeSubtreeGrants {
        #[audit(
            expands_to = "dry_run, narrowed_privileges, principal, principal_scope, privilege_scope, resource_types, root_level"
        )]
        scope: Option<SubtreeGrantScope>,
    },
}
/// The namespace actions enumerated for permission introspection (`GET
/// /namespace/{id}/actions`). The subtree grant actions are enumerated with the
/// absent scope (the base-capability form).
static NAMESPACE_ACTION_VARIANTS: LazyLock<[CatalogNamespaceAction; 21]> = LazyLock::new(|| {
    [
        CatalogNamespaceAction::CreateTable {
            name: None,
            table_id: None,
            properties: Arc::new(BTreeMap::new()),
        },
        CatalogNamespaceAction::CreateView {
            name: None,
            view_id: None,
            properties: Arc::new(BTreeMap::new()),
        },
        CatalogNamespaceAction::CreateNamespace {
            name: None,
            properties: Arc::new(BTreeMap::new()),
        },
        CatalogNamespaceAction::Delete {
            force: false,
            purge: false,
            recursive: false,
        },
        CatalogNamespaceAction::UpdateProperties {
            removed_properties: Arc::new(Vec::new()),
            updated_properties: Arc::new(BTreeMap::new()),
        },
        CatalogNamespaceAction::GetMetadata,
        CatalogNamespaceAction::ListTables,
        CatalogNamespaceAction::ListViews,
        CatalogNamespaceAction::ListNamespaces,
        CatalogNamespaceAction::ListEverything,
        CatalogNamespaceAction::SetProtection,
        CatalogNamespaceAction::IncludeInList,
        CatalogNamespaceAction::CreateGenericTable {
            name: None,
            generic_table_id: None,
            format: None,
            base_location: None,
            properties: Arc::new(BTreeMap::new()),
        },
        CatalogNamespaceAction::ListGenericTables,
        CatalogNamespaceAction::ManageTags,
        CatalogNamespaceAction::Move {
            destination: Arc::new(Vec::new()),
            force: false,
        },
        CatalogNamespaceAction::AcceptMovedNamespace {
            source: Arc::new(Vec::new()),
        },
        CatalogNamespaceAction::AcceptMovedTabular {
            source: Arc::new(Vec::new()),
        },
        CatalogNamespaceAction::ReadGrants,
        CatalogNamespaceAction::ReadSubtreeGrants { scope: None },
        CatalogNamespaceAction::RevokeSubtreeGrants { scope: None },
    ]
});
impl CatalogNamespaceAction {
    /// Introspectable namespace actions — see [`NAMESPACE_ACTION_VARIANTS`].
    #[must_use]
    pub fn variants() -> &'static [CatalogNamespaceAction; 21] {
        &NAMESPACE_ACTION_VARIANTS
    }
}
impl EventAction for CatalogNamespaceAction {
    #[deny(clippy::wildcard_enum_match_arm)]
    // Long because the no-context variants are listed exhaustively rather than
    // collapsed into a wildcard. That listing is the point, so the length is not a
    // signal to split the function.
    #[allow(clippy::too_many_lines)]
    fn action_descriptor(&self) -> ActionDescriptor {
        let mut b = ActionDescriptor::builder().action_name(self.as_wire());
        match self {
            Self::CreateTable {
                name,
                table_id,
                properties,
            } => {
                if let Some(n) = name {
                    b = b.context(ActionContextKey::Name(n.clone()));
                }
                if let Some(tid) = table_id {
                    b = b.context(ActionContextKey::TableId(tid.to_string()));
                }
                b = b.context(ActionContextKey::Properties(properties.as_ref().clone()));
            }
            Self::CreateGenericTable {
                name,
                generic_table_id,
                format,
                base_location,
                properties,
            } => {
                if let Some(n) = name {
                    b = b.context(ActionContextKey::Name(n.clone()));
                }
                if let Some(gtid) = generic_table_id {
                    b = b.context(ActionContextKey::GenericTableId(gtid.to_string()));
                }
                if let Some(f) = format {
                    b = b.context(ActionContextKey::Format(f.clone()));
                }
                if let Some(bl) = base_location {
                    b = b.context(ActionContextKey::BaseLocation(bl.clone()));
                }
                b = b.context(ActionContextKey::Properties(properties.as_ref().clone()));
            }
            Self::CreateView {
                name,
                view_id,
                properties,
            } => {
                if let Some(n) = name {
                    b = b.context(ActionContextKey::Name(n.clone()));
                }
                if let Some(vid) = view_id {
                    b = b.context(ActionContextKey::ViewId(vid.to_string()));
                }
                b = b.context(ActionContextKey::Properties(properties.as_ref().clone()));
            }
            Self::CreateNamespace { name, properties } => {
                if let Some(n) = name {
                    b = b.context(ActionContextKey::Name(n.clone()));
                }
                b = b.context(ActionContextKey::Properties(properties.as_ref().clone()));
            }
            Self::UpdateProperties {
                removed_properties,
                updated_properties,
            } => {
                b = b.context(ActionContextKey::UpdatedProperties(
                    updated_properties.as_ref().clone(),
                ));

                b = b.context(ActionContextKey::RemovedProperties(
                    removed_properties.as_ref().clone(),
                ));
            }
            Self::Delete {
                force,
                purge,
                recursive,
            } => {
                b = b.context(ActionContextKey::Force(*force));
                b = b.context(ActionContextKey::Purge(*purge));
                b = b.context(ActionContextKey::Recursive(*recursive));
            }
            // The source subtree is the decision-relevant context for a policy engine:
            // it says what is being let in, and from where.
            Self::AcceptMovedNamespace { source } | Self::AcceptMovedTabular { source } => {
                b = b.context(ActionContextKey::Source(source.as_ref().clone()));
            }
            Self::Move { destination, force } => {
                // The destination is the whole point of the decision for a policy engine:
                // it determines which subtree's grants the moved namespace inherits.
                b = b.context(ActionContextKey::Destination(destination.as_ref().clone()));

                b = b.context(ActionContextKey::Force(*force));
            }
            Self::ReadSubtreeGrants { scope } | Self::RevokeSubtreeGrants { scope } => {
                b = b.contexts(
                    scope
                        .as_ref()
                        .map(SubtreeGrantScope::context)
                        .unwrap_or_default(),
                );
            }
            // Contribute no audit context. Listed, not `_`, so a new variant cannot be missed.
            Self::GetMetadata { .. }
            | Self::ListTables { .. }
            | Self::ListViews { .. }
            | Self::ListNamespaces { .. }
            | Self::ListEverything { .. }
            | Self::SetProtection { .. }
            | Self::IncludeInList { .. }
            | Self::ListGenericTables { .. }
            | Self::ManageTags { .. }
            | Self::ReadGrants { .. } => {}
        }
        b.build()
    }
}

#[audit_part(field = "action_name")]
#[derive(
    Debug,
    Hash,
    Clone,
    Eq,
    PartialEq,
    Serialize,
    Deserialize,
    strum_macros::EnumCount,
    strum_macros::VariantNames,
)]
#[cfg_attr(feature = "open-api", derive(utoipa::ToSchema))]
#[cfg_attr(feature = "open-api", schema(as=LakekeeperTableAction))]
#[serde(rename_all = "snake_case", tag = "action")]
#[strum(serialize_all = "snake_case")]
pub enum CatalogTableAction {
    Drop {
        /// Whether the drop skips the table's protection and, in a warehouse with soft deletion,
        /// the soft-deletion window: the table is hard-deleted at once. Also set for the drop of
        /// an active table that a register with `overwrite` replaces with another table (a
        /// different table UUID) in a warehouse with soft deletion. That drop skips only the
        /// window; protection holds.
        #[serde(default, skip_serializing_if = "is_false")]
        force: bool,
        /// Whether the underlying data files are physically purged from storage.
        #[serde(default, skip_serializing_if = "is_false")]
        purge: bool,
    },
    WriteData,
    ReadData,
    GetMetadata,
    Commit {
        #[serde(default, skip_serializing_if = "BTreeMap::is_empty")]
        #[serde(deserialize_with = "deserialize_string_map")]
        updated_properties: Arc<BTreeMap<String, String>>,
        #[serde(default, skip_serializing_if = "Vec::is_empty")]
        removed_properties: Arc<Vec<String>>,
        /// The branch and tag names this commit creates, moves, or removes.
        /// Empty when the commit targets no ref by name.
        // Populated from the commit's `SetSnapshotRef`/`RemoveSnapshotRef` updates;
        // lets an authorizer decide per branch (e.g. protect `main`).
        #[serde(default, skip_serializing_if = "BTreeSet::is_empty")]
        target_refs: Arc<BTreeSet<String>>,
        /// The kinds of metadata updates this commit contains. A check that names none
        /// asks about a commit of any kind.
        // Lets an authorizer require table-wide authority for anything beyond a
        // branch-ref move (schema, spec, properties, snapshot expiry, …).
        #[serde(default, skip_serializing_if = "BTreeSet::is_empty")]
        update_kinds: Arc<BTreeSet<TableUpdateKind>>,
        /// What the server establishes about this commit; see [`CommitFacts`].
        // Skipped by serde, so no client can claim it, and kept out of the audit record.
        #[serde(skip)]
        #[audit(expands_to = "")]
        commit_facts: CommitFacts,
    },
    Rename,
    /// Rename this table into another namespace. Asked in addition to `rename` when a
    /// rename changes the namespace.
    ///
    /// The move changes which grants the table inherits, as moving a namespace does, so it
    /// is gated on grant authority in addition to write access. The destination is gated by
    /// the matching `create_*` action plus `accept_moved_tabular`.
    Move {
        /// Namespace the table is being moved to.
        // Defaulted so a check that names a bare `move` (e.g. batch-check) deserializes.
        #[serde(default, skip_serializing_if = "Vec::is_empty")]
        destination: Arc<Vec<String>>,
    },
    IncludeInList,
    Undrop,
    GetTasks,
    /// Get the table's health: its sizes and findings.
    GetHealth,
    ControlTasks,
    SetProtection,
    /// Attach/detach governance tags on this table.
    ManageTags,
    /// Can list the grants held on this table.
    ReadGrants,
}
static TABLE_ACTION_VARIANTS: LazyLock<[CatalogTableAction; 15]> = LazyLock::new(|| {
    [
        CatalogTableAction::Drop {
            force: false,
            purge: false,
        },
        CatalogTableAction::WriteData,
        CatalogTableAction::ReadData,
        CatalogTableAction::GetMetadata,
        CatalogTableAction::any_commit(),
        CatalogTableAction::Rename,
        CatalogTableAction::Move {
            destination: Arc::new(Vec::new()),
        },
        CatalogTableAction::IncludeInList,
        CatalogTableAction::Undrop,
        CatalogTableAction::GetTasks,
        CatalogTableAction::GetHealth,
        CatalogTableAction::ControlTasks,
        CatalogTableAction::SetProtection,
        CatalogTableAction::ManageTags,
        CatalogTableAction::ReadGrants,
    ]
});
impl CatalogTableAction {
    #[must_use]
    pub fn variants() -> &'static [CatalogTableAction; 15] {
        &TABLE_ACTION_VARIANTS
    }

    /// `move` to `destination`, or `rename` within one namespace if it is `None`.
    pub(crate) fn rename_or_move(destination: Option<Arc<Vec<String>>>) -> Self {
        destination.map_or(Self::Rename, |destination| Self::Move { destination })
    }

    /// Whether this is a commit that only changes the table's data; see
    /// [`TableUpdateKind::changes_only_data`]. A commit request without updates is one: it
    /// changes neither data nor structure. A commit check that names no update kinds asks
    /// about commits in general, so it is not one. A commit to a staged table is not one
    /// either: it finishes the table's creation. Neither is a commit that
    /// [`Self::on_table`] did not mark.
    #[must_use]
    pub fn is_data_commit(&self) -> bool {
        match self {
            Self::Commit {
                updated_properties,
                removed_properties,
                target_refs: _,
                update_kinds,
                commit_facts,
            } => {
                commit_facts.target == CommitTarget::LiveTable
                    && updated_properties.is_empty()
                    && removed_properties.is_empty()
                    && ((commit_facts.lists_every_update && update_kinds.is_empty())
                        || TableUpdateKind::changes_only_data(update_kinds))
            }
            _ => false,
        }
    }

    /// This action, asked on `table`: a commit is marked as going to a live or a staged
    /// table; every other action stays as it is. Every place that authorizes a commit calls
    /// this, because an unmarked commit is never a data commit.
    #[must_use]
    pub(crate) fn on_table(mut self, table: &TableInfo) -> Self {
        if let Self::Commit { commit_facts, .. } = &mut self {
            commit_facts.target = if table.is_staged() {
                CommitTarget::StagedTable
            } else {
                CommitTarget::LiveTable
            };
        }
        self
    }

    /// A commit of any kind: the commit check that names no update kinds and changes no
    /// property.
    #[must_use]
    pub(crate) fn any_commit() -> Self {
        Self::Commit {
            updated_properties: Arc::default(),
            removed_properties: Arc::default(),
            target_refs: Arc::default(),
            update_kinds: Arc::default(),
            commit_facts: CommitFacts::default(),
        }
    }
}

/// What the server establishes about a [`CatalogTableAction::Commit`], beyond what a
/// permission check can name.
///
/// No client can claim any of it: serde skips it. The default describes a permission check
/// whose table is not resolved yet; its `update_kinds` are the kinds it names, and a check
/// that names none asks about a commit of any kind. [`CatalogTableAction::is_data_commit`]
/// is the only method that interprets it.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq, Hash)]
pub struct CommitFacts {
    /// `update_kinds` lists every update of a commit request the server applies, so an
    /// empty list means a commit request without updates.
    lists_every_update: bool,
    /// The table the commit goes to; see [`CatalogTableAction::on_table`].
    target: CommitTarget,
}

/// The table a commit goes to, as [`CatalogTableAction::on_table`] resolves it.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq, Hash)]
enum CommitTarget {
    /// Not resolved, so the commit is never a data commit.
    #[default]
    Unresolved,
    LiveTable,
    /// The commit finishes the table's creation.
    StagedTable,
}

impl CommitFacts {
    /// The facts of a commit request the server applies: `update_kinds` lists every update.
    #[must_use]
    pub(crate) fn of_request() -> Self {
        Self {
            lists_every_update: true,
            target: CommitTarget::Unresolved,
        }
    }

    /// A permission check on a live table, for tests outside this crate.
    #[cfg(any(test, feature = "test-utils"))]
    #[must_use]
    pub fn live_check_for_tests() -> Self {
        Self {
            lists_every_update: false,
            target: CommitTarget::LiveTable,
        }
    }

    /// A commit request to a live table, for tests outside this crate.
    #[cfg(any(test, feature = "test-utils"))]
    #[must_use]
    pub fn live_request_for_tests() -> Self {
        Self {
            lists_every_update: true,
            target: CommitTarget::LiveTable,
        }
    }

    /// A commit request to a staged table, for tests outside this crate.
    #[cfg(any(test, feature = "test-utils"))]
    #[must_use]
    pub fn staged_request_for_tests() -> Self {
        Self {
            lists_every_update: true,
            target: CommitTarget::StagedTable,
        }
    }
}
impl EventAction for CatalogTableAction {
    #[deny(clippy::wildcard_enum_match_arm)]
    fn action_descriptor(&self) -> ActionDescriptor {
        let mut b = ActionDescriptor::builder().action_name(self.as_wire());
        match self {
            Self::Commit {
                updated_properties,
                removed_properties,
                target_refs,
                update_kinds,
                // The record states the commit as the request does.
                commit_facts: _,
            } => {
                b = b.context(ActionContextKey::UpdatedProperties(
                    updated_properties.as_ref().clone(),
                ));

                b = b.context(ActionContextKey::RemovedProperties(
                    removed_properties.as_ref().clone(),
                ));

                b = b.context(ActionContextKey::TargetRefs(
                    target_refs.iter().cloned().collect::<Vec<_>>(),
                ));

                b = b.context(ActionContextKey::UpdateKinds(
                    update_kinds
                        .iter()
                        .map(crate::audit::Vocabulary::wire)
                        .collect(),
                ));
            }
            Self::Move { destination } => {
                b = b.context(ActionContextKey::Destination(destination.as_ref().clone()));
            }
            Self::Drop { force, purge } => {
                b = b.context(ActionContextKey::Force(*force));
                b = b.context(ActionContextKey::Purge(*purge));
            }
            // Contribute no audit context. Listed, not `_`, so a new variant cannot be missed.
            Self::WriteData { .. }
            | Self::ReadData { .. }
            | Self::GetMetadata { .. }
            | Self::Rename { .. }
            | Self::IncludeInList { .. }
            | Self::Undrop { .. }
            | Self::GetTasks { .. }
            | Self::GetHealth { .. }
            | Self::ControlTasks { .. }
            | Self::SetProtection { .. }
            | Self::ManageTags { .. }
            | Self::ReadGrants { .. } => {}
        }
        b.build()
    }
}

#[audit_part(field = "action_name")]
#[derive(
    Debug,
    Hash,
    Clone,
    Eq,
    PartialEq,
    Serialize,
    Deserialize,
    strum_macros::EnumCount,
    strum_macros::VariantNames,
)]
#[cfg_attr(feature = "open-api", derive(utoipa::ToSchema))]
#[cfg_attr(feature = "open-api", schema(as=LakekeeperViewAction))]
#[serde(rename_all = "snake_case", tag = "action")]
#[strum(serialize_all = "snake_case")]
pub enum CatalogViewAction {
    Drop {
        /// Whether the drop skips the view's protection and, in a warehouse with soft deletion,
        /// the soft-deletion window: the view is hard-deleted at once.
        #[serde(default, skip_serializing_if = "is_false")]
        force: bool,
        /// Whether the underlying metadata files are physically purged from storage.
        #[serde(default, skip_serializing_if = "is_false")]
        purge: bool,
    },
    GetMetadata,
    Select,
    Commit {
        #[serde(default, skip_serializing_if = "BTreeMap::is_empty")]
        #[serde(deserialize_with = "deserialize_string_map")]
        updated_properties: Arc<BTreeMap<String, String>>,
        #[serde(default, skip_serializing_if = "Vec::is_empty")]
        removed_properties: Arc<Vec<String>>,
    },
    IncludeInList,
    Rename,
    /// Rename this view into another namespace. Asked in addition to `rename` when a
    /// rename changes the namespace.
    ///
    /// The move changes which grants the view inherits, as moving a namespace does, so it
    /// is gated on grant authority in addition to write access. The destination is gated by
    /// the matching `create_*` action plus `accept_moved_tabular`.
    Move {
        /// Namespace the view is being moved to.
        // Defaulted so a check that names a bare `move` (e.g. batch-check) deserializes.
        #[serde(default, skip_serializing_if = "Vec::is_empty")]
        destination: Arc<Vec<String>>,
    },
    Undrop,
    GetTasks,
    ControlTasks,
    SetProtection,
    /// Attach/detach governance tags on this view.
    ManageTags,
    /// Can list the grants held on this view.
    ReadGrants,
    /// Switch the view between running as its owner and running as the caller: a commit that
    /// adds or removes an engine owner property such as `trino.run-as-owner`. A commit that adds
    /// one also asks it for the user the property names.
    ChangeSecurityMode,
}
static VIEW_ACTION_VARIANTS: LazyLock<[CatalogViewAction; 14]> = LazyLock::new(|| {
    [
        CatalogViewAction::Drop {
            force: false,
            purge: false,
        },
        CatalogViewAction::GetMetadata,
        CatalogViewAction::Select,
        CatalogViewAction::Commit {
            updated_properties: Arc::new(BTreeMap::new()),
            removed_properties: Arc::new(Vec::new()),
        },
        CatalogViewAction::IncludeInList,
        CatalogViewAction::Rename,
        CatalogViewAction::Move {
            destination: Arc::new(Vec::new()),
        },
        CatalogViewAction::Undrop,
        CatalogViewAction::GetTasks,
        CatalogViewAction::ControlTasks,
        CatalogViewAction::SetProtection,
        CatalogViewAction::ManageTags,
        CatalogViewAction::ReadGrants,
        CatalogViewAction::ChangeSecurityMode,
    ]
});
impl CatalogViewAction {
    #[must_use]
    pub fn variants() -> &'static [CatalogViewAction; 14] {
        &VIEW_ACTION_VARIANTS
    }

    /// `move` to `destination`, or `rename` within one namespace if it is `None`.
    pub(crate) fn rename_or_move(destination: Option<Arc<Vec<String>>>) -> Self {
        destination.map_or(Self::Rename, |destination| Self::Move { destination })
    }
}
impl EventAction for CatalogViewAction {
    #[deny(clippy::wildcard_enum_match_arm)]
    fn action_descriptor(&self) -> ActionDescriptor {
        let mut b = ActionDescriptor::builder().action_name(self.as_wire());
        match self {
            Self::Commit {
                updated_properties,
                removed_properties,
            } => {
                b = b.context(ActionContextKey::UpdatedProperties(
                    updated_properties.as_ref().clone(),
                ));

                b = b.context(ActionContextKey::RemovedProperties(
                    removed_properties.as_ref().clone(),
                ));
            }
            Self::Move { destination } => {
                b = b.context(ActionContextKey::Destination(destination.as_ref().clone()));
            }
            Self::Drop { force, purge } => {
                b = b.context(ActionContextKey::Force(*force));
                b = b.context(ActionContextKey::Purge(*purge));
            }
            // Contribute no audit context. Listed, not `_`, so a new variant cannot be missed.
            Self::GetMetadata { .. }
            | Self::Select { .. }
            | Self::IncludeInList { .. }
            | Self::Rename { .. }
            | Self::Undrop { .. }
            | Self::GetTasks { .. }
            | Self::ControlTasks { .. }
            | Self::SetProtection { .. }
            | Self::ManageTags { .. }
            | Self::ReadGrants { .. }
            | Self::ChangeSecurityMode { .. } => {}
        }
        b.build()
    }
}

#[audit_part(field = "action_name")]
#[derive(
    Debug,
    Hash,
    Clone,
    Eq,
    PartialEq,
    Serialize,
    Deserialize,
    strum_macros::EnumCount,
    strum_macros::VariantNames,
)]
#[cfg_attr(feature = "open-api", derive(utoipa::ToSchema))]
#[cfg_attr(feature = "open-api", schema(as=LakekeeperGenericTableAction))]
#[serde(rename_all = "snake_case", tag = "action")]
#[strum(serialize_all = "snake_case")]
pub enum CatalogGenericTableAction {
    Drop {
        /// Whether the drop skips the generic table's protection and, in a warehouse with
        /// soft deletion, the soft-deletion window: the generic table is hard-deleted at once.
        #[serde(default, skip_serializing_if = "is_false")]
        force: bool,
        /// Whether the underlying data files are physically purged from storage.
        #[serde(default, skip_serializing_if = "is_false")]
        purge: bool,
    },
    ReadData,
    WriteData,
    GetMetadata,
    Rename,
    /// Rename this generic table into another namespace. Asked in addition to `rename` when a
    /// rename changes the namespace.
    ///
    /// The move changes which grants the generic table inherits, as moving a namespace does, so it
    /// is gated on grant authority in addition to write access. The destination is gated by
    /// the matching `create_*` action plus `accept_moved_tabular`.
    Move {
        /// Namespace the generic table is being moved to.
        // Defaulted so a check that names a bare `move` (e.g. batch-check) deserializes.
        #[serde(default, skip_serializing_if = "Vec::is_empty")]
        destination: Arc<Vec<String>>,
    },
    IncludeInList,
    Undrop,
    GetTasks,
    ControlTasks,
    SetProtection,
    /// Attach/detach governance tags on this generic table.
    ManageTags,
    /// Can list the grants held on this generic table.
    ReadGrants,
}
static GENERIC_TABLE_ACTION_VARIANTS: LazyLock<[CatalogGenericTableAction; 13]> =
    LazyLock::new(|| {
        [
            CatalogGenericTableAction::Drop {
                force: false,
                purge: false,
            },
            CatalogGenericTableAction::ReadData,
            CatalogGenericTableAction::WriteData,
            CatalogGenericTableAction::GetMetadata,
            CatalogGenericTableAction::Rename,
            CatalogGenericTableAction::Move {
                destination: Arc::new(Vec::new()),
            },
            CatalogGenericTableAction::IncludeInList,
            CatalogGenericTableAction::Undrop,
            CatalogGenericTableAction::GetTasks,
            CatalogGenericTableAction::ControlTasks,
            CatalogGenericTableAction::SetProtection,
            CatalogGenericTableAction::ManageTags,
            CatalogGenericTableAction::ReadGrants,
        ]
    });
impl CatalogGenericTableAction {
    #[must_use]
    pub fn variants() -> &'static [CatalogGenericTableAction; 13] {
        &GENERIC_TABLE_ACTION_VARIANTS
    }

    /// `move` to `destination`, or `rename` within one namespace if it is `None`.
    pub(crate) fn rename_or_move(destination: Option<Arc<Vec<String>>>) -> Self {
        destination.map_or(Self::Rename, |destination| Self::Move { destination })
    }
}
impl EventAction for CatalogGenericTableAction {
    #[deny(clippy::wildcard_enum_match_arm)]
    fn action_descriptor(&self) -> ActionDescriptor {
        let mut b = ActionDescriptor::builder().action_name(self.as_wire());
        match self {
            Self::Move { destination } => {
                b = b.context(ActionContextKey::Destination(destination.as_ref().clone()));
            }
            Self::Drop { force, purge } => {
                b = b.context(ActionContextKey::Force(*force));
                b = b.context(ActionContextKey::Purge(*purge));
            }
            // Contribute no audit context. Listed, not `_`, so a new variant cannot be missed.
            Self::ReadData { .. }
            | Self::WriteData { .. }
            | Self::GetMetadata { .. }
            | Self::Rename { .. }
            | Self::IncludeInList { .. }
            | Self::Undrop { .. }
            | Self::GetTasks { .. }
            | Self::ControlTasks { .. }
            | Self::SetProtection { .. }
            | Self::ManageTags { .. }
            | Self::ReadGrants { .. } => {}
        }
        b.build()
    }
}

#[audit_part(field = "action_name")]
#[derive(
    Debug,
    Clone,
    Eq,
    PartialEq,
    Serialize,
    Deserialize,
    strum_macros::EnumCount,
    strum_macros::VariantNames,
)]
#[cfg_attr(feature = "open-api", derive(utoipa::ToSchema))]
#[cfg_attr(feature = "open-api", schema(as=LakekeeperTagAction))]
#[strum(serialize_all = "snake_case")]
#[serde(rename_all = "snake_case", tag = "action")]
pub enum CatalogTagAction {
    /// Read the tag definition (name, description, value kind, allowed values).
    Read,
    /// Update the tag definition (name/description, widen scope, add allowed values).
    Update,
    /// Delete the tag definition.
    Delete,
    /// Attach this tag to a target. Also requires `manage_tags` on the target.
    Apply,
    /// Detach this tag from a target. Also requires `manage_tags` on the target.
    Remove,
    /// List the targets this tag is attached to (reverse lookup). Broader disclosure
    /// than `read`, so restricted to tag owners / project security admins. Distinct
    /// from `can_read_assignments`, which reads who holds apply/ownership (grants).
    ReadAttachments,
    /// Can list the grants held on this tag definition.
    ReadGrants,
}
static TAG_ACTION_VARIANTS: LazyLock<[CatalogTagAction; 7]> = LazyLock::new(|| {
    [
        CatalogTagAction::Read,
        CatalogTagAction::Update,
        CatalogTagAction::Delete,
        CatalogTagAction::Apply,
        CatalogTagAction::Remove,
        CatalogTagAction::ReadAttachments,
        CatalogTagAction::ReadGrants,
    ]
});
impl CatalogTagAction {
    #[must_use]
    pub fn variants() -> &'static [CatalogTagAction; 7] {
        &TAG_ACTION_VARIANTS
    }
}
impl EventAction for CatalogTagAction {
    fn action_descriptor(&self) -> ActionDescriptor {
        ActionDescriptor::builder()
            .action_name(self.as_wire())
            .build()
    }
}

// ---------------------------------------------------------------------------
// Fieldless "action kind" enums.
//
// The `Catalog*Action` enums above carry per-operation context (e.g. `Drop {
// force, purge }`, `Commit { .. }`, `CreateTable { .. }`) used by authorization
// checks and the `/check` request body. That context has no place in the
// permission-introspection RESPONSE (`GET …/actions`), which only answers *which
// kinds of action* a principal may perform. These stateless companions are what
// those responses serialize — `{"action":"drop"}` and nothing more.
//
// Only resources whose actions carry context need a companion; `CatalogUserAction`
// and `CatalogGenericTableAction` are already fieldless and are used directly.
// ---------------------------------------------------------------------------

#[derive(Debug, Clone, Copy, Eq, PartialEq, Serialize, Deserialize)]
#[cfg_attr(feature = "open-api", derive(utoipa::ToSchema))]
#[cfg_attr(feature = "open-api", schema(as=LakekeeperServerActionKind))]
#[serde(rename_all = "snake_case", tag = "action")]
pub enum CatalogServerActionKind {
    CreateProject,
    UpdateUsers,
    DeleteUsers,
    ListUsers,
    ProvisionUsers,
    ReadGrants,
}
impl From<&CatalogServerAction> for CatalogServerActionKind {
    fn from(action: &CatalogServerAction) -> Self {
        match action {
            CatalogServerAction::CreateProject { .. } => Self::CreateProject,
            CatalogServerAction::UpdateUsers => Self::UpdateUsers,
            CatalogServerAction::DeleteUsers => Self::DeleteUsers,
            CatalogServerAction::ListUsers => Self::ListUsers,
            CatalogServerAction::ProvisionUsers => Self::ProvisionUsers,
            CatalogServerAction::ReadGrants => Self::ReadGrants,
        }
    }
}

#[derive(Debug, Clone, Copy, Eq, PartialEq, Serialize, Deserialize)]
#[cfg_attr(feature = "open-api", derive(utoipa::ToSchema))]
#[cfg_attr(feature = "open-api", schema(as=LakekeeperProjectActionKind))]
#[serde(rename_all = "snake_case", tag = "action")]
pub enum CatalogProjectActionKind {
    CreateWarehouse,
    Delete,
    Rename,
    GetMetadata,
    ListWarehouses,
    IncludeInList,
    CreateRole,
    ListRoles,
    SearchRoles,
    GetEndpointStatistics,
    ModifyTaskQueueConfig,
    GetTaskQueueConfig,
    GetProjectTasks,
    ControlProjectTasks,
    CreateTag,
    ListTags,
    ReadGrants,
    ReadSubtreeGrants,
}
impl From<&CatalogProjectAction> for CatalogProjectActionKind {
    fn from(action: &CatalogProjectAction) -> Self {
        match action {
            CatalogProjectAction::CreateWarehouse { .. } => Self::CreateWarehouse,
            CatalogProjectAction::Delete => Self::Delete,
            CatalogProjectAction::Rename => Self::Rename,
            CatalogProjectAction::GetMetadata => Self::GetMetadata,
            CatalogProjectAction::ListWarehouses => Self::ListWarehouses,
            CatalogProjectAction::IncludeInList => Self::IncludeInList,
            CatalogProjectAction::CreateRole { .. } => Self::CreateRole,
            CatalogProjectAction::ListRoles => Self::ListRoles,
            CatalogProjectAction::SearchRoles => Self::SearchRoles,
            CatalogProjectAction::GetEndpointStatistics => Self::GetEndpointStatistics,
            CatalogProjectAction::ModifyTaskQueueConfig => Self::ModifyTaskQueueConfig,
            CatalogProjectAction::GetTaskQueueConfig => Self::GetTaskQueueConfig,
            CatalogProjectAction::GetProjectTasks => Self::GetProjectTasks,
            CatalogProjectAction::ControlProjectTasks => Self::ControlProjectTasks,
            CatalogProjectAction::CreateTag { .. } => Self::CreateTag,
            CatalogProjectAction::ListTags => Self::ListTags,
            CatalogProjectAction::ReadGrants => Self::ReadGrants,
            CatalogProjectAction::ReadSubtreeGrants { .. } => Self::ReadSubtreeGrants,
        }
    }
}

#[derive(Debug, Clone, Copy, Eq, PartialEq, Serialize, Deserialize)]
#[cfg_attr(feature = "open-api", derive(utoipa::ToSchema))]
#[cfg_attr(feature = "open-api", schema(as=LakekeeperRoleActionKind))]
#[serde(rename_all = "snake_case", tag = "action")]
pub enum CatalogRoleActionKind {
    Read,
    ReadMetadata,
    Delete,
    Update,
    ManageRoleAssignments,
    ReadRoleAssignments,
    UpdateSourceSystem,
}
impl From<&CatalogRoleAction> for CatalogRoleActionKind {
    fn from(action: &CatalogRoleAction) -> Self {
        match action {
            CatalogRoleAction::Read => Self::Read,
            CatalogRoleAction::ReadMetadata => Self::ReadMetadata,
            CatalogRoleAction::Delete { .. } => Self::Delete,
            CatalogRoleAction::Update => Self::Update,
            CatalogRoleAction::ManageRoleAssignments => Self::ManageRoleAssignments,
            CatalogRoleAction::ReadRoleAssignments => Self::ReadRoleAssignments,
            CatalogRoleAction::UpdateSourceSystem { .. } => Self::UpdateSourceSystem,
        }
    }
}

#[derive(Debug, Clone, Copy, Eq, PartialEq, Serialize, Deserialize)]
#[cfg_attr(feature = "open-api", derive(utoipa::ToSchema))]
#[cfg_attr(feature = "open-api", schema(as=LakekeeperWarehouseActionKind))]
#[serde(rename_all = "snake_case", tag = "action")]
pub enum CatalogWarehouseActionKind {
    CreateNamespace,
    Delete,
    UpdateStorage,
    UpdateStorageCredential,
    GetMetadata,
    GetConfig,
    ListNamespaces,
    ListEverything,
    Use,
    IncludeInList,
    Deactivate,
    Activate,
    Rename,
    ListDeletedTabulars,
    ModifySoftDeletion,
    GetTaskQueueConfig,
    ModifyTaskQueueConfig,
    GetAllTasks,
    ControlAllTasks,
    SetProtection,
    SetFormatVersionPolicy,
    GetEndpointStatistics,
    ListTableHealth,
    GetTableHealthTotals,
    RegisterTable,
    RegisterView,
    ManageTags,
    AcceptMovedNamespace,
    ReadGrants,
    ReadSubtreeGrants,
    RevokeSubtreeGrants,
}
impl From<&CatalogWarehouseAction> for CatalogWarehouseActionKind {
    fn from(action: &CatalogWarehouseAction) -> Self {
        match action {
            CatalogWarehouseAction::CreateNamespace { .. } => Self::CreateNamespace,
            CatalogWarehouseAction::AcceptMovedNamespace { .. } => Self::AcceptMovedNamespace,
            CatalogWarehouseAction::Delete { .. } => Self::Delete,
            CatalogWarehouseAction::UpdateStorage => Self::UpdateStorage,
            CatalogWarehouseAction::UpdateStorageCredential => Self::UpdateStorageCredential,
            CatalogWarehouseAction::GetMetadata => Self::GetMetadata,
            CatalogWarehouseAction::GetConfig => Self::GetConfig,
            CatalogWarehouseAction::ListNamespaces => Self::ListNamespaces,
            CatalogWarehouseAction::ListEverything => Self::ListEverything,
            CatalogWarehouseAction::Use => Self::Use,
            CatalogWarehouseAction::IncludeInList => Self::IncludeInList,
            CatalogWarehouseAction::Deactivate => Self::Deactivate,
            CatalogWarehouseAction::Activate => Self::Activate,
            CatalogWarehouseAction::Rename => Self::Rename,
            CatalogWarehouseAction::ListDeletedTabulars => Self::ListDeletedTabulars,
            CatalogWarehouseAction::ModifySoftDeletion => Self::ModifySoftDeletion,
            CatalogWarehouseAction::GetTaskQueueConfig => Self::GetTaskQueueConfig,
            CatalogWarehouseAction::ModifyTaskQueueConfig => Self::ModifyTaskQueueConfig,
            CatalogWarehouseAction::GetAllTasks => Self::GetAllTasks,
            CatalogWarehouseAction::ControlAllTasks => Self::ControlAllTasks,
            CatalogWarehouseAction::SetProtection => Self::SetProtection,
            CatalogWarehouseAction::SetFormatVersionPolicy => Self::SetFormatVersionPolicy,
            CatalogWarehouseAction::GetEndpointStatistics => Self::GetEndpointStatistics,
            CatalogWarehouseAction::ListTableHealth => Self::ListTableHealth,
            CatalogWarehouseAction::GetTableHealthTotals => Self::GetTableHealthTotals,
            CatalogWarehouseAction::RegisterTable => Self::RegisterTable,
            CatalogWarehouseAction::RegisterView => Self::RegisterView,
            CatalogWarehouseAction::ManageTags => Self::ManageTags,
            CatalogWarehouseAction::ReadGrants => Self::ReadGrants,
            CatalogWarehouseAction::ReadSubtreeGrants { .. } => Self::ReadSubtreeGrants,
            CatalogWarehouseAction::RevokeSubtreeGrants { .. } => Self::RevokeSubtreeGrants,
        }
    }
}

#[derive(Debug, Clone, Copy, Eq, PartialEq, Serialize, Deserialize)]
#[cfg_attr(feature = "open-api", derive(utoipa::ToSchema))]
#[cfg_attr(feature = "open-api", schema(as=LakekeeperNamespaceActionKind))]
#[serde(rename_all = "snake_case", tag = "action")]
pub enum CatalogNamespaceActionKind {
    CreateTable,
    CreateView,
    CreateNamespace,
    Delete,
    UpdateProperties,
    GetMetadata,
    ListTables,
    ListViews,
    ListNamespaces,
    ListEverything,
    SetProtection,
    IncludeInList,
    CreateGenericTable,
    ListGenericTables,
    ManageTags,
    Move,
    AcceptMovedNamespace,
    AcceptMovedTabular,
    ReadGrants,
    ReadSubtreeGrants,
    RevokeSubtreeGrants,
}
impl From<&CatalogNamespaceAction> for CatalogNamespaceActionKind {
    fn from(action: &CatalogNamespaceAction) -> Self {
        match action {
            CatalogNamespaceAction::CreateTable { .. } => Self::CreateTable,
            CatalogNamespaceAction::CreateView { .. } => Self::CreateView,
            CatalogNamespaceAction::CreateNamespace { .. } => Self::CreateNamespace,
            CatalogNamespaceAction::Delete { .. } => Self::Delete,
            CatalogNamespaceAction::UpdateProperties { .. } => Self::UpdateProperties,
            CatalogNamespaceAction::GetMetadata => Self::GetMetadata,
            CatalogNamespaceAction::ListTables => Self::ListTables,
            CatalogNamespaceAction::ListViews => Self::ListViews,
            CatalogNamespaceAction::ListNamespaces => Self::ListNamespaces,
            CatalogNamespaceAction::ListEverything => Self::ListEverything,
            CatalogNamespaceAction::Move { .. } => Self::Move,
            CatalogNamespaceAction::AcceptMovedNamespace { .. } => Self::AcceptMovedNamespace,
            CatalogNamespaceAction::AcceptMovedTabular { .. } => Self::AcceptMovedTabular,
            CatalogNamespaceAction::SetProtection => Self::SetProtection,
            CatalogNamespaceAction::IncludeInList => Self::IncludeInList,
            CatalogNamespaceAction::CreateGenericTable { .. } => Self::CreateGenericTable,
            CatalogNamespaceAction::ListGenericTables => Self::ListGenericTables,
            CatalogNamespaceAction::ManageTags => Self::ManageTags,
            CatalogNamespaceAction::ReadGrants => Self::ReadGrants,
            CatalogNamespaceAction::ReadSubtreeGrants { .. } => Self::ReadSubtreeGrants,
            CatalogNamespaceAction::RevokeSubtreeGrants { .. } => Self::RevokeSubtreeGrants,
        }
    }
}

#[derive(Debug, Clone, Copy, Eq, PartialEq, Serialize, Deserialize)]
#[cfg_attr(feature = "open-api", derive(utoipa::ToSchema))]
#[cfg_attr(feature = "open-api", schema(as=LakekeeperTableActionKind))]
#[serde(rename_all = "snake_case", tag = "action")]
pub enum CatalogTableActionKind {
    Drop,
    WriteData,
    ReadData,
    GetMetadata,
    Commit,
    Rename,
    Move,
    IncludeInList,
    Undrop,
    GetTasks,
    GetHealth,
    ControlTasks,
    SetProtection,
    ManageTags,
    ReadGrants,
}
impl From<&CatalogTableAction> for CatalogTableActionKind {
    fn from(action: &CatalogTableAction) -> Self {
        match action {
            CatalogTableAction::Drop { .. } => Self::Drop,
            CatalogTableAction::WriteData => Self::WriteData,
            CatalogTableAction::ReadData => Self::ReadData,
            CatalogTableAction::GetMetadata => Self::GetMetadata,
            CatalogTableAction::Commit { .. } => Self::Commit,
            CatalogTableAction::Rename => Self::Rename,
            CatalogTableAction::Move { .. } => Self::Move,
            CatalogTableAction::IncludeInList => Self::IncludeInList,
            CatalogTableAction::Undrop => Self::Undrop,
            CatalogTableAction::GetTasks => Self::GetTasks,
            CatalogTableAction::GetHealth => Self::GetHealth,
            CatalogTableAction::ControlTasks => Self::ControlTasks,
            CatalogTableAction::SetProtection => Self::SetProtection,
            CatalogTableAction::ManageTags => Self::ManageTags,
            CatalogTableAction::ReadGrants => Self::ReadGrants,
        }
    }
}

#[derive(Debug, Clone, Copy, Eq, PartialEq, Serialize, Deserialize)]
#[cfg_attr(feature = "open-api", derive(utoipa::ToSchema))]
#[cfg_attr(feature = "open-api", schema(as=LakekeeperViewActionKind))]
#[serde(rename_all = "snake_case", tag = "action")]
pub enum CatalogViewActionKind {
    Drop,
    GetMetadata,
    Select,
    Commit,
    IncludeInList,
    Rename,
    Move,
    Undrop,
    GetTasks,
    ControlTasks,
    SetProtection,
    ManageTags,
    ReadGrants,
    ChangeSecurityMode,
}
impl From<&CatalogViewAction> for CatalogViewActionKind {
    fn from(action: &CatalogViewAction) -> Self {
        match action {
            CatalogViewAction::Drop { .. } => Self::Drop,
            CatalogViewAction::GetMetadata => Self::GetMetadata,
            CatalogViewAction::Select => Self::Select,
            CatalogViewAction::Commit { .. } => Self::Commit,
            CatalogViewAction::IncludeInList => Self::IncludeInList,
            CatalogViewAction::Rename => Self::Rename,
            CatalogViewAction::Move { .. } => Self::Move,
            CatalogViewAction::Undrop => Self::Undrop,
            CatalogViewAction::GetTasks => Self::GetTasks,
            CatalogViewAction::ControlTasks => Self::ControlTasks,
            CatalogViewAction::SetProtection => Self::SetProtection,
            CatalogViewAction::ManageTags => Self::ManageTags,
            CatalogViewAction::ReadGrants => Self::ReadGrants,
            CatalogViewAction::ChangeSecurityMode => Self::ChangeSecurityMode,
        }
    }
}

pub trait AsTableId {
    fn as_table_id(&self) -> TableId;
}

impl AsTableId for TableId {
    fn as_table_id(&self) -> TableId {
        *self
    }
}

impl AsTableId for TableInfo {
    fn as_table_id(&self) -> TableId {
        self.tabular_id
    }
}

#[derive(Debug, Clone)]
pub enum NamespaceParent {
    Warehouse(WarehouseId),
    Namespace(NamespaceId),
}

#[must_use]
#[repr(transparent)]
#[derive(Debug, Clone, PartialEq)]
pub struct MustUse<T>(T);

impl<T> From<T> for MustUse<T> {
    fn from(v: T) -> Self {
        Self(v)
    }
}

impl<T> MustUse<T> {
    #[must_use]
    pub fn into_inner(self) -> T {
        self.0
    }
}

impl MustUse<Vec<AuthorizationDecision>> {
    /// Extract just the allow/deny flags, discarding the per-decision
    /// diagnostics. For call sites that only need the boolean outcome.
    #[must_use]
    pub fn into_allowed(self) -> Vec<bool> {
        self.0.into_iter().map(|d| d.allowed).collect()
    }
}

/// Provider namespaces the management API may create roles in and rebind roles
/// into or out of. See [`Authorizer::api_role_providers`].
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum ApiRoleProviders {
    /// `lakekeeper`, plus every namespace other than `system` that no configured
    /// role provider owns.
    AnyUnmanaged,
    /// `lakekeeper` only.
    LakekeeperOnly,
}

#[async_trait::async_trait]
/// Interface to provide Authorization functions to the catalog.
/// For metadata passed into all methods except `check_actor`, the `actor()` in `RequestMetadata`
/// has been validate with `check_actor` beforehand during the auth middleware step.
///
/// # Questions about another principal
///
/// The `are_allowed_x_actions_impl` methods and [`Self::are_allowed_grants_impl`] answer a list
/// of [`AuthorizerQuestion`]s, one decision per question, in order. An
/// [`AuthorizerQuestion::Action`] is decided for `for_user`, or for the caller if `None`. When a
/// caller asks about another principal, Lakekeeper also asks
/// [`AuthorizerQuestion::InspectPermissions`] for each object: may the *caller* know what that
/// principal may do there? It comes first in the list, and it is always decided for the caller.
/// Lakekeeper refuses the request if the answer is no, and records the decision. An authorizer
/// that decides it first may then skip the other questions of the call and answer them with
/// [`AuthorizationDecision::deny`]: Lakekeeper reads none of them.
///
/// # Single vs batch checks
///
/// Methods `is_allowed_x_action` check a single tuple. When checking many tuples, sending a
/// separate request for each check is inefficient. Use `are_allowed_x_actions` in these cases
/// for checking tuples in batches, which sends fewer requests.
///
/// Note that doing checks in batches is up to the implementers this trait. The default
/// implementations of `are_allowed_x_actions` just call `is_allowed_x_action` in parallel for
/// every item. These default implementations are provided for backwards compatibility.
pub trait Authorizer
where
    Self: Send + Sync + 'static + HealthExt + Clone + std::fmt::Debug,
{
    type ServerAction: ServerAction;
    type ProjectAction: ProjectAction;
    type WarehouseAction: WarehouseAction;
    type NamespaceAction: NamespaceAction;
    type TableAction: TableAction;
    type ViewAction: ViewAction;
    type GenericTableAction: GenericTableAction;
    type UserAction: UserAction;
    type RoleAction: RoleAction;
    type TagAction: TagAction;

    fn implementation_name() -> &'static str;

    /// Whether this authorizer decides on tags. If it does, Lakekeeper's decision methods
    /// pass the six methods that take a `tags` argument the direct tags of the warehouse, of
    /// each namespace up to the root and of each tabular of the decision, and fail a
    /// decision whose tags were not read with an internal error before the authorizer is
    /// asked. A direct call of one of those six methods passes whatever set its caller gives.
    /// Column tags are not part of a decision. An authorizer that decides on no tags must not
    /// rely on the set.
    fn needs_tags_for_decisions(&self) -> bool {
        false
    }

    /// The server ID that was passed to the authorizer during initialization.
    /// Must remain stable for the lifetime of the running process (typically generated at startup).
    fn server_id(&self) -> ServerId;

    /// Called once during server startup to provide the IDP IDs of all registered authenticators.
    ///
    /// Authorizer implementations that need this information should override this method and store
    /// the IDs internally. The default implementation is a no-op.
    fn set_registered_idp_ids(&mut self, _idp_ids: Arc<[RoleProviderId]>) {}

    /// Provider IDs whose roles are maintained by a configured role provider
    /// (LDAP/Entra/Okta/token). Roles in these namespaces are the provider's to
    /// create, modify, delete, and (un)assign — the management API rejects those
    /// mutations to avoid drift that provider sync would clobber. Used as the
    /// deny-set by the role-management guard; the reserved `system` namespace is
    /// handled separately and never appears here.
    ///
    /// The default returns an empty set: without a role provider (OSS, `AllowAll`,
    /// OpenFGA) only the reserved `system` namespace is protected, so
    /// `lakekeeper`-native and unmanaged roles stay writable exactly as before.
    ///
    /// Implementors MUST NOT include the native `lakekeeper` namespace or the
    /// reserved `system` namespace in the returned set — doing so would wrongly
    /// block writes to API-native or catalog-managed roles. (`system` is also
    /// rejected independently by the guard, but native roles are not.)
    fn managed_role_provider_ids(&self) -> &std::collections::HashSet<RoleProviderId> {
        static EMPTY: std::sync::LazyLock<std::collections::HashSet<RoleProviderId>> =
            std::sync::LazyLock::new(std::collections::HashSet::new);
        &EMPTY
    }

    /// Which provider namespaces the management API may create roles in, and rebind
    /// roles into or out of. [`Self::managed_role_provider_ids`] and the reserved
    /// `system` namespace are refused either way.
    ///
    /// The default, [`ApiRoleProviders::AnyUnmanaged`], suits authorizers that treat a
    /// role's provider and source id as a label, so external provisioning can name
    /// roles in its own namespace. An authorizer that reads role rows of other
    /// providers as that provider's roles returns [`ApiRoleProviders::LakekeeperOnly`],
    /// so a role made through the API can never pass for a directory group.
    fn api_role_providers(&self) -> ApiRoleProviders {
        ApiRoleProviders::AnyUnmanaged
    }

    /// API Doc
    #[cfg(feature = "open-api")]
    fn api_doc() -> utoipa::openapi::OpenApi;

    /// Router for the API
    fn new_router<C: CatalogStore, S: SecretStore>(&self) -> Router<ApiContext<State<Self, C, S>>>;

    /// Full paths (`/management/v1/...`) of the `POST` routes of
    /// [`new_router`](Self::new_router) that only read, such as searches whose
    /// input does not fit a query string. Read-only maintenance mode serves them.
    fn read_only_post_paths(&self) -> &'static [&'static str] {
        &[]
    }

    /// Check if the requested actor combination is allowed - especially if the user
    /// is allowed to assume the specified role.
    async fn check_assume_role_impl(
        &self,
        principal: &UserId,
        assumed_role: &Role,
        request_metadata: &RequestMetadata,
    ) -> Result<AuthorizationDecision, AuthzBackendErrorOrBadRequest>;

    /// Check if this server can be bootstrapped by the provided user.
    async fn can_bootstrap(&self, metadata: &RequestMetadata) -> Result<()>;

    /// Perform bootstrapping, including granting the provided user the highest level of access.
    async fn bootstrap(&self, metadata: &RequestMetadata, is_operator: bool) -> Result<()>;

    /// The projects the caller may see in a project listing. Return Err only for
    /// internal errors. An authorizer that cannot enumerate them returns
    /// [`ListProjectsResponse::Unsupported`]; Lakekeeper then reads every project and
    /// asks [`Self::are_projects_included_in_list_impl`] about each.
    async fn list_projects_impl(
        &self,
        _metadata: &RequestMetadata,
    ) -> Result<ListProjectsResponse, AuthzBackendErrorOrBadRequest> {
        Ok(ListProjectsResponse::Unsupported)
    }

    /// Whether the caller may see each of `projects` in a project listing, one decision
    /// per project, in order. Asked only after [`Self::list_projects_impl`] returned
    /// [`ListProjectsResponse::Unsupported`], with every project the catalog holds.
    ///
    /// The default asks [`CatalogProjectAction::IncludeInList`] for every project in one
    /// batch.
    async fn are_projects_included_in_list_impl(
        &self,
        metadata: &RequestMetadata,
        projects: &[&ArcProjectId],
    ) -> Result<Vec<AuthorizationDecision>, IsAllowedActionError> {
        let batch: Vec<(&ArcProjectId, AuthorizerQuestion<Self::ProjectAction>)> = projects
            .iter()
            .map(|project_id| {
                let include = CatalogProjectAction::IncludeInList.into();
                (*project_id, AuthorizerQuestion::Action(include))
            })
            .collect();
        self.are_allowed_project_actions_impl(metadata, None, &batch)
            .await
    }

    /// Search users
    async fn can_search_users_impl(
        &self,
        metadata: &RequestMetadata,
    ) -> Result<bool, AuthzBackendErrorOrBadRequest>;

    async fn are_allowed_user_actions_impl(
        &self,
        metadata: &RequestMetadata,
        for_user: Option<&UserOrRole>,
        users_with_actions: &[(&UserId, AuthorizerQuestion<Self::UserAction>)],
    ) -> Result<Vec<AuthorizationDecision>, IsAllowedActionError>;

    async fn are_allowed_role_actions_impl(
        &self,
        metadata: &RequestMetadata,
        for_user: Option<&UserOrRole>,
        roles_with_actions: &[(&Role, AuthorizerQuestion<Self::RoleAction>)],
    ) -> Result<Vec<AuthorizationDecision>, IsAllowedActionError>;

    async fn are_allowed_tag_actions_impl(
        &self,
        metadata: &RequestMetadata,
        for_user: Option<&UserOrRole>,
        tags_with_actions: &[(&TagDefinition, AuthorizerQuestion<Self::TagAction>)],
    ) -> Result<Vec<AuthorizationDecision>, IsAllowedActionError>;

    async fn are_allowed_server_actions_impl(
        &self,
        metadata: &RequestMetadata,
        for_user: Option<&UserOrRole>,
        actions: &[AuthorizerQuestion<Self::ServerAction>],
    ) -> Result<Vec<AuthorizationDecision>, IsAllowedActionError>;

    async fn are_allowed_project_actions_impl(
        &self,
        metadata: &RequestMetadata,
        for_user: Option<&UserOrRole>,
        projects_with_actions: &[(&ArcProjectId, AuthorizerQuestion<Self::ProjectAction>)],
    ) -> Result<Vec<AuthorizationDecision>, IsAllowedActionError>;

    async fn are_allowed_warehouse_actions_impl(
        &self,
        metadata: &RequestMetadata,
        for_user: Option<&UserOrRole>,
        warehouses_with_actions: &[(
            &ResolvedWarehouse,
            AuthorizerQuestion<Self::WarehouseAction>,
        )],
        tags: &TagsOfRequestedObjects,
    ) -> Result<Vec<AuthorizationDecision>, IsAllowedActionError>;

    async fn are_allowed_namespace_actions_impl(
        &self,
        metadata: &RequestMetadata,
        for_user: Option<&UserOrRole>,
        warehouse: &ResolvedWarehouse,
        parent_namespaces: &HashMap<NamespaceId, NamespaceWithParent>,
        actions: &[(
            &impl AuthZNamespaceInfo,
            AuthorizerQuestion<Self::NamespaceAction>,
        )],
        tags: &TagsOfRequestedObjects,
    ) -> Result<Vec<AuthorizationDecision>, IsAllowedActionError>;

    /// Decides each of `actions` on its table for `principal`, one decision per action, in
    /// order. An authorizer may decide them in batches.
    ///
    /// For the owner of a DEFINER view ([`ActingPrincipal::is_delegated_execution`]) the
    /// questions hold no [`AuthorizerQuestion::InspectPermissions`].
    ///
    /// [`ActingPrincipal::consistency`] says which writes the decisions must see. For
    /// [`DecisionConsistency::ReadYourWrites`], an authorizer whose reads can lag behind its
    /// writes decides from data that includes what this request wrote to it through its hooks,
    /// such as [`Self::create_table`].
    ///
    /// # Errors
    /// An error of the authorizer.
    async fn are_allowed_table_actions_impl(
        &self,
        metadata: &RequestMetadata,
        principal: &ActingPrincipal,
        warehouse: &ResolvedWarehouse,
        parent_namespaces: &HashMap<NamespaceId, NamespaceWithParent>,
        actions: &[(
            &NamespaceWithParent,
            ActionOnTable<'_, impl AuthZTableInfo, AuthorizerQuestion<Self::TableAction>>,
        )],
        tags: &TagsOfRequestedObjects,
    ) -> Result<Vec<AuthorizationDecision>, IsAllowedActionError>;

    /// Decides each of `actions` on its view for `principal`, as
    /// [`Self::are_allowed_table_actions_impl`] does for tables.
    async fn are_allowed_view_actions_impl(
        &self,
        metadata: &RequestMetadata,
        principal: &ActingPrincipal,
        warehouse: &ResolvedWarehouse,
        parent_namespaces: &HashMap<NamespaceId, NamespaceWithParent>,
        actions: &[(
            &NamespaceWithParent,
            ActionOnView<'_, impl AuthZViewInfo, AuthorizerQuestion<Self::ViewAction>>,
        )],
        tags: &TagsOfRequestedObjects,
    ) -> Result<Vec<AuthorizationDecision>, IsAllowedActionError>;

    /// Decides each of `actions` on its generic table for `principal`, as
    /// [`Self::are_allowed_table_actions_impl`] does for tables.
    async fn are_allowed_generic_table_actions_impl(
        &self,
        metadata: &RequestMetadata,
        principal: &ActingPrincipal,
        warehouse: &ResolvedWarehouse,
        parent_namespaces: &HashMap<NamespaceId, NamespaceWithParent>,
        actions: &[(
            &NamespaceWithParent,
            ActionOnGenericTable<
                '_,
                impl AuthZGenericTableInfo,
                AuthorizerQuestion<Self::GenericTableAction>,
            >,
        )],
        tags: &TagsOfRequestedObjects,
    ) -> Result<Vec<AuthorizationDecision>, IsAllowedActionError>;

    /// Hook that is called when a user is deleted.
    async fn delete_user(&self, metadata: &RequestMetadata, user_id: UserId) -> Result<()>;

    /// Hook that is called when a new role is created, inside the transaction that
    /// inserts it. This is used to set up the initial permissions for the role. An
    /// error rolls the role back and reaches the caller with its own status.
    async fn create_role(
        &self,
        metadata: &RequestMetadata,
        role_id: RoleId,
        parent_project_id: ArcProjectId,
    ) -> Result<()>;

    /// Hook that is called after a role delete commits. This is used to clean up
    /// permissions for the role. An error is logged; the role stays deleted.
    async fn delete_role(&self, metadata: &RequestMetadata, role_id: RoleId) -> Result<()>;

    /// Hook that is called when a new tag definition is created, inside the
    /// transaction that inserts it. Sets up its parent (project) and ownership
    /// permissions. An error rolls the tag definition back and reaches the caller
    /// with its own status.
    async fn create_tag(
        &self,
        metadata: &RequestMetadata,
        tag_definition_id: TagDefinitionId,
        parent_project_id: ArcProjectId,
    ) -> Result<()>;

    /// Hook that is called when a tag definition is deleted.
    /// This is used to clean up permissions for the tag definition.
    async fn delete_tag(
        &self,
        metadata: &RequestMetadata,
        tag_definition_id: TagDefinitionId,
    ) -> Result<()>;

    /// Returns the role-assignment management facet if this authorizer is the
    /// source of truth for assignments; `None` means assignments live in the catalog.
    fn role_assignments(&self) -> Option<&dyn ManagesRoleAssignments> {
        None
    }

    /// Returns the grant management facet if this authorizer is the source of truth
    /// for grants; `None` means grants live in the catalog's `grant_assignment`
    /// table. Mirrors [`Self::role_assignments`].
    fn grants(&self) -> Option<&dyn ManagesGrants> {
        None
    }

    /// The closed set of privileges this authorizer can grant on `resource_type`.
    ///
    /// The vocabulary is authorizer-owned and always enumerable: clients discover it
    /// rather than hardcoding it, which is what allows privilege sets to differ
    /// between authorizers while the grant API stays uniform. A deployment may
    /// publish a subset of what the authorizer supports.
    ///
    /// The default is empty, so an authorizer that has not opted in grants nothing.
    ///
    /// `'static` rather than tied to `&self`: the vocabulary is validated once at startup
    /// and held in a `LazyLock`, so responses can borrow it instead of rebuilding it. A
    /// borrow of `&self` could not outlive the handler, which is where the response is
    /// built but not where it is serialized.
    fn grantable_privileges(&self, _resource_type: ResourceType) -> &'static [PrivilegeDescriptor] {
        &[]
    }

    /// Privileges the creating identity receives on a resource it just created, written
    /// as ordinary grant rows in the same transaction as the resource itself.
    ///
    /// Only consulted when grants live in the catalog ([`Self::grants`] returns `None`).
    /// An authorizer that owns its grant store records what creation confers in its
    /// `create_*` hooks instead, where it can also write whatever else its model needs.
    ///
    /// The owner is the **acting** identity, so a request made under an assumed role
    /// makes the role the owner — the same identity [`AuthZGrantOps::are_allowed_grants`]
    /// folds to `None`. An anonymous create leaves no rows.
    ///
    /// Names should come from [`Self::grantable_privileges`]. One outside it is stored
    /// and returned verbatim like any other name, but listings mark it unrecognized, and
    /// revoking it needs [`AuthZGrantOps::are_allowed_grants`] to answer for a name the
    /// authorizer does not know — which an enforcing one refuses, leaving the row
    /// unrevocable through the API.
    ///
    /// A name here is also a commitment that the creator can be *given* it: the write,
    /// and with it the create, fails if the acting user has no user record yet. That is
    /// deliberate — a resource nobody owns is worse than a rejected create.
    ///
    /// [`ResourceType::Server`] is consulted when the server is bootstrapped; every
    /// other type when a resource of it is created.
    ///
    /// The default is empty: creation confers nothing unless an authorizer opts in.
    fn bootstrap_grants(&self, _resource_type: ResourceType) -> &[&str] {
        &[]
    }

    /// Whether `privilege` is grantable on `resource_type`.
    ///
    /// Derived from [`Self::grantable_privileges`] so the two cannot disagree — an
    /// authorizer that publishes a privilege it then refuses to accept would advertise a
    /// name every write rejects. Override only to answer without materializing the list.
    fn is_grantable_privilege(&self, resource_type: ResourceType, privilege: &str) -> bool {
        self.grantable_privileges(resource_type)
            .iter()
            .any(|descriptor| descriptor.name == privilege)
    }

    /// Whether `privilege` is grantable on `resource_type`, checked before a write.
    ///
    /// Deliberately not applied to revocations: a privilege that has left the
    /// vocabulary (or arrived from another authorizer) must stay revocable, or the
    /// grant would be permanently stuck.
    ///
    /// The error carries an owned name, so callers that only need a yes/no answer —
    /// every listed row, for instance — should ask [`Self::is_grantable_privilege`]
    /// instead of discarding an allocated error.
    fn validate_grant_privilege(
        &self,
        resource_type: ResourceType,
        privilege: &str,
    ) -> std::result::Result<(), InvalidGrantPrivilege> {
        if self.is_grantable_privilege(resource_type, privilege) {
            return Ok(());
        }
        Err(InvalidGrantPrivilege {
            resource_type,
            privilege: privilege.to_string(),
        })
    }

    /// Whether the principal of the call may grant each privilege on `target`. A question about
    /// another principal comes with [`AuthorizerQuestion::InspectPermissions`] for `target`, as
    /// for the `are_allowed_*_actions_impl` methods.
    ///
    /// Deliberately *not* required to mask an invisible resource. Authority to grant is
    /// independent of authority to see — a security administrator may manage a
    /// warehouse's grants without being able to read it — so there is no visibility
    /// check to fold in here. Callers document what that discloses.
    ///
    /// Each check names a privilege and, where the caller knows them, the grantee it is
    /// destined for and which way it would move. Whether either changes the answer is the
    /// authorizer's business; either way, return one decision per question, in order.
    ///
    /// `target` carries the resource's resolved ancestry, not just its id, so an authorizer
    /// that resolves inheritance itself can place the resource in its hierarchy — see
    /// [`GrantTarget`].
    ///
    /// The subtree endpoints do not ask here: they ask the root's `ReadSubtreeGrants`
    /// and `RevokeSubtreeGrants` actions, whose answers must hold for everything
    /// beneath — see those actions.
    ///
    /// The default denies everything.
    async fn are_allowed_grants_impl(
        &self,
        _metadata: &RequestMetadata,
        _for_user: Option<&UserOrRole>,
        _target: &GrantTarget<'_>,
        checks: &[AuthorizerQuestion<GrantAuthorityCheck<'_>>],
        _tags: &TagsOfRequestedObjects,
    ) -> std::result::Result<Vec<AuthorizationDecision>, IsAllowedActionError> {
        Ok(vec![AuthorizationDecision::deny(); checks.len()])
    }

    /// Hook that is called when a new project is created.
    /// This is used to set up the initial permissions for the project.
    async fn create_project(
        &self,
        metadata: &RequestMetadata,
        project_id: &ProjectId,
    ) -> Result<()>;

    /// Hook that is called when a project is deleted.
    /// This is used to clean up permissions for the project.
    async fn delete_project(
        &self,
        metadata: &RequestMetadata,
        project_id: &ProjectId,
    ) -> Result<()>;

    /// Hook that is called when a new warehouse is created.
    /// This is used to set up the initial permissions for the warehouse.
    async fn create_warehouse(
        &self,
        metadata: &RequestMetadata,
        warehouse_id: WarehouseId,
        parent_project_id: &ProjectId,
    ) -> Result<()>;

    /// Hook that is called when a warehouse is deleted.
    /// This is used to clean up permissions for the warehouse.
    async fn delete_warehouse(
        &self,
        metadata: &RequestMetadata,
        warehouse_id: WarehouseId,
    ) -> Result<()>;

    /// Hook that is called when a new namespace is created.
    /// This is used to set up the initial permissions for the namespace.
    async fn create_namespace(
        &self,
        metadata: &RequestMetadata,
        namespace_id: NamespaceId,
        parent: NamespaceParent,
    ) -> Result<()>;

    /// Hook that is called when a namespace is deleted.
    /// This is used to clean up permissions for the namespace.
    async fn delete_namespace(
        &self,
        metadata: &RequestMetadata,
        namespace_id: NamespaceId,
    ) -> Result<()>;

    /// Hook that removes a namespace's hierarchy relation to `parent`, so it stops
    /// inheriting permissions from it.
    ///
    /// Paired with [`Self::attach_namespace_parent`] to re-point a namespace during a move.
    /// Not called for a rename in place — the hierarchy is unchanged there — nor for a
    /// no-op.
    ///
    /// # Ordering contract
    ///
    /// Called **before** the catalog transaction commits, and its failure fails the
    /// request: nothing is committed yet, so catalog and authorizer are both unchanged.
    /// Detaching first is what guarantees the namespace is never reachable from two
    /// parents at once — see [`Self::attach_namespace_parent`] for why that direction was
    /// chosen. Should be idempotent, tolerating a relation that is already gone.
    ///
    /// Defaults to a no-op for implementations that do not model hierarchy.
    async fn detach_namespace_parent(
        &self,
        _metadata: &RequestMetadata,
        _namespace_id: NamespaceId,
        _parent: NamespaceParent,
    ) -> Result<()> {
        Ok(())
    }

    /// Hook that adds a namespace's hierarchy relation to `parent`, so it begins
    /// inheriting permissions from it.
    ///
    /// # Ordering contract
    ///
    /// Called **after** the catalog transaction commits, so no principal gains access
    /// through a parent the catalog has not accepted. Also used to compensate a commit that
    /// was rolled back by re-attaching the *old* parent that
    /// [`Self::detach_namespace_parent`] removed.
    ///
    /// Its failure cannot be reported to the caller — the move already happened — so it is
    /// logged and left to reconciliation. That is the trade this ordering buys: a failed
    /// hook leaves the authorizer *missing* an edge rather than holding an extra one, so a
    /// namespace loses inherited access rather than silently keeping or gaining it. A commit
    /// whose outcome is unknown is not compensated, so it also leaves an edge missing.
    /// Missing edges are also what `lakekeeper openfga reconcile` repairs in its **default**
    /// additive mode; removing a surplus edge would need `--mode add-and-delete-drift`.
    ///
    /// Should be idempotent, tolerating a relation that is already present.
    ///
    /// Defaults to a no-op for implementations that do not model hierarchy.
    async fn attach_namespace_parent(
        &self,
        _metadata: &RequestMetadata,
        _namespace_id: NamespaceId,
        _parent: NamespaceParent,
    ) -> Result<()> {
        Ok(())
    }

    /// Hook that is called when a new table is created.
    /// This is used to set up the initial permissions for the table.
    async fn create_table(
        &self,
        metadata: &RequestMetadata,
        warehouse_id: WarehouseId,
        table_id: TableId,
        parent: NamespaceId,
    ) -> Result<()>;

    /// Hook that is called when a table is deleted.
    /// This is used to clean up permissions for the table.
    async fn delete_table(&self, warehouse_id: WarehouseId, table_id: TableId) -> Result<()>;

    /// Hook that is called when a new view is created.
    /// This is used to set up the initial permissions for the view.
    async fn create_view(
        &self,
        metadata: &RequestMetadata,
        warehouse_id: WarehouseId,
        view_id: ViewId,
        parent: NamespaceId,
    ) -> Result<()>;

    /// Hook that is called when a view is deleted.
    /// This is used to clean up permissions for the view.
    async fn delete_view(&self, warehouse_id: WarehouseId, view_id: ViewId) -> Result<()>;

    /// Hook that is called when a new generic table is created.
    async fn create_generic_table(
        &self,
        _metadata: &RequestMetadata,
        _warehouse_id: WarehouseId,
        _generic_table_id: GenericTableId,
        _parent: NamespaceId,
    ) -> Result<()> {
        Ok(())
    }

    /// Hook that is called when a generic table is deleted.
    async fn delete_generic_table(
        &self,
        _warehouse_id: WarehouseId,
        _generic_table_id: GenericTableId,
    ) -> Result<()> {
        Ok(())
    }

    /// Hook that removes a tabular's hierarchy relation to `parent`, so it stops
    /// inheriting permissions from it.
    ///
    /// Paired with [`Self::attach_tabular_parent`] to re-point a table, view or generic
    /// table during a rename that crosses namespaces. Not called for a rename within one
    /// namespace — the hierarchy is unchanged there — nor for a no-op.
    ///
    /// # Ordering contract
    ///
    /// Called **before** the catalog transaction commits, and its failure fails the
    /// request: nothing is committed yet, so catalog and authorizer are both unchanged.
    /// Detaching first is what guarantees the tabular is never reachable from two
    /// namespaces at once — see [`Self::attach_tabular_parent`] for why that direction was
    /// chosen. Should be idempotent, tolerating a relation that is already gone.
    ///
    /// Called with the catalog's write transaction open, so an implementation must not read
    /// or write the catalog: checking out a second connection under an open transaction
    /// exhausts the pool and deadlocks.
    ///
    /// Defaults to a no-op for implementations that do not model hierarchy.
    async fn detach_tabular_parent(
        &self,
        _metadata: &RequestMetadata,
        _warehouse_id: WarehouseId,
        _tabular_id: TabularId,
        _parent: NamespaceId,
    ) -> Result<()> {
        Ok(())
    }

    /// Hook that adds a tabular's hierarchy relation to `parent`, so it begins
    /// inheriting permissions from it.
    ///
    /// # Ordering contract
    ///
    /// Called **after** the catalog transaction commits, so no principal gains access
    /// through a namespace the catalog has not accepted. Also used to compensate a commit
    /// that was rolled back by re-attaching the *old* namespace that
    /// [`Self::detach_tabular_parent`] removed.
    ///
    /// Its failure cannot be reported to the caller — the rename already happened — so it
    /// is logged and left to reconciliation. That is the trade this ordering buys: a failed
    /// hook leaves the authorizer *missing* an edge rather than holding an extra one, so a
    /// table loses inherited access rather than silently keeping access granted on the
    /// namespace it was moved out of. A commit whose outcome is unknown is not compensated,
    /// so it also leaves an edge missing. Missing edges are also what
    /// `lakekeeper openfga reconcile` repairs in its **default** additive mode; removing a
    /// surplus edge would need `--mode add-and-delete-drift`.
    ///
    /// Should be idempotent, tolerating a relation that is already present.
    ///
    /// Defaults to a no-op for implementations that do not model hierarchy.
    async fn attach_tabular_parent(
        &self,
        _metadata: &RequestMetadata,
        _warehouse_id: WarehouseId,
        _tabular_id: TabularId,
        _parent: NamespaceId,
    ) -> Result<()> {
        Ok(())
    }
}

#[cfg(any(test, feature = "test-utils"))]
pub mod tests {
    use std::{
        collections::HashSet,
        sync::{Arc, RwLock},
    };

    #[allow(unused_imports)]
    use iceberg::NamespaceIdent;
    use pastey::paste;
    #[allow(unused_imports)]
    use strum::EnumCount;
    #[allow(unused_imports)]
    use uuid::Uuid;

    #[allow(clippy::wildcard_imports)]
    use super::*;
    #[cfg(test)]
    use crate::service::{
        BasicTabularInfo, TableIdent,
        requested_objects::{NamespaceDecisionScope, TabularDecisionScope, WarehouseDecisionScope},
    };
    #[allow(unused_imports)]
    use crate::service::{Namespace, NamespaceHierarchy, health::Health};
    use crate::service::{
        TagTarget,
        requested_objects::{namespace_tag_targets, tabular_tag_targets},
    };

    #[test]
    fn test_server_action_variant_completeness() {
        let variants = CatalogServerAction::variants();
        assert_eq!(variants.len(), CatalogServerAction::COUNT);
    }

    #[test]
    fn read_grants_action_exists_at_every_grantable_level() {
        // `read_grants` gates listing grants on a resource. Grant *authority* is not an
        // action - `Authorizer::are_allowed_grants` resolves it from the privilege name.
        assert_eq!(
            CatalogWarehouseAction::ReadGrants
                .action_descriptor()
                .action_name,
            "read_grants"
        );
        assert!(CatalogServerAction::variants().contains(&CatalogServerAction::ReadGrants));
        assert!(CatalogProjectAction::variants().contains(&CatalogProjectAction::ReadGrants));
        assert!(CatalogWarehouseAction::variants().contains(&CatalogWarehouseAction::ReadGrants));
        assert!(CatalogNamespaceAction::variants().contains(&CatalogNamespaceAction::ReadGrants));
        assert!(CatalogTableAction::variants().contains(&CatalogTableAction::ReadGrants));
        assert!(CatalogViewAction::variants().contains(&CatalogViewAction::ReadGrants));
        assert!(
            CatalogGenericTableAction::variants().contains(&CatalogGenericTableAction::ReadGrants)
        );
        assert!(CatalogTagAction::variants().contains(&CatalogTagAction::ReadGrants));
    }

    #[tokio::test]
    async fn grant_surface_defaults_are_fail_closed() {
        // An authorizer that has not opted into grants must grant nothing: no
        // storage facet, an empty vocabulary, every privilege rejected on write,
        // and no grant authority. HidingAuthorizer overrides none of these.
        let authz = HidingAuthorizer::new();
        let md = crate::request_metadata::RequestMetadataTestBuilder::builder().build();

        assert!(authz.grants().is_none());
        assert_eq!(
            authz.grantable_privileges(ResourceType::Warehouse),
            Vec::new()
        );
        assert_eq!(
            authz.validate_grant_privilege(ResourceType::Warehouse, "select"),
            Err(InvalidGrantPrivilege {
                resource_type: ResourceType::Warehouse,
                privilege: "select".to_string(),
            })
        );
        let alice = UserOrRole::User(UserId::new_unchecked("oidc", "alice"));
        let decisions = authz
            .are_allowed_grants(
                &DecidingRequest::unrecorded(&md),
                None,
                RequestedGrantTarget::Server,
                &[
                    GrantAuthorityCheck::grantable("admin"),
                    GrantAuthorityCheck::entry("select", Some(&alice), GrantOp::Revoke),
                ],
            )
            .await
            .unwrap();
        assert_eq!(decisions, vec![false, false]);
    }

    #[test]
    fn read_grants_maps_into_the_fieldless_action_kinds() {
        // Only levels whose actions carry context have a `*Kind` mirror; generic-table
        // and tag actions are fieldless and are introspected directly.
        assert_eq!(
            CatalogServerActionKind::from(&CatalogServerAction::ReadGrants),
            CatalogServerActionKind::ReadGrants
        );
        assert_eq!(
            CatalogProjectActionKind::from(&CatalogProjectAction::ReadGrants),
            CatalogProjectActionKind::ReadGrants
        );
        assert_eq!(
            CatalogWarehouseActionKind::from(&CatalogWarehouseAction::ReadGrants),
            CatalogWarehouseActionKind::ReadGrants
        );
        assert_eq!(
            CatalogNamespaceActionKind::from(&CatalogNamespaceAction::ReadGrants),
            CatalogNamespaceActionKind::ReadGrants
        );
        assert_eq!(
            CatalogTableActionKind::from(&CatalogTableAction::ReadGrants),
            CatalogTableActionKind::ReadGrants
        );
        assert_eq!(
            CatalogViewActionKind::from(&CatalogViewAction::ReadGrants),
            CatalogViewActionKind::ReadGrants
        );
    }

    #[test]
    fn test_warehouse_spec_mutation_classification() {
        use CatalogWarehouseAction as A;
        // Spec mutations: locked by the managed-by marker.
        for a in [
            A::Delete { force: false },
            A::UpdateStorage,
            A::UpdateStorageCredential,
            A::Deactivate,
            A::Activate,
            A::Rename,
            A::SetProtection,
        ] {
            assert!(a.is_spec_mutation(), "{a:?} should be a spec mutation");
        }
        // Reads, child resources, soft deletion, format versions and task-queue tuning
        // are NOT locked.
        for a in [
            A::ModifySoftDeletion,
            A::SetFormatVersionPolicy,
            A::CreateNamespace {
                name: None,
                properties: Arc::new(BTreeMap::new()),
            },
            A::GetMetadata,
            A::GetConfig,
            A::ListNamespaces,
            A::ListEverything,
            A::Use,
            A::IncludeInList,
            A::ListDeletedTabulars,
            A::GetTaskQueueConfig,
            A::ModifyTaskQueueConfig,
            A::GetAllTasks,
            A::ControlAllTasks,
            A::GetEndpointStatistics,
            A::RegisterTable,
            A::RegisterView,
            A::ManageTags,
        ] {
            assert!(!a.is_spec_mutation(), "{a:?} should not be a spec mutation");
        }
    }

    #[test]
    fn test_project_action_variant_completeness() {
        let variants = CatalogProjectAction::variants();
        assert_eq!(variants.len(), CatalogProjectAction::COUNT);
    }

    #[test]
    fn test_warehouse_action_variant_completeness() {
        let variants = CatalogWarehouseAction::variants();
        assert_eq!(variants.len(), CatalogWarehouseAction::COUNT);
    }

    #[test]
    fn test_table_action_variant_completeness() {
        let variants = CatalogTableAction::variants();
        assert_eq!(variants.len(), CatalogTableAction::COUNT);
    }

    #[test]
    fn test_namespace_action_variant_completeness() {
        let variants = CatalogNamespaceAction::variants();
        assert_eq!(variants.len(), CatalogNamespaceAction::COUNT);
    }

    #[test]
    fn test_view_action_variant_completeness() {
        let variants = CatalogViewAction::variants();
        assert_eq!(variants.len(), CatalogViewAction::COUNT);
    }

    #[test]
    fn test_generic_table_action_variant_completeness() {
        let variants = CatalogGenericTableAction::variants();
        assert_eq!(variants.len(), CatalogGenericTableAction::COUNT);
    }

    #[test]
    fn test_role_action_variant_completeness() {
        // `UpdateSourceSystem` is enumerated with the `SourceSystemTarget::Any`
        // base-capability marker, so the full set is introspectable.
        let variants = CatalogRoleAction::variants();
        assert_eq!(variants.len(), CatalogRoleAction::COUNT);
    }

    #[test]
    fn test_tag_action_variant_completeness() {
        let variants = CatalogTagAction::variants();
        assert_eq!(variants.len(), CatalogTagAction::COUNT);
    }

    #[test]
    fn test_role_action_update_source_system_serde() {
        // A concrete destination (`To`) round-trips and surfaces under the tag so a
        // policy-based authorizer can read it from the action context.
        let action = CatalogRoleAction::UpdateSourceSystem {
            target: SourceSystemTarget::To(RoleSourceSystem {
                provider_id: "oidc".parse().unwrap(),
                source_id: "group-123".parse().unwrap(),
            }),
        };
        let expected = serde_json::json!({
            "action": "update_source_system",
            "target": {"to": {"provider_id": "oidc", "source_id": "group-123"}},
        });
        assert_eq!(serde_json::to_value(&action).expect("serialize"), expected);
        let deserialized: CatalogRoleAction =
            serde_json::from_value(expected).expect("deserialize");
        assert_eq!(deserialized, action);

        // The base-capability / introspection form is an explicit, named value.
        let any = CatalogRoleAction::UpdateSourceSystem {
            target: SourceSystemTarget::Any,
        };
        assert_eq!(
            serde_json::to_value(&any).expect("serialize"),
            serde_json::json!({"action": "update_source_system", "target": "any"}),
        );
    }

    #[test]
    fn test_catalog_namespace_action_serde_no_properties() {
        for (action, expected) in [
            (
                CatalogNamespaceAction::GetMetadata,
                serde_json::json!({"action": "get_metadata"}),
            ),
            (
                CatalogNamespaceAction::ListTables,
                serde_json::json!({"action": "list_tables"}),
            ),
            (
                CatalogNamespaceAction::ListViews,
                serde_json::json!({"action": "list_views"}),
            ),
            (
                CatalogNamespaceAction::ListNamespaces,
                serde_json::json!({"action": "list_namespaces"}),
            ),
            (
                CatalogNamespaceAction::ListEverything,
                serde_json::json!({"action": "list_everything"}),
            ),
            (
                CatalogNamespaceAction::Delete {
                    force: false,
                    purge: false,
                    recursive: false,
                },
                serde_json::json!({"action": "delete"}),
            ),
            (
                CatalogNamespaceAction::SetProtection,
                serde_json::json!({"action": "set_protection"}),
            ),
            (
                CatalogNamespaceAction::IncludeInList,
                serde_json::json!({"action": "include_in_list"}),
            ),
            (
                CatalogNamespaceAction::CreateTable {
                    name: None,
                    table_id: None,
                    properties: Arc::new(BTreeMap::new()),
                },
                serde_json::json!({"action": "create_table"}),
            ),
            (
                CatalogNamespaceAction::CreateView {
                    name: None,
                    view_id: None,
                    properties: Arc::new(BTreeMap::new()),
                },
                serde_json::json!({"action": "create_view"}),
            ),
            (
                CatalogNamespaceAction::CreateNamespace {
                    name: None,
                    properties: Arc::new(BTreeMap::new()),
                },
                serde_json::json!({"action": "create_namespace"}),
            ),
            (
                CatalogNamespaceAction::UpdateProperties {
                    removed_properties: Arc::new(Vec::new()),
                    updated_properties: Arc::new(BTreeMap::new()),
                },
                serde_json::json!({"action": "update_properties"}),
            ),
            (
                CatalogNamespaceAction::CreateGenericTable {
                    name: None,
                    generic_table_id: None,
                    format: None,
                    base_location: None,
                    properties: Arc::new(BTreeMap::new()),
                },
                serde_json::json!({"action": "create_generic_table"}),
            ),
            (
                CatalogNamespaceAction::ListGenericTables,
                serde_json::json!({"action": "list_generic_tables"}),
            ),
        ] {
            let serialized = serde_json::to_value(&action).expect("Failed to serialize");
            let expected_serialized =
                serde_json::to_value(expected).expect("Failed to serialize expected");
            assert_eq!(serialized, expected_serialized);

            let deserialized: CatalogNamespaceAction =
                serde_json::from_value(serialized).expect("Failed to deserialize");
            assert_eq!(deserialized, action);
        }
    }

    #[test]
    fn test_create_generic_table_action_serde_with_payload() {
        // Populated payload — every optional field must round-trip and surface
        // in JSON under its kebab-tag name. Covers the inverse of
        // skip_serializing_if: when present, the field is emitted.
        let mut props = BTreeMap::new();
        props.insert("k".to_string(), "v".to_string());
        let gt_uuid = Uuid::nil();
        let action = CatalogNamespaceAction::CreateGenericTable {
            name: Some("my-gt".to_string()),
            generic_table_id: Some(crate::service::GenericTableId::from(gt_uuid)),
            format: Some("lance".to_string()),
            base_location: Some("memory://warehouse/path".to_string()),
            properties: Arc::new(props),
        };
        let expected = serde_json::json!({
            "action": "create_generic_table",
            "name": "my-gt",
            "generic_table_id": gt_uuid,
            "format": "lance",
            "base_location": "memory://warehouse/path",
            "properties": {"k": "v"},
        });
        let serialized = serde_json::to_value(&action).expect("serialize");
        assert_eq!(serialized, expected);
        let deserialized: CatalogNamespaceAction =
            serde_json::from_value(serialized).expect("deserialize");
        assert_eq!(deserialized, action);
    }

    #[test]
    fn test_catalog_generic_table_action_serde() {
        for (action, expected) in [
            (
                CatalogGenericTableAction::Drop {
                    force: false,
                    purge: false,
                },
                serde_json::json!({"action": "drop"}),
            ),
            (
                CatalogGenericTableAction::ReadData,
                serde_json::json!({"action": "read_data"}),
            ),
            (
                CatalogGenericTableAction::WriteData,
                serde_json::json!({"action": "write_data"}),
            ),
            (
                CatalogGenericTableAction::GetMetadata,
                serde_json::json!({"action": "get_metadata"}),
            ),
            (
                CatalogGenericTableAction::Rename,
                serde_json::json!({"action": "rename"}),
            ),
            (
                CatalogGenericTableAction::Move {
                    destination: Arc::new(vec!["ns".to_string()]),
                },
                serde_json::json!({"action": "move", "destination": ["ns"]}),
            ),
            (
                CatalogGenericTableAction::Move {
                    destination: Arc::new(Vec::new()),
                },
                serde_json::json!({"action": "move"}),
            ),
            (
                CatalogGenericTableAction::IncludeInList,
                serde_json::json!({"action": "include_in_list"}),
            ),
            (
                CatalogGenericTableAction::Undrop,
                serde_json::json!({"action": "undrop"}),
            ),
            (
                CatalogGenericTableAction::GetTasks,
                serde_json::json!({"action": "get_tasks"}),
            ),
            (
                CatalogGenericTableAction::ControlTasks,
                serde_json::json!({"action": "control_tasks"}),
            ),
        ] {
            let serialized = serde_json::to_value(&action).expect("Failed to serialize");
            let expected_serialized =
                serde_json::to_value(expected).expect("Failed to serialize expected");
            assert_eq!(serialized, expected_serialized);

            let deserialized: CatalogGenericTableAction =
                serde_json::from_value(serialized).expect("Failed to deserialize");
            assert_eq!(deserialized, action);
        }
    }

    /// A collection the request left empty reaches the record as an empty one.
    ///
    /// "The caller removed no properties" differs from "this record does not carry that key",
    /// so every collection field of an action is emitted, empty or not.
    #[test]
    fn empty_collections_are_emitted_rather_than_omitted() {
        let keys = |d: ActionDescriptor| -> Vec<String> {
            d.context.iter().map(|k| k.as_str().to_string()).collect()
        };

        // `commit_facts` never reaches the record.
        let commit = CatalogTableAction::Commit {
            updated_properties: Arc::new(BTreeMap::new()),
            removed_properties: Arc::new(Vec::new()),
            target_refs: Arc::new(BTreeSet::new()),
            update_kinds: Arc::new(BTreeSet::new()),
            commit_facts: CommitFacts::of_request(),
        };
        assert_eq!(
            keys(commit.action_descriptor()),
            vec![
                "updated_properties",
                "removed_properties",
                "target_refs",
                "update_kinds"
            ]
        );

        let update = CatalogNamespaceAction::UpdateProperties {
            updated_properties: Arc::new(BTreeMap::new()),
            removed_properties: Arc::new(Vec::new()),
        };
        assert_eq!(
            keys(update.action_descriptor()),
            vec!["updated_properties", "removed_properties"]
        );

        let moved = CatalogNamespaceAction::AcceptMovedNamespace {
            source: Arc::new(Vec::new()),
        };
        assert_eq!(keys(moved.action_descriptor()), vec!["source"]);

        let moved_tabular = CatalogNamespaceAction::AcceptMovedTabular {
            source: Arc::new(Vec::new()),
        };
        assert_eq!(keys(moved_tabular.action_descriptor()), vec!["source"]);

        let table_move = CatalogTableAction::Move {
            destination: Arc::new(Vec::new()),
        };
        assert_eq!(keys(table_move.action_descriptor()), vec!["destination"]);

        let view_move = CatalogViewAction::Move {
            destination: Arc::new(Vec::new()),
        };
        assert_eq!(keys(view_move.action_descriptor()), vec!["destination"]);

        let generic_table_move = CatalogGenericTableAction::Move {
            destination: Arc::new(Vec::new()),
        };
        assert_eq!(
            keys(generic_table_move.action_descriptor()),
            vec!["destination"]
        );

        // An absent `Option` is still omitted.
        let create = CatalogNamespaceAction::CreateNamespace {
            name: None,
            properties: Arc::new(BTreeMap::new()),
        };
        assert_eq!(keys(create.action_descriptor()), vec!["properties"]);
    }

    /// Every operation whose API takes a destructive override records it.
    ///
    /// Each bypasses a refusal (a protected warehouse, a role still holding grants, a table's
    /// soft-deletion window), so a record without it would misdescribe the operation.
    #[test]
    fn test_destructive_overrides_reach_the_action_context() {
        let forced: Vec<(&str, ActionDescriptor)> = vec![
            (
                "role delete",
                CatalogRoleAction::Delete { force: true }.action_descriptor(),
            ),
            (
                "warehouse delete",
                CatalogWarehouseAction::Delete { force: true }.action_descriptor(),
            ),
            (
                "generic table drop",
                CatalogGenericTableAction::Drop {
                    force: true,
                    purge: true,
                }
                .action_descriptor(),
            ),
            (
                "namespace delete",
                CatalogNamespaceAction::Delete {
                    force: true,
                    purge: true,
                    recursive: true,
                }
                .action_descriptor(),
            ),
            (
                "table drop",
                CatalogTableAction::Drop {
                    force: true,
                    purge: true,
                }
                .action_descriptor(),
            ),
            (
                "view drop",
                CatalogViewAction::Drop {
                    force: true,
                    purge: true,
                }
                .action_descriptor(),
            ),
        ];
        for (what, descriptor) in forced {
            let log = descriptor.log_string();
            assert!(log.contains("force=true"), "{what} lost `force`: {log}");
        }

        // The unforced form carries `force=false`. An absent `force` means the operation has
        // no such override.
        let plain = CatalogRoleAction::Delete { force: false }.action_descriptor();
        let log = plain.log_string();
        assert!(log.contains("force=false"), "{log}");
    }

    #[test]
    fn test_create_generic_table_action_descriptor_carries_format_and_base_location() {
        let mut props = BTreeMap::new();
        props.insert("k".to_string(), "v".to_string());
        let action = CatalogNamespaceAction::CreateGenericTable {
            name: Some("my-gt".to_string()),
            generic_table_id: Some(crate::service::GenericTableId::from(Uuid::nil())),
            format: Some("lance".to_string()),
            base_location: Some("memory://warehouse/path".to_string()),
            properties: Arc::new(props),
        };
        let descriptor = action.action_descriptor();
        assert_eq!(descriptor.action_name, "create_generic_table");
        let log = descriptor.log_string();
        assert!(log.contains("format=lance"), "{log}");
        assert!(
            log.contains("base_location=memory://warehouse/path"),
            "{log}"
        );
        assert!(log.contains("name=my-gt"), "{log}");

        let action_minimal = CatalogNamespaceAction::CreateGenericTable {
            name: None,
            generic_table_id: None,
            format: None,
            base_location: None,
            properties: Arc::new(BTreeMap::new()),
        };
        let log_minimal = action_minimal.action_descriptor().log_string();
        assert!(!log_minimal.contains("format="), "{log_minimal}");
        assert!(!log_minimal.contains("base_location="), "{log_minimal}");
    }

    #[test]
    fn test_catalog_view_action_serde_no_properties() {
        for (action, expected) in [
            (
                CatalogViewAction::Drop {
                    force: false,
                    purge: false,
                },
                serde_json::json!({"action": "drop"}),
            ),
            (
                CatalogViewAction::GetMetadata,
                serde_json::json!({"action": "get_metadata"}),
            ),
            (
                CatalogViewAction::Select,
                serde_json::json!({"action": "select"}),
            ),
            (
                CatalogViewAction::IncludeInList,
                serde_json::json!({"action": "include_in_list"}),
            ),
            (
                CatalogViewAction::Rename,
                serde_json::json!({"action": "rename"}),
            ),
            (
                CatalogViewAction::Move {
                    destination: Arc::new(vec!["ns".to_string()]),
                },
                serde_json::json!({"action": "move", "destination": ["ns"]}),
            ),
            (
                CatalogViewAction::Move {
                    destination: Arc::new(Vec::new()),
                },
                serde_json::json!({"action": "move"}),
            ),
            (
                CatalogViewAction::Undrop,
                serde_json::json!({"action": "undrop"}),
            ),
            (
                CatalogViewAction::GetTasks,
                serde_json::json!({"action": "get_tasks"}),
            ),
            (
                CatalogViewAction::ControlTasks,
                serde_json::json!({"action": "control_tasks"}),
            ),
            (
                CatalogViewAction::SetProtection,
                serde_json::json!({"action": "set_protection"}),
            ),
            (
                CatalogViewAction::ChangeSecurityMode,
                serde_json::json!({"action": "change_security_mode"}),
            ),
            (
                CatalogViewAction::Commit {
                    updated_properties: Arc::new(BTreeMap::new()),
                    removed_properties: Arc::new(Vec::new()),
                },
                serde_json::json!({"action": "commit"}),
            ),
        ] {
            let serialized = serde_json::to_value(&action).expect("Failed to serialize");
            let expected_serialized =
                serde_json::to_value(expected).expect("Failed to serialize expected");
            assert_eq!(serialized, expected_serialized);

            let deserialized: CatalogViewAction =
                serde_json::from_value(serialized).expect("Failed to deserialize");
            assert_eq!(deserialized, action);
        }
    }

    #[test]
    fn test_catalog_table_action_serde_no_properties() {
        for (action, expected) in [
            (
                CatalogTableAction::Drop {
                    force: false,
                    purge: false,
                },
                serde_json::json!({"action": "drop"}),
            ),
            (
                CatalogTableAction::WriteData,
                serde_json::json!({"action": "write_data"}),
            ),
            (
                CatalogTableAction::ReadData,
                serde_json::json!({"action": "read_data"}),
            ),
            (
                CatalogTableAction::GetMetadata,
                serde_json::json!({"action": "get_metadata"}),
            ),
            (
                CatalogTableAction::Rename,
                serde_json::json!({"action": "rename"}),
            ),
            (
                CatalogTableAction::Move {
                    destination: Arc::new(vec!["ns".to_string()]),
                },
                serde_json::json!({"action": "move", "destination": ["ns"]}),
            ),
            (
                CatalogTableAction::Move {
                    destination: Arc::new(Vec::new()),
                },
                serde_json::json!({"action": "move"}),
            ),
            (
                CatalogTableAction::IncludeInList,
                serde_json::json!({"action": "include_in_list"}),
            ),
            (
                CatalogTableAction::Undrop,
                serde_json::json!({"action": "undrop"}),
            ),
            (
                CatalogTableAction::GetTasks,
                serde_json::json!({"action": "get_tasks"}),
            ),
            (
                CatalogTableAction::ControlTasks,
                serde_json::json!({"action": "control_tasks"}),
            ),
            (
                CatalogTableAction::SetProtection,
                serde_json::json!({"action": "set_protection"}),
            ),
            (
                CatalogTableAction::Commit {
                    updated_properties: Arc::new(BTreeMap::new()),
                    removed_properties: Arc::new(Vec::new()),
                    target_refs: Arc::new(BTreeSet::new()),
                    update_kinds: Arc::new(BTreeSet::new()),
                    commit_facts: CommitFacts::default(),
                },
                serde_json::json!({"action": "commit"}),
            ),
        ] {
            let serialized = serde_json::to_value(&action).expect("Failed to serialize");
            let expected_serialized =
                serde_json::to_value(expected).expect("Failed to serialize expected");
            assert_eq!(serialized, expected_serialized);

            let deserialized: CatalogTableAction =
                serde_json::from_value(serialized).expect("Failed to deserialize");
            assert_eq!(deserialized, action);
        }
    }

    #[test]
    fn test_catalog_table_action_commit_with_properties_serde() {
        let action = CatalogTableAction::Commit {
            updated_properties: Arc::new(
                [("key1".to_string(), "value1".to_string())]
                    .into_iter()
                    .collect(),
            ),
            removed_properties: Arc::new(vec!["key2".to_string(), "key3".to_string()]),
            target_refs: Arc::new(BTreeSet::new()),
            update_kinds: Arc::new(BTreeSet::new()),
            commit_facts: CommitFacts::default(),
        };
        let serialized = serde_json::to_value(&action).expect("Failed to serialize");
        let expected_serialized = serde_json::json!({
            "action": "commit",
            "updated_properties": {
                "key1": "value1"
            },
            "removed_properties": ["key2", "key3"]
        });
        assert_eq!(serialized, expected_serialized);

        let deserialized: CatalogTableAction =
            serde_json::from_value(serialized).expect("Failed to deserialize");
        assert_eq!(deserialized, action);
    }

    /// A commit's target refs and update kinds must reach the authorizer via the
    /// action descriptor context, so a policy can authorize per branch.
    #[test]
    fn test_commit_action_descriptor_surfaces_refs_and_kinds() {
        let action = CatalogTableAction::Commit {
            updated_properties: Arc::default(),
            removed_properties: Arc::default(),
            target_refs: Arc::new(BTreeSet::from(["main".to_string(), "dev".to_string()])),
            update_kinds: Arc::new(BTreeSet::from([
                TableUpdateKind::SetSnapshotRef,
                TableUpdateKind::AddSchema,
            ])),
            commit_facts: CommitFacts::default(),
        };
        let context: BTreeMap<&str, String> = action
            .action_descriptor()
            .context
            .into_iter()
            .map(|k| (k.as_str(), format_value(&k.value())))
            .collect();
        // Ordering is deterministic: refs sort lexically, kinds sort by variant.
        assert_eq!(context.get("target_refs"), Some(&"[dev, main]".to_string()));
        assert_eq!(
            context.get("update_kinds"),
            Some(&"[add-schema, set-snapshot-ref]".to_string())
        );
    }

    /// A data commit adds snapshots, moves refs or records statistics and touches no
    /// property; a check without update kinds is a commit of any kind.
    #[test]
    fn test_is_data_commit() {
        let commit = |updated: &[(&str, &str)], removed: &[&str], kinds: &[TableUpdateKind]| {
            commit_with_facts(updated, removed, kinds, CommitFacts::live_check_for_tests())
        };
        let append = [
            TableUpdateKind::AddSnapshot,
            TableUpdateKind::SetSnapshotRef,
        ];

        assert!(commit(&[], &[], &append).is_data_commit());
        assert!(!commit(&[("owner", "team")], &[], &append).is_data_commit());
        assert!(!commit(&[], &["owner"], &append).is_data_commit());
        assert!(!commit(&[], &[], &[]).is_data_commit());
        assert!(!commit(&[], &[], &[TableUpdateKind::AddSchema]).is_data_commit());
        assert!(!CatalogTableAction::WriteData.is_data_commit());
    }

    #[cfg(test)]
    fn commit_with_facts(
        updated: &[(&str, &str)],
        removed: &[&str],
        kinds: &[TableUpdateKind],
        commit_facts: CommitFacts,
    ) -> CatalogTableAction {
        CatalogTableAction::Commit {
            updated_properties: Arc::new(
                updated
                    .iter()
                    .map(|(k, v)| ((*k).to_string(), (*v).to_string()))
                    .collect(),
            ),
            removed_properties: Arc::new(removed.iter().map(|k| (*k).to_string()).collect()),
            target_refs: Arc::default(),
            update_kinds: Arc::new(kinds.iter().copied().collect()),
            commit_facts,
        }
    }

    /// A commit request without updates is a data commit. A check that names no update
    /// kinds asks about a commit of any kind, so it is not.
    #[test]
    fn test_is_data_commit_of_a_request_without_updates() {
        let every = CommitFacts::live_request_for_tests();
        let append = [
            TableUpdateKind::AddSnapshot,
            TableUpdateKind::SetSnapshotRef,
        ];

        assert!(commit_with_facts(&[], &[], &[], every).is_data_commit());
        assert!(
            !commit_with_facts(&[], &[], &[], CommitFacts::live_check_for_tests()).is_data_commit()
        );
        assert!(!commit_with_facts(&[("owner", "team")], &[], &[], every).is_data_commit());
        assert!(
            !commit_with_facts(&[], &[], &[TableUpdateKind::AddSchema], every).is_data_commit()
        );
        assert!(commit_with_facts(&[], &[], &append, every).is_data_commit());
    }

    /// A commit that `on_table` did not mark is never a data commit, as a check or as a
    /// request, so an authorization site that forgets the mark refuses a data-only grant.
    #[test]
    fn test_an_unmarked_commit_is_never_a_data_commit() {
        let append = [
            TableUpdateKind::AddSnapshot,
            TableUpdateKind::SetSnapshotRef,
        ];
        for facts in [CommitFacts::default(), CommitFacts::of_request()] {
            assert!(!commit_with_facts(&[], &[], &append, facts).is_data_commit());
            assert!(!commit_with_facts(&[], &[], &[], facts).is_data_commit());
        }
        assert!(
            !commit_with_facts(&[], &[], &append, CommitFacts::staged_request_for_tests())
                .is_data_commit()
        );
    }

    /// The commit of any kind is the check `{"action": "commit"}`, and not a data commit.
    #[test]
    fn test_any_commit_is_the_commit_check_without_update_kinds() {
        let check: CatalogTableAction =
            serde_json::from_value(serde_json::json!({"action": "commit"})).unwrap();
        assert_eq!(CatalogTableAction::any_commit(), check);
        assert!(!CatalogTableAction::any_commit().is_data_commit());
    }

    /// JSON can neither set nor carry `commit_facts`: a check that claims to list
    /// every update stays a check, and a commit request serializes as that check.
    #[test]
    fn test_commit_facts_never_reach_or_leave_json() {
        let claimed: CatalogTableAction = serde_json::from_value(serde_json::json!({
            "action": "commit",
            "commit_facts": {"lists_every_update": true, "to_staged_table": false}
        }))
        .unwrap();
        assert_eq!(claimed, CatalogTableAction::any_commit());
        assert!(!claimed.is_data_commit());

        assert_eq!(
            serde_json::to_value(commit_with_facts(&[], &[], &[], CommitFacts::of_request()))
                .unwrap(),
            serde_json::json!({"action": "commit"})
        );
    }

    /// A commit to a staged table is never a data commit, whatever it contains, and the
    /// request or check carries the same content. On a live table it is one when its updates
    /// only change data. `on_table` changes no other action.
    #[test]
    fn test_a_commit_to_a_staged_table_is_never_a_data_commit() {
        let live = crate::service::TableInfo::new_random(Uuid::nil().into());
        let staged = crate::service::TableInfo {
            metadata_location: None,
            ..live.clone()
        };
        let request = CommitFacts::of_request();
        let append = [
            TableUpdateKind::AddSnapshot,
            TableUpdateKind::SetSnapshotRef,
        ];

        for (facts, kinds) in [
            (request, &append[..]),
            (request, &[][..]),
            (CommitFacts::default(), &append[..]),
        ] {
            let action = commit_with_facts(&[], &[], kinds, facts);
            assert!(action.clone().on_table(&live).is_data_commit());
            let on_staged = action.clone().on_table(&staged);
            assert!(!on_staged.is_data_commit());
            assert_eq!(
                serde_json::to_value(&on_staged).unwrap(),
                serde_json::to_value(&action).unwrap()
            );
            assert_eq!(
                format!("{:?}", on_staged.action_descriptor()),
                format!("{:?}", action.action_descriptor())
            );
        }
        assert_eq!(
            CatalogTableAction::ReadData.on_table(&staged),
            CatalogTableAction::ReadData
        );
    }

    /// Locks the wire shape of the ref/kind fields — kinds serialize as their kebab-case
    /// Iceberg action names. This is a serialized contract that authorizers parse, so a
    /// change here is a change to their input, not an internal rename.
    #[test]
    fn test_catalog_table_action_commit_with_refs_and_kinds_serde() {
        let action = CatalogTableAction::Commit {
            updated_properties: Arc::default(),
            removed_properties: Arc::default(),
            target_refs: Arc::new(BTreeSet::from(["main".to_string()])),
            update_kinds: Arc::new(BTreeSet::from([TableUpdateKind::SetSnapshotRef])),
            commit_facts: CommitFacts::default(),
        };
        let serialized = serde_json::to_value(&action).expect("Failed to serialize");
        assert_eq!(
            serialized,
            serde_json::json!({
                "action": "commit",
                "target_refs": ["main"],
                "update_kinds": ["set-snapshot-ref"]
            })
        );
        let deserialized: CatalogTableAction =
            serde_json::from_value(serialized).expect("Failed to deserialize");
        assert_eq!(deserialized, action);
    }

    /// The fieldless `*ActionKind` enums (used in permission-introspection
    /// responses) must serialize to just `{"action": "<name>"}` — no per-operation
    /// state — and `From<&operational>` must preserve the action name while
    /// stripping context. Driving the assertion from each operational `variants()`
    /// also guarantees the `From` mapping stays exhaustive.
    #[test]
    fn test_action_kind_is_stateless_and_matches_operational_name() {
        fn assert_stateless<'a, Op, Kind>(op: &'a Op)
        where
            Kind: From<&'a Op> + Serialize,
            Op: Serialize,
        {
            let op_json = serde_json::to_value(op).expect("serialize operational");
            let kind_json = serde_json::to_value(Kind::from(op)).expect("serialize kind");
            // Kind carries only the action discriminant.
            assert_eq!(
                kind_json,
                serde_json::json!({ "action": op_json["action"].clone() }),
                "kind must be {{action}}-only; operational was {op_json}"
            );
        }

        for a in CatalogServerAction::variants() {
            assert_stateless::<_, CatalogServerActionKind>(a);
        }
        for a in CatalogProjectAction::variants() {
            assert_stateless::<_, CatalogProjectActionKind>(a);
        }
        for a in CatalogRoleAction::variants() {
            assert_stateless::<_, CatalogRoleActionKind>(a);
        }
        for a in CatalogWarehouseAction::variants() {
            assert_stateless::<_, CatalogWarehouseActionKind>(a);
        }
        for a in CatalogNamespaceAction::variants() {
            assert_stateless::<_, CatalogNamespaceActionKind>(a);
        }
        for a in CatalogTableAction::variants() {
            assert_stateless::<_, CatalogTableActionKind>(a);
        }
        for a in CatalogViewAction::variants() {
            assert_stateless::<_, CatalogViewActionKind>(a);
        }

        // Spot-check that context-bearing variants collapse to the bare action.
        assert_eq!(
            serde_json::to_value(CatalogTableActionKind::from(&CatalogTableAction::Drop {
                force: true,
                purge: true,
            }))
            .unwrap(),
            serde_json::json!({ "action": "drop" }),
        );
        assert_eq!(
            serde_json::to_value(CatalogNamespaceActionKind::from(
                &CatalogNamespaceAction::Delete {
                    force: true,
                    purge: true,
                    recursive: true,
                }
            ))
            .unwrap(),
            serde_json::json!({ "action": "delete" }),
        );
    }

    /// `POST /check` deserializes these actions from user input and `GET /.../actions`
    /// serializes them, so the payload's wire shape is a public contract. The `OpenAPI`
    /// regeneration reflects utoipa's model of the type; this pins serde's output, which
    /// is what a client actually sends and receives.
    #[test]
    fn test_subtree_grant_action_scope_serde() {
        let shape = SubtreeGrantScope {
            resource_types: SubtreeResourceTypes::new(
                [ResourceType::Namespace, ResourceType::Table]
                    .into_iter()
                    .collect(),
            )
            .expect("non-empty kinds"),
            root_level: RootLevelGrants::Excluded,
            privileges: SubtreeGrantPrivileges::Only {
                names: SubtreePrivilegeNames::new(["select".to_string()].into_iter().collect())
                    .expect("non-empty privileges"),
            },
            principal: SubtreeGrantPrincipal::One(AuthzUserOrRole::User(
                UserId::try_from("oidc~alice").expect("valid user id"),
            )),
            dry_run: false,
        };
        let of = serde_json::json!({
            "resource_types": ["namespace", "table"],
            "root_level": "excluded",
            "privileges": {"only": {"names": ["select"]}},
            "principal": {"one": {"user": "oidc~alice"}},
            "dry_run": false,
        });
        // The base-capability form carries no scope at all, which is the same absence a
        // policy guards on.
        let any = serde_json::Value::Null;

        for (action, expected) in [
            (
                CatalogWarehouseAction::ReadSubtreeGrants {
                    scope: Some(shape.clone()),
                },
                serde_json::json!({"action": "read_subtree_grants", "scope": of}),
            ),
            (
                CatalogWarehouseAction::RevokeSubtreeGrants { scope: None },
                serde_json::json!({"action": "revoke_subtree_grants", "scope": any}),
            ),
        ] {
            assert_eq!(serde_json::to_value(&action).expect("serialize"), expected);
            let deserialized: CatalogWarehouseAction =
                serde_json::from_value(expected).expect("deserialize");
            assert_eq!(deserialized, action);
        }

        for (action, expected) in [
            (
                CatalogProjectAction::ReadSubtreeGrants {
                    scope: Some(shape.clone()),
                },
                serde_json::json!({"action": "read_subtree_grants", "scope": of}),
            ),
            (
                CatalogProjectAction::ReadSubtreeGrants { scope: None },
                serde_json::json!({"action": "read_subtree_grants", "scope": any}),
            ),
        ] {
            assert_eq!(serde_json::to_value(&action).expect("serialize"), expected);
            let deserialized: CatalogProjectAction =
                serde_json::from_value(expected).expect("deserialize");
            assert_eq!(deserialized, action);
        }

        for (action, expected) in [
            (
                CatalogNamespaceAction::ReadSubtreeGrants { scope: None },
                serde_json::json!({"action": "read_subtree_grants", "scope": any}),
            ),
            (
                CatalogNamespaceAction::RevokeSubtreeGrants {
                    scope: Some(shape.clone()),
                },
                serde_json::json!({"action": "revoke_subtree_grants", "scope": of}),
            ),
        ] {
            assert_eq!(serde_json::to_value(&action).expect("serialize"), expected);
            let deserialized: CatalogNamespaceAction =
                serde_json::from_value(expected).expect("deserialize");
            assert_eq!(deserialized, action);
        }

        // Every principal is a named value on the wire, so a policy never reads the
        // widest case out of a missing attribute.
        assert_eq!(
            serde_json::to_value(SubtreeGrantPrincipal::Every {}).expect("serialize"),
            serde_json::json!({"every": {}}),
        );

        // An empty kind list means "every kind" to the store and "no kinds" to a policy,
        // so the boundary refuses it.
        let empty = serde_json::json!({
            "action": "read_subtree_grants",
            "scope": {
                "resource_types": [],
                "root_level": "included",
                "principal": {"every": {}},
                "dry_run": false,
            },
        });
        serde_json::from_value::<CatalogWarehouseAction>(empty)
            .expect_err("an empty resource_types list is refused");
    }

    /// Permission introspection asks whether a principal may run subtree operations here
    /// at all, which no concrete request answers. Both levels therefore enumerate the
    /// action with no scope: a scope built from a made-up request would draw a
    /// scope-specific policy answer about a request nobody made.
    #[test]
    fn subtree_grant_actions_are_introspected_without_a_scope() {
        let warehouse = CatalogWarehouseAction::variants()
            .iter()
            .filter(|action| {
                matches!(
                    action,
                    CatalogWarehouseAction::ReadSubtreeGrants { scope: None }
                        | CatalogWarehouseAction::RevokeSubtreeGrants { scope: None }
                )
            })
            .count();
        assert_eq!(warehouse, 2, "warehouse subtree actions, enumerated as Any");

        let namespace = CatalogNamespaceAction::variants()
            .iter()
            .filter(|action| {
                matches!(
                    action,
                    CatalogNamespaceAction::ReadSubtreeGrants { scope: None }
                        | CatalogNamespaceAction::RevokeSubtreeGrants { scope: None }
                )
            })
            .count();
        assert_eq!(namespace, 2, "namespace subtree actions, enumerated as Any");

        let project = CatalogProjectAction::variants()
            .iter()
            .filter(|action| {
                matches!(
                    action,
                    CatalogProjectAction::ReadSubtreeGrants { scope: None }
                )
            })
            .count();
        assert_eq!(project, 1, "project subtree read, enumerated as Any");
    }

    #[test]
    fn test_action_descriptor_with_populated_context() {
        // CreateProject with name and project_id
        let action = CatalogServerAction::CreateProject {
            name: Some("my-project".to_string()),
            project_id: Some(crate::ProjectId::from(Uuid::nil())),
        };
        let log = log_string(&action);
        assert!(log.contains("name=my-project"), "got: {log}");
        assert!(
            log.contains("project_id=00000000-0000-0000-0000-000000000000"),
            "got: {log}"
        );

        // CreateWarehouse with name
        let action = CatalogProjectAction::CreateWarehouse {
            name: Some("my-warehouse".to_string()),
        };
        let log = log_string(&action);
        assert!(log.contains("name=my-warehouse"), "got: {log}");

        // CreateRole with name
        let action = CatalogProjectAction::CreateRole {
            name: Some("admin".to_string()),
            source_system: None,
        };
        let log = log_string(&action);
        assert!(log.contains("name=admin"), "got: {log}");
        assert!(!log.contains("requested_provider_id"), "got: {log}");

        // CreateRole with name and a requested source system
        let action = CatalogProjectAction::CreateRole {
            name: Some("admin".to_string()),
            source_system: Some(RoleSourceSystem {
                provider_id: "ldap".parse().unwrap(),
                source_id: "admins".parse().unwrap(),
            }),
        };
        let log = log_string(&action);
        assert!(log.contains("name=admin"), "got: {log}");
        assert!(log.contains("requested_provider_id=ldap"), "got: {log}");
        assert!(log.contains("requested_source_id=admins"), "got: {log}");

        // CreateNamespace in warehouse with name
        let action = CatalogWarehouseAction::CreateNamespace {
            name: Some("ns1".to_string()),
            properties: Arc::new(BTreeMap::new()),
        };
        let log = log_string(&action);
        assert!(log.contains("name=ns1"), "got: {log}");

        // CreateTable with name and table_id
        let action = CatalogNamespaceAction::CreateTable {
            name: Some("my-table".to_string()),
            table_id: Some(crate::service::TableId::from(Uuid::nil())),
            properties: Arc::new(BTreeMap::new()),
        };
        let log = log_string(&action);
        assert!(log.contains("name=my-table"), "got: {log}");
        assert!(
            log.contains("table_id=00000000-0000-0000-0000-000000000000"),
            "got: {log}"
        );

        // CreateView with name
        let action = CatalogNamespaceAction::CreateView {
            name: Some("my-view".to_string()),
            view_id: None,
            properties: Arc::new(BTreeMap::new()),
        };
        let log = log_string(&action);
        assert!(log.contains("name=my-view"), "got: {log}");
        assert!(!log.contains("view_id"), "got: {log}");

        // CreateView with name and view_id, as register asks it
        let action = CatalogNamespaceAction::CreateView {
            name: Some("my-view".to_string()),
            view_id: Some(ViewId::from(Uuid::nil())),
            properties: Arc::new(BTreeMap::new()),
        };
        let log = log_string(&action);
        assert!(
            log.contains("view_id=00000000-0000-0000-0000-000000000000"),
            "got: {log}"
        );

        // CreateNamespace in namespace with name
        let action = CatalogNamespaceAction::CreateNamespace {
            name: Some("sub-ns".to_string()),
            properties: Arc::new(BTreeMap::new()),
        };
        let log = log_string(&action);
        assert!(log.contains("name=sub-ns"), "got: {log}");

        // None fields should produce no context
        let action = CatalogServerAction::CreateProject {
            name: None,
            project_id: None,
        };
        assert_eq!(log_string(&action), "create_project");
    }

    #[derive(Clone, Debug)]
    /// A mock of the [`Authorizer`] that allows to hide objects.
    /// This is useful to test the behavior of the authorizer when objects are hidden.
    ///
    /// Objects that have been hidden will return `allowed: false` for any check request. This
    /// means all checks for an object that was *not* hidden return `allowed: true`.
    ///
    /// Some tests require blocking certain actions without hiding the object, for instance
    /// forbid an action on a namespace without hiding the namespace. This can be achieved by
    /// blocking the action.
    ///
    /// # Note on unexpected visibility
    ///
    /// Due to `can_list_everything`, permissions on hidden objects may behave unexpectedly.
    /// Consider calling [`Self::block_can_list_everything`] in such cases.
    pub struct HidingAuthorizer {
        /// Strings encode `object_type:object_id` e.g. `namespace:id_of_namespace_to_hide`.
        pub hidden: Arc<RwLock<HashSet<String>>>,
        /// Strings encode `object_type:action` e.g. `namespace:can_create_table`.
        blocked_actions: Arc<RwLock<HashSet<String>>>,
        /// Like `blocked_actions`, matched only in full. See [`Self::block_action_exact`].
        blocked_actions_exact: Arc<RwLock<HashSet<String>>>,
        /// Per-user object hiding. Key: `format!("{user:?}")`, Value: set of object strings.
        /// Global `hidden` is checked first; per-user entries hide additional objects
        /// but cannot override global hides. See [`Self::check_available_for_user`].
        hidden_for_user: Arc<RwLock<HashMap<String, HashSet<String>>>>,
        server_id: ServerId,
        /// What creation confers per resource type, for tests that exercise the catalog
        /// grant arm. Empty by default, so no test gains grant rows it did not ask for.
        bootstrap: &'static [(ResourceType, &'static [&'static str])],
        /// Which grant directions this authorizer has authority over. Empty by default,
        /// which answers every grant-authority question with the trait's deny.
        grant_ops: &'static [GrantOp],
        /// Namespaces to report from [`Authorizer::managed_role_provider_ids`]. Empty
        /// by default, matching every real OSS authorizer; a test sets it to exercise
        /// the non-empty path, which OSS otherwise cannot reach (no role providers
        /// ship here, so the production set is always empty).
        managed_role_providers: HashSet<RoleProviderId>,
        /// Reported from [`Authorizer::api_role_providers`]. The trait default unless a
        /// test narrows it.
        api_role_providers: ApiRoleProviders,
        /// Error type the `create_role` hook fails with, as a 409. `None` lets it pass.
        create_role_rejection: Option<&'static str>,
        /// Error type the `create_table` hook fails with, as a 409. `None` lets it pass.
        create_table_rejection: Option<&'static str>,
        /// Report an empty grant store of its own from [`Authorizer::grants`], as
        /// OpenFGA does. `false` keeps grants in the catalog.
        own_grant_store: bool,
        /// Answer [`Authorizer::list_projects_impl`] with `Unsupported`, as Cedar does,
        /// so the listing asks about each project.
        unsupported_project_listing: bool,
        /// Awaited by every catalog object check. See [`Self::with_check_hook`].
        check_hook: Option<CheckHook>,
        /// The admission roles each assume-role check saw. See
        /// [`Self::assume_role_checks`].
        assume_role_checks: Arc<std::sync::Mutex<Vec<Option<Vec<String>>>>>,
        /// Every table, view and generic-table batch received. See
        /// [`Self::tabular_checks`].
        tabular_checks: Arc<std::sync::Mutex<Vec<Vec<RecordedTabularCheck>>>>,
        /// Principals whose tabular checks fail with a backend error. See
        /// [`Self::fail_tabular_checks_for_user`].
        failing_tabular_subjects: Arc<RwLock<HashSet<String>>>,
        /// Whether every table batch fails with a backend error. See
        /// [`Self::fail_table_checks`].
        failing_table_checks: Arc<std::sync::atomic::AtomicBool>,
        /// The tag that denies every check on an object it reaches. See
        /// [`Self::deny_when_tag`].
        deny_when_tag: Arc<RwLock<Option<String>>>,
        /// The table property that denies every check on a table that has it. See
        /// [`Self::deny_when_table_property`].
        deny_when_table_property: Arc<RwLock<Option<String>>>,
        /// Whether each decision names a policy. See [`Self::name_policies`].
        names_policies: Arc<std::sync::atomic::AtomicBool>,
        /// The questions a policy fails in. See [`Self::fail_policy_in`].
        failing_policies: Arc<RwLock<HashSet<String>>>,
        /// Every `create_table` and `delete_table` hook call. See [`Self::table_hooks`].
        table_hooks: Arc<std::sync::Mutex<Vec<TableHook>>>,
    }

    /// A call of the `create_table` or `delete_table` hook, as the authorizer received it.
    #[derive(Debug, Clone, Copy, PartialEq, Eq)]
    pub enum TableHook {
        Created(TableId),
        Deleted(TableId),
    }

    /// One table, view or generic-table check as the authorizer received it.
    #[derive(Debug, Clone, PartialEq, Eq)]
    pub struct RecordedTabularCheck {
        /// `table:<warehouse>/<id>`, `view:…` or `generic_table:…`.
        pub object: String,
        /// The action's `Debug` form, e.g. `GetMetadata`.
        pub action: String,
        /// `None` when the check is for the actor itself.
        pub user: Option<UserOrRole>,
        /// Whether the check runs in a DEFINER owner's delegated context.
        pub is_delegated_execution: bool,
        /// Which writes to the authorizer the check must see.
        pub consistency: DecisionConsistency,
    }

    #[derive(Debug, thiserror::Error)]
    #[error("Tabular checks for this principal fail in the test authorizer")]
    struct InjectedTabularCheckFailure;

    /// A future run by each check, as `HidingAuthorizer` holds it.
    #[derive(Clone)]
    struct CheckHook(Arc<dyn Fn() -> futures::future::BoxFuture<'static, ()> + Send + Sync>);

    impl std::fmt::Debug for CheckHook {
        fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
            f.write_str("CheckHook")
        }
    }

    #[async_trait::async_trait]
    impl ManagesGrants for HidingAuthorizer {
        async fn apply_grants(
            &self,
            _metadata: &RequestMetadata,
            _writes: &[GrantSpec],
            _deletes: &[GrantSpec],
        ) -> std::result::Result<AppliedGrants, ApplyGrantsError> {
            Ok(AppliedGrants::default())
        }

        async fn list_grants(
            &self,
            _metadata: &RequestMetadata,
            _filter: GrantFilter,
            _pagination: PaginationQuery,
        ) -> std::result::Result<ListGrantsResultPage, ListGrantsError> {
            Ok(ListGrantsResultPage {
                grants: Vec::new(),
                next_page_token: None,
            })
        }
    }

    impl Default for HidingAuthorizer {
        fn default() -> Self {
            Self::new()
        }
    }

    impl HidingAuthorizer {
        /// The blocked-action key of [`Self::block_structural_commits`].
        const STRUCTURAL_COMMIT: &'static str = "table:structural_commit";

        #[must_use]
        pub fn new() -> Self {
            Self {
                hidden: Arc::new(RwLock::new(HashSet::new())),
                blocked_actions: Arc::new(RwLock::new(HashSet::new())),
                blocked_actions_exact: Arc::default(),
                hidden_for_user: Arc::new(RwLock::new(HashMap::new())),
                server_id: ServerId::new_random(),
                bootstrap: &[],
                grant_ops: &[],
                managed_role_providers: HashSet::new(),
                api_role_providers: ApiRoleProviders::AnyUnmanaged,
                create_role_rejection: None,
                create_table_rejection: None,
                own_grant_store: false,
                unsupported_project_listing: false,
                check_hook: None,
                assume_role_checks: Arc::default(),
                tabular_checks: Arc::default(),
                failing_tabular_subjects: Arc::default(),
                failing_table_checks: Arc::default(),
                deny_when_tag: Arc::default(),
                deny_when_table_property: Arc::default(),
                names_policies: Arc::default(),
                failing_policies: Arc::default(),
                table_hooks: Arc::default(),
            }
        }

        /// The `create_table` and `delete_table` hook calls, in call order.
        ///
        /// # Panics
        /// Panics if the internal `Mutex` is poisoned.
        #[must_use]
        pub fn table_hooks(&self) -> Vec<TableHook> {
            self.table_hooks.lock().unwrap().clone()
        }

        /// Denies every table check on a table whose properties hold `key`.
        ///
        /// # Panics
        /// Panics if the internal `RwLock` is poisoned.
        pub fn deny_when_table_property(&self, key: &str) {
            *self.deny_when_table_property.write().unwrap() = Some(key.to_string());
        }

        /// Name a policy of its own in each decision on a warehouse or an object below it, so a
        /// test can tell which decision an audit entry shows. The policy's id is the question,
        /// `<object>:<id> <Action>`. An allowed action names a `permit`, a blocked one a
        /// `forbid`. A hidden object names none: the caller has no right on it.
        pub fn name_policies(&self, on: bool) {
            self.names_policies
                .store(on, std::sync::atomic::Ordering::Relaxed);
        }

        /// Report a `forbid` policy that failed in the decision on `question`, named as
        /// [`Self::name_policies`] names it.
        ///
        /// # Panics
        /// Panics if the internal `RwLock` is poisoned.
        pub fn fail_policy_in(&self, question: &str) {
            self.failing_policies
                .write()
                .unwrap()
                .insert(question.to_string());
        }

        /// Adds the policies of [`Self::name_policies`] and [`Self::fail_policy_in`] to
        /// `decisions`, each on the object and action (in its `Debug` form) given with it.
        fn with_policies(
            &self,
            decisions: Vec<AuthorizationDecision>,
            questions: impl IntoIterator<Item = (String, String)>,
        ) -> Vec<AuthorizationDecision> {
            let names_policies = self
                .names_policies
                .load(std::sync::atomic::Ordering::Relaxed);
            let failing = self.failing_policies.read().unwrap();
            decisions
                .into_iter()
                .zip(questions)
                .map(|(mut decision, (object, action))| {
                    let kind = object.split(':').next().unwrap_or_default();
                    let is_blocked = self.action_is_blocked(&format!("{kind}:{action}"));
                    let name = action.split([' ', '(']).next().unwrap_or_default();
                    let question = format!("{object} {name}");
                    if names_policies && (decision.allowed || is_blocked) {
                        decision.determined_by.push(DeterminingFactor::Policy {
                            policy_id: question.clone(),
                            name: None,
                            effect: if decision.allowed {
                                PolicyEffect::Permit
                            } else {
                                PolicyEffect::Forbid
                            },
                            source: None,
                        });
                    }
                    if failing.contains(&question) {
                        decision.evaluation_errors.push(PolicyEvaluationError {
                            policy_id: question,
                            name: None,
                            effect: PolicyEffect::Forbid,
                            source: None,
                            kind: PolicyEvaluationErrorKind::Other,
                        });
                    }
                    decision
                })
                .collect()
        }

        /// Fail every table batch with a backend error (503); view and generic-table
        /// batches still answer.
        pub fn fail_table_checks(&self) {
            self.failing_table_checks
                .store(true, std::sync::atomic::Ordering::Relaxed);
        }

        /// One entry per table, view or generic-table batch, in call order.
        ///
        /// # Panics
        /// Panics if the internal `Mutex` is poisoned.
        #[must_use]
        pub fn tabular_checks(&self) -> Vec<Vec<RecordedTabularCheck>> {
            self.tabular_checks.lock().unwrap().clone()
        }

        /// Fail every table, view or generic-table batch that holds a check for
        /// `user` with a backend error (503), as an authorizer does whose lookup
        /// of that principal fails.
        ///
        /// # Panics
        /// Panics if the internal `RwLock` is poisoned.
        pub fn fail_tabular_checks_for_user(&self, user: &UserOrRole) {
            self.failing_tabular_subjects
                .write()
                .unwrap()
                .insert(format!("{user:?}"));
        }

        /// Records a tabular batch, then fails it if any check is for a principal
        /// set by [`Self::fail_tabular_checks_for_user`].
        fn record_tabular_checks(
            &self,
            metadata: &RequestMetadata,
            checks: Vec<RecordedTabularCheck>,
        ) -> Result<(), IsAllowedActionError> {
            let actor_identity = metadata.actor().to_user_or_role();
            let failing = self.failing_tabular_subjects.read().unwrap();
            let fails = checks.iter().any(|check| {
                check
                    .user
                    .as_ref()
                    .or(actor_identity.as_ref())
                    .is_some_and(|subject| failing.contains(&format!("{subject:?}")))
            });
            self.tabular_checks.lock().unwrap().push(checks);
            if fails {
                return Err(
                    AuthorizationBackendUnavailable::new(InjectedTabularCheckFailure).into(),
                );
            }
            Ok(())
        }

        /// One entry per assume-role check, in call order: the admission roles on
        /// the request it decided, sorted. `None` when the request carried none.
        ///
        /// # Panics
        /// Panics if the internal `Mutex` is poisoned.
        #[must_use]
        pub fn assume_role_checks(&self) -> Vec<Option<Vec<String>>> {
            self.assume_role_checks.lock().unwrap().clone()
        }

        /// Report `providers` as provider-managed, so a test can exercise the
        /// non-empty deny-set that no OSS authorizer produces on its own.
        #[must_use]
        pub fn with_managed_role_providers(
            mut self,
            providers: impl IntoIterator<Item = RoleProviderId>,
        ) -> Self {
            self.managed_role_providers = providers.into_iter().collect();
            self
        }

        /// Report `providers` from [`Authorizer::api_role_providers`].
        #[must_use]
        pub fn with_api_role_providers(mut self, providers: ApiRoleProviders) -> Self {
            self.api_role_providers = providers;
            self
        }

        /// Answer the project listing with `Unsupported`, so the handler asks about
        /// each project.
        #[must_use]
        pub fn with_unsupported_project_listing(mut self) -> Self {
            self.unsupported_project_listing = true;
            self
        }

        /// Make the `create_role` hook fail with a 409 of type `error_type`.
        #[must_use]
        pub fn with_create_role_rejection(mut self, error_type: &'static str) -> Self {
            self.create_role_rejection = Some(error_type);
            self
        }

        /// Make the `create_table` hook fail with a 409 of type `error_type`.
        #[must_use]
        pub fn with_create_table_rejection(mut self, error_type: &'static str) -> Self {
            self.create_table_rejection = Some(error_type);
            self
        }

        /// Act as the source of truth for grants, with a store that holds none, so a
        /// test can exercise the paths an authorizer like OpenFGA takes.
        #[must_use]
        pub fn with_own_grant_store(mut self) -> Self {
            self.own_grant_store = true;
            self
        }

        /// Give this authorizer authority over `ops` and nothing else, so a test can tell
        /// a grant-authority question apart from a revoke one.
        #[must_use]
        pub fn with_grant_authority(mut self, ops: &'static [GrantOp]) -> Self {
            self.grant_ops = ops;
            self
        }

        /// Make creation confer privileges as catalog grant rows, per resource type.
        /// A type absent from `privileges` confers nothing.
        #[must_use]
        pub fn with_bootstrap_grants(
            mut self,
            privileges: &'static [(ResourceType, &'static [&'static str])],
        ) -> Self {
            self.bootstrap = privileges;
            self
        }

        /// Await `hook` in every server, project, warehouse, namespace and tabular check,
        /// so a test can stand in for an authorizer that reads the catalog while deciding.
        #[must_use]
        pub fn with_check_hook(
            mut self,
            hook: impl Fn() -> futures::future::BoxFuture<'static, ()> + Send + Sync + 'static,
        ) -> Self {
            self.check_hook = Some(CheckHook(Arc::new(hook)));
            self
        }

        async fn run_check_hook(&self) {
            if let Some(CheckHook(hook)) = &self.check_hook {
                hook().await;
            }
        }

        fn check_available(&self, object: &str) -> bool {
            !self.hidden.read().unwrap().contains(object)
        }

        fn check_available_for_user(&self, object: &str, user: Option<&UserOrRole>) -> bool {
            // Check global hidden set first
            if !self.check_available(object) {
                return false;
            }
            // Then check per-user hidden set
            if let Some(user) = user {
                let user_key = format!("{user:?}");
                let per_user = self.hidden_for_user.read().unwrap();
                if let Some(user_hidden) = per_user.get(&user_key) {
                    return !user_hidden.contains(object);
                }
            }
            true
        }

        /// # Panics
        /// Panics if the internal `RwLock` is poisoned.
        pub fn hide(&self, object: &str) {
            self.hidden.write().unwrap().insert(object.to_string());
        }

        /// Undoes [`Self::hide`] for `object`.
        ///
        /// # Panics
        /// Panics if the internal `RwLock` is poisoned.
        pub fn unhide(&self, object: &str) {
            self.hidden.write().unwrap().remove(object);
        }

        /// Denies every warehouse, namespace, table, view and generic-table check on an
        /// object that carries the tag `name`, or whose warehouse or namespaces carry it.
        /// From then on the authorizer decides on tags.
        ///
        /// # Panics
        /// Panics if the internal `RwLock` is poisoned.
        pub fn deny_when_tag(&self, name: &str) {
            *self.deny_when_tag.write().unwrap() = Some(name.to_string());
        }

        /// For each check, given as the objects it is decided on, whether the tag of
        /// [`Self::deny_when_tag`] is on one of them.
        fn denied_by_tags(
            &self,
            tags: &TagsOfRequestedObjects,
            checks: impl IntoIterator<Item = Vec<TagTarget>>,
        ) -> Result<Vec<bool>, IsAllowedActionError> {
            let deny = self.deny_when_tag.read().unwrap().clone();
            checks
                .into_iter()
                .map(|targets| {
                    let Some(name) = &deny else {
                        return Ok(false);
                    };
                    for target in targets {
                        let rows = tags.direct_tags(target)?;
                        if rows.iter().any(|row| &row.definition_name == name) {
                            return Ok(true);
                        }
                    }
                    Ok(false)
                })
                .collect()
        }

        /// The factor of a decision that the tag of [`Self::deny_when_tag`] refused.
        #[must_use]
        pub fn tag_denial_factor() -> DeterminingFactor {
            DeterminingFactor::Policy {
                policy_id: "deny-when-tag".to_string(),
                name: None,
                effect: PolicyEffect::Forbid,
                source: None,
            }
        }

        /// `allowed`, with every check that `denied` names refused by
        /// [`Self::tag_denial_factor`].
        fn unless_denied(allowed: Vec<bool>, denied: Vec<bool>) -> Vec<AuthorizationDecision> {
            allowed
                .into_iter()
                .zip(denied)
                .map(|(allowed, denied)| {
                    if denied {
                        AuthorizationDecision::new(false, vec![Self::tag_denial_factor()])
                    } else {
                        AuthorizationDecision::from(allowed)
                    }
                })
                .collect()
        }

        /// Hide an object for a specific user only. Other users can still see it.
        ///
        /// # Panics
        /// Panics if the internal `RwLock` is poisoned.
        pub fn hide_for_user(&self, user: &UserOrRole, object: &str) {
            let user_key = format!("{user:?}");
            self.hidden_for_user
                .write()
                .unwrap()
                .entry(user_key)
                .or_default()
                .insert(object.to_string());
        }

        fn action_is_blocked(&self, action: &str) -> bool {
            let blocked = self.blocked_actions.read().unwrap();
            // Exact match or prefix match (e.g. "namespace:CreateTable" matches
            // "namespace:CreateTable { name: Some(...), ... }").
            blocked.contains(action)
                || blocked.iter().any(|b| action.starts_with(b.as_str()))
                || self.blocked_actions_exact.read().unwrap().contains(action)
        }

        /// Whether the caller may know what another principal may do on objects of `kind`: no
        /// if `{kind}:ReadGrants` is blocked.
        fn may_inspect_permissions(&self, kind: &str) -> bool {
            !self.action_is_blocked(&format!("{kind}:ReadGrants"))
        }

        /// The name of the action that blocks `question`, for [`Self::block_action`].
        fn blocked_by<A: std::fmt::Debug>(question: &AuthorizerQuestion<A>) -> String {
            match question {
                AuthorizerQuestion::InspectPermissions => "ReadGrants".to_string(),
                AuthorizerQuestion::Action(action) => format!("{action:?}"),
            }
        }

        /// # Panics
        /// Panics if the internal `RwLock` is poisoned.
        pub fn block_action(&self, object: &str) {
            self.blocked_actions
                .write()
                .unwrap()
                .insert(object.to_string());
        }

        /// Lifts a block set with [`Self::block_action`].
        ///
        /// # Panics
        /// Panics if the internal `RwLock` is poisoned.
        pub fn unblock_action(&self, object: &str) {
            self.blocked_actions.write().unwrap().remove(object);
        }

        /// Blocks only the action whose key is exactly `object`. [`Self::block_action`]
        /// matches by prefix, so `warehouse:UpdateStorage` there also blocks
        /// `warehouse:UpdateStorageCredential`.
        ///
        /// # Panics
        /// Panics if the internal `RwLock` is poisoned.
        pub fn block_action_exact(&self, object: &str) {
            self.blocked_actions_exact
                .write()
                .unwrap()
                .insert(object.to_string());
        }

        /// Blocks every table commit that is not a data commit, as a data-only grant does; see
        /// [`CatalogTableAction::is_data_commit`].
        ///
        /// # Panics
        /// Panics if the internal `RwLock` is poisoned.
        pub fn block_structural_commits(&self) {
            self.block_action(Self::STRUCTURAL_COMMIT);
        }

        /// Blocks `can_list_everything` action on every object it is defined for.
        ///
        /// This is helpful for tests that hide a subset of objects, e.g. *some* but not all
        /// tables. `can_list_everything` may work against that when it triggers short check paths
        /// that skip checking individual permissions.
        ///
        /// # Panics
        /// Panics if the internal `RwLock` is poisoned.
        pub fn block_can_list_everything(&self) {
            self.block_action(
                format!("namespace:{:?}", CatalogNamespaceAction::ListEverything).as_str(),
            );
            self.block_action(
                format!("warehouse:{:?}", CatalogWarehouseAction::ListEverything).as_str(),
            );
        }
    }

    #[async_trait::async_trait]
    impl HealthExt for HidingAuthorizer {
        async fn health(&self) -> Vec<Health> {
            vec![]
        }
        async fn update_health(&self) {
            // Do nothing
        }
    }

    #[async_trait::async_trait]
    impl Authorizer for HidingAuthorizer {
        type ServerAction = CatalogServerAction;
        type ProjectAction = CatalogProjectAction;
        type WarehouseAction = CatalogWarehouseAction;
        type NamespaceAction = CatalogNamespaceAction;
        type TableAction = CatalogTableAction;
        type ViewAction = CatalogViewAction;
        type GenericTableAction = CatalogGenericTableAction;
        type UserAction = CatalogUserAction;
        type RoleAction = CatalogRoleAction;
        type TagAction = CatalogTagAction;

        fn needs_tags_for_decisions(&self) -> bool {
            self.deny_when_tag.read().unwrap().is_some()
        }

        fn implementation_name() -> &'static str {
            "test-hiding-authorizer"
        }

        fn server_id(&self) -> ServerId {
            self.server_id
        }

        fn managed_role_provider_ids(&self) -> &HashSet<RoleProviderId> {
            &self.managed_role_providers
        }

        fn api_role_providers(&self) -> ApiRoleProviders {
            self.api_role_providers
        }

        fn grants(&self) -> Option<&dyn ManagesGrants> {
            self.own_grant_store.then_some(self as &dyn ManagesGrants)
        }

        fn bootstrap_grants(&self, resource_type: ResourceType) -> &[&str] {
            self.bootstrap
                .iter()
                .find(|(declared_for, _)| *declared_for == resource_type)
                .map_or(&[], |(_, privileges)| *privileges)
        }

        async fn are_allowed_grants_impl(
            &self,
            _metadata: &RequestMetadata,
            _for_user: Option<&UserOrRole>,
            target: &GrantTarget<'_>,
            questions: &[AuthorizerQuestion<GrantAuthorityCheck<'_>>],
            _tags: &TagsOfRequestedObjects,
        ) -> std::result::Result<Vec<AuthorizationDecision>, IsAllowedActionError> {
            let level = match target.resource_type() {
                ResourceType::Server => "server",
                ResourceType::Project => "project",
                ResourceType::Warehouse => "warehouse",
                ResourceType::Namespace => "namespace",
                ResourceType::Table => "table",
                ResourceType::View => "view",
                ResourceType::GenericTable => "generic_table",
                ResourceType::Tag => "tag",
            };
            // Authority per direction, so a test can hold revoke authority alone and
            // watch the grant side of a diff be refused.
            Ok(questions
                .iter()
                .map(|question| {
                    AuthorizationDecision::from(match question {
                        AuthorizerQuestion::InspectPermissions => {
                            self.may_inspect_permissions(level)
                        }
                        AuthorizerQuestion::Action(check) => self.grant_ops.contains(&check.op),
                    })
                })
                .collect())
        }

        #[cfg(feature = "open-api")]
        fn api_doc() -> utoipa::openapi::OpenApi {
            AllowAllAuthorizer::api_doc()
        }

        fn new_router<C: CatalogStore, S: SecretStore>(
            &self,
        ) -> Router<ApiContext<State<Self, C, S>>> {
            Router::new()
        }

        async fn check_assume_role_impl(
            &self,
            _principal: &UserId,
            _assumed_role: &Role,
            request_metadata: &RequestMetadata,
        ) -> Result<AuthorizationDecision, AuthzBackendErrorOrBadRequest> {
            let admission_roles = request_metadata.admission_roles().map(|roles| {
                let mut roles: Vec<String> = roles.iter().map(ToString::to_string).collect();
                roles.sort();
                roles
            });
            self.assume_role_checks
                .lock()
                .unwrap()
                .push(admission_roles);
            Ok(AuthorizationDecision::allow())
        }

        /// Refused when `server:Bootstrap` is blocked.
        async fn can_bootstrap(&self, _metadata: &RequestMetadata) -> Result<()> {
            if self.action_is_blocked("server:Bootstrap") {
                return Err(iceberg_ext::catalog::rest::ErrorModel::forbidden(
                    "The caller may not bootstrap the catalog",
                    "BootstrapForbidden",
                    None,
                )
                .into());
            }
            Ok(())
        }

        async fn bootstrap(&self, _metadata: &RequestMetadata, _is_operator: bool) -> Result<()> {
            Ok(())
        }

        async fn list_projects_impl(
            &self,
            _metadata: &RequestMetadata,
        ) -> Result<ListProjectsResponse, AuthzBackendErrorOrBadRequest> {
            Ok(if self.unsupported_project_listing {
                ListProjectsResponse::Unsupported
            } else {
                ListProjectsResponse::All
            })
        }

        async fn can_search_users_impl(
            &self,
            _metadata: &RequestMetadata,
        ) -> Result<bool, AuthzBackendErrorOrBadRequest> {
            Ok(true)
        }

        async fn are_allowed_user_actions_impl(
            &self,
            _metadata: &RequestMetadata,
            _for_user: Option<&UserOrRole>,
            users_with_actions: &[(&UserId, AuthorizerQuestion<Self::UserAction>)],
        ) -> Result<Vec<AuthorizationDecision>, IsAllowedActionError> {
            Ok(vec![
                AuthorizationDecision::allow();
                users_with_actions.len()
            ])
        }

        async fn are_allowed_role_actions_impl(
            &self,
            _metadata: &RequestMetadata,
            _for_user: Option<&UserOrRole>,
            roles_with_actions: &[(&Role, AuthorizerQuestion<Self::RoleAction>)],
        ) -> Result<Vec<AuthorizationDecision>, IsAllowedActionError> {
            let results: Vec<bool> = roles_with_actions
                .iter()
                .map(|(role, question)| {
                    let AuthorizerQuestion::Action(action) = question else {
                        return self.may_inspect_permissions("role");
                    };
                    if self.action_is_blocked(format!("role:{action:?}").as_str()) {
                        return false;
                    }
                    self.check_available(format!("role:{}", role.id).as_str())
                })
                .collect();
            Ok(results
                .into_iter()
                .map(AuthorizationDecision::from)
                .collect())
        }

        async fn are_allowed_tag_actions_impl(
            &self,
            _metadata: &RequestMetadata,
            _for_user: Option<&UserOrRole>,
            tags_with_actions: &[(&TagDefinition, AuthorizerQuestion<Self::TagAction>)],
        ) -> Result<Vec<AuthorizationDecision>, IsAllowedActionError> {
            let results: Vec<bool> = tags_with_actions
                .iter()
                .map(|(tag, question)| {
                    let AuthorizerQuestion::Action(action) = question else {
                        return self.may_inspect_permissions("tag");
                    };
                    if self.action_is_blocked(format!("tag:{action:?}").as_str()) {
                        return false;
                    }
                    self.check_available(format!("tag:{}", tag.tag_definition_id).as_str())
                })
                .collect();
            Ok(results
                .into_iter()
                .map(AuthorizationDecision::from)
                .collect())
        }

        async fn are_allowed_server_actions_impl(
            &self,
            _metadata: &RequestMetadata,
            _for_user: Option<&UserOrRole>,
            actions: &[AuthorizerQuestion<Self::ServerAction>],
        ) -> Result<Vec<AuthorizationDecision>, IsAllowedActionError> {
            self.run_check_hook().await;
            // The server itself is never hidden, so only `block_action` applies here.
            Ok(actions
                .iter()
                .map(|question| {
                    let blocked_by = format!("server:{}", Self::blocked_by(question));
                    AuthorizationDecision::from(!self.action_is_blocked(&blocked_by))
                })
                .collect())
        }

        async fn are_allowed_project_actions_impl(
            &self,
            _metadata: &RequestMetadata,
            _for_user: Option<&UserOrRole>,
            projects_with_actions: &[(&ArcProjectId, AuthorizerQuestion<Self::ProjectAction>)],
        ) -> Result<Vec<AuthorizationDecision>, IsAllowedActionError> {
            self.run_check_hook().await;
            let results: Vec<bool> = projects_with_actions
                .iter()
                .map(|(project_id, question)| {
                    let AuthorizerQuestion::Action(action) = question else {
                        return self.may_inspect_permissions("project");
                    };
                    if self.action_is_blocked(format!("project:{action:?}").as_str()) {
                        return false;
                    }
                    self.check_available(format!("project:{project_id}").as_str())
                })
                .collect();
            Ok(results
                .into_iter()
                .map(AuthorizationDecision::from)
                .collect())
        }

        async fn are_allowed_warehouse_actions_impl(
            &self,
            metadata: &RequestMetadata,
            for_user: Option<&UserOrRole>,
            warehouses_with_actions: &[(
                &ResolvedWarehouse,
                AuthorizerQuestion<Self::WarehouseAction>,
            )],
            tags: &TagsOfRequestedObjects,
        ) -> Result<Vec<AuthorizationDecision>, IsAllowedActionError> {
            self.run_check_hook().await;
            // `None` means the caller, whose per-user hiding still applies.
            let subject = for_user
                .cloned()
                .or_else(|| metadata.actor().to_user_or_role());
            let results: Vec<bool> = warehouses_with_actions
                .iter()
                .map(|(warehouse, question)| {
                    let AuthorizerQuestion::Action(action) = question else {
                        return self.may_inspect_permissions("warehouse");
                    };
                    if self.action_is_blocked(format!("warehouse:{action:?}").as_str()) {
                        return false;
                    }
                    let warehouse_id = warehouse.warehouse_id;
                    let object = format!("warehouse:{warehouse_id}");
                    self.check_available_for_user(&object, subject.as_ref())
                })
                .collect();
            let denied = self.denied_by_tags(
                tags,
                warehouses_with_actions
                    .iter()
                    .map(|(warehouse, question)| match question {
                        AuthorizerQuestion::InspectPermissions => Vec::new(),
                        AuthorizerQuestion::Action(_) => {
                            vec![TagTarget::Warehouse(warehouse.warehouse_id)]
                        }
                    }),
            )?;
            let decisions = Self::unless_denied(results, denied);
            Ok(self.with_policies(
                decisions,
                warehouses_with_actions.iter().map(|(warehouse, question)| {
                    (
                        format!("warehouse:{}", warehouse.warehouse_id),
                        Self::blocked_by(question),
                    )
                }),
            ))
        }

        async fn are_allowed_namespace_actions_impl(
            &self,
            metadata: &RequestMetadata,
            for_user: Option<&UserOrRole>,
            warehouse: &ResolvedWarehouse,
            parent_namespaces: &HashMap<NamespaceId, NamespaceWithParent>,
            actions: &[(
                &impl AuthZNamespaceInfo,
                AuthorizerQuestion<Self::NamespaceAction>,
            )],
            tags: &TagsOfRequestedObjects,
        ) -> Result<Vec<AuthorizationDecision>, IsAllowedActionError> {
            self.run_check_hook().await;
            // `None` means the caller, whose per-user hiding still applies.
            let subject = for_user
                .cloned()
                .or_else(|| metadata.actor().to_user_or_role());
            let results: Vec<bool> = actions
                .iter()
                .map(|(namespace, question)| {
                    let AuthorizerQuestion::Action(action) = question else {
                        return self.may_inspect_permissions("namespace");
                    };
                    if self.action_is_blocked(format!("namespace:{action:?}").as_str()) {
                        return false;
                    }
                    let namespace_id = namespace.namespace().namespace_id;
                    let object = format!("namespace:{namespace_id}");
                    self.check_available_for_user(&object, subject.as_ref())
                })
                .collect();
            let denied = self.denied_by_tags(
                tags,
                actions.iter().map(|(namespace, question)| match question {
                    AuthorizerQuestion::InspectPermissions => Vec::new(),
                    AuthorizerQuestion::Action(_) => {
                        namespace_tag_targets(warehouse.warehouse_id, *namespace, parent_namespaces)
                    }
                }),
            )?;
            let decisions = Self::unless_denied(results, denied);
            Ok(self.with_policies(
                decisions,
                actions.iter().map(|(namespace, question)| {
                    (
                        format!("namespace:{}", namespace.namespace().namespace_id),
                        Self::blocked_by(question),
                    )
                }),
            ))
        }

        async fn are_allowed_table_actions_impl(
            &self,
            metadata: &RequestMetadata,
            principal: &ActingPrincipal,
            warehouse: &ResolvedWarehouse,
            parent_namespaces: &HashMap<NamespaceId, NamespaceWithParent>,
            actions: &[(
                &NamespaceWithParent,
                ActionOnTable<'_, impl AuthZTableInfo, AuthorizerQuestion<Self::TableAction>>,
            )],
            tags: &TagsOfRequestedObjects,
        ) -> Result<Vec<AuthorizationDecision>, IsAllowedActionError> {
            self.run_check_hook().await;
            self.record_tabular_checks(
                metadata,
                actions
                    .iter()
                    .filter_map(|(_, action)| {
                        let AuthorizerQuestion::Action(asked) = &action.action else {
                            return None;
                        };
                        Some(RecordedTabularCheck {
                            object: format!(
                                "table:{}/{}",
                                action.info.warehouse_id(),
                                action.info.table_id()
                            ),
                            action: format!("{asked:?}"),
                            user: principal.user().cloned(),
                            is_delegated_execution: principal.is_delegated_execution(),
                            consistency: principal.consistency(),
                        })
                    })
                    .collect(),
            )?;
            if self
                .failing_table_checks
                .load(std::sync::atomic::Ordering::Relaxed)
            {
                return Err(
                    AuthorizationBackendUnavailable::new(InjectedTabularCheckFailure).into(),
                );
            }
            // No user means "acting as self" (subject = actor), so per-user hiding for the
            // actor must still apply.
            let actor_identity = metadata.actor().to_user_or_role();
            let subject = principal.user().or(actor_identity.as_ref());
            let denying_property = self.deny_when_table_property.read().unwrap().clone();
            let results: Vec<bool> = actions
                .iter()
                .map(|(_parent_namespace, action)| {
                    let AuthorizerQuestion::Action(table_action) = &action.action else {
                        return self.may_inspect_permissions("table");
                    };
                    if self.action_is_blocked(format!("table:{table_action:?}").as_str())
                        || (matches!(table_action, CatalogTableAction::Commit { .. })
                            && !table_action.is_data_commit()
                            && self.action_is_blocked(Self::STRUCTURAL_COMMIT))
                        || denying_property
                            .as_ref()
                            .is_some_and(|key| action.info.properties().contains_key(key))
                    {
                        return false;
                    }
                    let table_id = action.info.table_id();
                    let warehouse_id = action.info.warehouse_id();
                    let object = format!("table:{warehouse_id}/{table_id}");
                    self.check_available_for_user(&object, subject)
                })
                .collect();
            let denied = self.denied_by_tags(
                tags,
                actions.iter().map(|(namespace, action)| {
                    if matches!(action.action, AuthorizerQuestion::InspectPermissions) {
                        return Vec::new();
                    }
                    let tabular_id = TabularId::Table(action.info.table_id());
                    tabular_tag_targets(
                        warehouse.warehouse_id,
                        *namespace,
                        parent_namespaces,
                        tabular_id,
                    )
                }),
            )?;
            let decisions = Self::unless_denied(results, denied);
            Ok(self.with_policies(
                decisions,
                actions.iter().map(|(_, action)| {
                    (
                        format!(
                            "table:{}/{}",
                            action.info.warehouse_id(),
                            action.info.table_id()
                        ),
                        Self::blocked_by(&action.action),
                    )
                }),
            ))
        }

        async fn are_allowed_view_actions_impl(
            &self,
            metadata: &RequestMetadata,
            principal: &ActingPrincipal,
            warehouse: &ResolvedWarehouse,
            parent_namespaces: &HashMap<NamespaceId, NamespaceWithParent>,
            actions: &[(
                &NamespaceWithParent,
                ActionOnView<'_, impl AuthZViewInfo, AuthorizerQuestion<Self::ViewAction>>,
            )],
            tags: &TagsOfRequestedObjects,
        ) -> Result<Vec<AuthorizationDecision>, IsAllowedActionError> {
            self.run_check_hook().await;
            self.record_tabular_checks(
                metadata,
                actions
                    .iter()
                    .filter_map(|(_, action)| {
                        let AuthorizerQuestion::Action(asked) = &action.action else {
                            return None;
                        };
                        Some(RecordedTabularCheck {
                            object: format!(
                                "view:{}/{}",
                                action.info.warehouse_id(),
                                action.info.view_id()
                            ),
                            action: format!("{asked:?}"),
                            user: principal.user().cloned(),
                            is_delegated_execution: principal.is_delegated_execution(),
                            consistency: principal.consistency(),
                        })
                    })
                    .collect(),
            )?;
            // See the table impl above for why we fall back to the actor.
            let actor_identity = metadata.actor().to_user_or_role();
            let subject = principal.user().or(actor_identity.as_ref());
            let results: Vec<bool> = actions
                .iter()
                .map(|(_parent_namespace, action)| {
                    let AuthorizerQuestion::Action(asked) = &action.action else {
                        return self.may_inspect_permissions("view");
                    };
                    if self.action_is_blocked(&format!("view:{asked:?}")) {
                        return false;
                    }
                    let view_id = action.info.view_id();
                    let warehouse_id = action.info.warehouse_id();
                    let object = format!("view:{warehouse_id}/{view_id}");
                    self.check_available_for_user(&object, subject)
                })
                .collect();
            let denied = self.denied_by_tags(
                tags,
                actions.iter().map(|(namespace, action)| {
                    if matches!(action.action, AuthorizerQuestion::InspectPermissions) {
                        return Vec::new();
                    }
                    let tabular_id = TabularId::View(action.info.view_id());
                    tabular_tag_targets(
                        warehouse.warehouse_id,
                        *namespace,
                        parent_namespaces,
                        tabular_id,
                    )
                }),
            )?;
            let decisions = Self::unless_denied(results, denied);
            Ok(self.with_policies(
                decisions,
                actions.iter().map(|(_, action)| {
                    (
                        format!(
                            "view:{}/{}",
                            action.info.warehouse_id(),
                            action.info.view_id()
                        ),
                        Self::blocked_by(&action.action),
                    )
                }),
            ))
        }

        async fn are_allowed_generic_table_actions_impl(
            &self,
            metadata: &RequestMetadata,
            principal: &ActingPrincipal,
            warehouse: &ResolvedWarehouse,
            parent_namespaces: &HashMap<NamespaceId, NamespaceWithParent>,
            actions: &[(
                &NamespaceWithParent,
                ActionOnGenericTable<
                    '_,
                    impl AuthZGenericTableInfo,
                    AuthorizerQuestion<Self::GenericTableAction>,
                >,
            )],
            tags: &TagsOfRequestedObjects,
        ) -> Result<Vec<AuthorizationDecision>, IsAllowedActionError> {
            self.run_check_hook().await;
            self.record_tabular_checks(
                metadata,
                actions
                    .iter()
                    .filter_map(|(_, action)| {
                        let AuthorizerQuestion::Action(asked) = &action.action else {
                            return None;
                        };
                        Some(RecordedTabularCheck {
                            object: format!(
                                "generic_table:{}/{}",
                                action.info.warehouse_id(),
                                action.info.generic_table_id()
                            ),
                            action: format!("{asked:?}"),
                            user: principal.user().cloned(),
                            is_delegated_execution: principal.is_delegated_execution(),
                            consistency: principal.consistency(),
                        })
                    })
                    .collect(),
            )?;
            // See the table impl above for why we fall back to the actor.
            let actor_identity = metadata.actor().to_user_or_role();
            let subject = principal.user().or(actor_identity.as_ref());
            let results: Vec<bool> = actions
                .iter()
                .map(|(_parent_namespace, action)| {
                    let AuthorizerQuestion::Action(asked) = &action.action else {
                        return self.may_inspect_permissions("generic_table");
                    };
                    if self.action_is_blocked(&format!("generic_table:{asked:?}")) {
                        return false;
                    }
                    let gt_id = action.info.generic_table_id();
                    let warehouse_id = action.info.warehouse_id();
                    let object = format!("generic_table:{warehouse_id}/{gt_id}");
                    self.check_available_for_user(&object, subject)
                })
                .collect();
            let denied = self.denied_by_tags(
                tags,
                actions.iter().map(|(namespace, action)| {
                    if matches!(action.action, AuthorizerQuestion::InspectPermissions) {
                        return Vec::new();
                    }
                    let tabular_id = TabularId::GenericTable(action.info.generic_table_id());
                    tabular_tag_targets(
                        warehouse.warehouse_id,
                        *namespace,
                        parent_namespaces,
                        tabular_id,
                    )
                }),
            )?;
            let decisions = Self::unless_denied(results, denied);
            Ok(self.with_policies(
                decisions,
                actions.iter().map(|(_, action)| {
                    (
                        format!(
                            "generic_table:{}/{}",
                            action.info.warehouse_id(),
                            action.info.generic_table_id()
                        ),
                        Self::blocked_by(&action.action),
                    )
                }),
            ))
        }

        async fn delete_user(&self, _metadata: &RequestMetadata, _user_id: UserId) -> Result<()> {
            Ok(())
        }

        async fn create_role(
            &self,
            _metadata: &RequestMetadata,
            _role_id: RoleId,
            _parent_project_id: ArcProjectId,
        ) -> Result<()> {
            match self.create_role_rejection {
                Some(error_type) => Err(iceberg_ext::catalog::rest::ErrorModel::conflict(
                    "Rejected by the test authorizer",
                    error_type,
                    None,
                )
                .into()),
                None => Ok(()),
            }
        }

        async fn delete_role(&self, _metadata: &RequestMetadata, _role_id: RoleId) -> Result<()> {
            Ok(())
        }

        async fn create_tag(
            &self,
            _metadata: &RequestMetadata,
            _tag_definition_id: TagDefinitionId,
            _parent_project_id: ArcProjectId,
        ) -> Result<()> {
            Ok(())
        }

        async fn delete_tag(
            &self,
            _metadata: &RequestMetadata,
            _tag_definition_id: TagDefinitionId,
        ) -> Result<()> {
            Ok(())
        }

        async fn create_project(
            &self,
            _metadata: &RequestMetadata,
            _project_id: &ProjectId,
        ) -> Result<()> {
            Ok(())
        }

        async fn delete_project(
            &self,
            _metadata: &RequestMetadata,
            _project_id: &ProjectId,
        ) -> Result<()> {
            Ok(())
        }

        async fn create_warehouse(
            &self,
            _metadata: &RequestMetadata,
            _warehouse_id: WarehouseId,
            _parent_project_id: &ProjectId,
        ) -> Result<()> {
            Ok(())
        }

        async fn delete_warehouse(
            &self,
            _metadata: &RequestMetadata,
            _warehouse_id: WarehouseId,
        ) -> Result<()> {
            Ok(())
        }

        async fn create_namespace(
            &self,
            _metadata: &RequestMetadata,
            _namespace_id: NamespaceId,
            _parent: NamespaceParent,
        ) -> Result<()> {
            Ok(())
        }

        async fn delete_namespace(
            &self,
            _metadata: &RequestMetadata,
            _namespace_id: NamespaceId,
        ) -> Result<()> {
            Ok(())
        }

        async fn create_table(
            &self,
            _metadata: &RequestMetadata,
            _warehouse_id: WarehouseId,
            table_id: TableId,
            _parent: NamespaceId,
        ) -> Result<()> {
            self.table_hooks
                .lock()
                .unwrap()
                .push(TableHook::Created(table_id));
            match self.create_table_rejection {
                Some(error_type) => Err(iceberg_ext::catalog::rest::ErrorModel::conflict(
                    "Rejected by the test authorizer",
                    error_type,
                    None,
                )
                .into()),
                None => Ok(()),
            }
        }

        async fn delete_table(&self, _warehouse_id: WarehouseId, table_id: TableId) -> Result<()> {
            self.table_hooks
                .lock()
                .unwrap()
                .push(TableHook::Deleted(table_id));
            Ok(())
        }

        async fn create_view(
            &self,
            _metadata: &RequestMetadata,
            _warehouse_id: WarehouseId,
            _view_id: ViewId,
            _parent: NamespaceId,
        ) -> Result<()> {
            Ok(())
        }

        async fn delete_view(&self, _warehouse_id: WarehouseId, _view_id: ViewId) -> Result<()> {
            Ok(())
        }
    }

    macro_rules! test_block_action {
        ($entity:ident, $action:expr, $($check_arguments:expr),+) => {
            paste! {
                #[tokio::test]
                async fn [<test_block_ $entity _action>]() {
                    let authz = HidingAuthorizer::new();

                    // Nothing is hidden, so the action is allowed.
                    assert!(authz
                        .[<is_allowed_ $entity _action>](
                            &DecidingRequest::unrecorded(&RequestMetadata::new_unauthenticated()),
                            None,
                            $($check_arguments),+,
                            $action
                        )
                        .await
                        .unwrap()
                        .into_inner());

                    // Generates "namespace:can_list_everything" for macro invoked with
                    // (namespace, CatalogNamespaceAction::CanListEverything)
                    authz.block_action(format!("{}:{:?}", stringify!($entity), $action).as_str());

                    // After blocking the action it must not be allowed anymore.
                    assert!(!authz
                        .[<is_allowed_ $entity _action>](
                            &DecidingRequest::unrecorded(&RequestMetadata::new_unauthenticated()),
                            None,
                            $($check_arguments),+,
                            $action
                        )
                        .await
                        .unwrap()
                        .into_inner());
                }
            }
        };
    }
    macro_rules! test_block_scope_action {
        ($entity:ident, $action:expr, $scope:expr) => {
            paste! {
                #[tokio::test]
                async fn [<test_block_ $entity _action>]() {
                    let authz = HidingAuthorizer::new();
                    let scope = $scope;
                    let allowed = || async {
                        let [allowed] = authz
                            .[<are_allowed_ $entity _actions_arr>](
                                &DecidingRequest::unrecorded(&RequestMetadata::new_unauthenticated()),
                                None,
                                &scope,
                                [$action],
                            )
                            .await
                            .unwrap()
                            .into_inner();
                        allowed
                    };

                    // Nothing is hidden, so the action is allowed.
                    assert!(allowed().await);

                    authz.block_action(format!("{}:{:?}", stringify!($entity), $action).as_str());

                    // After blocking the action it must not be allowed anymore.
                    assert!(!allowed().await);
                }
            }
        };
    }

    /// The scope of `tabular` in `namespace` and `warehouse`, named by name.
    #[cfg(test)]
    fn tabular_scope<T: BasicTabularInfo + Clone, I: From<TableIdent>>(
        warehouse: &ResolvedWarehouse,
        namespace: &NamespaceHierarchy,
        tabular: &T,
    ) -> TabularDecisionScope<T, I> {
        let requested = tabular.requested_tabular_ident().clone().into();
        TabularDecisionScope::new(
            Arc::new(warehouse.clone()),
            namespace.clone(),
            tabular.clone(),
            requested,
        )
    }

    test_block_action!(
        role,
        CatalogRoleAction::Delete { force: false },
        &Role::new_random()
    );
    test_block_action!(
        project,
        CatalogProjectAction::Rename,
        &Arc::new(ProjectId::new_random())
    );
    test_block_scope_action!(
        warehouse,
        CatalogWarehouseAction::CreateNamespace {
            name: None,
            properties: Arc::new(BTreeMap::new())
        },
        WarehouseDecisionScope::new(Arc::new(ResolvedWarehouse::new_random()))
    );
    test_block_scope_action!(namespace, CatalogNamespaceAction::ListViews, {
        let warehouse_id = WarehouseId::from(Uuid::nil());
        let namespace = NamespaceHierarchy::new_with_id(warehouse_id, NamespaceId::new_random());
        let requested = namespace.namespace_id().into();
        NamespaceDecisionScope::new(
            Arc::new(ResolvedWarehouse::new_with_id(warehouse_id)),
            namespace,
            requested,
        )
    });
    test_block_scope_action!(
        table,
        CatalogTableAction::Drop {
            force: false,
            purge: false,
        },
        tabular_scope(
            &ResolvedWarehouse::new_with_id(Uuid::nil().into()),
            &NamespaceHierarchy {
                namespace: NamespaceWithParent {
                    namespace: Arc::new(Namespace {
                        namespace_ident: NamespaceIdent::new("test".to_string()),
                        namespace_id: NamespaceId::new_random(),
                        warehouse_id: Uuid::nil().into(),
                        protected: false,
                        properties: None,
                        created_at: chrono::Utc::now(),
                        updated_at: Some(chrono::Utc::now()),
                        version: 0.into(),
                    }),
                    parent: None,
                    requested_ident: None,
                },
                parents: vec![]
            },
            &crate::service::TableInfo::new_random(Uuid::nil().into())
        )
    );
    test_block_scope_action!(
        view,
        CatalogViewAction::Drop {
            force: false,
            purge: false,
        },
        tabular_scope(
            &ResolvedWarehouse::new_with_id(Uuid::nil().into()),
            &NamespaceHierarchy {
                namespace: NamespaceWithParent {
                    namespace: Arc::new(Namespace {
                        namespace_ident: NamespaceIdent::new("test".to_string()),
                        namespace_id: NamespaceId::new_random(),
                        warehouse_id: Uuid::nil().into(),
                        protected: false,
                        properties: None,
                        created_at: chrono::Utc::now(),
                        updated_at: Some(chrono::Utc::now()),
                        version: 0.into(),
                    }),
                    parent: None,
                    requested_ident: None,
                },
                parents: vec![]
            },
            &crate::service::ViewInfo::new_random(Uuid::nil().into())
        )
    );

    test_block_scope_action!(
        generic_table,
        CatalogGenericTableAction::Drop {
            force: false,
            purge: false
        },
        tabular_scope(
            &ResolvedWarehouse::new_with_id(Uuid::nil().into()),
            &NamespaceHierarchy {
                namespace: NamespaceWithParent {
                    namespace: Arc::new(Namespace {
                        namespace_ident: NamespaceIdent::new("test".to_string()),
                        namespace_id: NamespaceId::new_random(),
                        warehouse_id: Uuid::nil().into(),
                        protected: false,
                        properties: None,
                        created_at: chrono::Utc::now(),
                        updated_at: Some(chrono::Utc::now()),
                        version: 0.into(),
                    }),
                    parent: None,
                    requested_ident: None,
                },
                parents: vec![]
            },
            &crate::service::GenericTabularInfo::new_random(Uuid::nil().into())
        )
    );

    /// Instance admins must bypass the configured authorizer entirely for
    /// control-plane actions, even when that authorizer would deny them.
    #[tokio::test]
    async fn test_instance_admin_bypasses_control_plane_actions() {
        let authz = HidingAuthorizer::new();
        // Block a control-plane role action. Without bypass, this returns false.
        authz.block_action(
            format!("role:{:?}", CatalogRoleAction::Delete { force: false }).as_str(),
        );

        let user = crate::service::UserId::try_from("oidc~admin").unwrap();
        let md = RequestMetadata::test_instance_admin(user);
        let role = Role::new_random();

        let allowed = authz
            .is_allowed_role_action(
                &DecidingRequest::unrecorded(&md),
                None,
                &role,
                CatalogRoleAction::Delete { force: false },
            )
            .await
            .unwrap()
            .into_inner();
        assert!(
            allowed,
            "instance admin should bypass blocked control-plane role action",
        );
    }

    /// Normal authenticated users must NOT bypass the authorizer.
    #[tokio::test]
    async fn test_regular_user_does_not_bypass() {
        let authz = HidingAuthorizer::new();
        authz.block_action(
            format!("role:{:?}", CatalogRoleAction::Delete { force: false }).as_str(),
        );

        let user = crate::service::UserId::try_from("oidc~regular").unwrap();
        let md = RequestMetadata::test_user(user);
        let role = Role::new_random();

        let allowed = authz
            .is_allowed_role_action(
                &DecidingRequest::unrecorded(&md),
                None,
                &role,
                CatalogRoleAction::Delete { force: false },
            )
            .await
            .unwrap()
            .into_inner();
        assert!(
            !allowed,
            "regular user must not bypass blocked control-plane role action",
        );
    }

    /// Instance admins must NOT bypass data-plane table actions — those checks
    /// still route through the configured authorizer.
    #[tokio::test]
    async fn test_instance_admin_does_not_bypass_data_plane_table_actions() {
        let authz = HidingAuthorizer::new();
        authz.block_action(format!("table:{:?}", CatalogTableAction::WriteData).as_str());
        authz.block_action(format!("table:{:?}", CatalogTableAction::ReadData).as_str());

        let user = crate::service::UserId::try_from("oidc~admin").unwrap();
        let md = RequestMetadata::test_instance_admin(user);

        let warehouse = ResolvedWarehouse::new_with_id(Uuid::nil().into());
        let hierarchy = NamespaceHierarchy {
            namespace: NamespaceWithParent {
                namespace: Arc::new(Namespace {
                    namespace_ident: NamespaceIdent::new("test".to_string()),
                    namespace_id: NamespaceId::new_random(),
                    warehouse_id: Uuid::nil().into(),
                    protected: false,
                    properties: None,
                    created_at: chrono::Utc::now(),
                    updated_at: Some(chrono::Utc::now()),
                    version: 0.into(),
                }),
                parent: None,
                requested_ident: None,
            },
            parents: vec![],
        };
        let table_info = crate::service::TableInfo::new_random(Uuid::nil().into());

        // WriteData is blocked → instance admin gets denied (data-plane is NOT bypassed).
        let [allowed] = authz
            .are_allowed_table_actions_arr(
                &DecidingRequest::unrecorded(&md),
                None,
                &tabular_scope(&warehouse, &hierarchy, &table_info),
                [CatalogTableAction::WriteData],
            )
            .await
            .unwrap()
            .into_inner();
        assert!(
            !allowed,
            "instance admin must not bypass blocked WriteData (data-plane)",
        );

        // ReadData same.
        let [allowed] = authz
            .are_allowed_table_actions_arr(
                &DecidingRequest::unrecorded(&md),
                None,
                &tabular_scope(&warehouse, &hierarchy, &table_info),
                [CatalogTableAction::ReadData],
            )
            .await
            .unwrap()
            .into_inner();
        assert!(
            !allowed,
            "instance admin must not bypass blocked ReadData (data-plane)",
        );

        // Drop (control-plane) — also block it, and verify instance admin STILL
        // bypasses it. This confirms that the bypass applies selectively within
        // a single batch.
        authz.block_action(
            format!(
                "table:{:?}",
                CatalogTableAction::Drop {
                    force: false,
                    purge: false,
                }
            )
            .as_str(),
        );
        let [allowed] = authz
            .are_allowed_table_actions_arr(
                &DecidingRequest::unrecorded(&md),
                None,
                &tabular_scope(&warehouse, &hierarchy, &table_info),
                [CatalogTableAction::Drop {
                    force: false,
                    purge: false,
                }],
            )
            .await
            .unwrap()
            .into_inner();
        assert!(
            allowed,
            "instance admin must bypass blocked Drop (control-plane)",
        );
    }

    /// Instance admins must NOT bypass `Select` on views — it's the data-plane
    /// analogue for views and must route through the configured authorizer.
    /// This closes the DEFINER referenced-by escalation: an instance admin
    /// can't enter a chain they wouldn't normally have `Select` access on.
    #[tokio::test]
    async fn test_instance_admin_does_not_bypass_data_plane_view_actions() {
        let authz = HidingAuthorizer::new();
        authz.block_action(format!("view:{:?}", CatalogViewAction::Select).as_str());

        let user = crate::service::UserId::try_from("oidc~admin").unwrap();
        let md = RequestMetadata::test_instance_admin(user);

        let warehouse = ResolvedWarehouse::new_with_id(Uuid::nil().into());
        let hierarchy = NamespaceHierarchy {
            namespace: NamespaceWithParent {
                namespace: Arc::new(Namespace {
                    namespace_ident: NamespaceIdent::new("test".to_string()),
                    namespace_id: NamespaceId::new_random(),
                    warehouse_id: Uuid::nil().into(),
                    protected: false,
                    properties: None,
                    created_at: chrono::Utc::now(),
                    updated_at: Some(chrono::Utc::now()),
                    version: 0.into(),
                }),
                parent: None,
                requested_ident: None,
            },
            parents: vec![],
        };
        let view_info = crate::service::ViewInfo::new_random(Uuid::nil().into());

        // Select is blocked → instance admin gets denied (data-plane is NOT bypassed).
        let [allowed] = authz
            .are_allowed_view_actions_arr(
                &DecidingRequest::unrecorded(&md),
                None,
                &tabular_scope(&warehouse, &hierarchy, &view_info),
                [CatalogViewAction::Select],
            )
            .await
            .unwrap()
            .into_inner();
        assert!(
            !allowed,
            "instance admin must not bypass blocked view Select (data-plane)",
        );

        // GetMetadata (control-plane) — also block it, and verify instance admin
        // STILL bypasses it.
        authz.block_action(format!("view:{:?}", CatalogViewAction::GetMetadata).as_str());
        let [allowed] = authz
            .are_allowed_view_actions_arr(
                &DecidingRequest::unrecorded(&md),
                None,
                &tabular_scope(&warehouse, &hierarchy, &view_info),
                [CatalogViewAction::GetMetadata],
            )
            .await
            .unwrap()
            .into_inner();
        assert!(
            allowed,
            "instance admin must bypass blocked view GetMetadata (control-plane)",
        );
    }

    /// Instance admins must NOT bypass data-plane generic-table actions —
    /// ReadData/WriteData still route through the configured authorizer, while
    /// control-plane actions like Drop are bypassed. Mirrors the table test.
    #[tokio::test]
    async fn test_instance_admin_does_not_bypass_data_plane_generic_table_actions() {
        let authz = HidingAuthorizer::new();
        authz.block_action(
            format!("generic_table:{:?}", CatalogGenericTableAction::WriteData).as_str(),
        );
        authz.block_action(
            format!("generic_table:{:?}", CatalogGenericTableAction::ReadData).as_str(),
        );

        let user = crate::service::UserId::try_from("oidc~admin").unwrap();
        let md = RequestMetadata::test_instance_admin(user);

        let warehouse = ResolvedWarehouse::new_with_id(Uuid::nil().into());
        let hierarchy = NamespaceHierarchy {
            namespace: NamespaceWithParent {
                namespace: Arc::new(Namespace {
                    namespace_ident: NamespaceIdent::new("test".to_string()),
                    namespace_id: NamespaceId::new_random(),
                    warehouse_id: Uuid::nil().into(),
                    protected: false,
                    properties: None,
                    created_at: chrono::Utc::now(),
                    updated_at: Some(chrono::Utc::now()),
                    version: 0.into(),
                }),
                parent: None,
                requested_ident: None,
            },
            parents: vec![],
        };
        let gt_info = crate::service::GenericTabularInfo::new_random(Uuid::nil().into());

        // WriteData is blocked → instance admin gets denied (data-plane is NOT bypassed).
        let [allowed] = authz
            .are_allowed_generic_table_actions_arr(
                &DecidingRequest::unrecorded(&md),
                None,
                &tabular_scope(&warehouse, &hierarchy, &gt_info),
                [CatalogGenericTableAction::WriteData],
            )
            .await
            .unwrap()
            .into_inner();
        assert!(
            !allowed,
            "instance admin must not bypass blocked generic-table WriteData (data-plane)",
        );

        // ReadData same.
        let [allowed] = authz
            .are_allowed_generic_table_actions_arr(
                &DecidingRequest::unrecorded(&md),
                None,
                &tabular_scope(&warehouse, &hierarchy, &gt_info),
                [CatalogGenericTableAction::ReadData],
            )
            .await
            .unwrap()
            .into_inner();
        assert!(
            !allowed,
            "instance admin must not bypass blocked generic-table ReadData (data-plane)",
        );

        // Drop (control-plane) — also block it, and verify instance admin STILL
        // bypasses it. Confirms the bypass applies selectively per action.
        authz.block_action(
            format!(
                "generic_table:{:?}",
                CatalogGenericTableAction::Drop {
                    force: false,
                    purge: false,
                }
            )
            .as_str(),
        );
        let [allowed] = authz
            .are_allowed_generic_table_actions_arr(
                &DecidingRequest::unrecorded(&md),
                None,
                &tabular_scope(&warehouse, &hierarchy, &gt_info),
                [CatalogGenericTableAction::Drop {
                    force: false,
                    purge: false,
                }],
            )
            .await
            .unwrap()
            .into_inner();
        assert!(
            allowed,
            "instance admin must bypass blocked generic-table Drop (control-plane)",
        );
    }

    /// Lakekeeper-internal actors must bypass even data-plane generic-table
    /// actions, matching the table/view behaviour.
    #[tokio::test]
    async fn test_lakekeeper_internal_bypasses_all_generic_table_actions() {
        let authz = HidingAuthorizer::new();
        authz.block_action(
            format!("generic_table:{:?}", CatalogGenericTableAction::WriteData).as_str(),
        );

        let md = RequestMetadata::new_lakekeeper_internal(Uuid::now_v7());
        let warehouse = ResolvedWarehouse::new_with_id(Uuid::nil().into());
        let hierarchy = NamespaceHierarchy {
            namespace: NamespaceWithParent {
                namespace: Arc::new(Namespace {
                    namespace_ident: NamespaceIdent::new("test".to_string()),
                    namespace_id: NamespaceId::new_random(),
                    warehouse_id: Uuid::nil().into(),
                    protected: false,
                    properties: None,
                    created_at: chrono::Utc::now(),
                    updated_at: Some(chrono::Utc::now()),
                    version: 0.into(),
                }),
                parent: None,
                requested_ident: None,
            },
            parents: vec![],
        };
        let gt_info = crate::service::GenericTabularInfo::new_random(Uuid::nil().into());

        let [allowed] = authz
            .are_allowed_generic_table_actions_arr(
                &DecidingRequest::unrecorded(&md),
                None,
                &tabular_scope(&warehouse, &hierarchy, &gt_info),
                [CatalogGenericTableAction::WriteData],
            )
            .await
            .unwrap()
            .into_inner();
        assert!(
            allowed,
            "LakekeeperInternal must bypass WriteData (data-plane) on generic tables too",
        );
    }

    /// Lakekeeper-internal actors must bypass even data-plane view actions,
    /// matching the table behaviour.
    #[tokio::test]
    async fn test_lakekeeper_internal_bypasses_all_view_actions() {
        let authz = HidingAuthorizer::new();
        authz.block_action(format!("view:{:?}", CatalogViewAction::Select).as_str());

        let md = RequestMetadata::new_lakekeeper_internal(Uuid::now_v7());
        let warehouse = ResolvedWarehouse::new_with_id(Uuid::nil().into());
        let hierarchy = NamespaceHierarchy {
            namespace: NamespaceWithParent {
                namespace: Arc::new(Namespace {
                    namespace_ident: NamespaceIdent::new("test".to_string()),
                    namespace_id: NamespaceId::new_random(),
                    warehouse_id: Uuid::nil().into(),
                    protected: false,
                    properties: None,
                    created_at: chrono::Utc::now(),
                    updated_at: Some(chrono::Utc::now()),
                    version: 0.into(),
                }),
                parent: None,
                requested_ident: None,
            },
            parents: vec![],
        };
        let view_info = crate::service::ViewInfo::new_random(Uuid::nil().into());

        let [allowed] = authz
            .are_allowed_view_actions_arr(
                &DecidingRequest::unrecorded(&md),
                None,
                &tabular_scope(&warehouse, &hierarchy, &view_info),
                [CatalogViewAction::Select],
            )
            .await
            .unwrap()
            .into_inner();
        assert!(
            allowed,
            "LakekeeperInternal must bypass Select (data-plane) on views too",
        );
    }

    /// Lakekeeper-internal actors must bypass even data-plane table actions,
    /// matching the pre-existing `has_admin_privileges()` contract.
    #[tokio::test]
    async fn test_lakekeeper_internal_bypasses_all_table_actions() {
        let authz = HidingAuthorizer::new();
        authz.block_action(format!("table:{:?}", CatalogTableAction::WriteData).as_str());

        let md = RequestMetadata::new_lakekeeper_internal(Uuid::now_v7());
        let warehouse = ResolvedWarehouse::new_with_id(Uuid::nil().into());
        let hierarchy = NamespaceHierarchy {
            namespace: NamespaceWithParent {
                namespace: Arc::new(Namespace {
                    namespace_ident: NamespaceIdent::new("test".to_string()),
                    namespace_id: NamespaceId::new_random(),
                    warehouse_id: Uuid::nil().into(),
                    protected: false,
                    properties: None,
                    created_at: chrono::Utc::now(),
                    updated_at: Some(chrono::Utc::now()),
                    version: 0.into(),
                }),
                parent: None,
                requested_ident: None,
            },
            parents: vec![],
        };
        let table_info = crate::service::TableInfo::new_random(Uuid::nil().into());

        let [allowed] = authz
            .are_allowed_table_actions_arr(
                &DecidingRequest::unrecorded(&md),
                None,
                &tabular_scope(&warehouse, &hierarchy, &table_info),
                [CatalogTableAction::WriteData],
            )
            .await
            .unwrap()
            .into_inner();
        assert!(
            allowed,
            "LakekeeperInternal must bypass WriteData (data-plane) too",
        );
    }
}
