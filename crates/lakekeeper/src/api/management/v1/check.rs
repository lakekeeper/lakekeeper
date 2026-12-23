use std::{
    collections::{HashMap, HashSet},
    sync::Arc,
};

use iceberg::{NamespaceIdent, TableIdent};
use iceberg_ext::catalog::rest::ErrorModel;
use serde::{Deserialize, Serialize};

use crate::{
    ProjectId, WarehouseId,
    api::{ApiContext, RequestMetadata, Result, iceberg::v1::PaginationQuery},
    request_metadata::ProjectIdMissing,
    service::{
        ArcProjectId, ArcRole, CatalogListRolesByIdFilter, CatalogRoleOps, CatalogStore,
        GenericTableIdentOrId, GetRoleAcrossProjectsError, NamespaceId, NamespaceIdentOrId, RoleId,
        RoleIdNotFound, SecretStore, State, TableIdentOrId, UserId, ViewIdentOrId,
        authz::{
            ActionDescriptor, AuthZError, AuthZProjectOps, AuthZServerOps,
            AuthorizationBackendUnavailable, AuthorizationCountMismatch, AuthorizationDecision,
            Authorizer, CatalogGenericTableAction, CatalogNamespaceAction, CatalogProjectAction,
            CatalogServerAction, CatalogTableAction, CatalogViewAction, CatalogWarehouseAction,
            CheckedAction, ChecksInWarehouse, DeterminingFactor, EventAction, MustUse,
            PolicyEvaluationError, PrincipalChecks, RequireWarehouseActionError,
            RoleAssignee as AuthZRoleAssignee, UserOrRole as AuthzUserOrRole, UserOrRoleId,
            ViewCheck, answer_checks, objects_of_checks, view_commit,
        },
        events::{
            APIEventContext, Authorization,
            context::{
                ActionContextKey, ENTITY_TYPE_GENERIC_TABLE, ENTITY_TYPE_NAMESPACE,
                ENTITY_TYPE_PROJECT, ENTITY_TYPE_SERVER, ENTITY_TYPE_TABLE, ENTITY_TYPE_VIEW,
                ENTITY_TYPE_WAREHOUSE, EntityDescriptor, FIELD_NAME_GENERIC_TABLE,
                FIELD_NAME_GENERIC_TABLE_ID, FIELD_NAME_NAMESPACE, FIELD_NAME_NAMESPACE_ID,
                FIELD_NAME_PROJECT_ID, FIELD_NAME_TABLE, FIELD_NAME_TABLE_ID, FIELD_NAME_VIEW,
                FIELD_NAME_VIEW_ID, FIELD_NAME_WAREHOUSE_ID, IntrospectPermissions,
            },
        },
        requested_objects::resolve_checked_objects,
    },
};

// TBD - the `OpenAPI` schema for this type is *not* what the derive produces.
// `api_doc()` rewrites it into a single object with `user` and `role` both
// optional (see `flatten_user_or_role`), because the derived `oneOf` cannot be
// composed by code generators: the nine `*Assignment` unions embed it as
// `allOf: [{$ref: UserOrRole}, {type: <const>}]`, and generators flatten that
// into one struct requiring *every* branch's fields, so a valid
// `{"type": "ownership", "user": "..."}` is rejected for a missing `role`.
//
// The alternative was to keep a `oneOf` but give the two branches named
// component schemas (`UserOrRoleUser` / `UserOrRoleRole`) and `$ref` them —
// literally the first option offered in the upstream issue. It was tried and
// measured: it does not help. The member is still `allOf` over a `oneOf`, so
// the same flattening happens and generated clients still reject valid
// payloads. Naming the branches only changes what the broken types are called.
// The `schema(title = ...)` attributes on the two variants below are left over
// from that experiment and are inert: `flatten_user_or_role` discards the
// branches they name, so neither component is ever emitted.
//
// The cost of the shape we did pick is that the schema no longer expresses the
// exclusivity — `{"user": ..., "role": ...}` and `{}` are schema-valid. Serde
// still rejects both here, so the constraint moved from the schema to runtime
// rather than disappearing. Revisit if `OpenAPI` gains a way to compose a
// union into an object, or if the wire format is ever allowed to change.
#[derive(Hash, Eq, Debug, Clone, Serialize, Deserialize, PartialEq, derive_more::From)]
#[cfg_attr(feature = "open-api", derive(utoipa::ToSchema))]
#[serde(rename_all = "kebab-case")]
/// Identifies a user or a role
///
/// Exactly one of `user` and `role` must be set. The server rejects a payload that names
/// both, and one that names neither.
///
/// The schema does not express that: both properties are optional on a single object, so
/// `{}` and `{"user": ..., "role": ...}` are schema-valid and are refused at runtime
/// instead. Clients must enforce the choice themselves. The shape is deliberate — a
/// `oneOf` here cannot be composed by code generators, because the `*Assignment` schemas
/// embed this type and generators flatten the union into a struct that requires both
/// properties.
pub enum UserOrRole {
    #[cfg_attr(feature = "open-api", schema(value_type = String))]
    #[cfg_attr(feature = "open-api", schema(title = "UserOrRoleUser"))]
    /// Id of the user
    User(UserId),
    #[cfg_attr(feature = "open-api", schema(value_type = uuid::Uuid))]
    #[cfg_attr(feature = "open-api", schema(title = "UserOrRoleRole"))]
    /// Id of the role
    Role(RoleAssignee),
}

#[derive(Hash, Debug, Clone, PartialEq, Eq, serde::Serialize, serde::Deserialize)]
#[serde(transparent)]
/// Assignees to a role
pub struct RoleAssignee(RoleId);

impl RoleAssignee {
    #[must_use]
    pub fn from_role(role: RoleId) -> Self {
        RoleAssignee(role)
    }

    #[must_use]
    pub fn role_id(&self) -> RoleId {
        self.0
    }
}

impl RoleId {
    #[must_use]
    pub fn into_api_assignee(self) -> RoleAssignee {
        RoleAssignee::from_role(self)
    }
}

impl From<&AuthzUserOrRole> for UserOrRole {
    fn from(value: &AuthzUserOrRole) -> Self {
        match value {
            AuthzUserOrRole::User(user_id) => UserOrRole::User(user_id.clone()),
            AuthzUserOrRole::Role(role_assignee) => {
                UserOrRole::Role(role_assignee.role().id().into_api_assignee())
            }
        }
    }
}

impl AuthzUserOrRole {
    #[must_use]
    pub fn api_user_or_role(&self) -> UserOrRole {
        match self {
            AuthzUserOrRole::User(user_id) => UserOrRole::User(user_id.clone()),
            AuthzUserOrRole::Role(role_assignee) => {
                UserOrRole::Role(role_assignee.role().id().into_api_assignee())
            }
        }
    }
}

// The id-only principal converts both ways without a role lookup, which is what
// grant requests and responses need: they identify a principal, never resolve one.
impl From<&UserOrRole> for crate::service::authz::UserOrRoleId {
    fn from(value: &UserOrRole) -> Self {
        match value {
            UserOrRole::User(user_id) => Self::User(user_id.clone()),
            UserOrRole::Role(assignee) => Self::Role(assignee.role_id()),
        }
    }
}

impl From<&crate::service::authz::UserOrRoleId> for UserOrRole {
    fn from(value: &crate::service::authz::UserOrRoleId) -> Self {
        match value {
            crate::service::authz::UserOrRoleId::User(user_id) => UserOrRole::User(user_id.clone()),
            crate::service::authz::UserOrRoleId::Role(role_id) => {
                UserOrRole::Role(role_id.into_api_assignee())
            }
        }
    }
}

#[derive(Hash, Debug, Clone, Serialize, Deserialize, PartialEq, Eq)]
#[cfg_attr(feature = "open-api", derive(utoipa::ToSchema))]
#[serde(rename_all = "kebab-case", untagged)]
/// Identifier for a namespace, either a UUID or its name and warehouse ID
pub enum NamespaceIdentOrUuid {
    #[serde(rename_all = "kebab-case")]
    #[cfg_attr(feature = "open-api", schema(title = "NamespaceIdentOrUuidById"))]
    Id {
        #[cfg_attr(feature = "open-api", schema(value_type = uuid::Uuid))]
        namespace_id: NamespaceId,
        #[cfg_attr(feature = "open-api", schema(value_type = uuid::Uuid))]
        warehouse_id: WarehouseId,
    },
    #[serde(rename_all = "kebab-case")]
    #[cfg_attr(feature = "open-api", schema(title = "NamespaceIdentOrUuidByName"))]
    Name {
        #[cfg_attr(feature = "open-api", schema(value_type = Vec<String>))]
        namespace: NamespaceIdent,
        #[cfg_attr(feature = "open-api", schema(value_type = uuid::Uuid))]
        warehouse_id: WarehouseId,
    },
}

impl NamespaceIdentOrUuid {
    /// Get the warehouse ID associated with this namespace identifier
    #[must_use]
    pub fn warehouse_id(&self) -> WarehouseId {
        match self {
            NamespaceIdentOrUuid::Id { warehouse_id, .. }
            | NamespaceIdentOrUuid::Name { warehouse_id, .. } => *warehouse_id,
        }
    }
}

#[derive(Hash, Debug, Clone, Serialize, Deserialize, PartialEq, Eq)]
#[cfg_attr(feature = "open-api", derive(utoipa::ToSchema))]
#[serde(rename_all = "kebab-case", untagged)]
/// Identifier for a tabular (table, view, or generic table) — either a UUID
/// or its name and namespace. Wire format primary names are `table-id` and
/// `table`; `view_id` / `view` and `generic_table_id` / `generic_table` are
/// accepted as input aliases for client ergonomics. A name addresses the live
/// tabular. A dropped tabular that can still be restored and a staged table that
/// was not committed yet are addressed by their UUID.
pub enum TabularIdentOrUuid {
    #[serde(rename_all = "kebab-case")]
    #[cfg_attr(feature = "open-api", schema(title = "TabularIdentOrUuidById"))]
    IdInWarehouse {
        #[cfg_attr(feature = "open-api", schema(value_type = uuid::Uuid))]
        warehouse_id: WarehouseId,
        #[serde(alias = "view_id", alias = "generic_table_id")]
        table_id: uuid::Uuid,
    },
    #[serde(rename_all = "kebab-case")]
    #[cfg_attr(feature = "open-api", schema(title = "TabularIdentOrUuidByName"))]
    Name {
        #[cfg_attr(feature = "open-api", schema(value_type = Vec<String>))]
        namespace: NamespaceIdent,
        /// Name of the table, view, or generic table.
        #[serde(alias = "view", alias = "generic_table")]
        table: String,
        #[cfg_attr(feature = "open-api", schema(value_type = uuid::Uuid))]
        warehouse_id: WarehouseId,
    },
}

impl TabularIdentOrUuid {
    /// Get the warehouse ID associated with this table/view identifier
    #[must_use]
    pub fn warehouse_id(&self) -> WarehouseId {
        match self {
            TabularIdentOrUuid::IdInWarehouse { warehouse_id, .. }
            | TabularIdentOrUuid::Name { warehouse_id, .. } => *warehouse_id,
        }
    }

    /// The warehouse, and the tabular as `by_id` or `by_name` names it.
    fn into_parts<T>(
        self,
        by_id: impl FnOnce(uuid::Uuid) -> T,
        by_name: impl FnOnce(TableIdent) -> T,
    ) -> (WarehouseId, T) {
        match self {
            TabularIdentOrUuid::IdInWarehouse {
                warehouse_id,
                table_id,
            } => (warehouse_id, by_id(table_id)),
            TabularIdentOrUuid::Name {
                namespace,
                table,
                warehouse_id,
            } => (warehouse_id, by_name(TableIdent::new(namespace, table))),
        }
    }
}

#[derive(Debug, Clone, Serialize, Deserialize, PartialEq)]
#[cfg_attr(feature = "open-api", derive(utoipa::ToSchema))]
#[serde(rename_all = "kebab-case")]
/// Represents an action on an object
pub enum CatalogActionCheckOperation {
    Server {
        action: CatalogServerAction,
    },
    #[serde(rename_all = "kebab-case")]
    Project {
        action: CatalogProjectAction,
        #[cfg_attr(feature = "open-api", schema(value_type = Option<uuid::Uuid>))]
        project_id: Option<ProjectId>,
    },
    #[serde(rename_all = "kebab-case")]
    Warehouse {
        action: CatalogWarehouseAction,
        #[cfg_attr(feature = "open-api", schema(value_type = uuid::Uuid))]
        warehouse_id: WarehouseId,
    },
    Namespace {
        action: CatalogNamespaceAction,
        #[serde(flatten)]
        namespace: NamespaceIdentOrUuid,
    },
    Table {
        action: CatalogTableAction,
        #[serde(flatten)]
        table: TabularIdentOrUuid,
    },
    View {
        action: CatalogViewAction,
        #[serde(flatten)]
        view: TabularIdentOrUuid,
    },
    /// May the identity, as the owner of a DEFINER view (one an engine runs as its
    /// owner), read this view inside the DEFINER view's query?
    ///
    /// Allowed only if this view has the `trino.run-as-owner` property, which Trino reads, and
    /// the identity may `select` it. Trino runs a view without this property in the session of
    /// the outer view's owner, and anyone who may change that view would read with the owner's
    /// rights. The audit log records this check as `select` on the view.
    ViewInDefinerView {
        #[serde(flatten)]
        view: TabularIdentOrUuid,
    },
    /// May the identity replace this view, as Trino's `CREATE OR REPLACE VIEW` does?
    ///
    /// Such a check cannot say whether the replacement keeps the view's security mode. So it
    /// needs `commit` on the view, and `change_security_mode` too if the view runs as another
    /// user: its `trino.run-as-owner` property names someone other than the identity, compared
    /// with the identity's user id within its identity provider. Lakekeeper checks a replacement
    /// that makes a view run as its owner when the engine commits it. The audit log records
    /// this check as `commit` on the view.
    ViewReplace {
        #[serde(flatten)]
        view: TabularIdentOrUuid,
    },
    GenericTable {
        action: CatalogGenericTableAction,
        #[serde(flatten)]
        generic_table: TabularIdentOrUuid,
    },
}

#[derive(Debug, Clone, Serialize, Deserialize, PartialEq)]
#[cfg_attr(feature = "open-api", derive(utoipa::ToSchema))]
#[serde(rename_all = "kebab-case")]
/// A single check item with optional identity override
pub struct CatalogActionCheckItem {
    /// Optional identifier for this check (returned in response).
    /// If not specified, the index in the request array will be used.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub id: Option<String>,
    /// The user or role to check access for.
    /// If not specified, the identity of the user making the request is used.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub identity: Option<UserOrRole>,
    /// The operation to check
    pub operation: CatalogActionCheckOperation,
}

#[derive(Debug, Clone, Serialize, Deserialize, PartialEq)]
#[cfg_attr(feature = "open-api", derive(utoipa::ToSchema))]
#[serde(rename_all = "kebab-case")]
pub struct CatalogActionsBatchCheckRequest {
    /// List of checks to perform
    pub checks: Vec<CatalogActionCheckItem>,
    /// If true, return 404 error when resources are not found.
    /// If false, treat missing resources as denied (allowed = false).
    /// Defaults to false.
    #[serde(default)]
    pub error_on_not_found: bool,
}

#[derive(Debug, Clone, Serialize, Deserialize, PartialEq)]
#[cfg_attr(feature = "open-api", derive(utoipa::ToSchema))]
#[serde(rename_all = "kebab-case")]
pub struct CatalogActionsBatchCheckResponse {
    pub results: Vec<CatalogActionsBatchCheckResult>,
}

#[derive(Debug, Clone, Serialize, Deserialize, PartialEq)]
#[cfg_attr(feature = "open-api", derive(utoipa::ToSchema))]
#[serde(rename_all = "kebab-case")]
pub struct CatalogActionsBatchCheckResult {
    /// Echoes the `id` of the corresponding request item. Absent when the
    /// request item carried none — match by position instead.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub id: Option<String>,
    /// Whether the checked identity may perform the operation.
    pub allowed: bool,
    /// What determined this decision: the policies that matched, each with its
    /// identifier, optional name and source, a system-authority override, or an
    /// admission gate that would refuse the user. Each identical factor is
    /// listed once. Empty when the authorizer reports none.
    #[serde(default)]
    pub determined_by: Vec<DeterminingFactor>,
    /// The policies the authorizer skipped, because evaluating them failed, in its
    /// decisions on the action this check asks: on a denied result only the decisions
    /// that denied it. Whether the caller may see a namespace that the action's path
    /// names is decided apart, and the policies skipped there are not listed. Each
    /// names the policy and what failed. A skipped `forbid` policy can let a request
    /// through. Each identical error is listed once. Empty when the authorizer reports
    /// none.
    #[serde(default)]
    pub evaluation_errors: Vec<PolicyEvaluationError>,
}

/// Convert a request-side `UserOrRole` (which only carries identifiers) to
/// the service-level [`UserOrRoleId`] used in audit `Authorization` entries.
/// This avoids forcing a Role lookup just for logging.
fn principal_for_audit(identity: &UserOrRole) -> UserOrRoleId {
    match identity {
        UserOrRole::User(id) => UserOrRoleId::User(id.clone()),
        UserOrRole::Role(assignee) => UserOrRoleId::Role(assignee.role_id()),
    }
}

impl CatalogActionCheckOperation {
    /// Map this operation to the `(entity, action)` pair that the audit layer
    /// records. The shape mirrors what other audit events emit for the same
    /// resource type, so consumers see one uniform schema across single-check
    /// and batch-check events.
    ///
    /// `ambient_project_id` is the request-scoped fallback used for `Project`
    /// operations whose request body did not specify a `project_id` — the
    /// same value [`RequestMetadata::require_project_id`] would resolve.
    /// Passing it ensures every project audit entry carries
    /// `FIELD_NAME_PROJECT_ID`, matching what the actual authorization check
    /// runs against.
    fn to_audit_entity_action(
        &self,
        ambient_project_id: Option<&ProjectId>,
    ) -> (EntityDescriptor, ActionDescriptor) {
        match self {
            CatalogActionCheckOperation::Server { action } => (
                EntityDescriptor::new(ENTITY_TYPE_SERVER),
                action.action_descriptor(),
            ),
            CatalogActionCheckOperation::Project { action, project_id } => {
                let mut entity = EntityDescriptor::new(ENTITY_TYPE_PROJECT);
                if let Some(pid) = project_id.as_ref().or(ambient_project_id) {
                    entity = entity.field(FIELD_NAME_PROJECT_ID, pid);
                }
                (entity, action.action_descriptor())
            }
            CatalogActionCheckOperation::Warehouse {
                action,
                warehouse_id,
            } => (
                EntityDescriptor::new(ENTITY_TYPE_WAREHOUSE)
                    .field(FIELD_NAME_WAREHOUSE_ID, warehouse_id),
                action.action_descriptor(),
            ),
            CatalogActionCheckOperation::Namespace { action, namespace } => {
                let entity = match namespace {
                    NamespaceIdentOrUuid::Id {
                        namespace_id,
                        warehouse_id,
                    } => EntityDescriptor::new(ENTITY_TYPE_NAMESPACE)
                        .field(FIELD_NAME_WAREHOUSE_ID, warehouse_id)
                        .field(FIELD_NAME_NAMESPACE_ID, namespace_id),
                    NamespaceIdentOrUuid::Name {
                        namespace,
                        warehouse_id,
                    } => EntityDescriptor::new(ENTITY_TYPE_NAMESPACE)
                        .field(FIELD_NAME_WAREHOUSE_ID, warehouse_id)
                        .field(FIELD_NAME_NAMESPACE, &namespace.to_url_string()),
                };
                (entity, action.action_descriptor())
            }
            CatalogActionCheckOperation::Table { action, table } => {
                let entity = match table {
                    TabularIdentOrUuid::IdInWarehouse {
                        warehouse_id,
                        table_id,
                    } => EntityDescriptor::new(ENTITY_TYPE_TABLE)
                        .field(FIELD_NAME_WAREHOUSE_ID, warehouse_id)
                        .field(FIELD_NAME_TABLE_ID, table_id),
                    TabularIdentOrUuid::Name {
                        namespace,
                        table,
                        warehouse_id,
                    } => EntityDescriptor::new(ENTITY_TYPE_TABLE)
                        .field(FIELD_NAME_WAREHOUSE_ID, warehouse_id)
                        .field(FIELD_NAME_NAMESPACE, &namespace.to_url_string())
                        .field(FIELD_NAME_TABLE, table),
                };
                (entity, action.action_descriptor())
            }
            CatalogActionCheckOperation::View { action, view } => {
                (view_audit_entity(view), action.action_descriptor())
            }
            CatalogActionCheckOperation::ViewInDefinerView { view } => (
                view_audit_entity(view),
                CatalogViewAction::Select.action_descriptor(),
            ),
            CatalogActionCheckOperation::ViewReplace { view } => {
                (view_audit_entity(view), view_commit().action_descriptor())
            }
            CatalogActionCheckOperation::GenericTable {
                action,
                generic_table,
            } => {
                let entity = match generic_table {
                    TabularIdentOrUuid::IdInWarehouse {
                        warehouse_id,
                        table_id,
                    } => EntityDescriptor::new(ENTITY_TYPE_GENERIC_TABLE)
                        .field(FIELD_NAME_WAREHOUSE_ID, warehouse_id)
                        .field(FIELD_NAME_GENERIC_TABLE_ID, table_id),
                    TabularIdentOrUuid::Name {
                        namespace,
                        table,
                        warehouse_id,
                    } => EntityDescriptor::new(ENTITY_TYPE_GENERIC_TABLE)
                        .field(FIELD_NAME_WAREHOUSE_ID, warehouse_id)
                        .field(FIELD_NAME_NAMESPACE, &namespace.to_url_string())
                        .field(FIELD_NAME_GENERIC_TABLE, table),
                };
                (entity, action.action_descriptor())
            }
        }
    }
}

fn view_audit_entity(view: &TabularIdentOrUuid) -> EntityDescriptor {
    match view {
        TabularIdentOrUuid::IdInWarehouse {
            warehouse_id,
            table_id,
        } => EntityDescriptor::new(ENTITY_TYPE_VIEW)
            .field(FIELD_NAME_WAREHOUSE_ID, warehouse_id)
            .field(FIELD_NAME_VIEW_ID, table_id),
        TabularIdentOrUuid::Name {
            namespace,
            table,
            warehouse_id,
        } => EntityDescriptor::new(ENTITY_TYPE_VIEW)
            .field(FIELD_NAME_WAREHOUSE_ID, warehouse_id)
            .field(FIELD_NAME_NAMESPACE, &namespace.to_url_string())
            .field(FIELD_NAME_VIEW, table),
    }
}

/// Convert a single batch-check tuple into an [`Authorization`] suitable for
/// the audit `authorizations` array. Self-contained: each entry carries its
/// own id, principal, entity, action, and decision. `result` is the check's
/// answer, `None` when the batch failed before it.
///
/// `index` is the position of this tuple in the request array; it's used as
/// a stable fallback `id` when the client did not supply one. This mirrors
/// the API response's index-as-id convention so every audit entry can be
/// correlated 1:1 with the corresponding response entry, and so individual
/// decisions can be pinpointed in the logs even when no client id was set.
///
/// `stored_path` is the path in the check's action, with the namespace it names spelled as
/// stored. The action records it as its `source` or `destination`, in place of the path as
/// the check gives it.
fn check_to_authorization(
    item: &CatalogActionCheckItem,
    index: usize,
    ambient_project_id: Option<&ProjectId>,
    result: Option<&CatalogActionsBatchCheckResult>,
    stored_path: Option<&[String]>,
) -> Authorization {
    let (entity, mut action) = item.operation.to_audit_entity_action(ambient_project_id);
    if let Some(stored_path) = stored_path {
        for key in &mut action.context {
            if let ActionContextKey::Source(path) | ActionContextKey::Destination(path) = key {
                *path = stored_path.to_vec();
            }
        }
    }
    Authorization {
        id: Some(item.id.clone().unwrap_or_else(|| index.to_string())),
        for_principal: item.identity.as_ref().map(principal_for_audit),
        action,
        entity,
        allowed: result.map(|result| result.allowed),
        determined_by: result
            .map(|result| result.determined_by.clone())
            .unwrap_or_default(),
        evaluation_errors: result
            .map(|result| result.evaluation_errors.clone())
            .unwrap_or_default(),
    }
}

// Type aliases for complex grouped check types
type ServerChecksMap = HashMap<Option<UserOrRole>, Vec<(usize, CatalogServerAction)>>;
type ProjectChecksMap =
    HashMap<ArcProjectId, HashMap<Option<UserOrRole>, Vec<(usize, CatalogProjectAction)>>>;
/// The checks on the objects of each warehouse, by the principal each names.
type WarehouseChecksMap =
    HashMap<WarehouseId, HashMap<Option<UserOrRole>, Vec<(usize, CheckedAction)>>>;
type AuthzTaskJoinSet =
    tokio::task::JoinSet<Result<(Vec<usize>, MustUse<Vec<AuthorizationDecision>>), AuthZError>>;

/// Grouped checks by resource type
#[derive(Default)]
struct GroupedChecks {
    server: ServerChecksMap,
    projects: ProjectChecksMap,
    warehouses: WarehouseChecksMap,
}

/// Group checks by resource type and prepare result slots
fn group_checks(
    checks: Vec<CatalogActionCheckItem>,
    metadata: &RequestMetadata,
) -> Result<(GroupedChecks, Vec<CatalogActionsBatchCheckResult>), ProjectIdMissing> {
    let mut grouped = GroupedChecks::default();
    let mut results = Vec::with_capacity(checks.len());

    for (i, check) in checks.into_iter().enumerate() {
        results.push(CatalogActionsBatchCheckResult {
            id: check.id,
            allowed: false,
            determined_by: Vec::new(),
            evaluation_errors: Vec::new(),
        });
        let for_user = check.identity;

        let (warehouse_id, action) = match check.operation {
            CatalogActionCheckOperation::Server { action } => {
                grouped
                    .server
                    .entry(for_user)
                    .or_default()
                    .push((i, action));
                continue;
            }
            CatalogActionCheckOperation::Project { action, project_id } => {
                let project_id = metadata.require_project_id(project_id)?;
                grouped
                    .projects
                    .entry(project_id)
                    .or_default()
                    .entry(for_user)
                    .or_default()
                    .push((i, action));
                continue;
            }
            CatalogActionCheckOperation::Warehouse {
                action,
                warehouse_id,
            } => (warehouse_id, CheckedAction::Warehouse(action)),
            CatalogActionCheckOperation::Namespace { action, namespace } => match namespace {
                NamespaceIdentOrUuid::Id {
                    namespace_id,
                    warehouse_id,
                } => (
                    warehouse_id,
                    CheckedAction::Namespace(NamespaceIdentOrId::Id(namespace_id), action),
                ),
                NamespaceIdentOrUuid::Name {
                    namespace,
                    warehouse_id,
                } => (
                    warehouse_id,
                    CheckedAction::Namespace(NamespaceIdentOrId::Name(namespace), action),
                ),
            },
            CatalogActionCheckOperation::Table { action, table } => {
                let (warehouse_id, table) =
                    table.into_parts(|id| TableIdentOrId::Id(id.into()), TableIdentOrId::Ident);
                (warehouse_id, CheckedAction::Table(table, action))
            }
            CatalogActionCheckOperation::View { action, view } => {
                let (warehouse_id, view) =
                    view.into_parts(|id| ViewIdentOrId::Id(id.into()), ViewIdentOrId::Ident);
                (
                    warehouse_id,
                    CheckedAction::View(view, ViewCheck::Action(action)),
                )
            }
            CatalogActionCheckOperation::ViewInDefinerView { view } => {
                let (warehouse_id, view) =
                    view.into_parts(|id| ViewIdentOrId::Id(id.into()), ViewIdentOrId::Ident);
                (
                    warehouse_id,
                    CheckedAction::View(view, ViewCheck::InDefinerView),
                )
            }
            CatalogActionCheckOperation::ViewReplace { view } => {
                let (warehouse_id, view) =
                    view.into_parts(|id| ViewIdentOrId::Id(id.into()), ViewIdentOrId::Ident);
                (warehouse_id, CheckedAction::View(view, ViewCheck::Replace))
            }
            CatalogActionCheckOperation::GenericTable {
                action,
                generic_table,
            } => {
                let (warehouse_id, generic_table) = generic_table.into_parts(
                    |id| GenericTableIdentOrId::Id(id.into()),
                    GenericTableIdentOrId::Ident,
                );
                (
                    warehouse_id,
                    CheckedAction::GenericTable(generic_table, action),
                )
            }
        };
        grouped
            .warehouses
            .entry(warehouse_id)
            .or_default()
            .entry(for_user)
            .or_default()
            .push((i, action));
    }

    Ok((grouped, results))
}

/// Fetch `ArcRole` for every `Role(RoleId)` identity referenced in the check items.
/// Returns an error if any requested role ID is not found in the catalog.
async fn fetch_identity_roles<C: CatalogStore>(
    checks: &[CatalogActionCheckItem],
    catalog_state: C::State,
) -> Result<HashMap<RoleId, ArcRole>, AuthZError> {
    let mut role_ids: Vec<RoleId> = checks
        .iter()
        .filter_map(|c| {
            if let Some(UserOrRole::Role(r)) = c.identity.as_ref() {
                Some(r.role_id())
            } else {
                None
            }
        })
        .collect();
    role_ids.sort_unstable();
    role_ids.dedup();

    if role_ids.is_empty() {
        return Ok(HashMap::new());
    }

    let filter = CatalogListRolesByIdFilter::builder()
        .role_ids(Some(&role_ids))
        .build();
    let response = C::list_roles_across_projects(
        filter,
        PaginationQuery::new_with_page_size(i64::try_from(role_ids.len()).unwrap_or(i64::MAX)),
        catalog_state,
    )
    .await?;

    let role_map: HashMap<RoleId, ArcRole> =
        response.roles.into_iter().map(|r| (r.id(), r)).collect();

    for rid in &role_ids {
        if !role_map.contains_key(rid) {
            return Err(GetRoleAcrossProjectsError::from(RoleIdNotFound::new(*rid)).into());
        }
    }
    Ok(role_map)
}

/// Convert an API-level `UserOrRole` (which carries only a `RoleId`) into the
/// internal `AuthzUserOrRole` (which carries the full `ArcRole`).
/// Unreachable if a role ID is not present in `roles` — callers must pre-populate
/// the map via `fetch_identity_roles`.
fn resolve_identity(
    identity: Option<UserOrRole>,
    roles: &HashMap<RoleId, ArcRole>,
) -> Option<AuthzUserOrRole> {
    match identity {
        None => None,
        Some(UserOrRole::User(id)) => Some(AuthzUserOrRole::User(id)),
        Some(UserOrRole::Role(rid)) => {
            let arc_role = roles
                .get(&rid.role_id())
                .unwrap_or_else(|| {
                    unreachable!(
                        "role {rid:?} missing from pre-fetched map — bug in fetch_identity_roles"
                    )
                })
                .clone();
            Some(AuthzUserOrRole::Role(AuthZRoleAssignee::from_role(
                arc_role,
            )))
        }
    }
}

/// Spawn server authorization check tasks
fn spawn_server_checks<A: Authorizer>(
    authz_tasks: &mut AuthzTaskJoinSet,
    server_checks: ServerChecksMap,
    authorizer: &A,
    metadata: &RequestMetadata,
    roles: &HashMap<RoleId, ArcRole>,
) {
    for (for_user, actions) in server_checks {
        let authz_for_user = resolve_identity(for_user, roles);
        let authorizer = authorizer.clone();
        let metadata = metadata.clone();
        authz_tasks.spawn(async move {
            let (original_indices, actions): (Vec<_>, Vec<_>) = actions.into_iter().unzip();
            let allowed = authorizer
                .are_allowed_server_actions_vec(&metadata, authz_for_user.as_ref(), &actions)
                .await?;
            Ok::<_, AuthZError>((original_indices, allowed))
        });
    }
}

/// Spawn project authorization check tasks
fn spawn_project_checks<A: Authorizer>(
    authz_tasks: &mut AuthzTaskJoinSet,
    project_checks: ProjectChecksMap,
    authorizer: &A,
    metadata: &RequestMetadata,
    roles: &HashMap<RoleId, ArcRole>,
) {
    for (project_id, user_map) in project_checks {
        for (for_user, actions) in user_map {
            let authz_for_user = resolve_identity(for_user, roles);
            let authorizer = authorizer.clone();
            let metadata = metadata.clone();
            let project_id = project_id.clone();
            authz_tasks.spawn(async move {
                let (original_indices, projects_with_actions): (Vec<_>, Vec<_>) = actions
                    .into_iter()
                    .map(|(i, a)| (i, (&project_id, a)))
                    .unzip();
                let allowed = authorizer
                    .are_allowed_project_actions_vec(
                        &metadata,
                        authz_for_user.as_ref(),
                        &projects_with_actions,
                    )
                    .await?;
                Ok::<_, AuthZError>((original_indices, allowed))
            });
        }
    }
}

/// Collect authorization results and update the results array
async fn collect_authz_results(
    authz_tasks: &mut AuthzTaskJoinSet,
    results: &mut [CatalogActionsBatchCheckResult],
) -> Result<(), AuthZError> {
    let mut decided = HashSet::new();
    while let Some(res) = authz_tasks.join_next().await {
        let (original_indices, allowed) = res.map_err(|e| {
            RequireWarehouseActionError::from(
                AuthorizationBackendUnavailable::new(Box::new(e))
                    .append_detail("Failed to join authorization check task"),
            )
        })??;
        let decision_vec = allowed.into_inner();
        if original_indices.len() != decision_vec.len() {
            return Err(AuthorizationCountMismatch::new(
                original_indices.len(),
                decision_vec.len(),
                "check endpoint",
            )
            .into());
        }
        record_decisions(
            results,
            &mut decided,
            original_indices.into_iter().zip(decision_vec),
        );
    }
    Ok(())
}

/// Puts each decision on the result of its check. A check that asks several actions is
/// allowed only if each is, and is decided by what decided its outcome: the decisions that
/// denied it, or every decision when all allow. Each identical factor and error is listed once.
/// `decided` holds the checks that have a decision already.
fn record_decisions(
    results: &mut [CatalogActionsBatchCheckResult],
    decided: &mut HashSet<usize>,
    decisions: impl IntoIterator<Item = (usize, AuthorizationDecision)>,
) {
    for (i, decision) in decisions {
        let result = &mut results[i];
        if decided.insert(i) || (result.allowed && !decision.allowed) {
            result.allowed = decision.allowed;
            result.determined_by.clear();
            result.evaluation_errors.clear();
        } else if result.allowed != decision.allowed {
            // An allow after a denial changes nothing.
            continue;
        }
        push_missing(&mut result.determined_by, decision.determined_by);
        push_missing(&mut result.evaluation_errors, decision.evaluation_errors);
    }
}

/// Appends each of `items` that `list` does not hold yet.
fn push_missing<T: PartialEq>(list: &mut Vec<T>, items: Vec<T>) {
    for item in items {
        if !list.contains(&item) {
            list.push(item);
        }
    }
}

#[allow(clippy::too_many_lines)]
pub async fn check_internal<A: Authorizer, C: CatalogStore, S: SecretStore>(
    api_context: ApiContext<State<A, C, S>>,
    metadata: RequestMetadata,
    request: CatalogActionsBatchCheckRequest,
) -> Result<CatalogActionsBatchCheckResponse, ErrorModel> {
    const MAX_CHECKS: usize = 1000;

    let CatalogActionsBatchCheckRequest {
        checks,
        error_on_not_found,
    } = request;

    // Limit total number of checks to prevent abuse
    if checks.len() > MAX_CHECKS {
        return Err(ErrorModel::bad_request(
            format!(
                "Too many checks requested: {}. Maximum allowed is {}",
                checks.len(),
                MAX_CHECKS
            ),
            "TooManyChecks",
            None,
        ));
    }

    let mut event_ctx = APIEventContext::new(
        Arc::new(metadata),
        api_context.v1_state.events.clone(),
        (api_context.v1_state.authz.server_id(), checks.clone()),
        IntrospectPermissions {},
    );

    // Keep the input tuples so we can pair them with their decisions and
    // attach one structured `Authorization` per tuple to the audit event.
    let checks_for_audit = checks.clone();

    let authz_result = spawn_check_and_collect_results(
        checks,
        &api_context.v1_state,
        event_ctx.request_metadata(),
        error_on_not_found,
    )
    .await;

    // Resolve the ambient project once so `Project` checks that omit
    // `project_id` in the request body still record a fully-populated
    // entity (matching what the authorizer actually evaluated).
    let ambient_project_id = event_ctx.request_metadata().preferred_project_id();
    let authorizations = audit_authorizations(
        &checks_for_audit,
        authz_result.as_ref().ok(),
        ambient_project_id.as_deref(),
    );
    // An empty batch (`POST {"checks": []}`) records an empty list: the call
    // succeeded and checked nothing.
    event_ctx.set_authorizations(authorizations);

    let (_event_ctx, BatchCheckResults { results, .. }) =
        event_ctx.record_authorization_result(authz_result)?;

    Ok(CatalogActionsBatchCheckResponse { results })
}

/// One structured `Authorization` per input tuple. Each entry carries its own `id`,
/// `for_principal`, `entity`, `action` and, when the batch produced decisions, the `allowed`
/// flag, `determined_by` and `evaluation_errors`. So the single `introspect_permissions` audit event records each
/// check and its answer in the same shape as every other audit event, with no index-zipping
/// required by log consumers. Order matches the input.
///
/// An entry's `action` is the check's action. When a path in it names a namespace that was
/// found and that the caller may see, the action spells that namespace as stored.
fn audit_authorizations(
    checks: &[CatalogActionCheckItem],
    answered: Option<&BatchCheckResults>,
    ambient_project_id: Option<&ProjectId>,
) -> Vec<Authorization> {
    checks
        .iter()
        .enumerate()
        .map(|(i, c)| {
            let result = answered.and_then(|answered| answered.results.get(i));
            let stored_path = answered
                .and_then(|answered| answered.stored_paths.get(&i))
                .map(Vec::as_slice);
            check_to_authorization(c, i, ambient_project_id, result, stored_path)
        })
        .collect()
}

/// The final result of each check of a batch check, server and project checks included, and
/// what its audit record takes from them.
struct BatchCheckResults {
    /// The result of each check, in request order.
    results: Vec<CatalogActionsBatchCheckResult>,
    /// The paths that the audit record names in place of those of the request, as
    /// [`answer_checks`] returns them.
    stored_paths: HashMap<usize, Vec<String>>,
}

async fn spawn_check_and_collect_results<A: Authorizer, C: CatalogStore, S: SecretStore>(
    checks: Vec<CatalogActionCheckItem>,
    state: &State<A, C, S>,
    metadata: &RequestMetadata,
    error_on_not_found: bool,
) -> Result<BatchCheckResults, AuthZError> {
    // The roles the checks name, in one catalog call; an unknown role fails the batch. Must
    // run before `group_checks` consumes `checks`.
    let roles = fetch_identity_roles::<C>(&checks, state.catalog.clone()).await?;

    let (grouped, mut results) = group_checks(checks, metadata)?;
    let GroupedChecks {
        server: server_checks,
        projects: project_checks,
        warehouses: warehouse_checks,
    } = grouped;

    let mut authz_tasks = tokio::task::JoinSet::new();
    spawn_server_checks(
        &mut authz_tasks,
        server_checks,
        &state.authz,
        metadata,
        &roles,
    );
    spawn_project_checks(
        &mut authz_tasks,
        project_checks,
        &state.authz,
        metadata,
        &roles,
    );

    // The objects of each warehouse load at the same time as those of the other warehouses.
    let warehouses = futures::future::try_join_all(warehouse_checks.into_iter().map(
        |(warehouse_id, checks)| {
            let checks: Vec<PrincipalChecks> = checks
                .into_iter()
                .map(|(for_user, checks)| PrincipalChecks {
                    principal: resolve_identity(for_user, &roles),
                    checks,
                })
                .collect();
            async move {
                let (namespaces, tabulars) = objects_of_checks(&checks);
                let objects =
                    resolve_checked_objects(state, warehouse_id, &namespaces, &tabulars).await?;
                Ok::<_, AuthZError>(ChecksInWarehouse { objects, checks })
            }
        },
    ))
    .await?;
    let answers = answer_checks(&state.authz, metadata, warehouses, error_on_not_found).await?;
    record_decisions(&mut results, &mut HashSet::new(), answers.decisions);

    collect_authz_results(&mut authz_tasks, &mut results).await?;

    Ok(BatchCheckResults {
        results,
        stored_paths: answers.stored_paths,
    })
}

#[cfg(test)]
mod tests {
    use std::collections::{HashMap, HashSet};

    use super::{
        AuthorizationDecision, AuthzTaskJoinSet, BatchCheckResults, CatalogActionCheckItem,
        CatalogActionCheckOperation, CatalogActionsBatchCheckResult, CatalogServerAction,
        DeterminingFactor, MustUse, UserOrRole, audit_authorizations, collect_authz_results,
        record_decisions,
    };
    use crate::service::authz::{PolicyEffect, PolicyEvaluationError, PolicyEvaluationErrorKind};

    fn policy(policy_id: &str) -> DeterminingFactor {
        DeterminingFactor::Policy {
            policy_id: policy_id.to_string(),
            name: None,
            effect: PolicyEffect::Permit,
            source: None,
        }
    }

    fn evaluation_error(policy_id: &str) -> PolicyEvaluationError {
        PolicyEvaluationError {
            policy_id: policy_id.to_string(),
            name: None,
            effect: PolicyEffect::Forbid,
            source: None,
            kind: PolicyEvaluationErrorKind::AttributeDoesNotExist,
        }
    }

    /// `UserOrRole` is externally tagged, so exactly one key is a user *or* a role.
    /// Serde is the only thing enforcing that: the published schema makes both properties
    /// optional (see the note on the type), so this test pins the sole remaining guard.
    /// Were serde ever to start accepting both, or neither, nothing would reject it.
    #[test]
    fn a_principal_names_exactly_one_of_user_and_role() {
        assert!(serde_json::from_str::<UserOrRole>(r#"{"user":"oidc~alice"}"#).is_ok());
        assert!(
            serde_json::from_str::<UserOrRole>(
                r#"{"user":"oidc~alice","role":"00000000-0000-0000-0000-000000000001"}"#
            )
            .is_err(),
            "naming both a user and a role must be rejected"
        );
        assert!(serde_json::from_str::<UserOrRole>("{}").is_err());
    }

    /// The response wire shape of `determined-by`: a tagged union, one entry
    /// per factor, so a generated client can dispatch on `type`. And of
    /// `evaluation-errors`: the policy and what failed, no message.
    #[test]
    fn a_result_serialises_the_factors_and_errors_of_its_decision() {
        let result = CatalogActionsBatchCheckResult {
            id: Some("check-1".to_string()),
            allowed: true,
            determined_by: vec![
                DeterminingFactor::Policy {
                    policy_id: "policy0".to_string(),
                    name: Some("allow-marketing-read".to_string()),
                    effect: PolicyEffect::Permit,
                    source: Some("warehouse".to_string()),
                },
                DeterminingFactor::SystemAuthority {
                    source: Some("instance-admin".to_string()),
                    reason: None,
                },
            ],
            evaluation_errors: vec![PolicyEvaluationError {
                policy_id: "policy1".to_string(),
                name: Some("forbid-untagged".to_string()),
                effect: PolicyEffect::Forbid,
                source: Some("warehouse".to_string()),
                kind: PolicyEvaluationErrorKind::EntityDoesNotExist,
            }],
        };

        let json = serde_json::to_value(&result).expect("the result must serialise");
        assert_eq!(
            json,
            serde_json::json!({
                "id": "check-1",
                "allowed": true,
                "determined-by": [
                    {
                        "type": "policy",
                        "policy-id": "policy0",
                        "name": "allow-marketing-read",
                        "effect": "permit",
                        "source": "warehouse",
                    },
                    {
                        "type": "system-authority",
                        "source": "instance-admin",
                    },
                ],
                "evaluation-errors": [
                    {
                        "policy-id": "policy1",
                        "name": "forbid-untagged",
                        "effect": "forbid",
                        "source": "warehouse",
                        "kind": "entity-does-not-exist",
                    },
                ],
            })
        );
        assert_eq!(
            serde_json::from_value::<CatalogActionsBatchCheckResult>(json)
                .expect("the response must round-trip"),
            result
        );
    }

    /// An admission-gate factor names the gate, and the check that refused the
    /// user when the gate names one.
    #[test]
    fn an_admission_gate_factor_round_trips_with_and_without_its_check() {
        let with_check = DeterminingFactor::AdmissionGate {
            gate: "gate-a".to_string(),
            check: Some("check-a".to_string()),
        };
        let json = serde_json::to_value(&with_check).expect("the factor must serialise");
        assert_eq!(
            json,
            serde_json::json!({"type": "admission-gate", "gate": "gate-a", "check": "check-a"})
        );
        assert_eq!(
            serde_json::from_value::<DeterminingFactor>(json).expect("the factor must round-trip"),
            with_check
        );

        let without_check = DeterminingFactor::AdmissionGate {
            gate: "gate-a".to_string(),
            check: None,
        };
        let json = serde_json::to_value(&without_check).expect("the factor must serialise");
        assert_eq!(
            json,
            serde_json::json!({"type": "admission-gate", "gate": "gate-a"})
        );
        assert_eq!(
            serde_json::from_value::<DeterminingFactor>(json).expect("the factor must round-trip"),
            without_check
        );
    }

    /// `kind` is an open list: the API schema publishes it as a plain string, and a later
    /// release may add a kind. A result from a newer server that names a kind this version
    /// does not know is read, with the kind as `other`.
    #[test]
    fn a_result_naming_a_kind_from_a_later_release_reads_it_as_other() {
        let from_newer_server = serde_json::json!({
            "allowed": true,
            "determined-by": [],
            "evaluation-errors": [{
                "policy-id": "policy1",
                "effect": "forbid",
                "kind": "a-kind-from-a-later-release",
            }],
        });

        let result = serde_json::from_value::<CatalogActionsBatchCheckResult>(from_newer_server)
            .expect("a result with an unknown kind must be read");

        assert_eq!(
            result.evaluation_errors,
            vec![PolicyEvaluationError {
                policy_id: "policy1".to_string(),
                name: None,
                effect: PolicyEffect::Forbid,
                source: None,
                kind: PolicyEvaluationErrorKind::Other,
            }]
        );
    }

    /// An authorizer that reports no factors and no errors (`allow-all`,
    /// OpenFGA) gets both lists written, empty.
    #[test]
    fn both_lists_are_written_when_the_authorizer_reports_nothing() {
        let result = CatalogActionsBatchCheckResult {
            id: None,
            allowed: false,
            determined_by: Vec::new(),
            evaluation_errors: Vec::new(),
        };

        assert_eq!(
            serde_json::to_value(&result).expect("the result must serialise"),
            serde_json::json!({"allowed": false, "determined-by": [], "evaluation-errors": []})
        );
    }

    /// A check that asks two actions, both allowed, is explained by both decisions. A factor
    /// and an error that both decisions report appear once.
    #[test]
    fn two_decisions_of_one_check_list_a_shared_factor_and_error_once() {
        let decision = |own: &str| AuthorizationDecision {
            allowed: true,
            determined_by: vec![policy("shared"), policy(own)],
            evaluation_errors: vec![evaluation_error("skipped"), evaluation_error(own)],
        };
        let mut results = vec![CatalogActionsBatchCheckResult {
            id: None,
            allowed: false,
            determined_by: Vec::new(),
            evaluation_errors: Vec::new(),
        }];

        record_decisions(
            &mut results,
            &mut HashSet::new(),
            [(0, decision("first")), (0, decision("second"))],
        );

        assert!(results[0].allowed);
        assert_eq!(
            results[0].determined_by,
            vec![policy("shared"), policy("first"), policy("second")]
        );
        assert_eq!(
            results[0].evaluation_errors,
            vec![
                evaluation_error("skipped"),
                evaluation_error("first"),
                evaluation_error("second"),
            ]
        );
    }

    /// A check denied by one of its decisions is explained by its denials alone: what the
    /// decisions that allowed reported, before or after, is not on it.
    #[test]
    fn a_denied_check_lists_only_what_its_denials_reported() {
        let decision = |allowed: bool, own: &str| AuthorizationDecision {
            allowed,
            determined_by: vec![policy(own)],
            evaluation_errors: vec![evaluation_error(own)],
        };
        let mut results = vec![CatalogActionsBatchCheckResult {
            id: None,
            allowed: false,
            determined_by: Vec::new(),
            evaluation_errors: Vec::new(),
        }];

        record_decisions(
            &mut results,
            &mut HashSet::new(),
            [
                (0, decision(true, "allow-before")),
                (0, decision(false, "deny-first")),
                (0, decision(true, "allow-after")),
                (0, decision(false, "deny-second")),
            ],
        );

        assert!(!results[0].allowed);
        assert_eq!(
            results[0].determined_by,
            vec![policy("deny-first"), policy("deny-second")]
        );
        assert_eq!(
            results[0].evaluation_errors,
            vec![
                evaluation_error("deny-first"),
                evaluation_error("deny-second")
            ]
        );
    }

    /// The audit entry of a check carries the errors of its result, as it carries the factors.
    #[test]
    fn the_audit_entry_of_a_check_carries_its_evaluation_errors() {
        let check = CatalogActionCheckItem {
            id: None,
            identity: None,
            operation: CatalogActionCheckOperation::Server {
                action: CatalogServerAction::ListUsers,
            },
        };
        let answered = BatchCheckResults {
            results: vec![CatalogActionsBatchCheckResult {
                id: None,
                allowed: true,
                determined_by: vec![policy("allow-listing")],
                evaluation_errors: vec![evaluation_error("skipped")],
            }],
            stored_paths: HashMap::new(),
        };

        let entries = audit_authorizations(&[check], Some(&answered), None);

        assert_eq!(entries[0].determined_by, vec![policy("allow-listing")]);
        assert_eq!(
            entries[0].evaluation_errors,
            vec![evaluation_error("skipped")]
        );
    }

    /// Each decision's factors land on the result slot the decision belongs to.
    #[tokio::test]
    async fn results_carry_the_factors_of_their_own_decision() {
        let factor = DeterminingFactor::Policy {
            policy_id: "policy0".to_string(),
            name: Some("allow-marketing-read".to_string()),
            effect: PolicyEffect::Permit,
            source: None,
        };
        let mut tasks: AuthzTaskJoinSet = tokio::task::JoinSet::new();
        let spawned = factor.clone();
        tasks.spawn(async move {
            Ok((
                vec![1_usize, 0_usize],
                MustUse::from(vec![
                    AuthorizationDecision::new(true, vec![spawned]),
                    AuthorizationDecision::deny(),
                ]),
            ))
        });
        let mut results = vec![
            CatalogActionsBatchCheckResult {
                id: None,
                allowed: true,
                determined_by: Vec::new(),
                evaluation_errors: Vec::new(),
            },
            CatalogActionsBatchCheckResult {
                id: None,
                allowed: true,
                determined_by: Vec::new(),
                evaluation_errors: Vec::new(),
            },
        ];

        collect_authz_results(&mut tasks, &mut results)
            .await
            .expect("collecting the decisions must succeed");

        assert!(results[1].allowed);
        assert_eq!(results[1].determined_by, vec![factor]);
        assert!(!results[0].allowed);
        assert!(results[0].determined_by.is_empty());
    }
}
