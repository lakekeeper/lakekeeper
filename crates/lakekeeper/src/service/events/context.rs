use std::{collections::BTreeMap, sync::Arc};

use iceberg::TableIdent;
use iceberg_ext::catalog::{TableUpdateKind, rest::ErrorModel};
use lakekeeper_io::s3::S3Location;
use serde::{Deserialize, Serialize};
use strum::VariantArray;

use crate::{
    ProjectId, WarehouseId,
    api::{
        ArcRequestMetadata, RequestMetadata,
        management::v1::{
            check::{
                CatalogActionCheckItem, CatalogActionCheckOperation, NamespaceIdentOrUuid,
                TabularIdentOrUuid,
            },
            task_queue::ScheduleTaskRequest,
            tasks::{ControlTasksRequest, ListTasksRequest},
        },
    },
    audit::{IdentitySnapshotRecord, Wire, audit_part},
    service::{
        ArcProjectId, ArcResolvedWarehouse, ArcRoleIdent, GenericTableIdentOrId, GenericTableInfo,
        NamespaceId, NamespaceIdentOrId, NamespaceWithParent, RoleId, ServerId, TableIdentOrId,
        TableInfo, TabularId, TagDefinitionId, UserId, ViewIdentOrId, ViewInfo,
        authn::ArcUserId,
        authz::{
            ActionDescriptor, CatalogGenericTableAction, CatalogTableAction, CatalogViewAction,
            EventAction, PrincipalScope, PrivilegeScope, ResourceType, RootLevelGrants,
            UserOrRoleId,
        },
        events::{
            Authorization, AuthorizationError, AuthorizationFailedEvent,
            AuthorizationFailureReason, AuthorizationFailureSource, AuthorizationSucceededEvent,
            EventDispatcher, IdempotentReplayEvent, backends::audit::SubjectRecord,
            dispatch::dispatch_inline_or_spawn,
        },
        idempotency::IdempotencyKey,
        storage::StoragePermissions,
        tasks::TaskId,
    },
};

/// A field that can appear on an `entity` object in an audit record.
///
/// A closed set: `#[audit_part]` derives every wire name from the variant, and `VARIANTS`
/// drives the tests that require every field to be documented.
#[audit_part(keys_of = "entity")]
#[derive(Clone, Copy, Debug, PartialEq, Eq, PartialOrd, Ord, Hash, VariantArray)]
pub enum EntityField {
    /// The server.
    ServerId,
    /// The containing project.
    ProjectId,
    /// The containing warehouse.
    WarehouseId,
    /// The namespace's name, its levels joined by `.`.
    Namespace,
    /// The namespace's id.
    NamespaceId,
    /// The table's name, qualified by its namespace.
    Table,
    /// The table's id.
    TableId,
    /// The table's storage location.
    TableLocation,
    /// The view's name, qualified by its namespace.
    View,
    /// The view's id.
    ViewId,
    /// The task's id.
    TaskId,
    /// The role's id in this catalog.
    RoleId,
    /// The role's id in the source it came from.
    RoleSourceId,
    /// The provider the role was resolved from.
    RoleProviderId,
    /// The user's id.
    UserId,
    /// The generic table's name, qualified by its namespace.
    GenericTable,
    /// The generic table's id.
    GenericTableId,
    /// The tag definition's id.
    TagDefinitionId,
}

// Constant aliases of the variants, used by call sites throughout the crate.
pub const FIELD_NAME_SERVER_ID: EntityField = EntityField::ServerId;
pub const FIELD_NAME_PROJECT_ID: EntityField = EntityField::ProjectId;
pub const FIELD_NAME_WAREHOUSE_ID: EntityField = EntityField::WarehouseId;
pub const FIELD_NAME_NAMESPACE: EntityField = EntityField::Namespace;
pub const FIELD_NAME_NAMESPACE_ID: EntityField = EntityField::NamespaceId;
pub const FIELD_NAME_TABLE: EntityField = EntityField::Table;
pub const FIELD_NAME_TABLE_ID: EntityField = EntityField::TableId;
pub const FIELD_NAME_TABLE_LOCATION: EntityField = EntityField::TableLocation;
pub const FIELD_NAME_VIEW: EntityField = EntityField::View;
pub const FIELD_NAME_VIEW_ID: EntityField = EntityField::ViewId;
pub const FIELD_NAME_TASK_ID: EntityField = EntityField::TaskId;
pub const FIELD_NAME_ROLE_ID: EntityField = EntityField::RoleId;
pub const FIELD_NAME_ROLE_SOURCE_ID: EntityField = EntityField::RoleSourceId;
pub const FIELD_NAME_ROLE_PROVIDER_ID: EntityField = EntityField::RoleProviderId;
pub const FIELD_NAME_USER_ID: EntityField = EntityField::UserId;
pub const FIELD_NAME_GENERIC_TABLE: EntityField = EntityField::GenericTable;
pub const FIELD_NAME_GENERIC_TABLE_ID: EntityField = EntityField::GenericTableId;
pub const FIELD_NAME_TAG_DEFINITION_ID: EntityField = EntityField::TagDefinitionId;

/// One handler-supplied `context` entry: what the handler recorded, and the emitter whose
/// key vocabulary the key came from.
///
/// The emitter is kept so the record can name every product that contributed to it. Built
/// only by `push_extra_context`, which knows the emitter from the key's type.
#[derive(Debug, Clone, PartialEq)]
pub struct ContextEntry {
    /// What the handler recorded.
    pub value: serde_json::Value,
    /// The emitter that declared the key.
    pub emitter: crate::audit::EmitterStamp,
}

impl ContextEntry {
    /// The entry a key holding its value makes, attributed to the key's emitter.
    pub(crate) fn of<K: crate::audit::RecordContextKey>(key: &K) -> Self {
        Self {
            value: key.value(),
            emitter: crate::audit::EmitterStamp::of::<K::Emitter>(),
        }
    }
}

/// The keys Lakekeeper's own handlers put into an authorization record's `context` object.
///
/// A value is a string unless the key declares a shape. Another emitter declares its own enum
/// with `#[audit_part(keys_of = "context")]`; a test rejects two vocabularies declaring the
/// same key.
#[audit_part(keys_of = "context")]
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum HandlerContextKey {
    /// Whether the user creation was the caller provisioning itself.
    SelfProvisioning(bool),
    /// Which operation invoked this one, when a handler acts on behalf of another.
    InvokedBy(Wire<InvokingOperation>),
    /// The task queue an operation addressed.
    QueueName(String),
    /// The id of the entity a task operation addressed.
    EntityId(String),
    /// Whether a grant read asked about the caller's own grants.
    SelfRead(bool),
}

/// An operation that performs an authorized action on behalf of itself.
#[audit_part(field = "invoked_by")]
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum InvokingOperation {
    /// Registering a table with `overwrite`, which drops the table it replaces.
    RegisterTableOverwrite,
}

/// The `entity_type` of an audit record's `entity` object.
///
/// The values follow the management API's `ResourceType` spelling, hyphens included, so they
/// are marked `external_values`.
#[audit_part(field = "entity_type", external_values)]
#[audit(rename_all = "kebab-case")]
#[derive(Clone, Copy, Debug, PartialEq, Eq, PartialOrd, Ord, Hash, VariantArray)]
pub enum EntityType {
    Server,
    Project,
    Warehouse,
    Namespace,
    Table,
    View,
    Task,
    Role,
    User,
    GenericTable,
    Tag,
}

// Constant aliases of the variants, used by call sites throughout the crate.
pub const ENTITY_TYPE_SERVER: EntityType = EntityType::Server;
pub const ENTITY_TYPE_PROJECT: EntityType = EntityType::Project;
pub const ENTITY_TYPE_WAREHOUSE: EntityType = EntityType::Warehouse;
pub const ENTITY_TYPE_NAMESPACE: EntityType = EntityType::Namespace;
pub const ENTITY_TYPE_TABLE: EntityType = EntityType::Table;
pub const ENTITY_TYPE_VIEW: EntityType = EntityType::View;
pub const ENTITY_TYPE_TASK: EntityType = EntityType::Task;
pub const ENTITY_TYPE_ROLE: EntityType = EntityType::Role;
pub const ENTITY_TYPE_USER: EntityType = EntityType::User;
pub const ENTITY_TYPE_GENERIC_TABLE: EntityType = EntityType::GenericTable;
pub const ENTITY_TYPE_TAG: EntityType = EntityType::Tag;

/// The assignment relations the assignments API writes, spelled as the `OpenFGA` model writes
/// them.
///
/// The variants are the union of the relation strings the assignment types write, so a value
/// here is the same string the authorizer stores. The names follow the model's spelling, which
/// is why they are marked `external_values`.
#[audit_part(field = "relation", external_values)]
#[audit(rename_all = "snake_case")]
#[derive(
    Debug,
    Clone,
    Copy,
    PartialEq,
    Eq,
    Hash,
    Serialize,
    Deserialize,
    strum::VariantArray,
    strum::EnumString,
)]
#[serde(rename_all = "snake_case")]
#[strum(serialize_all = "snake_case")]
pub enum AssignmentRelation {
    /// The `admin` relation on a server.
    Admin,
    /// The `operator` relation on a server.
    Operator,
    /// Membership of a role.
    Assignee,
    /// Owning the resource.
    Ownership,
    /// Applying a governance tag.
    Apply,
    /// Administration of a project.
    ProjectAdmin,
    /// Management of a project's security settings.
    SecurityAdmin,
    /// Management of a project's data.
    DataAdmin,
    /// Creating roles in a project.
    RoleCreator,
    /// Creating tag definitions in a project.
    TagCreator,
    /// Passing grants on a resource to other principals.
    PassGrants,
    /// Managing grants on a resource.
    ManageGrants,
    /// Reading a resource's metadata.
    Describe,
    /// Reading a resource's data.
    Select,
    /// Creating a resource.
    Create,
    /// Writing a resource's data.
    Write,
    /// Modifying a resource.
    Modify,
    /// Managing governance tags on a resource.
    ManageTags,
}

/// A field that can appear in an `action` object's context in an audit record.
///
/// A closed set: `#[audit_part]` names every variant on the wire, and the tests require every
/// field to be documented and covered.
#[audit_part(keys_of = "action")]
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum ActionContextKey {
    /// `true` when the client asked a revocation to proceed despite grants it could not revoke.
    AllowPartial(bool),
    /// The storage location the client requested.
    BaseLocation(String),
    /// RFC 3339 time: only grants created before it are in range. Absent when the request does not narrow on it.
    CreatedBefore(String),
    /// The number of entries the request asked to delete, before deduplication.
    Deletes(i64),
    /// Where the entity is being moved to: for a namespace, its full new path; for a table,
    /// view or generic table, the path of the destination namespace, without the new name.
    Destination(Vec<String>),
    /// `true` when the call only reports what it would do and changes nothing.
    DryRun(bool),
    /// `true` when the client asked to force the operation. Also `true` on the drop of an active
    /// table that a register with `overwrite` replaces with another table (a different table
    /// UUID) in a warehouse with soft deletion.
    Force(bool),
    /// The table format the client requested.
    Format(String),
    /// The generic-table id the client requested.
    GenericTableId(String),
    /// The name the client asked to create.
    Name(String),
    /// The privileges named when `privilege_scope` is `only`; `[]` when it is `every`.
    NarrowedPrivileges(Vec<String>),
    /// The one principal whose grants are in range, as `{"user": …}` or `{"role": …}`, present when `principal_scope` is `one`. A user also carries `email` when audit records carry emails and it is known.
    Principal(SubjectRecord<'static>),
    /// `every` when the request reaches the grants of every principal, `one` when it names one in `principal`.
    PrincipalScope(Wire<PrincipalScope>),
    /// The distinct principals the request names, as `{"user": …}` or `{"role": …}`. A user also carries `email` when audit records carry emails and it is known.
    Principals(Vec<SubjectRecord<'static>>),
    /// `every` when the request reaches every privilege a matching grant can carry, `only` when it names a set.
    PrivilegeScope(Wire<PrivilegeScope>),
    /// The distinct privilege names the request names. `[]` on a revocation that names none, which means every privilege.
    Privileges(Vec<String>),
    /// The project id the client requested.
    ProjectId(String),
    /// The properties the client supplied, verbatim. The keys are the client's data.
    Properties(BTreeMap<String, String>),
    /// `true` when the client asked to purge the data.
    Purge(bool),
    /// `true` when the client asked for a recursive delete.
    Recursive(bool),
    /// The assignment relations the request names, from the relation vocabulary.
    Relations(Vec<Wire<AssignmentRelation>>),
    /// The property keys being removed.
    RemovedProperties(Vec<String>),
    /// The role provider the client named.
    RequestedProviderId(String),
    /// The source id the client named.
    RequestedSourceId(String),
    /// The resource kinds the request reaches.
    ResourceTypes(Vec<Wire<ResourceType>>),
    /// `included` when the addressed resource's own grants are in range, `excluded` when only those beneath it are.
    RootLevel(Wire<RootLevelGrants>),
    /// Where the entity is being moved from: for a namespace, its current full path; for a
    /// table, view or generic table, the path of the namespace it leaves.
    Source(Vec<String>),
    /// The table id the client requested.
    TableId(String),
    /// The branch or tag references the commit targets.
    TargetRefs(Vec<String>),
    /// The kinds of update the commit contains.
    UpdateKinds(Vec<Wire<TableUpdateKind>>),
    /// The properties being set, verbatim. The keys are the client's data.
    UpdatedProperties(BTreeMap<String, String>),
    /// The view id from the metadata file a view is registered from.
    ViewId(String),
    /// The number of entries the request asked to write, before deduplication.
    Writes(i64),
}

// ── Traits ──────────────────────────────────────────────────────────────────

// Marker trait to indicate resolution state
pub trait ResolutionState: Clone + Send + Sync {}

/// A single key-value descriptor for an entity: `warehouse_id` = `abc-123`.
#[derive(Clone, Debug)]
pub struct EntityDescriptorField {
    pub key: EntityField,
    pub value: String,
}

impl EntityDescriptorField {
    pub fn new(key: EntityField, value: &impl ToString) -> Self {
        Self {
            key,
            value: value.to_string(),
        }
    }
}

/// All fields describing one logical entity — for a table, `warehouse_id`, `namespace`
/// and `name`.
#[derive(Clone, Debug)]
pub struct EntityDescriptor {
    pub fields: Vec<EntityDescriptorField>,
    pub entity_type: EntityType,
}

impl EntityDescriptor {
    #[must_use]
    pub fn new(entity_type: EntityType) -> Self {
        Self {
            fields: Vec::new(),
            entity_type,
        }
    }

    #[must_use]
    pub fn field(mut self, key: EntityField, value: &impl ToString) -> Self {
        self.fields.push(EntityDescriptorField::new(key, value));
        self
    }
}

/// The full set of entities involved in an event
#[derive(Clone, Debug)]
pub struct EventEntities {
    pub entities: Vec<EntityDescriptor>,
}

impl EventEntities {
    #[must_use]
    pub fn one(descriptor: EntityDescriptor) -> Self {
        Self {
            entities: vec![descriptor],
        }
    }

    pub fn many(descriptors: impl IntoIterator<Item = EntityDescriptor>) -> Self {
        Self {
            entities: descriptors.into_iter().collect(),
        }
    }
}

pub trait UserProvidedEntity: 'static + Send + Sync + std::fmt::Debug {
    /// A list of key-value pairs representing the user-provided entity in log messages.
    fn event_entities(&self) -> EventEntities;
}

pub trait APIEventActions: 'static + Send + Sync + std::fmt::Debug {
    /// A list of string representations of the actions being performed, for use in log messages.
    fn event_actions(&self) -> Vec<ActionDescriptor>;
}

// Marker trait to indicate authorization state
pub trait AuthzState: Clone + Send + Sync {}

// ── Resolution type states ──────────────────────────────────────────────────

// Type state: Entity has not been resolved yet
#[derive(Clone, Debug)]
pub struct Unresolved;
impl ResolutionState for Unresolved {}

// Type state: Entity has been resolved with data
#[derive(Clone, Debug)]
pub struct Resolved<T: Clone + Send + Sync> {
    pub data: T,
}
impl<T: Clone + Send + Sync> ResolutionState for Resolved<T> {}

// ── Authorization type states ───────────────────────────────────────────────

#[derive(Clone, Debug)]
pub struct AuthzUnchecked;
impl AuthzState for AuthzUnchecked {}

#[derive(Clone, Debug)]
pub struct AuthzChecked;
impl AuthzState for AuthzChecked {}

// ── Resolved data types ─────────────────────────────────────────────────────

#[derive(Clone, Debug)]
pub struct ResolvedNamespace {
    pub warehouse: ArcResolvedWarehouse,
    pub namespace: NamespaceWithParent,
}

#[derive(Clone, Debug)]
pub struct ResolvedTable {
    pub warehouse: ArcResolvedWarehouse,
    pub table: Arc<TableInfo>,
    pub storage_permissions: Option<StoragePermissions>,
}

#[derive(Clone, Debug)]
pub struct ResolvedView {
    pub warehouse: ArcResolvedWarehouse,
    pub view: Arc<ViewInfo>,
}

#[derive(Clone, Debug)]
pub struct ResolvedGenericTable {
    pub warehouse: ArcResolvedWarehouse,
    pub generic_table: Arc<GenericTableInfo>,
    pub storage_permissions: Option<StoragePermissions>,
}

// ── User-provided entity types ──────────────────────────────────────────────

#[derive(Clone, Debug)]
pub struct UserProvidedNamespace {
    pub warehouse_id: WarehouseId,
    pub namespace: NamespaceIdentOrId,
}

impl UserProvidedNamespace {
    pub fn new(warehouse_id: WarehouseId, namespace: impl Into<NamespaceIdentOrId>) -> Self {
        Self {
            warehouse_id,
            namespace: namespace.into(),
        }
    }
}

impl UserProvidedEntity for UserProvidedNamespace {
    fn event_entities(&self) -> EventEntities {
        let desc = EntityDescriptor::new(ENTITY_TYPE_NAMESPACE)
            .field(FIELD_NAME_WAREHOUSE_ID, &self.warehouse_id);
        EventEntities::one(match &self.namespace {
            NamespaceIdentOrId::Name(ident) => desc.field(FIELD_NAME_NAMESPACE, ident),
            NamespaceIdentOrId::Id(id) => desc.field(FIELD_NAME_NAMESPACE_ID, id),
        })
    }
}

#[derive(Hash, Clone, Debug, PartialEq, Eq)]
pub enum UserProvidedRole {
    Id {
        role_id: RoleId,
    },
    Ident {
        project_id: ProjectId,
        ident: ArcRoleIdent,
    },
}

impl std::fmt::Display for UserProvidedRole {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            UserProvidedRole::Id { role_id } => write!(f, "Role(id={role_id})"),
            UserProvidedRole::Ident { project_id, ident } => write!(
                f,
                "Role(provider_id={}, source_id={}, project_id={})",
                ident.provider_id(),
                ident.source_id(),
                project_id
            ),
        }
    }
}

impl UserProvidedEntity for UserProvidedRole {
    fn event_entities(&self) -> EventEntities {
        let desc = EntityDescriptor::new(ENTITY_TYPE_ROLE);
        EventEntities::one(match self {
            UserProvidedRole::Id { role_id } => desc.field(FIELD_NAME_ROLE_ID, role_id),
            UserProvidedRole::Ident { project_id, ident } => {
                let desc = desc
                    .field(FIELD_NAME_PROJECT_ID, project_id)
                    .field(FIELD_NAME_ROLE_PROVIDER_ID, ident.provider_id());
                if crate::service::events::backends::audit::parts::include_role_source_id() {
                    desc.field(FIELD_NAME_ROLE_SOURCE_ID, ident.source_id())
                } else {
                    desc
                }
            }
        })
    }
}

#[derive(Clone, Debug)]
pub struct UserProvidedTable {
    pub warehouse_id: WarehouseId,
    pub table: TableIdentOrId,
}

impl UserProvidedEntity for UserProvidedTable {
    fn event_entities(&self) -> EventEntities {
        let desc = EntityDescriptor::new(ENTITY_TYPE_TABLE)
            .field(FIELD_NAME_WAREHOUSE_ID, &self.warehouse_id);
        EventEntities::one(match &self.table {
            TableIdentOrId::Ident(ident) => desc
                .field(FIELD_NAME_NAMESPACE, &ident.namespace)
                .field(FIELD_NAME_TABLE, &ident.name),
            TableIdentOrId::Id(id) => desc.field(FIELD_NAME_TABLE_ID, id),
        })
    }
}

#[derive(Clone, Debug)]
pub struct UserProvidedTableLocation {
    pub warehouse_id: WarehouseId,
    pub table_location: Arc<S3Location>,
}

impl UserProvidedEntity for UserProvidedTableLocation {
    fn event_entities(&self) -> EventEntities {
        EventEntities::one(
            EntityDescriptor::new(ENTITY_TYPE_TABLE)
                .field(FIELD_NAME_WAREHOUSE_ID, &self.warehouse_id)
                .field(FIELD_NAME_TABLE_LOCATION, &self.table_location),
        )
    }
}

#[derive(Clone, Debug)]
pub struct UserProvidedTabularsIDs {
    pub warehouse_id: WarehouseId,
    pub tabulars: Vec<TabularId>,
}

impl UserProvidedEntity for UserProvidedTabularsIDs {
    fn event_entities(&self) -> EventEntities {
        EventEntities::many(self.tabulars.iter().map(|id| {
            match id {
                TabularId::Table(table_id) => EntityDescriptor::new(ENTITY_TYPE_TABLE)
                    .field(FIELD_NAME_WAREHOUSE_ID, &self.warehouse_id)
                    .field(FIELD_NAME_TABLE_ID, table_id),
                TabularId::View(view_id) => EntityDescriptor::new(ENTITY_TYPE_VIEW)
                    .field(FIELD_NAME_WAREHOUSE_ID, &self.warehouse_id)
                    .field(FIELD_NAME_VIEW_ID, view_id),
                TabularId::GenericTable(generic_table_id) => {
                    EntityDescriptor::new(ENTITY_TYPE_GENERIC_TABLE)
                        .field(FIELD_NAME_WAREHOUSE_ID, &self.warehouse_id)
                        .field(FIELD_NAME_GENERIC_TABLE_ID, generic_table_id)
                }
            }
        }))
    }
}

#[derive(Clone, Debug)]
pub struct UserProvidedTableIdents {
    pub warehouse_id: WarehouseId,
    pub tables: Vec<TableIdent>,
}

impl UserProvidedEntity for UserProvidedTableIdents {
    fn event_entities(&self) -> EventEntities {
        EventEntities::many(self.tables.iter().map(|t| {
            EntityDescriptor::new(ENTITY_TYPE_TABLE)
                .field(FIELD_NAME_WAREHOUSE_ID, &self.warehouse_id)
                .field(FIELD_NAME_NAMESPACE, &t.namespace)
                .field(FIELD_NAME_TABLE, &t.name)
        }))
    }
}

#[derive(Clone, Debug)]
pub struct UserProvidedView {
    pub warehouse_id: WarehouseId,
    pub view: ViewIdentOrId,
}

impl UserProvidedEntity for UserProvidedView {
    fn event_entities(&self) -> EventEntities {
        let desc = EntityDescriptor::new(ENTITY_TYPE_VIEW)
            .field(FIELD_NAME_WAREHOUSE_ID, &self.warehouse_id);
        EventEntities::one(match &self.view {
            ViewIdentOrId::Ident(ident) => desc
                .field(FIELD_NAME_NAMESPACE, &ident.namespace)
                .field(FIELD_NAME_VIEW, &ident.name),
            ViewIdentOrId::Id(id) => desc.field(FIELD_NAME_VIEW_ID, id),
        })
    }
}

#[derive(Clone, Debug)]
pub struct UserProvidedGenericTable {
    pub warehouse_id: WarehouseId,
    pub generic_table: GenericTableIdentOrId,
}

impl UserProvidedGenericTable {
    #[must_use]
    pub fn new(warehouse_id: WarehouseId, generic_table: impl Into<GenericTableIdentOrId>) -> Self {
        Self {
            warehouse_id,
            generic_table: generic_table.into(),
        }
    }
}

impl UserProvidedEntity for UserProvidedGenericTable {
    fn event_entities(&self) -> EventEntities {
        let desc = EntityDescriptor::new(ENTITY_TYPE_GENERIC_TABLE)
            .field(FIELD_NAME_WAREHOUSE_ID, &self.warehouse_id);
        EventEntities::one(match &self.generic_table {
            GenericTableIdentOrId::Ident(ident) => desc
                .field(FIELD_NAME_NAMESPACE, &ident.namespace)
                .field(FIELD_NAME_GENERIC_TABLE, &ident.name),
            GenericTableIdentOrId::Id(id) => desc.field(FIELD_NAME_GENERIC_TABLE_ID, id),
        })
    }
}

#[derive(Clone, Debug)]
pub struct UserProvidedTask {
    pub warehouse_id: WarehouseId,
    pub task_id: TaskId,
}
impl UserProvidedEntity for UserProvidedTask {
    fn event_entities(&self) -> EventEntities {
        EventEntities::one(
            EntityDescriptor::new(ENTITY_TYPE_TASK)
                .field(FIELD_NAME_WAREHOUSE_ID, &self.warehouse_id)
                .field(FIELD_NAME_TASK_ID, &self.task_id),
        )
    }
}

impl UserProvidedEntity for (ServerId, Vec<CatalogActionCheckItem>) {
    fn event_entities(&self) -> EventEntities {
        EventEntities::many(self.1.iter().map(|item| {
            match &item.operation {
                CatalogActionCheckOperation::Server { .. } => {
                    EntityDescriptor::new(ENTITY_TYPE_SERVER).field(FIELD_NAME_SERVER_ID, &self.0)
                }
                CatalogActionCheckOperation::Project { project_id, .. } => match project_id {
                    Some(id) => {
                        EntityDescriptor::new(ENTITY_TYPE_PROJECT).field(FIELD_NAME_PROJECT_ID, id)
                    }
                    None => EntityDescriptor::new(ENTITY_TYPE_PROJECT)
                        .field(FIELD_NAME_PROJECT_ID, &"default"),
                },
                CatalogActionCheckOperation::Warehouse { warehouse_id, .. } => {
                    EntityDescriptor::new(ENTITY_TYPE_WAREHOUSE)
                        .field(FIELD_NAME_WAREHOUSE_ID, warehouse_id)
                }
                CatalogActionCheckOperation::Namespace { namespace, .. } => match namespace {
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
                        .field(FIELD_NAME_NAMESPACE, namespace),
                },
                CatalogActionCheckOperation::Table { table, .. } => match table {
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
                        .field(FIELD_NAME_NAMESPACE, namespace)
                        .field(FIELD_NAME_TABLE, table),
                },
                CatalogActionCheckOperation::View { view, .. }
                | CatalogActionCheckOperation::ViewInDefinerView { view }
                | CatalogActionCheckOperation::ViewReplace { view } => match view {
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
                        .field(FIELD_NAME_NAMESPACE, namespace)
                        .field(FIELD_NAME_VIEW, table),
                },
                CatalogActionCheckOperation::GenericTable { generic_table, .. } => {
                    match generic_table {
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
                            .field(FIELD_NAME_NAMESPACE, namespace)
                            .field(FIELD_NAME_GENERIC_TABLE, table),
                    }
                }
            }
        }))
    }
}

// Primitive entity impls
macro_rules! impl_user_provided_entity {
    ($ty:ty, $entity_type:expr, $field:expr) => {
        impl UserProvidedEntity for $ty {
            fn event_entities(&self) -> EventEntities {
                EventEntities::one(EntityDescriptor::new($entity_type).field($field, self))
            }
        }
    };
}

impl_user_provided_entity!(ServerId, ENTITY_TYPE_SERVER, FIELD_NAME_SERVER_ID);
impl_user_provided_entity!(ProjectId, ENTITY_TYPE_PROJECT, FIELD_NAME_PROJECT_ID);
impl_user_provided_entity!(WarehouseId, ENTITY_TYPE_WAREHOUSE, FIELD_NAME_WAREHOUSE_ID);
impl_user_provided_entity!(NamespaceId, ENTITY_TYPE_NAMESPACE, FIELD_NAME_NAMESPACE_ID);
impl_user_provided_entity!(UserId, ENTITY_TYPE_USER, FIELD_NAME_USER_ID);
impl_user_provided_entity!(RoleId, ENTITY_TYPE_ROLE, FIELD_NAME_ROLE_ID);
impl_user_provided_entity!(
    TagDefinitionId,
    ENTITY_TYPE_TAG,
    FIELD_NAME_TAG_DEFINITION_ID
);

// ── Action types ────────────────────────────────────────────────────────────

/// Actions named per endpoint, not per resource permission, for the handlers that build an
/// [`ActionDescriptor`] directly, without a `Catalog*Action`.
#[derive(
    Clone, Copy, Debug, PartialEq, Eq, strum_macros::EnumCount, strum_macros::VariantNames,
)]
#[audit_part(field = "action_name")]
#[strum(serialize_all = "snake_case")]
pub enum ManagementAction {
    SearchUsers,
    ListProjects,
    SearchTabulars,
    IntrospectPermissions,
    GetTaskDetails,
    ListTasks,
    ControlTasks,
    ScheduleTask,
    /// Apply a set of grants and revocations to one resource.
    // The handler assembles the context from the request body: see `ApplyGrants` in
    // `api::management::v1::grant`, whose fields these keys are.
    #[audit(carries = "deletes, principals, privileges, writes")]
    ApplyGrants,
    /// Revoke the grants in a range beneath one resource.
    // The handler assembles the context from the request body and the scope its gate is asked
    // with: see `RevokeSubtreeGrants` in `api::management::v1::grant`. The seven scope keys are
    // the ones `SubtreeGrantScope::context` writes. Also declared on the `Catalog*Action`
    // variants sharing this wire name; declaring them here keeps this variant self-contained.
    #[audit(
        carries = "allow_partial, created_before, dry_run, narrowed_privileges, principal, \
                   principal_scope, privilege_scope, privileges, resource_types, root_level"
    )]
    RevokeSubtreeGrants,
    /// Bootstrap the server: the caller becomes its first administrator.
    Bootstrap,
}

/// The actions the authentication layer checks.
#[derive(
    Clone, Copy, Debug, PartialEq, Eq, strum_macros::EnumCount, strum_macros::VariantNames,
)]
#[audit_part(field = "action_name")]
#[strum(serialize_all = "snake_case")]
pub enum AuthnAction {
    AssumeRole,
}
#[derive(Clone, Debug)]
pub struct ServerActionSearchUsers {}
impl APIEventActions for ServerActionSearchUsers {
    fn event_actions(&self) -> Vec<ActionDescriptor> {
        vec![
            ActionDescriptor::builder()
                .action_name(ManagementAction::SearchUsers.as_wire())
                .build(),
        ]
    }
}

#[derive(Clone, Debug)]
pub struct ServerActionBootstrap {}
impl APIEventActions for ServerActionBootstrap {
    fn event_actions(&self) -> Vec<ActionDescriptor> {
        vec![
            ActionDescriptor::builder()
                .action_name(ManagementAction::Bootstrap.as_wire())
                .build(),
        ]
    }
}

#[derive(Clone, Debug)]
pub struct ServerActionListProjects {}
impl APIEventActions for ServerActionListProjects {
    fn event_actions(&self) -> Vec<ActionDescriptor> {
        vec![
            ActionDescriptor::builder()
                .action_name(ManagementAction::ListProjects.as_wire())
                .build(),
        ]
    }
}

#[derive(Clone, Debug)]
pub struct WarehouseActionSearchTabulars {}
impl APIEventActions for WarehouseActionSearchTabulars {
    fn event_actions(&self) -> Vec<ActionDescriptor> {
        vec![
            ActionDescriptor::builder()
                .action_name(ManagementAction::SearchTabulars.as_wire())
                .build(),
        ]
    }
}

#[derive(Clone, Debug)]
pub struct IntrospectPermissions {}
impl APIEventActions for IntrospectPermissions {
    fn event_actions(&self) -> Vec<ActionDescriptor> {
        vec![
            ActionDescriptor::builder()
                .action_name(ManagementAction::IntrospectPermissions.as_wire())
                .build(),
        ]
    }
}

#[derive(Clone, Debug)]
pub struct GetTaskDetailsAction {}
impl APIEventActions for GetTaskDetailsAction {
    fn event_actions(&self) -> Vec<ActionDescriptor> {
        vec![
            ActionDescriptor::builder()
                .action_name(ManagementAction::GetTaskDetails.as_wire())
                .build(),
        ]
    }
}

impl APIEventActions for ListTasksRequest {
    fn event_actions(&self) -> Vec<ActionDescriptor> {
        vec![
            ActionDescriptor::builder()
                .action_name(ManagementAction::ListTasks.as_wire())
                .build(),
        ]
    }
}

impl APIEventActions for ControlTasksRequest {
    fn event_actions(&self) -> Vec<ActionDescriptor> {
        vec![
            ActionDescriptor::builder()
                .action_name(ManagementAction::ControlTasks.as_wire())
                .build(),
        ]
    }
}

impl APIEventActions for ScheduleTaskRequest {
    fn event_actions(&self) -> Vec<ActionDescriptor> {
        vec![
            ActionDescriptor::builder()
                .action_name(ManagementAction::ScheduleTask.as_wire())
                .build(),
        ]
    }
}

#[derive(Clone, Debug)]
pub struct TabularAction {
    pub table_action: CatalogTableAction,
    pub view_action: CatalogViewAction,
    pub generic_table_action: CatalogGenericTableAction,
}

impl APIEventActions for TabularAction {
    fn event_actions(&self) -> Vec<ActionDescriptor> {
        let table_actions = self.table_action.event_actions();
        let view_actions = self.view_action.event_actions();
        let generic_actions = self.generic_table_action.event_actions();
        let log_string = |d: &ActionDescriptor| d.log_string();
        // Collapse to a single descriptor when all three log identically — the
        // common case (e.g. all three are "undrop"). Otherwise emit each set
        // so audit logs can distinguish them.
        let table_eq_view = table_actions
            .iter()
            .map(log_string)
            .eq(view_actions.iter().map(log_string));
        let table_eq_generic = table_actions
            .iter()
            .map(log_string)
            .eq(generic_actions.iter().map(log_string));
        if table_eq_view && table_eq_generic {
            table_actions
        } else {
            let mut actions = table_actions;
            if !table_eq_view {
                actions.extend(view_actions);
            }
            if !table_eq_generic {
                actions.extend(generic_actions);
            }
            actions
        }
    }
}

/// A request that asks several actions of one kind records each of them.
impl<T: EventAction> APIEventActions for Vec<T> {
    fn event_actions(&self) -> Vec<ActionDescriptor> {
        self.iter()
            .flat_map(APIEventActions::event_actions)
            .collect()
    }
}

impl<T: EventAction> APIEventActions for T {
    fn event_actions(&self) -> Vec<ActionDescriptor> {
        vec![self.action_descriptor()]
    }
}

// ── APIEventContext ─────────────────────────────────────────────────────────

#[derive(Clone, Debug)]
pub struct APIEventContext<P, R, A, Z = AuthzUnchecked>
where
    P: UserProvidedEntity,
    R: ResolutionState,
    A: APIEventActions,
    Z: AuthzState,
{
    pub(super) request_metadata: ArcRequestMetadata,
    pub(super) dispatcher: EventDispatcher,
    pub(super) user_provided_entity: Arc<P>,
    pub(super) action: Arc<A>,
    pub(super) resolved_entity: R,
    pub(super) _authz: std::marker::PhantomData<Z>,
    pub(super) extra_context: BTreeMap<&'static str, ContextEntry>,
    /// When `Some`, replaces the per-(entity, action) default that
    /// `record_authorization_result`/`emit_authz_failure_event` would otherwise synthesise.
    /// Used by batch-style call sites (e.g. `introspect_permissions`) to
    /// attach one entry per inner check.
    pub(super) authorizations_override: Option<Vec<Authorization>>,
    /// When `Some`, the synthesised default authorisation entries are stamped
    /// with this principal in their `for_principal` field. Lets endpoints that
    /// introspect another user's permissions (`for_user=...`) record the
    /// audit-relevant principal without overriding the whole entry list.
    /// Ignored when `authorizations_override` is set.
    pub(super) for_principal_override: Option<UserOrRoleId>,
}

// ── Core impl (Unresolved) ──────────────────────────────────────────────────

impl<P: UserProvidedEntity, A: APIEventActions> APIEventContext<P, Unresolved, A, AuthzUnchecked> {
    /// Create a new context with request metadata, dispatcher, and user-provided entity (unresolved)
    #[must_use]
    pub fn new(
        request_metadata: ArcRequestMetadata,
        dispatcher: EventDispatcher,
        entity: P,
        action: A,
    ) -> APIEventContext<P, Unresolved, A, AuthzUnchecked> {
        APIEventContext {
            request_metadata,
            dispatcher,
            user_provided_entity: Arc::new(entity),
            resolved_entity: Unresolved,
            action: Arc::new(action),
            _authz: std::marker::PhantomData,
            extra_context: BTreeMap::new(),
            authorizations_override: None,
            for_principal_override: None,
        }
    }

    #[must_use]
    pub fn new_arc(
        request_metadata: ArcRequestMetadata,
        dispatcher: EventDispatcher,
        entity: Arc<P>,
        action: Arc<A>,
    ) -> APIEventContext<P, Unresolved, A, AuthzUnchecked> {
        APIEventContext {
            request_metadata,
            dispatcher,
            user_provided_entity: entity,
            resolved_entity: Unresolved,
            action,
            _authz: std::marker::PhantomData,
            extra_context: BTreeMap::new(),
            authorizations_override: None,
            for_principal_override: None,
        }
    }
}

impl<P: UserProvidedEntity, A: APIEventActions, Z: AuthzState>
    APIEventContext<P, Unresolved, A, Z>
{
    #[must_use]
    pub fn resolve<T>(self, resolved_data: T) -> APIEventContext<P, Resolved<T>, A, Z>
    where
        T: Clone + Send + Sync,
    {
        APIEventContext {
            request_metadata: self.request_metadata,
            dispatcher: self.dispatcher,
            user_provided_entity: self.user_provided_entity,
            resolved_entity: Resolved {
                data: resolved_data,
            },
            action: self.action,
            _authz: std::marker::PhantomData,
            extra_context: self.extra_context,
            authorizations_override: self.authorizations_override,
            for_principal_override: self.for_principal_override,
        }
    }
}

// ── Entity-specific constructors ────────────────────────────────────────────

impl<A: APIEventActions> APIEventContext<ServerId, Unresolved, A> {
    #[must_use]
    pub fn for_server(
        request_metadata: ArcRequestMetadata,
        dispatcher: EventDispatcher,
        action: A,
        server_id: ServerId,
    ) -> Self {
        Self::new(request_metadata, dispatcher, server_id, action)
    }
}

impl<A: APIEventActions> APIEventContext<ProjectId, Unresolved, A> {
    #[must_use]
    pub fn for_project(
        request_metadata: ArcRequestMetadata,
        dispatcher: EventDispatcher,
        project_id: ProjectId,
        action: A,
    ) -> Self {
        Self::new(request_metadata, dispatcher, project_id, action)
    }

    #[must_use]
    pub fn for_project_arc(
        request_metadata: ArcRequestMetadata,
        dispatcher: EventDispatcher,
        project_id: ArcProjectId,
        action: Arc<A>,
    ) -> Self {
        Self::new_arc(request_metadata, dispatcher, project_id, action)
    }
}

impl<A: APIEventActions> APIEventContext<UserId, Unresolved, A> {
    #[must_use]
    pub fn for_user(
        request_metadata: ArcRequestMetadata,
        dispatcher: EventDispatcher,
        user_id: ArcUserId,
        action: A,
    ) -> Self {
        Self::new_arc(request_metadata, dispatcher, user_id, Arc::new(action))
    }
}

impl<A: APIEventActions> APIEventContext<RoleId, Unresolved, A> {
    #[must_use]
    pub fn for_role(
        request_metadata: ArcRequestMetadata,
        dispatcher: EventDispatcher,
        role_id: RoleId,
        action: A,
    ) -> Self {
        Self::new(request_metadata, dispatcher, role_id, action)
    }
}

impl<A: APIEventActions> APIEventContext<TagDefinitionId, Unresolved, A> {
    #[must_use]
    pub fn for_tag(
        request_metadata: ArcRequestMetadata,
        dispatcher: EventDispatcher,
        tag_definition_id: TagDefinitionId,
        action: A,
    ) -> Self {
        Self::new(request_metadata, dispatcher, tag_definition_id, action)
    }
}

impl<A: APIEventActions> APIEventContext<WarehouseId, Unresolved, A> {
    #[must_use]
    pub fn for_warehouse(
        request_metadata: ArcRequestMetadata,
        dispatcher: EventDispatcher,
        warehouse_id: WarehouseId,
        action: A,
    ) -> Self {
        Self::new(request_metadata, dispatcher, warehouse_id, action)
    }
}

impl<A: APIEventActions> APIEventContext<UserProvidedNamespace, Unresolved, A> {
    #[must_use]
    pub fn for_namespace(
        request_metadata: ArcRequestMetadata,
        dispatcher: EventDispatcher,
        warehouse_id: WarehouseId,
        namespace: impl Into<NamespaceIdentOrId>,
        action: A,
    ) -> Self {
        Self::new(
            request_metadata,
            dispatcher,
            UserProvidedNamespace {
                warehouse_id,
                namespace: namespace.into(),
            },
            action,
        )
    }
}

impl<A: APIEventActions> APIEventContext<NamespaceId, Unresolved, A> {
    #[must_use]
    pub fn for_namespace_only_id(
        request_metadata: ArcRequestMetadata,
        dispatcher: EventDispatcher,
        namespace: NamespaceId,
        action: A,
    ) -> Self {
        Self::new(request_metadata, dispatcher, namespace, action)
    }
}

impl<A: APIEventActions> APIEventContext<UserProvidedTable, Unresolved, A> {
    #[must_use]
    pub fn for_table(
        request_metadata: ArcRequestMetadata,
        dispatcher: EventDispatcher,
        warehouse_id: WarehouseId,
        table: impl Into<TableIdentOrId>,
        action: A,
    ) -> Self {
        Self::new(
            request_metadata,
            dispatcher,
            UserProvidedTable {
                warehouse_id,
                table: table.into(),
            },
            action,
        )
    }
}

impl APIEventContext<UserProvidedTableLocation, Unresolved, CatalogTableAction> {
    #[must_use]
    pub fn for_table_location(
        request_metadata: ArcRequestMetadata,
        dispatcher: EventDispatcher,
        warehouse_id: WarehouseId,
        table_location: Arc<S3Location>,
        action: CatalogTableAction,
    ) -> Self {
        Self::new(
            request_metadata,
            dispatcher,
            UserProvidedTableLocation {
                warehouse_id,
                table_location,
            },
            action,
        )
    }
}

impl<A: APIEventActions> APIEventContext<UserProvidedTableIdents, Unresolved, A> {
    #[must_use]
    pub fn for_tables_by_ident(
        request_metadata: ArcRequestMetadata,
        dispatcher: EventDispatcher,
        warehouse_id: WarehouseId,
        tables: Vec<TableIdent>,
        action: A,
    ) -> Self {
        Self::new(
            request_metadata,
            dispatcher,
            UserProvidedTableIdents {
                warehouse_id,
                tables,
            },
            action,
        )
    }
}

impl<A: APIEventActions> APIEventContext<UserProvidedTabularsIDs, Unresolved, A> {
    #[must_use]
    pub fn for_tabulars(
        request_metadata: ArcRequestMetadata,
        dispatcher: EventDispatcher,
        warehouse_id: WarehouseId,
        tabulars: Vec<TabularId>,
        action: A,
    ) -> Self {
        Self::new(
            request_metadata,
            dispatcher,
            UserProvidedTabularsIDs {
                warehouse_id,
                tabulars,
            },
            action,
        )
    }
}

impl<A: APIEventActions> APIEventContext<UserProvidedView, Unresolved, A> {
    #[must_use]
    pub fn for_view(
        request_metadata: ArcRequestMetadata,
        dispatcher: EventDispatcher,
        warehouse_id: WarehouseId,
        view: impl Into<ViewIdentOrId>,
        action: A,
    ) -> Self {
        Self::new(
            request_metadata,
            dispatcher,
            UserProvidedView {
                warehouse_id,
                view: view.into(),
            },
            action,
        )
    }
}

impl<A: APIEventActions> APIEventContext<UserProvidedGenericTable, Unresolved, A> {
    #[must_use]
    pub fn for_generic_table(
        request_metadata: ArcRequestMetadata,
        dispatcher: EventDispatcher,
        warehouse_id: WarehouseId,
        generic_table: impl Into<GenericTableIdentOrId>,
        action: A,
    ) -> Self {
        Self::new(
            request_metadata,
            dispatcher,
            UserProvidedGenericTable {
                warehouse_id,
                generic_table: generic_table.into(),
            },
            action,
        )
    }
}

impl<A: APIEventActions> APIEventContext<UserProvidedTask, Unresolved, A> {
    #[must_use]
    pub fn for_task(
        request_metadata: ArcRequestMetadata,
        dispatcher: EventDispatcher,
        warehouse_id: WarehouseId,
        task_id: TaskId,
        action: A,
    ) -> Self {
        Self::new(
            request_metadata,
            dispatcher,
            UserProvidedTask {
                warehouse_id,
                task_id,
            },
            action,
        )
    }
}

// ── Accessors (any resolution state, any authz state) ───────────────────────

impl<R, A, P, Z> APIEventContext<P, R, A, Z>
where
    R: ResolutionState,
    A: APIEventActions,
    P: UserProvidedEntity,
    Z: AuthzState,
{
    #[must_use]
    pub fn action(&self) -> &A {
        &self.action
    }

    #[must_use]
    pub fn user_provided_entity(&self) -> &P {
        &self.user_provided_entity
    }
    #[must_use]
    pub fn user_provided_entity_arc_ref(&self) -> &Arc<P> {
        &self.user_provided_entity
    }

    #[must_use]
    pub fn user_provided_entity_arc(&self) -> Arc<P> {
        self.user_provided_entity.clone()
    }

    #[must_use]
    pub fn request_metadata(&self) -> &RequestMetadata {
        &self.request_metadata
    }

    #[must_use]
    pub fn request_metadata_arc(&self) -> ArcRequestMetadata {
        self.request_metadata.clone()
    }

    /// For events this context has no `emit_*` of its own — a handler that creates a
    /// resource also announces the grants it was born with.
    #[must_use]
    pub fn dispatcher(&self) -> &EventDispatcher {
        &self.dispatcher
    }

    /// Record a key on this event's `context` object, with the value it holds.
    ///
    /// The key comes from a key enum declared with `#[audit_part(keys_of = "context")]`,
    /// which is the only kind this accepts: Lakekeeper's own are [`HandlerContextKey`], and a
    /// crate outside this one declares its own. Each key holds its value in the type its
    /// declaration names, so a flag is a `bool` and a shaped key holds its part.
    // Taken by value: a caller builds the key on the spot and hands it over.
    #[allow(clippy::needless_pass_by_value)]
    pub fn push_extra_context(&mut self, entry: impl crate::audit::RecordContextKey) {
        self.extra_context
            .insert(entry.wire().text(), ContextEntry::of(&entry));
    }

    /// Replace the per-decision `authorizations` list that will be attached to
    /// the emitted event.
    ///
    /// Call this from batch-style endpoints (e.g. `introspect_permissions`)
    /// where the audit-relevant unit of work is each inner check, not the
    /// wrapping API call. When unset, the emit path synthesises one entry
    /// per (entity, action) pair from the context's existing fields.
    pub fn set_authorizations(&mut self, authorizations: Vec<Authorization>) {
        self.authorizations_override = Some(authorizations);
    }

    /// Record that this event's authorisation check is being made on behalf
    /// of a different principal than the request actor (e.g. an introspection
    /// endpoint with `?for_user=...`).
    ///
    /// The synthesised default `authorizations[]` will stamp every entry with
    /// this principal in `for_principal`. The top-level `actor` field still
    /// reflects the API caller, so audit consumers can see both: who asked
    /// (the actor) and whose permissions were evaluated (`for_principal`).
    /// Has no effect when `set_authorizations` has been called.
    pub fn set_for_principal(&mut self, principal: UserOrRoleId) {
        self.for_principal_override = Some(principal);
    }

    #[must_use]
    pub fn extra_context(&self) -> &BTreeMap<&'static str, ContextEntry> {
        &self.extra_context
    }
}

// ── Accessors (resolved) ────────────────────────────────────────────────────

impl<T, A, P, Z> APIEventContext<P, Resolved<T>, A, Z>
where
    T: Clone + Send + Sync,
    A: APIEventActions,
    P: UserProvidedEntity,
    Z: AuthzState,
{
    #[must_use]
    pub fn resolved(&self) -> &T {
        &self.resolved_entity.data
    }

    #[must_use]
    pub fn resolved_mut(&mut self) -> &mut T {
        &mut self.resolved_entity.data
    }
}

// ── Event emission ──────────────────────────────────────────────────────────

pub type CheckedAPIEventContext<P, R, A, T> = (APIEventContext<P, R, A, AuthzChecked>, T);

/// The result of an authorization, with the action it was decided on. A handler records it
/// in place of the action the event context was built with when it decides on another action,
/// such as a move whose destination is spelled as stored, or a register whose action needs the
/// metadata file.
///
/// Record it with [`APIEventContext::record_decided_authorization`].
#[must_use]
#[derive(Debug)]
pub struct DecidedAuthorization<A, T, E> {
    action: A,
    result: Result<T, E>,
}

impl<A, T, E> DecidedAuthorization<A, T, E> {
    /// `result`, decided on `action`.
    pub fn new(action: A, result: Result<T, E>) -> Self {
        Self { action, result }
    }

    /// The same authorization, with `f` applied to an allowed result.
    pub fn map<U>(self, f: impl FnOnce(T) -> U) -> DecidedAuthorization<A, U, E> {
        DecidedAuthorization {
            action: self.action,
            result: self.result.map(f),
        }
    }
}

impl<R: ResolutionState, A: APIEventActions, P: UserProvidedEntity>
    APIEventContext<P, R, A, AuthzUnchecked>
{
    /// Check authorization result and emit the corresponding event.
    ///
    /// Consumes `self` and returns an `AuthzChecked` context on success,
    /// ensuring this can only be called once per context. Emits no identities; use
    /// [`Self::record_authorization_result_with_identity`] when the decision opened objects.
    pub fn record_authorization_result<T, E>(
        self,
        result: Result<T, E>,
    ) -> Result<CheckedAPIEventContext<P, R, A, T>, ErrorModel>
    where
        E: AuthorizationFailureSource,
    {
        self.record_authorization_result_with_identity(result, |_| Vec::new())
    }

    /// Check authorization result and emit the corresponding event, with the identities
    /// `identity` returns from an allowed result.
    ///
    /// `identity` runs only for an allowed result, before the succeeded event is built. A
    /// denial emits no identities and never calls it.
    pub fn record_authorization_result_with_identity<T, E>(
        self,
        result: Result<T, E>,
        identity: impl FnOnce(&T) -> Vec<IdentitySnapshotRecord<'static>>,
    ) -> Result<CheckedAPIEventContext<P, R, A, T>, ErrorModel>
    where
        E: AuthorizationFailureSource,
    {
        match result {
            Ok(value) => {
                let identities = Arc::new(identity(&value));
                let entities = Arc::new(self.user_provided_entity.event_entities());
                let actions = Arc::new(self.action.event_actions());
                let authorizations =
                    Arc::new(self.authorizations_override.clone().unwrap_or_else(|| {
                        synthesise_authorizations(
                            &entities,
                            &actions,
                            self.for_principal_override.as_ref(),
                            Some(true),
                        )
                    }));
                let event = AuthorizationSucceededEvent {
                    request_metadata: self.request_metadata.clone(),
                    occurred_at: chrono::Utc::now(),
                    entities,
                    actions,
                    extra_context: Arc::new(self.extra_context.clone()),
                    authorizations,
                    identities,
                };
                let dispatcher = self.dispatcher.clone();
                dispatch_inline_or_spawn(async move {
                    dispatcher.authorization_succeeded(event).await;
                });
                Ok((self.into(), value))
            }
            Err(e) => Err(self.emit_authz_failure_event(e)),
        }
    }

    /// Records `decided` as [`Self::record_authorization_result`] records a result, under the
    /// action it was decided on. The returned context holds that action. An `Err` is recorded
    /// under the action the context was built with.
    pub fn record_decided_authorization<T, E>(
        self,
        decided: Result<DecidedAuthorization<A, T, E>, E>,
    ) -> Result<CheckedAPIEventContext<P, R, A, T>, ErrorModel>
    where
        E: AuthorizationFailureSource,
    {
        self.record_decided_authorization_with_identity(decided, |_| Vec::new())
    }

    /// Records `decided` as [`Self::record_authorization_result_with_identity`] records a
    /// result, under the action it was decided on. The returned context holds that action. An
    /// `Err` is recorded under the action the context was built with and never calls `identity`.
    pub fn record_decided_authorization_with_identity<T, E>(
        mut self,
        decided: Result<DecidedAuthorization<A, T, E>, E>,
        identity: impl FnOnce(&T) -> Vec<IdentitySnapshotRecord<'static>>,
    ) -> Result<CheckedAPIEventContext<P, R, A, T>, ErrorModel>
    where
        E: AuthorizationFailureSource,
    {
        let result = match decided {
            Ok(DecidedAuthorization { action, result }) => {
                self.action = Arc::new(action);
                result
            }
            Err(error) => Err(error),
        };
        self.record_authorization_result_with_identity(result, identity)
    }

    /// Record that this request was answered from an idempotency record rather
    /// than executed.
    ///
    /// Emits the entity and action the *caller named*, since a replay resolves
    /// nothing. Consumes `self` like [`Self::record_authorization_result`], so one binding cannot
    /// both answer from a record and authorize. That is a guard against reuse,
    /// not a linearity guarantee — `APIEventContext` is `Clone`, so a caller who
    /// clones can still emit both, and only a test catches it.
    pub fn emit_idempotent_replay(self, idempotency_key: IdempotencyKey) {
        let event = IdempotentReplayEvent {
            request_metadata: self.request_metadata,
            occurred_at: chrono::Utc::now(),
            entities: Arc::new(self.user_provided_entity.event_entities()),
            actions: Arc::new(self.action.event_actions()),
            idempotency_key,
        };
        let dispatcher = self.dispatcher;
        dispatch_inline_or_spawn(async move {
            dispatcher.idempotent_replay_served(event).await;
        });
    }
}

impl<R: ResolutionState, A: APIEventActions, P: UserProvidedEntity>
    APIEventContext<P, R, A, AuthzChecked>
{
    /// Convert a failure to an [`ErrorModel`] without emitting any event.
    ///
    /// See the free function of the same name for when this is the right choice.
    pub fn authz_to_error_no_audit(&self, error: impl AuthorizationFailureSource) -> ErrorModel {
        authz_to_error_no_audit(error)
    }
}

/// Convert a failure to an [`ErrorModel`] without emitting any event.
///
/// Two uses:
/// * sub-filtering in list-style operations, where logging every filtered-out
///   entry would be too noisy;
/// * mapping a failure that occurs *after* [`APIEventContext::record_authorization_result`] has
///   already recorded the authorization outcome — the write half of a
///   check/apply split — so the outcome is not logged a second time under the
///   wrong label.
///
/// Not for a post-emit failure that is itself an authorization decision (an
/// ownership guard, a lock). Those belong in the check half, so the request
/// records one verdict; where the guard cannot be decided before the emit, use
/// [`APIEventContext::record_late_authorization_failure`].
pub fn authz_to_error_no_audit(error: impl AuthorizationFailureSource) -> ErrorModel {
    error.into_error_model()
}

impl<T: ResolutionState, A: APIEventActions, P: UserProvidedEntity, Z: AuthzState>
    APIEventContext<P, T, A, Z>
{
    fn emit_authz_failure_event(&self, error: impl AuthorizationFailureSource) -> ErrorModel {
        let failure_reason = error.to_failure_reason();
        let failure_entity_type = error.failure_entity_type();
        let mut error = error.into_error_model();

        // The audit record carries the same denial in more detail. Suppress the plain error
        // line only when that record reaches the log; otherwise it is the only trace.
        if crate::audit::log_enabled() {
            error.skip_log = true;
        }

        let entities = Arc::new(self.user_provided_entity.event_entities());
        // The entity that failed is worth naming only when the record does not name it.
        let failure_entity_type = failure_entity_type.filter(|failed| {
            !entities
                .entities
                .iter()
                .any(|entity| entity.entity_type == *failed)
        });
        let actions = Arc::new(self.action.event_actions());
        let synthesised_allowed = synthesised_allowed_for_failure(&failure_reason);
        let authorizations = Arc::new(self.authorizations_override.clone().unwrap_or_else(|| {
            synthesise_authorizations(
                &entities,
                &actions,
                self.for_principal_override.as_ref(),
                synthesised_allowed,
            )
        }));
        let event = AuthorizationFailedEvent {
            request_metadata: self.request_metadata.clone(),
            occurred_at: chrono::Utc::now(),
            entities,
            actions,
            failure_reason,
            failure_entity_type,
            error: Arc::new(AuthorizationError::clone_from_error_model(&error)),
            extra_context: Arc::new(self.extra_context.clone()),
            authorizations,
        };
        let dispatcher = self.dispatcher.clone();
        dispatch_inline_or_spawn(async move {
            dispatcher.authorization_failed(event).await;
        });
        error
    }
}

impl<T: ResolutionState, A: APIEventActions, P: UserProvidedEntity>
    APIEventContext<P, T, A, AuthzUnchecked>
{
    pub fn record_early_authorization_failure(
        &self,
        error: impl AuthorizationFailureSource,
    ) -> ErrorModel {
        self.emit_authz_failure_event(error)
    }
}

impl<T: ResolutionState, A: APIEventActions, P: UserProvidedEntity>
    APIEventContext<P, T, A, AuthzChecked>
{
    pub fn record_late_authorization_failure(
        &self,
        error: impl AuthorizationFailureSource,
    ) -> ErrorModel {
        self.emit_authz_failure_event(error)
    }
}

impl<P, R, A> From<APIEventContext<P, R, A, AuthzUnchecked>>
    for APIEventContext<P, R, A, AuthzChecked>
where
    P: UserProvidedEntity,
    R: ResolutionState,
    A: APIEventActions,
{
    fn from(context: APIEventContext<P, R, A, AuthzUnchecked>) -> Self {
        APIEventContext {
            request_metadata: context.request_metadata,
            dispatcher: context.dispatcher,
            user_provided_entity: context.user_provided_entity,
            action: context.action,
            resolved_entity: context.resolved_entity,
            _authz: std::marker::PhantomData,
            extra_context: context.extra_context,
            authorizations_override: context.authorizations_override,
            for_principal_override: context.for_principal_override,
        }
    }
}

#[cfg(test)]
mod tests {
    use std::{
        fmt::{Display, Formatter},
        sync::Mutex,
    };

    use super::*;
    use crate::{
        audit::IdentitySnapshotRecord,
        request_metadata::ProjectIdMissing,
        service::{
            authz::CatalogServerAction,
            events::{AuthorizationFailedEvent, EventListener},
        },
    };

    #[derive(Debug, Default)]
    struct CapturingListener {
        succeeded: Mutex<Vec<AuthorizationSucceededEvent>>,
        failed: Mutex<Vec<AuthorizationFailedEvent>>,
    }

    impl Display for CapturingListener {
        fn fmt(&self, f: &mut Formatter<'_>) -> std::fmt::Result {
            write!(f, "CapturingListener")
        }
    }

    #[async_trait::async_trait]
    impl EventListener for CapturingListener {
        async fn authorization_succeeded(
            &self,
            event: AuthorizationSucceededEvent,
        ) -> anyhow::Result<()> {
            self.succeeded.lock().unwrap().push(event);
            Ok(())
        }

        async fn authorization_failed(
            &self,
            event: AuthorizationFailedEvent,
        ) -> anyhow::Result<()> {
            self.failed.lock().unwrap().push(event);
            Ok(())
        }
    }

    fn capturing_context(
        listener: Arc<CapturingListener>,
    ) -> APIEventContext<ServerId, Unresolved, CatalogServerAction, AuthzUnchecked> {
        APIEventContext::for_server(
            Arc::new(RequestMetadata::test_user(UserId::new_unchecked(
                "oidc", "alice",
            ))),
            EventDispatcher::new(vec![listener]),
            CatalogServerAction::ListUsers,
            ServerId::new_random(),
        )
    }

    #[test]
    fn relations_context_value_is_the_wire_names() {
        let key = ActionContextKey::Relations(vec![
            AssignmentRelation::PassGrants.as_wire(),
            AssignmentRelation::ProjectAdmin.as_wire(),
            AssignmentRelation::ManageTags.as_wire(),
        ]);
        assert_eq!(
            key.value(),
            serde_json::json!(["pass_grants", "project_admin", "manage_tags"])
        );
    }

    #[test]
    fn identity_extractor_runs_only_on_an_allowed_result() {
        let listener = Arc::new(CapturingListener::default());
        let Err(_) = capturing_context(listener.clone())
            .record_authorization_result_with_identity(Err::<(), _>(ProjectIdMissing), |()| {
                panic!("the identity extractor must not run on a denial")
            })
        else {
            panic!("a denied result must return the error");
        };
        assert_eq!(listener.failed.lock().unwrap().len(), 1);
        assert!(listener.succeeded.lock().unwrap().is_empty());

        let server =
            IdentitySnapshotRecord::Resource(crate::audit::ResourceSnapshotRecord::server());
        let (_, ()) = capturing_context(listener.clone())
            .record_authorization_result_with_identity(Ok::<(), ProjectIdMissing>(()), |()| {
                vec![server.clone()]
            })
            .expect("an allowed result");
        {
            let succeeded = listener.succeeded.lock().unwrap();
            assert_eq!(succeeded.len(), 1);
            assert_eq!(succeeded[0].identities.len(), 1);
            assert_eq!(succeeded[0].identities[0], server);
        }

        let (_, ()) = capturing_context(listener.clone())
            .record_authorization_result(Ok::<(), ProjectIdMissing>(()))
            .expect("an allowed result");
        assert!(listener.succeeded.lock().unwrap()[1].identities.is_empty());
    }

    #[test]
    fn decided_authorization_with_identity_applies_action_and_skips_extractor_on_error() {
        let listener = Arc::new(CapturingListener::default());

        let denied: Result<
            DecidedAuthorization<CatalogServerAction, (), ProjectIdMissing>,
            ProjectIdMissing,
        > = Err(ProjectIdMissing);
        let Err(_) = capturing_context(listener.clone())
            .record_decided_authorization_with_identity(denied, |()| {
                panic!("the identity extractor must not run on a denial")
            })
        else {
            panic!("a denied decided result must return the error");
        };
        assert_eq!(listener.failed.lock().unwrap().len(), 1);
        assert!(listener.succeeded.lock().unwrap().is_empty());

        let server =
            IdentitySnapshotRecord::Resource(crate::audit::ResourceSnapshotRecord::server());
        let decided = DecidedAuthorization::new(
            CatalogServerAction::ListUsers,
            Ok::<(), ProjectIdMissing>(()),
        );
        let (_, ()) = capturing_context(listener.clone())
            .record_decided_authorization_with_identity(Ok(decided), |()| vec![server.clone()])
            .expect("an allowed decided result");
        let succeeded = listener.succeeded.lock().unwrap();
        assert_eq!(succeeded.len(), 1);
        assert_eq!(succeeded[0].identities.len(), 1);
        assert_eq!(succeeded[0].identities[0], server);
    }
}

/// Synthesise a default `authorizations` list for an event whose call site
/// did not explicitly populate one: one entry per (entity, action) pair. An
/// event with no entity or no action, such as an empty batch, gets none.
///
/// Crate-visible so the audit fixtures pair entries the same way, and cannot name an action
/// or entity the record's own lists lack.
pub(crate) fn synthesise_authorizations(
    entities: &EventEntities,
    actions: &[ActionDescriptor],
    for_principal: Option<&UserOrRoleId>,
    allowed: Option<bool>,
) -> Vec<Authorization> {
    let mut out = Vec::with_capacity(entities.entities.len() * actions.len());
    for entity in &entities.entities {
        for action in actions {
            out.push(Authorization {
                id: None,
                for_principal: for_principal.cloned(),
                action: action.clone(),
                entity: entity.clone(),
                allowed,
                determined_by: Vec::new(),
            });
        }
    }
    out
}

/// The per-entry `allowed` value when synthesising a default `authorizations[]` list for a
/// failed event: `false` for a definitive denial, and `None` where the system never reached a
/// verdict, so a backend failure is not recorded as an explicit deny.
fn synthesised_allowed_for_failure(reason: &AuthorizationFailureReason) -> Option<bool> {
    reason.is_definitive().then_some(false)
}
