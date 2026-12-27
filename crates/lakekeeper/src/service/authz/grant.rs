//! Grants: direct `principal -> privilege -> resource` permissions.
//!
//! A grant is the enumerable, click-driven counterpart to expression-based policy.
//! Two things about it are owned by the authorizer, not by this layer:
//!
//! * **Storage.** [`Authorizer::grants`](super::Authorizer::grants) returns `Some`
//!   when the authorizer keeps grant edges in its own store, and `None` when the
//!   catalog's `grant_assignment` table is authoritative — the same split as
//!   [`ManagesRoleAssignments`](super::ManagesRoleAssignments).
//! * **Vocabulary.** Each authorizer publishes its own closed set of grantable
//!   privileges per resource type. The catalog stores the privilege *by name* and
//!   never interprets it, which is what lets the API be uniform while the
//!   privilege sets differ.
//!
//! A grant's identity is the `(principal, privilege, resource)` triple. There is no
//! grant id: an authorizer-managed store cannot mint one, and revocation is
//! expressed as a diff of triples, so nothing needs one.
//!
//! Grants do **not** inherit. A grant held by a role is the role's grant, and a
//! grant on a parent resource is a grant on the parent. Resolving what a principal
//! may *effectively* do is a separate question answered by the action-check API.

use std::{fmt::Debug, sync::LazyLock};

use chrono::{DateTime, Utc};
use iceberg_ext::catalog::rest::ErrorModel;
use serde::{Deserialize, Serialize};

use super::{
    AuthZCannotSeeGenericTable, AuthZCannotSeeNamespace, AuthZCannotSeeTable, AuthZCannotSeeView,
    AuthZCannotUseWarehouseId, AuthZError, AuthorizationBackendUnavailable,
    AuthorizationCountMismatch, AuthorizationDecision, Authorizer, AuthzWarehouseOps,
    CatalogNamespaceAction, CatalogWarehouseAction, IsAllowedActionError,
    RefusalAnsweredAsNotFound, SubtreeGrantScope, UserOrRole, UserOrRoleId,
    namespace::are_allowed_actions_on_namespaces,
};
use crate::{
    api::{ArcRequestMetadata, RequestMetadata, iceberg::v1::PaginationQuery},
    audit::ResourceSnapshotRecord,
    service::{
        ApplyGrantsStoreError, CatalogStore, GenericTableId, NamespaceId, ProjectId, TableId,
        TabularId, TagDefinition, TagDefinitionId, TagTarget, Transaction, ViewId, WarehouseId,
        authn::Actor,
        events::{
            EventDispatcher, GrantsChangeIdentities, GrantsChangedEvent,
            types::authorization::{AuthorizationFailureReason, AuthorizationFailureSource},
        },
        requested_objects::{
            AwaitingAuthorization, GenericTableDecisionScope, NamespaceDecisionScope,
            TableDecisionScope, TagsOfRequestedObjects, ViewDecisionScope, WarehouseDecisionScope,
            namespace_tag_targets, require_decision_tags, tabular_tag_targets,
        },
    },
};

/// The kinds of resource a grant can be held on.
///
/// Every value is also the URL segment that addresses that kind of resource, so a
/// client can build request paths straight from a vocabulary response. The audit log
/// spells these kinds the same way.
// Kept link-free: this doc comment is published verbatim in the `OpenAPI` description,
// where an intra-doc link would render as a raw Rust module path.
//
// A store may persist a coarser vocabulary (tables, views and generic tables are one kind to
// a catalog that records which of the three an id refers to), so this carries no storage
// mapping.
//
// `external_values` because these names are this API's: the audit log's `lower_snake_case`
// rule is not applied to them.
#[crate::audit::audit_part(field = "resource_type", external_values)]
#[audit(rename_all = "kebab-case")]
#[derive(
    Debug,
    Clone,
    Copy,
    PartialEq,
    Eq,
    Hash,
    PartialOrd,
    Ord,
    Serialize,
    Deserialize,
    strum::VariantArray,
    strum::EnumString,
)]
#[cfg_attr(feature = "open-api", derive(utoipa::ToSchema))]
#[serde(rename_all = "kebab-case")]
#[strum(serialize_all = "kebab-case")]
pub enum ResourceType {
    Server,
    Project,
    Warehouse,
    Namespace,
    Table,
    View,
    GenericTable,
    /// A tag definition, spelled as the path segment tag definitions are addressed by.
    // Spelled so every key of the vocabulary map names its own URL segment: the only
    // spelling `kebab-case` does not already produce.
    #[serde(rename = "tag-definition")]
    #[strum(serialize = "tag-definition")]
    #[audit(rename = "tag-definition")]
    Tag,
}

impl ResourceType {
    #[must_use]
    pub fn parse(s: &str) -> Option<Self> {
        <Self as std::str::FromStr>::from_str(s).ok()
    }
}

/// Which kind of principal holds a grant.
///
/// Mirrors [`UserOrRoleId`]'s variants without their ids, so a stored row can name
/// its principal kind independently of which id column carries it.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
#[cfg_attr(feature = "sqlx-postgres", derive(sqlx::Type))]
#[cfg_attr(
    feature = "sqlx-postgres",
    sqlx(type_name = "grant_principal_type", rename_all = "snake_case")
)]
pub enum PrincipalType {
    User,
    Role,
}

impl UserOrRoleId {
    #[must_use]
    pub fn principal_type(&self) -> PrincipalType {
        match self {
            UserOrRoleId::User(_) => PrincipalType::User,
            UserOrRoleId::Role(_) => PrincipalType::Role,
        }
    }
}

/// A specific resource a grant is held on.
///
/// Tabular variants carry their warehouse because the catalog keys tabulars by
/// `(warehouse_id, tabular_id)`.
#[derive(Debug, Clone, PartialEq, Eq, Hash)]
pub enum GrantResource {
    Server,
    Project(ProjectId),
    Warehouse(WarehouseId),
    Namespace {
        warehouse_id: WarehouseId,
        namespace_id: NamespaceId,
    },
    Table {
        warehouse_id: WarehouseId,
        table_id: TableId,
    },
    View {
        warehouse_id: WarehouseId,
        view_id: ViewId,
    },
    GenericTable {
        warehouse_id: WarehouseId,
        generic_table_id: GenericTableId,
    },
    Tag(TagDefinitionId),
}

impl GrantResource {
    #[must_use]
    pub fn resource_type(&self) -> ResourceType {
        match self {
            GrantResource::Server => ResourceType::Server,
            GrantResource::Project(_) => ResourceType::Project,
            GrantResource::Warehouse(_) => ResourceType::Warehouse,
            GrantResource::Namespace { .. } => ResourceType::Namespace,
            GrantResource::Table { .. } => ResourceType::Table,
            GrantResource::View { .. } => ResourceType::View,
            GrantResource::GenericTable { .. } => ResourceType::GenericTable,
            GrantResource::Tag(_) => ResourceType::Tag,
        }
    }

    /// The warehouse this resource lives under, if any. `None` for server, project
    /// and tag resources, which are not warehouse-scoped.
    #[must_use]
    pub fn warehouse_id(&self) -> Option<WarehouseId> {
        match self {
            GrantResource::Warehouse(warehouse_id)
            | GrantResource::Namespace { warehouse_id, .. }
            | GrantResource::Table { warehouse_id, .. }
            | GrantResource::View { warehouse_id, .. }
            | GrantResource::GenericTable { warehouse_id, .. } => Some(*warehouse_id),
            GrantResource::Server | GrantResource::Project(_) | GrantResource::Tag(_) => None,
        }
    }
}

/// A grant's target as the handler resolved it, before the decision opens it.
#[derive(Debug, Clone)]
pub enum RequestedGrantTarget<'a> {
    Server,
    Project(&'a ProjectId),
    Warehouse(AwaitingAuthorization<WarehouseDecisionScope>),
    Namespace(AwaitingAuthorization<NamespaceDecisionScope>),
    Table(AwaitingAuthorization<TableDecisionScope>),
    View(AwaitingAuthorization<ViewDecisionScope>),
    GenericTable(AwaitingAuthorization<GenericTableDecisionScope>),
    Tag(&'a TagDefinition),
}

impl<'a> RequestedGrantTarget<'a> {
    #[must_use]
    pub fn resource_type(&self) -> ResourceType {
        match self {
            Self::Server => ResourceType::Server,
            Self::Project(_) => ResourceType::Project,
            Self::Warehouse(_) => ResourceType::Warehouse,
            Self::Namespace(_) => ResourceType::Namespace,
            Self::Table(_) => ResourceType::Table,
            Self::View(_) => ResourceType::View,
            Self::GenericTable(_) => ResourceType::GenericTable,
            Self::Tag(_) => ResourceType::Tag,
        }
    }

    /// The target, or "not found" for a missing target or one the request may not reach.
    fn open(self) -> Result<GrantTarget<'a>, AuthZError> {
        Ok(match self {
            Self::Server => GrantTarget::Server,
            Self::Project(project_id) => GrantTarget::Project(project_id),
            Self::Warehouse(warehouse) => GrantTarget::Warehouse(
                warehouse.open_or(|missing| AuthZCannotUseWarehouseId::new_missing(&missing))?,
            ),
            Self::Namespace(namespace) => {
                GrantTarget::Namespace(namespace.open_or(AuthZCannotSeeNamespace::new_missing)?)
            }
            Self::Table(table) => {
                GrantTarget::Table(table.open_or(AuthZCannotSeeTable::new_missing)?)
            }
            Self::View(view) => GrantTarget::View(view.open_or(AuthZCannotSeeView::new_missing)?),
            Self::GenericTable(generic_table) => GrantTarget::GenericTable(
                generic_table.open_or(AuthZCannotSeeGenericTable::new_missing)?,
            ),
            Self::Tag(definition) => GrantTarget::Tag(definition),
        })
    }
}

/// The root of a subtree revoke as the handler resolved it, before the decision opens it.
#[derive(Debug)]
pub enum RequestedSubtreeRoot {
    Warehouse(AwaitingAuthorization<WarehouseDecisionScope>),
    Namespace(AwaitingAuthorization<NamespaceDecisionScope>),
}

/// The root of a subtree grant operation after its authorization gate opened it.
///
/// [`AuthZGrantOps::require_subtree_revoke_opening`] returns this value only when the
/// gate allowed the operation. Every error path drops the opened scope.
#[derive(Debug, Clone)]
pub enum OpenedSubtreeRoot {
    /// A warehouse subtree root.
    Warehouse(WarehouseDecisionScope),
    /// A namespace subtree root.
    Namespace(NamespaceDecisionScope),
}

impl OpenedSubtreeRoot {
    /// The root's identity snapshot, built from the opened decision scope.
    #[must_use]
    pub fn snapshot(&self) -> ResourceSnapshotRecord {
        match self {
            Self::Warehouse(warehouse) => {
                ResourceSnapshotRecord::from_warehouse(warehouse.warehouse())
            }
            Self::Namespace(namespace) => ResourceSnapshotRecord::from_namespace_hierarchy_arc(
                namespace.warehouse(),
                namespace.namespace(),
            ),
        }
    }
}

/// A grant's resource together with the ancestry needed to decide authority on it.
///
/// [`GrantResource`] names a resource; this places it. Each variant carries the decision
/// scope that level's action decisions take, so an authorizer answers a grant question
/// against the same entities it answers an action question against — a policy written
/// against a project covers the warehouses beneath it either way. Ids alone cannot do that:
/// an authorizer resolving inheritance itself has nothing to hang a bare [`WarehouseId`]
/// under.
///
/// Nothing here is fetched for the authorizer's benefit: every handler resolves the target
/// anyway, to establish that it exists at all. [`AuthZGrantOps::are_allowed_grants`] opens
/// the handler's [`RequestedGrantTarget`] into this.
#[derive(Debug, Clone)]
pub enum GrantTarget<'a> {
    Server,
    Project(&'a ProjectId),
    Warehouse(WarehouseDecisionScope),
    Namespace(NamespaceDecisionScope),
    Table(TableDecisionScope),
    View(ViewDecisionScope),
    GenericTable(GenericTableDecisionScope),
    Tag(&'a TagDefinition),
}

impl GrantTarget<'_> {
    /// The tags its round read; none for a target outside every warehouse.
    fn tags(&self) -> &TagsOfRequestedObjects {
        static NO_TAGS: LazyLock<TagsOfRequestedObjects> =
            LazyLock::new(TagsOfRequestedObjects::default);
        match self {
            GrantTarget::Warehouse(warehouse) => warehouse.tags(),
            GrantTarget::Namespace(namespace) => namespace.tags(),
            GrantTarget::Table(table) => table.tags(),
            GrantTarget::View(view) => view.tags(),
            GrantTarget::GenericTable(generic_table) => generic_table.tags(),
            GrantTarget::Server | GrantTarget::Project(_) | GrantTarget::Tag(_) => &NO_TAGS,
        }
    }

    /// The objects whose tags a decision on this target needs.
    fn tag_targets(&self) -> Vec<TagTarget> {
        match self {
            GrantTarget::Warehouse(warehouse) => {
                vec![TagTarget::Warehouse(warehouse.warehouse().warehouse_id)]
            }
            GrantTarget::Namespace(namespace) => namespace_tag_targets(
                namespace.warehouse().warehouse_id,
                &namespace.namespace().namespace,
                &namespace.parent_namespaces(),
            ),
            GrantTarget::Table(table) => tabular_tag_targets(
                table.warehouse().warehouse_id,
                &table.namespace().namespace,
                &table.parent_namespaces(),
                TabularId::Table(table.tabular().tabular_id),
            ),
            GrantTarget::View(view) => tabular_tag_targets(
                view.warehouse().warehouse_id,
                &view.namespace().namespace,
                &view.parent_namespaces(),
                TabularId::View(view.tabular().tabular_id),
            ),
            GrantTarget::GenericTable(generic_table) => tabular_tag_targets(
                generic_table.warehouse().warehouse_id,
                &generic_table.namespace().namespace,
                &generic_table.parent_namespaces(),
                TabularId::GenericTable(generic_table.tabular().tabular_id),
            ),
            GrantTarget::Server | GrantTarget::Project(_) | GrantTarget::Tag(_) => Vec::new(),
        }
    }

    /// The resource a grant on this target is held on: what gets stored, listed and
    /// announced. Derived rather than passed alongside, so the placed and named forms
    /// cannot disagree.
    #[must_use]
    pub fn resource(&self) -> GrantResource {
        match self {
            GrantTarget::Server => GrantResource::Server,
            GrantTarget::Project(project_id) => GrantResource::Project((*project_id).clone()),
            GrantTarget::Warehouse(warehouse) => {
                GrantResource::Warehouse(warehouse.warehouse().warehouse_id)
            }
            GrantTarget::Namespace(namespace) => GrantResource::Namespace {
                warehouse_id: namespace.warehouse().warehouse_id,
                namespace_id: namespace.namespace().namespace.namespace_id(),
            },
            GrantTarget::Table(table) => GrantResource::Table {
                warehouse_id: table.warehouse().warehouse_id,
                table_id: table.tabular().tabular_id,
            },
            GrantTarget::View(view) => GrantResource::View {
                warehouse_id: view.warehouse().warehouse_id,
                view_id: view.tabular().tabular_id,
            },
            GrantTarget::GenericTable(generic_table) => GrantResource::GenericTable {
                warehouse_id: generic_table.warehouse().warehouse_id,
                generic_table_id: generic_table.tabular().tabular_id,
            },
            GrantTarget::Tag(definition) => GrantResource::Tag(definition.tag_definition_id),
        }
    }

    #[must_use]
    pub fn resource_type(&self) -> ResourceType {
        match self {
            GrantTarget::Server => ResourceType::Server,
            GrantTarget::Project(_) => ResourceType::Project,
            GrantTarget::Warehouse(_) => ResourceType::Warehouse,
            GrantTarget::Namespace(_) => ResourceType::Namespace,
            GrantTarget::Table(_) => ResourceType::Table,
            GrantTarget::View(_) => ResourceType::View,
            GrantTarget::GenericTable(_) => ResourceType::GenericTable,
            GrantTarget::Tag(_) => ResourceType::Tag,
        }
    }
}

/// One grant, identified entirely by its `(principal, privilege, resource)` triple.
#[derive(Debug, Clone, PartialEq, Eq, Hash)]
pub struct GrantSpec {
    pub principal: UserOrRoleId,
    pub resource: GrantResource,
    /// A name from the authorizer's grantable vocabulary. Never interpreted here.
    pub privilege: String,
}

/// One row of a grant listing: a [`GrantSpec`] plus whatever provenance the store
/// can supply.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct GrantRow {
    pub principal: UserOrRoleId,
    pub resource: GrantResource,
    pub privilege: String,
    /// When the grant was created, if the source can supply it. `None` means the
    /// backend returned no usable timestamp — not that it has no notion of time.
    pub created_at: Option<DateTime<Utc>>,
    // No grantor. Only some stores could answer it, nothing reads it, and the
    // `grant_created` audit event already records who acted — including the assumed
    // role, which this row could not have expressed.
}

/// What a grant listing is scoped to.
///
/// Every variant lists **direct** grants only; see the module docs on inheritance.
#[derive(Debug, Clone)]
pub enum GrantFilter {
    /// Grants held on one resource: "who can do what here", or, narrowed to a
    /// principal, "what does this principal hold here".
    ByResource {
        resource: GrantResource,
        /// `None` for every principal.
        principal: Option<UserOrRoleId>,
    },
    /// All grants held by one principal within a project ("what does this
    /// principal hold"). Project-scoped because a principal's grants otherwise
    /// span every project. Server grants are not project-scoped and are excluded;
    /// name the server resource to read those.
    ///
    /// Only the catalog store answers this. An authorizer that owns its grants may
    /// have no index by principal or by project, and is expected to report
    /// [`GrantListingNotImplemented`] rather than walk its store.
    ByPrincipal {
        principal: UserOrRoleId,
        project_id: ProjectId,
    },
    /// Every grant in a project, for export and audit. Server grants are excluded
    /// for the same reason as above.
    ///
    /// No endpoint constructs this: the project-wide listing requires a principal,
    /// because an unnarrowed answer is sized by the deployment rather than by the
    /// request. Kept as a catalog-store capability for an export surface that can
    /// stream a whole project.
    ByProject(ProjectId),
}

impl GrantFilter {
    /// Grants on one resource, optionally narrowed to a single principal.
    #[must_use]
    pub fn on(resource: GrantResource, principal: Option<UserOrRoleId>) -> Self {
        Self::ByResource {
            resource,
            principal,
        }
    }
}

/// Where a subtree grant operation is rooted.
///
/// Both roots cover the direct grants held on the namespaces beneath them and on the
/// tabulars those namespaces hold. Neither covers server, project or tag-definition
/// grants: none of those sits under a warehouse. A grant on a tag *definition* survives
/// a subtree revoke even though the tag is attached to tables inside it — the definition
/// is project-scoped.
///
/// Membership is by id, resolved from the root's current path on every call. A namespace
/// with descendants cannot be renamed or moved, so the root itself is stable, but a leaf
/// can move out between two calls of a revoke loop and keep grants it would otherwise
/// have lost; one moved in is swept by the next call.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum SubtreeGrantRoot {
    /// Every namespace in the warehouse, and every tabular in them. Whether the
    /// warehouse's own grants are in scope is the filter's
    /// [`include_root_level`](SubtreeGrantFilter::include_root_level).
    Warehouse { warehouse_id: WarehouseId },
    /// This namespace, its descendant namespaces, and the tabulars in all of them.
    Namespace {
        warehouse_id: WarehouseId,
        namespace_id: NamespaceId,
    },
}

impl SubtreeGrantRoot {
    #[must_use]
    pub fn warehouse_id(&self) -> WarehouseId {
        match self {
            SubtreeGrantRoot::Warehouse { warehouse_id, .. }
            | SubtreeGrantRoot::Namespace { warehouse_id, .. } => *warehouse_id,
        }
    }

    /// The resource the operation was named and authorized against.
    #[must_use]
    pub fn resource(&self) -> GrantResource {
        match *self {
            SubtreeGrantRoot::Warehouse { warehouse_id, .. } => {
                GrantResource::Warehouse(warehouse_id)
            }
            SubtreeGrantRoot::Namespace {
                warehouse_id,
                namespace_id,
            } => GrantResource::Namespace {
                warehouse_id,
                namespace_id,
            },
        }
    }
}

/// Which of a subtree's grants an operation matches. Every field narrows; a default
/// filter matches every grant the root covers, the root's own included.
#[derive(Debug, Clone)]
pub struct SubtreeGrantFilter {
    /// Whether grants held on the addressed resource itself are in scope. On by
    /// default: a grant on a container confers access beneath it, so an operation that
    /// skipped the root would leave standing the access it names. `false` keeps the
    /// root's own grants — its administration plane — untouched.
    pub include_root_level: bool,
    /// Only grants held by this principal.
    pub principal: Option<UserOrRoleId>,
    /// Only grants carrying one of these privileges. Empty matches any privilege,
    /// including one that has left the authorizer's vocabulary — which is the only way
    /// such a grant can be cleaned up in bulk.
    pub privileges: Vec<String>,
    /// Only grants on resources of these kinds. Empty matches every kind the root
    /// covers. A kind the root does not cover matches nothing rather than widening it.
    pub resource_types: Vec<ResourceType>,
    /// Include grants on soft-deleted tabulars. A revoke always includes them: undrop
    /// restores a table together with its grants, so skipping the recycle bin would
    /// leave access the operator believed removed.
    pub include_soft_deleted: bool,
    /// Only grants created at or before this instant — inclusive, despite the name.
    ///
    /// Bounds a multi-call revoke so it terminates: grants made after the operation began
    /// are left alone, and each pass removes some of what remains below the ceiling.
    ///
    /// The set it bounds is what was *visible* to each pass, not what the clock says
    /// existed. `created_at` defaults to the transaction start, so a grant inserted before
    /// the ceiling but committed after a pass carries a stamp below that ceiling and is
    /// not removed by it. Reaching `has_more: false` therefore means no matching grant was
    /// visible, not that none exists.
    pub created_before: Option<DateTime<Utc>>,
}

impl Default for SubtreeGrantFilter {
    fn default() -> Self {
        Self {
            include_root_level: true,
            principal: None,
            privileges: Vec::new(),
            resource_types: Vec::new(),
            include_soft_deleted: false,
            created_before: None,
        }
    }
}

impl SubtreeGrantFilter {
    /// Whether grants held on namespaces are in scope.
    #[must_use]
    pub fn matches_namespaces(&self) -> bool {
        self.resource_types.is_empty() || self.resource_types.contains(&ResourceType::Namespace)
    }

    /// Whether the warehouse *kind* passes the resource-type filter. The warehouse level
    /// is in scope only when `include_root_level` also holds; the store combines both.
    #[must_use]
    pub fn matches_warehouses(&self) -> bool {
        self.resource_types.is_empty() || self.resource_types.contains(&ResourceType::Warehouse)
    }

    /// Which tabular kinds are in scope, or `None` when every kind is. An empty vector
    /// means no tabular grant matches at all.
    #[must_use]
    pub fn tabular_types(&self) -> Option<Vec<ResourceType>> {
        if self.resource_types.is_empty() {
            return None;
        }
        Some(
            self.resource_types
                .iter()
                .copied()
                .filter(|kind| {
                    matches!(
                        kind,
                        ResourceType::Table | ResourceType::View | ResourceType::GenericTable
                    )
                })
                .collect(),
        )
    }
}

/// A grant row as one store knows it, so a two-phase revoke can name back exactly the
/// rows it read.
///
/// Never leaves the server and never enters an API: a grant's identity is its
/// `(principal, privilege, resource)` triple, and an authorizer that owns its store has
/// no row to mint an id for. This exists only so the authority check and the delete
/// cover the same rows.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, derive_more::From)]
pub struct GrantRowId(uuid::Uuid);

impl std::ops::Deref for GrantRowId {
    type Target = uuid::Uuid;

    fn deref(&self) -> &Self::Target {
        &self.0
    }
}

/// One grant a subtree revoke would remove: the full listing row, so a dry run can
/// render it exactly as the listing would.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct GrantCandidate {
    pub row: GrantRowId,
    pub grant: GrantRow,
}

/// What one bounded subtree revoke would remove, read before anything is authorized.
///
/// The revoke is two phases so no row lock is held across the authorizer call: the batch
/// is gated at the root, read here, then removed. A grant created between the two is not removed by this call and is
/// reported by the next — the same footing as one created after the ceiling.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct GrantRevokeCandidates {
    /// At most the caller's limit, in `(created_at, grant_id)` order.
    pub candidates: Vec<GrantCandidate>,
    /// Whether grants matching the same filter remain beyond this batch. The caller
    /// re-issues the same request to remove them: the filter is the continuation, so
    /// there is no token to carry — and a cursor on a delete would permanently skip a
    /// grant inserted below it.
    pub has_more: bool,
    /// The ceiling this batch was read under, to be echoed back on the next call. See
    /// [`SubtreeGrantFilter::created_before`].
    pub as_of: chrono::DateTime<Utc>,
}

/// One page of a subtree grant listing.
///
/// Separate from [`ListGrantsResultPage`] for `as_of`: passing a listing's ceiling to a
/// revoke is what makes the revoke a subset of what was previewed, so the preview has to
/// publish the value it read under.
#[derive(Debug, Clone)]
pub struct ListSubtreeGrantsResultPage {
    pub grants: Vec<GrantRow>,
    pub next_page_token: Option<String>,
    /// Either the caller's `created_before` or the instant the store bound for it.
    pub as_of: DateTime<Utc>,
}

/// One page of a grant listing, with an opaque continuation token.
#[derive(Debug, Clone)]
pub struct ListGrantsResultPage {
    pub grants: Vec<GrantRow>,
    pub next_page_token: Option<String>,
}

/// One grantable privilege, as published by an authorizer for discovery.
#[derive(Debug, Clone, PartialEq, Eq, Serialize)]
#[cfg_attr(feature = "open-api", derive(utoipa::ToSchema))]
#[serde(rename_all = "kebab-case")]
pub struct PrivilegeDescriptor {
    /// The name to send back in a grant request.
    pub name: String,
    /// Short human-readable label for pickers.
    pub display_name: String,
    /// What the privilege permits, when the authorizer supplies an explanation.
    /// `null` rather than a guess: a wrong description of a permission is worse than
    /// none, so an authorizer that has not written one reports nothing.
    pub description: Option<String>,
    /// Which group of privileges this one belongs to, so a picker can lay out columns
    /// instead of one long list.
    ///
    /// Authorizer-supplied and open, because the vocabulary it groups is too. Treat an
    /// unrecognized value as its own group rather than an error, and `null` as
    /// ungrouped. Lakekeeper's own authorizers use `metadata`, `read`, `write`,
    /// `create`, `security` and `administration`; a client that wants a fixed column
    /// order should key off those and fall back for anything else.
    pub category: Option<String>,
    pub resource_type: ResourceType,
}

/// The privilege is not in the authorizer's grantable vocabulary for this resource
/// type. A client error (the vocabulary is discoverable), not an authorization
/// failure.
#[derive(Debug, PartialEq, Eq, thiserror::Error)]
#[error("`{privilege}` is not a grantable privilege for {}", resource_type.as_str())]
pub struct InvalidGrantPrivilege {
    pub resource_type: ResourceType,
    pub privilege: String,
}

impl From<InvalidGrantPrivilege> for ErrorModel {
    fn from(err: InvalidGrantPrivilege) -> Self {
        ErrorModel::bad_request(err.to_string(), "InvalidGrantPrivilege", None)
    }
}

/// The caller may not grant or revoke this privilege on this resource.
///
/// Returned without a visibility check: grant authority is independent of visibility,
/// so this `403` can reach a caller who cannot otherwise see the resource and thereby
/// confirm the id resolves. That disclosure is a recorded decision — see "What the
/// write and vocabulary paths disclose" in `api::management::v1::grant`.
#[derive(Debug, PartialEq, Eq)]
pub struct AuthZGrantActionForbidden {
    resource_type: ResourceType,
    /// `(privilege, refused granting it, refused revoking it)` — each name once, in
    /// refusal order.
    privileges: Vec<(String, bool, bool)>,
}

impl AuthZGrantActionForbidden {
    /// How many refused privileges the message names before it stops counting,
    /// mirroring the request-validation errors: every offender is reported so one
    /// round trip fixes them all, but bounded so the message stays readable.
    const MAX_NAMED: usize = 5;

    /// Names each refused privilege once, with the directions it was refused in, so the
    /// message says which entries to fix — a caller refused only on the grant side needs
    /// to know their deletes would have gone through.
    #[must_use]
    pub fn new(
        resource: &GrantResource,
        refused: impl IntoIterator<Item = (GrantOp, impl Into<String>)>,
    ) -> Self {
        let mut privileges: Vec<(String, bool, bool)> = Vec::new();
        for (op, privilege) in refused {
            let privilege = privilege.into();
            let (granting, revoking) = match op {
                GrantOp::Grant => (true, false),
                GrantOp::Revoke => (false, true),
            };
            if let Some((_, seen_granting, seen_revoking)) = privileges
                .iter_mut()
                .find(|(name, _, _)| *name == privilege)
            {
                *seen_granting |= granting;
                *seen_revoking |= revoking;
            } else {
                privileges.push((privilege, granting, revoking));
            }
        }
        Self {
            resource_type: resource.resource_type(),
            privileges,
        }
    }
}

impl AuthorizationFailureSource for AuthZGrantActionForbidden {
    fn into_error_model(self) -> ErrorModel {
        let AuthZGrantActionForbidden {
            resource_type,
            privileges,
        } = self;
        // One segment per refused direction, so nothing is claimed forbidden that was
        // not refused: a grant-side refusal must not read as if revoking were too.
        // The name budget is shared across segments; past it the tail is counted, not
        // named, and a direction whose names all fall past the budget goes with it.
        let mut budget = Self::MAX_NAMED;
        let mut segments: Vec<String> = Vec::new();
        for (verb, granting, revoking) in [
            ("granting", true, false),
            ("revoking", false, true),
            ("granting or revoking", true, true),
        ] {
            let named = privileges
                .iter()
                .filter(|(_, g, r)| (*g, *r) == (granting, revoking))
                .take(budget)
                .map(|(name, _, _)| format!("`{name}`"))
                .collect::<Vec<_>>();
            if named.is_empty() {
                continue;
            }
            budget -= named.len();
            segments.push(format!("{verb} {}", named.join(", ")));
        }
        let described = match segments.as_slice() {
            // No privilege at all is unreachable from the gate; kept total for safety.
            [] => "granting or revoking".to_string(),
            [one] => one.clone(),
            [head @ .., last] => format!("{} and {last}", head.join(", ")),
        };
        let named_count = Self::MAX_NAMED - budget;
        let listed = if privileges.len() > named_count {
            format!("{described} and {} more", privileges.len() - named_count)
        } else {
            described
        };
        // The segments read as one sentence, so only its first letter is capitalized.
        let mut listed_chars = listed.chars();
        let listed = match listed_chars.next() {
            Some(first) => format!("{}{}", first.to_uppercase(), listed_chars.as_str()),
            None => listed,
        };
        ErrorModel::forbidden(
            format!("{listed} on this {} is forbidden", resource_type.as_str()),
            "GrantActionForbidden",
            None,
        )
    }

    fn to_failure_reason(&self) -> AuthorizationFailureReason {
        AuthorizationFailureReason::ActionForbidden
    }
}

/// The grant store returned a record Lakekeeper cannot interpret. Lakekeeper wrote
/// these records, so this is an internal invariant violation (500), not the backend
/// being *unavailable* (503).
#[derive(Debug, thiserror::Error)]
#[error("{reason}")]
pub struct MalformedGrant {
    reason: String,
    #[source]
    source: Box<dyn std::error::Error + Send + Sync + 'static>,
}

impl MalformedGrant {
    pub fn new(
        reason: impl Into<String>,
        source: impl std::error::Error + Send + Sync + 'static,
    ) -> Self {
        Self {
            reason: reason.into(),
            source: Box::new(source),
        }
    }
}

impl AuthorizationFailureSource for MalformedGrant {
    fn into_error_model(self) -> ErrorModel {
        ErrorModel::internal(self.reason, "MalformedGrant", Some(self.source))
    }

    fn to_failure_reason(&self) -> AuthorizationFailureReason {
        AuthorizationFailureReason::InternalAuthorizationError
    }
}

/// The authorizer's model cannot express this grant. Distinct from a denial: no
/// additional authority makes it succeed, so it is a 400 rather than a 403.
#[derive(Debug, thiserror::Error)]
#[error("{reason}")]
pub struct GrantNotSupported {
    reason: String,
}

impl GrantNotSupported {
    #[must_use]
    pub fn new(reason: impl Into<String>) -> Self {
        Self {
            reason: reason.into(),
        }
    }
}

impl AuthorizationFailureSource for GrantNotSupported {
    fn into_error_model(self) -> ErrorModel {
        ErrorModel::bad_request(self.reason, "GrantNotSupported", None)
    }

    fn to_failure_reason(&self) -> AuthorizationFailureReason {
        AuthorizationFailureReason::InvalidRequestData
    }
}

/// This authorizer cannot answer a listing that is not scoped to one resource.
///
/// A statement about the deployment, not the request, so 501 rather than 4xx: the same
/// question is answerable on a resource's own listing, and on a deployment whose grants
/// live in the catalog it is answerable here too. Reported rather than approximated —
/// an authorizer that has to walk its whole store to answer would have to choose
/// between a request sized by the deployment and a silently short result.
#[derive(Debug, thiserror::Error)]
#[error("{reason}")]
pub struct GrantListingNotImplemented {
    reason: String,
}

impl GrantListingNotImplemented {
    #[must_use]
    pub fn new(reason: impl Into<String>) -> Self {
        Self {
            reason: reason.into(),
        }
    }
}

impl AuthorizationFailureSource for GrantListingNotImplemented {
    fn into_error_model(self) -> ErrorModel {
        ErrorModel::not_implemented(self.reason, "GrantListingNotImplemented", None)
    }

    fn to_failure_reason(&self) -> AuthorizationFailureReason {
        AuthorizationFailureReason::InvalidRequestData
    }
}

/// Error from [`ManagesGrants::apply_grants`].
///
/// No not-found case: authorizers reference principals by id and tolerate ones the
/// catalog has not provisioned. The catalog store enforces existence with foreign
/// keys and reports it separately.
#[derive(Debug, derive_more::From)]
pub enum ApplyGrantsError {
    BackendUnavailable(AuthorizationBackendUnavailable),
    NotSupported(GrantNotSupported),
}

impl From<ApplyGrantsError> for ErrorModel {
    fn from(err: ApplyGrantsError) -> Self {
        match err {
            ApplyGrantsError::BackendUnavailable(e) => e.into_error_model(),
            ApplyGrantsError::NotSupported(e) => e.into_error_model(),
        }
    }
}

/// Error from [`ManagesGrants::list_grants`]: the backend is unavailable (503), or
/// it returned a record we cannot interpret (500). Deliberately distinct — a parse
/// failure is not a transient availability problem.
#[derive(Debug, derive_more::From)]
pub enum ListGrantsError {
    BackendUnavailable(AuthorizationBackendUnavailable),
    Malformed(MalformedGrant),
    NotImplemented(GrantListingNotImplemented),
}

impl From<ListGrantsError> for ErrorModel {
    fn from(err: ListGrantsError) -> Self {
        match err {
            ListGrantsError::BackendUnavailable(e) => e.into_error_model(),
            ListGrantsError::Malformed(e) => e.into_error_model(),
            ListGrantsError::NotImplemented(e) => e.into_error_model(),
        }
    }
}

/// Authorizers that are the source of truth for grants implement this and expose it
/// via [`Authorizer::grants`](super::Authorizer::grants). When an authorizer does
/// not manage grants, Lakekeeper persists them to the catalog instead and this
/// facet is absent.
#[async_trait::async_trait]
pub trait ManagesGrants: Send + Sync {
    /// Apply a grant diff: create `writes`, remove `deletes`. Idempotent.
    ///
    /// One method rather than separate add/remove because the diff must land
    /// atomically — a half-applied diff would emit events for changes that were
    /// then rolled back.
    ///
    /// Returns the grants actually created and actually removed, so callers can
    /// emit events only for real changes. A store that cannot report a per-record
    /// delta may over-report; it must document that.
    async fn apply_grants(
        &self,
        metadata: &RequestMetadata,
        writes: &[GrantSpec],
        deletes: &[GrantSpec],
    ) -> std::result::Result<AppliedGrants, ApplyGrantsError>;

    /// List direct grants matching `filter`.
    async fn list_grants(
        &self,
        metadata: &RequestMetadata,
        filter: GrantFilter,
        pagination: PaginationQuery,
    ) -> std::result::Result<ListGrantsResultPage, ListGrantsError>;
}

/// What an [`apply_grants`](ManagesGrants::apply_grants) call actually changed.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct AppliedGrants {
    pub created: Vec<GrantSpec>,
    pub removed: Vec<GrantSpec>,
}

impl AppliedGrants {
    #[must_use]
    pub fn is_empty(&self) -> bool {
        self.created.is_empty() && self.removed.is_empty()
    }
}

/// Which way a grant would move: handed out, or taken back.
///
/// Exhaustive, unlike the check that carries it: a new *term* on the check should not break
/// an authorizer that ignores it, but a new value of a term it already branches on must,
/// or the authorizer would fold something it has never considered into whichever arm it
/// happens to have.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub enum GrantOp {
    Grant,
    Revoke,
}

/// One grant-authority question: may the subject `op` `privilege` on the resource, to
/// `grantee`?
///
/// Extensible on purpose — construct with [`entry`](Self::entry) or [`any`](Self::any)
/// and read fields rather than destructuring, so a new term costs no out-of-workspace
/// authorizer a compile error.
///
/// Compiling is therefore not honoring, and the release notes carry what the compiler
/// cannot: an authorizer that reads only the terms it knows keeps its previous answers,
/// which is safe but silent. Every term here narrows the question, so ignoring one can
/// only make an answer coarser than intended — never wider than the caller asked for.
// No `Hash`: the resolved grantee is not hashable, and nothing keys a map by a whole
// question — the tuple-based authorizer keys its plan by privilege.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
#[non_exhaustive]
pub struct GrantAuthorityCheck<'a> {
    /// A name from the authorizer's own vocabulary. An unrecognized name is answered
    /// rather than rejected — it may belong to a different authorizer's vocabulary — and
    /// an authorizer that enforces its own vocabulary answers it with a deny.
    pub privilege: &'a str,
    /// Who would come to hold the privilege — or lose it, for a revoke. An authorizer
    /// whose authority does not depend on the recipient ignores it.
    ///
    /// Resolved, not just identified: a role grantee carries the role itself, so an
    /// authorizer can read its identity and attributes rather than only a `RoleId` it has
    /// no way to look up.
    ///
    /// `None` means the question names nobody, which two callers do:
    ///
    /// - the grantable-privileges endpoint, asking whether the subject may grant the
    ///   privilege here *to anyone*. Advisory, since the apply path asks again per entry,
    ///   so an authorizer that distinguishes grantees may answer it from the privilege
    ///   alone;
    /// - a revoke whose role the catalog could not resolve. Grants cascade with their
    ///   role, so the revoke is already a no-op; the gate runs before that is known, and
    ///   the resolution ahead of it deliberately cannot fail, because refusing there
    ///   would let an unauthorized caller probe which roles exist. A write naming such a
    ///   role is still rejected, just after the gate.
    ///
    /// Both forms ask something broader than a named grantee would, so ignoring the term
    /// or failing to match on it can only make an answer stricter, never wider.
    pub grantee: Option<&'a UserOrRole>,
    /// Which way the privilege would move. An authorizer that grants and revokes on the
    /// same authority ignores it; one that separates them — a role that may take access
    /// away without being able to hand it out — answers the two differently.
    ///
    /// Always present: every question is about moving a privilege in one direction. The
    /// grantable-privileges endpoint asks about granting, so its answer is exact for an
    /// authorizer that separates the directions rather than a blend of both.
    pub op: GrantOp,
}

impl<'a> GrantAuthorityCheck<'a> {
    /// The question one diff entry asks: may the subject move `privilege` in direction
    /// `op`, to — or, for a revoke, from — `grantee`?
    ///
    /// `grantee` is `None` only when the entry names a role the catalog could not resolve;
    /// see the field.
    #[must_use]
    pub fn entry(privilege: &'a str, grantee: Option<&'a UserOrRole>, op: GrantOp) -> Self {
        Self {
            privilege,
            grantee,
            op,
        }
    }

    /// May the subject grant `privilege` here, to anyone? What the grantable-privileges
    /// endpoint asks — advisory, since the apply path asks [`entry`](Self::entry)
    /// questions again per entry, and those name the grantee.
    ///
    /// Granting, not revoking: the endpoint exists to say what a principal could hand
    /// out. Revoke authority is a separate question and is not published — an authorizer
    /// may confer the two directions differently, so a `true` here does not promise the
    /// matching removal will be allowed. Each removal is authorized as it is applied.
    #[must_use]
    pub fn grantable(privilege: &'a str) -> Self {
        Self {
            privilege,
            grantee: None,
            op: GrantOp::Grant,
        }
    }
}

/// The checked entry point to grant authority. Blanket-implemented, so an authorizer
/// cannot replace it and lose the guards — implement
/// [`are_allowed_grants_impl`](Authorizer::are_allowed_grants_impl) instead.
#[async_trait::async_trait]
pub trait AuthZGrantOps: Authorizer {
    /// May the actor (or `for_user`, when given) administer each of `checks` on `target`?
    /// Returns exactly one decision per check, in order. A missing target, or one the
    /// request may not reach, answers "not found" before the authorizer is asked.
    ///
    /// The authorizer gates `for_user`: [`Authorizer::are_allowed_grants_impl`] returns
    /// `CannotInspectPermissions` when the actor may not inspect that principal's
    /// permissions. Nothing here or in the callers checks it.
    ///
    /// Grant *authority* is resolved here rather than modelled as a `Catalog*Action`
    /// because the privilege is a name from this authorizer's own vocabulary: it cannot
    /// be a variant of a catalog-wide action enum, and resolving it may fail (an unknown
    /// name is a deny, not a panic).
    ///
    /// Asking about yourself is normalized away before the authorizer is consulted, as
    /// every `are_allowed_*_actions_vec` does. The control-plane bypass is **not**
    /// applied — see the body.
    async fn are_allowed_grants(
        &self,
        metadata: &RequestMetadata,
        for_user: Option<&UserOrRole>,
        target: RequestedGrantTarget<'_>,
        checks: &[GrantAuthorityCheck<'_>],
    ) -> std::result::Result<Vec<AuthorizationDecision>, AuthZError> {
        self.are_allowed_grants_opening(metadata, for_user, target, checks)
            .await
            .map(|(decisions, _)| decisions)
    }

    /// May the actor (or `for_user`, when given) administer each of `checks` on `target`?
    /// Returns exactly one decision per check, in order, together with the opened
    /// [`GrantTarget`] when the check succeeds. Every error path drops the opened target,
    /// so a missing or unreachable target never reaches the caller.
    ///
    /// A denied decision is returned as `Ok` in `decisions`; callers refuse on any `false`
    /// decision before using the opened target.
    async fn are_allowed_grants_opening<'a>(
        &self,
        metadata: &RequestMetadata,
        mut for_user: Option<&UserOrRole>,
        target: RequestedGrantTarget<'a>,
        checks: &[GrantAuthorityCheck<'_>],
    ) -> std::result::Result<(Vec<AuthorizationDecision>, GrantTarget<'a>), AuthZError> {
        let target = target.open()?;
        // Naming yourself asks the same question as naming nobody, so it must not trip
        // the read-assignments guard that answering for someone else requires.
        if metadata.actor().to_user_or_role().as_ref() == for_user {
            for_user = None;
        }
        // No `bypasses_control_plane_authz` here, unlike every other control-plane
        // check. Granting is permission administration: an instance admin holds a
        // static config credential, and letting it write grants would let a leaked one
        // escalate any principal to admin — under an authorizer that owns its grants,
        // by writing the very records its own permission API refuses them. Instance
        // admins provision; they do not administer permissions.
        let tags = target.tags();
        require_decision_tags(self, tags, target.tag_targets())
            .map_err(IsAllowedActionError::from)?;
        let decisions = self
            .are_allowed_grants_impl(metadata, for_user, &target, checks, tags)
            .await?;
        // Callers zip decisions against the checks, and `zip` stops at the shorter side —
        // a short vector would silently authorize the tail rather than deny it.
        if decisions.len() != checks.len() {
            return Err(
                AuthorizationCountMismatch::new(checks.len(), decisions.len(), "grant").into(),
            );
        }
        Ok((decisions, target))
    }

    /// Gates a subtree revoke at its root, before any candidate is read. A missing root, or
    /// one the request may not reach, answers "not found" first.
    ///
    /// `ReadSubtreeGrants` first: reading the batch is a read, and without it the refusal
    /// itself would report whether the subtree holds a matching grant — so a caller who may
    /// not read is answered as if the root did not exist, and the record says the read was
    /// forbidden. `RevokeSubtreeGrants` then covers the whole batch with one
    /// content-independent question, which an authorizer must answer as authority over
    /// everything beneath the root (see the action docs). Both are asked bare, in one call,
    /// without the level's can-see action, so an authority holder passes without needing
    /// `describe`.
    async fn require_subtree_revoke(
        &self,
        metadata: &RequestMetadata,
        root: RequestedSubtreeRoot,
        scope: &SubtreeGrantScope,
    ) -> std::result::Result<(), AuthZError> {
        self.require_subtree_revoke_opening(metadata, root, scope)
            .await
            .map(|_| ())
    }

    /// Gates a subtree revoke at its root and returns the opened root when the gate allows
    /// it. Every error path drops the opened scope, so a missing or unreachable root never
    /// reaches the caller.
    ///
    /// The same `ReadSubtreeGrants` and `RevokeSubtreeGrants` checks, answers and refusals
    /// apply as [`Self::require_subtree_revoke`] describes.
    async fn require_subtree_revoke_opening(
        &self,
        metadata: &RequestMetadata,
        root: RequestedSubtreeRoot,
        scope: &SubtreeGrantScope,
    ) -> std::result::Result<OpenedSubtreeRoot, AuthZError> {
        let (read, revoke, unreachable_root, resource, opened) = match root {
            RequestedSubtreeRoot::Warehouse(warehouse) => {
                let warehouse = warehouse
                    .open_or(|missing| AuthZCannotUseWarehouseId::new_missing(&missing))?;
                let [read, revoke] = self
                    .are_allowed_warehouse_actions_arr(
                        metadata,
                        None,
                        &warehouse,
                        [
                            CatalogWarehouseAction::ReadSubtreeGrants {
                                scope: Some(scope.clone()),
                            },
                            CatalogWarehouseAction::RevokeSubtreeGrants {
                                scope: Some(scope.clone()),
                            },
                        ],
                    )
                    .await?
                    .into_inner();
                let warehouse_id = warehouse.warehouse().warehouse_id;
                (
                    read,
                    revoke,
                    AuthZError::from(AuthZCannotUseWarehouseId::new_hidden(warehouse_id)),
                    GrantResource::Warehouse(warehouse_id),
                    OpenedSubtreeRoot::Warehouse(warehouse),
                )
            }
            RequestedSubtreeRoot::Namespace(namespace) => {
                let namespace = namespace.open_or(AuthZCannotSeeNamespace::new_missing)?;
                let info = &namespace.namespace().namespace;
                let decisions = are_allowed_actions_on_namespaces(
                    self,
                    metadata,
                    None,
                    namespace.warehouse(),
                    &namespace.parent_namespaces(),
                    &[
                        (
                            info,
                            CatalogNamespaceAction::ReadSubtreeGrants {
                                scope: Some(scope.clone()),
                            },
                        ),
                        (
                            info,
                            CatalogNamespaceAction::RevokeSubtreeGrants {
                                scope: Some(scope.clone()),
                            },
                        ),
                    ],
                    namespace.tags(),
                )
                .await?
                .into_allowed();
                let [read, revoke] = decisions[..] else {
                    unreachable!("a batch of two actions has two decisions");
                };
                let warehouse_id = namespace.warehouse().warehouse_id;
                let namespace_id = info.namespace_id();
                (
                    read,
                    revoke,
                    AuthZCannotSeeNamespace::new_forbidden(
                        warehouse_id,
                        namespace.requested().clone(),
                    )
                    .into(),
                    GrantResource::Namespace {
                        warehouse_id,
                        namespace_id,
                    },
                    OpenedSubtreeRoot::Namespace(namespace),
                )
            }
        };
        if !read {
            // The answer a root the caller cannot reach gives, so a caller without authority
            // cannot tell a subtree holding nothing from one they may not look into.
            return Err(RefusalAnsweredAsNotFound::new(
                unreachable_root,
                AuthorizationFailureReason::ActionForbidden,
                None,
            )
            .into());
        }
        if !revoke {
            // A reader already sees the subtree, so this refusal masks nothing. No privilege
            // names: the refused action is the whole operation, not any pair in the batch.
            let refused: Vec<(GrantOp, &str)> = Vec::new();
            return Err(AuthZGrantActionForbidden::new(&resource, refused).into());
        }
        Ok(opened)
    }
}

#[async_trait::async_trait]
impl<T> AuthZGrantOps for T where T: Authorizer {}

/// The grant rows a resource is born with.
///
/// Empty — and cheap, without touching the store — when the authorizer keeps its own
/// grants, when it declares nothing for this kind of resource, or when nobody is acting.
/// An anonymous create has no owner to name: the server-bootstrap path creates the
/// default project that way when authentication is disabled.
///
/// The owner is the acting identity, so a request narrowed to a role makes the role the
/// owner of what it creates. The server is the exception: server grants go to users, so
/// the user behind an assumed role owns it.
pub(crate) fn bootstrap_grant_specs<A: Authorizer>(
    authorizer: &A,
    metadata: &RequestMetadata,
    resource: &GrantResource,
) -> Vec<GrantSpec> {
    if authorizer.grants().is_some() {
        return Vec::new();
    }
    let privileges = authorizer.bootstrap_grants(resource.resource_type());
    if privileges.is_empty() {
        return Vec::new();
    }
    let Some(owner) = metadata.actor().to_user_or_role() else {
        return Vec::new();
    };
    let owner = match (resource, metadata.actor()) {
        (GrantResource::Server, Actor::Role { principal, .. }) => {
            UserOrRoleId::User(principal.clone())
        }
        _ => UserOrRoleId::from(&owner),
    };
    privileges
        .iter()
        .map(|privilege| GrantSpec {
            principal: owner.clone(),
            resource: resource.clone(),
            privilege: (*privilege).to_string(),
        })
        .collect()
}

/// Write the grants a resource is born with, in that resource's own transaction. Returns
/// what was created, for the caller to announce once it commits.
///
/// Called after the authorizer's `create_*` hook so a hook failure still aborts first,
/// and inside the create transaction because the rows reference a resource no other
/// transaction can see yet.
pub(crate) async fn write_bootstrap_grants<C: CatalogStore, A: Authorizer>(
    authorizer: &A,
    metadata: &RequestMetadata,
    resource: &GrantResource,
    transaction: <C::Transaction as Transaction<C::State>>::Transaction<'_>,
) -> Result<Vec<GrantSpec>, ApplyGrantsStoreError> {
    let writes = bootstrap_grant_specs(authorizer, metadata, resource);
    if writes.is_empty() {
        return Ok(Vec::new());
    }
    C::insert_grants_impl(&writes, transaction).await
}

/// Announce grants a resource was born with, once their transaction committed.
///
/// They still have to reach the audit log: the backend derives its per-grant records from
/// grant events, so a consumer mirroring them would otherwise never learn the creator
/// holds anything. Spawned, like the resource's own creation event, so a listener's
/// latency stays off the create path — and independent of it, so nothing orders which of
/// the two a listener sees first.
///
/// Announces no removals. That is exact for every create except re-registering a table
/// that keeps its id, where the drop this write follows cascaded the old grants away
/// unannounced — as any hard delete of a resource does.
///
/// `resource_snapshot` is the identity of the created resource, carried to the audit
/// records for the grants it was born with.
pub(crate) fn emit_bootstrap_grants_async(
    dispatcher: &EventDispatcher,
    request_metadata: ArcRequestMetadata,
    created: Vec<GrantSpec>,
    resource_snapshot: ResourceSnapshotRecord,
) {
    if created.is_empty() {
        return;
    }
    let event = GrantsChangedEvent::new(Vec::new(), created, request_metadata).with_identities(
        GrantsChangeIdentities {
            resources: vec![resource_snapshot],
            principals: Vec::new(),
        },
    );
    let target = dispatcher.clone();
    dispatcher.spawn_detached(async move {
        target.grants_changed(event).await;
    });
}

#[cfg(test)]
mod tests {
    use std::sync::Arc;

    use super::*;
    use crate::{
        request_metadata::RequestMetadataTestBuilder,
        service::{
            NamespaceHierarchy, ResolvedWarehouse,
            authn::UserId,
            authz::{
                RootLevelGrants, SubtreeGrantPrincipal, SubtreeGrantPrivileges,
                SubtreeResourceTypes, tests::HidingAuthorizer,
            },
        },
    };

    fn metadata() -> RequestMetadata {
        RequestMetadataTestBuilder::builder().build()
    }

    fn grant_scope(resource_types: &[ResourceType]) -> SubtreeGrantScope {
        SubtreeGrantScope {
            resource_types: SubtreeResourceTypes::new(resource_types.iter().copied().collect())
                .expect("a subtree scope has at least one resource type"),
            root_level: RootLevelGrants::Included,
            privileges: SubtreeGrantPrivileges::Every {},
            principal: SubtreeGrantPrincipal::Every {},
            dry_run: false,
        }
    }

    #[tokio::test]
    async fn are_allowed_grants_opening_returns_the_opened_target_on_success() {
        let authorizer = HidingAuthorizer::new().with_grant_authority(&[GrantOp::Grant]);
        let warehouse = Arc::new(ResolvedWarehouse::new_random());
        let warehouse_id = warehouse.warehouse_id;
        let alice = UserOrRole::User(UserId::new_unchecked("oidc", "alice"));
        let checks = [
            GrantAuthorityCheck::entry("select", Some(&alice), GrantOp::Grant),
            GrantAuthorityCheck::grantable("modify"),
        ];

        let (decisions, opened) = authorizer
            .are_allowed_grants_opening(
                &metadata(),
                None,
                RequestedGrantTarget::Warehouse(
                    WarehouseDecisionScope::new_for_tests(warehouse).into(),
                ),
                &checks,
            )
            .await
            .expect("an allowed warehouse target opens");

        assert_eq!(decisions.len(), checks.len());
        assert_eq!(decisions, vec![true, true]);
        assert_eq!(opened.resource_type(), ResourceType::Warehouse);
        assert_eq!(opened.resource(), GrantResource::Warehouse(warehouse_id));
        let GrantTarget::Warehouse(scope) = opened else {
            panic!("a warehouse target opens as GrantTarget::Warehouse");
        };
        assert_eq!(scope.warehouse().warehouse_id, warehouse_id);
    }

    #[tokio::test]
    async fn are_allowed_grants_opening_hides_the_target_on_error() {
        let warehouse = Arc::new(ResolvedWarehouse::new_random());
        let warehouse_id = warehouse.warehouse_id;
        let checks = [GrantAuthorityCheck::grantable("select")];

        // A missing target fails before the authorizer is asked; the opened target is never
        // returned.
        let missing = RequestedGrantTarget::Warehouse(AwaitingAuthorization::missing(
            warehouse_id,
            warehouse_id,
        ));
        let err = HidingAuthorizer::new()
            .with_grant_authority(&[GrantOp::Grant])
            .are_allowed_grants_opening(&metadata(), None, missing, &checks)
            .await
            .expect_err("a missing warehouse target never opens");
        assert_eq!(err.into_error_model().code, 404);

        // A target that opens and then fails its check drops the opened scope too: the
        // actor may not inspect another principal's permissions.
        let authorizer = HidingAuthorizer::new().with_grant_authority(&[GrantOp::Grant]);
        authorizer.block_action("warehouse:ReadGrants");
        let alice = UserId::new_unchecked("oidc", "alice");
        let bob = UserOrRole::User(UserId::new_unchecked("oidc", "bob"));
        let request_metadata = RequestMetadataTestBuilder::builder()
            .actor(Actor::Principal(alice))
            .build();
        let err = authorizer
            .are_allowed_grants_opening(
                &request_metadata,
                Some(&bob),
                RequestedGrantTarget::Warehouse(
                    WarehouseDecisionScope::new_for_tests(warehouse).into(),
                ),
                &checks,
            )
            .await
            .expect_err("inspection of another principal's permissions is blocked");
        assert_eq!(err.into_error_model().code, 403);
    }

    #[tokio::test]
    async fn require_subtree_revoke_opening_returns_the_root_kind() {
        let authorizer = HidingAuthorizer::new();
        let warehouse = Arc::new(ResolvedWarehouse::new_random());
        let warehouse_id = warehouse.warehouse_id;

        let opened = authorizer
            .require_subtree_revoke_opening(
                &metadata(),
                RequestedSubtreeRoot::Warehouse(
                    WarehouseDecisionScope::new_for_tests(warehouse.clone()).into(),
                ),
                &grant_scope(&[
                    ResourceType::Warehouse,
                    ResourceType::Namespace,
                    ResourceType::Table,
                    ResourceType::View,
                    ResourceType::GenericTable,
                ]),
            )
            .await
            .expect("an allowed warehouse root opens");
        let OpenedSubtreeRoot::Warehouse(scope) = &opened else {
            panic!("a warehouse root opens as OpenedSubtreeRoot::Warehouse");
        };
        assert_eq!(scope.warehouse().warehouse_id, warehouse_id);
        let snapshot = opened.snapshot();
        assert_eq!(snapshot.resource_type, ResourceType::Warehouse.as_wire());
        assert_eq!(snapshot.resource_id, Some(warehouse_id.to_string()));
        assert_eq!(snapshot.warehouse_id, Some(warehouse_id.to_string()));
        assert_eq!(snapshot.name, Some(warehouse.name.clone()));

        let namespace_id = NamespaceId::new_random();
        let hierarchy = NamespaceHierarchy::new_with_id(warehouse_id, namespace_id);
        let opened = authorizer
            .require_subtree_revoke_opening(
                &metadata(),
                RequestedSubtreeRoot::Namespace(
                    NamespaceDecisionScope::new_for_tests(warehouse, hierarchy).into(),
                ),
                &grant_scope(&[
                    ResourceType::Namespace,
                    ResourceType::Table,
                    ResourceType::View,
                    ResourceType::GenericTable,
                ]),
            )
            .await
            .expect("an allowed namespace root opens");
        let OpenedSubtreeRoot::Namespace(scope) = &opened else {
            panic!("a namespace root opens as OpenedSubtreeRoot::Namespace");
        };
        assert_eq!(scope.namespace().namespace_id(), namespace_id);
        let snapshot = opened.snapshot();
        assert_eq!(snapshot.resource_type, ResourceType::Namespace.as_wire());
        assert_eq!(snapshot.resource_id, Some(namespace_id.to_string()));
        assert_eq!(snapshot.namespace_id, Some(namespace_id.to_string()));
        assert_eq!(snapshot.warehouse_id, Some(warehouse_id.to_string()));
        assert_eq!(snapshot.namespace, Some(vec![format!("ns-{namespace_id}")]));
    }

    /// The audit log and the management API declare their spellings separately; this test
    /// keeps them equal.
    #[test]
    fn resource_types_are_spelled_alike_in_the_audit_log_and_the_api() {
        use strum::VariantArray as _;
        for (resource_type, wire) in ResourceType::VARIANTS.iter().zip(ResourceType::WIRE_NAMES) {
            assert_eq!(
                serde_json::to_value(resource_type).expect("serializes"),
                serde_json::json!(wire)
            );
        }
        assert_eq!(ResourceType::VARIANTS.len(), ResourceType::WIRE_NAMES.len());
    }

    #[test]
    fn resource_type_round_trips_through_its_stored_spelling() {
        for resource_type in <ResourceType as strum::VariantArray>::VARIANTS {
            assert_eq!(
                ResourceType::parse(resource_type.as_str()),
                Some(*resource_type),
                "`{}` must parse back to itself",
                resource_type.as_str()
            );
        }
        assert_eq!(ResourceType::parse("nope"), None);
    }

    #[test]
    fn resource_type_serializes_as_its_wire_spelling() {
        // `as_str` and serde must agree: both are the wire contract.
        assert_eq!(
            serde_json::to_string(&ResourceType::GenericTable).unwrap(),
            "\"generic-table\""
        );
        assert_eq!(ResourceType::GenericTable.as_str(), "generic-table");
        assert_eq!(ResourceType::Tag.as_str(), "tag-definition");
    }

    #[test]
    fn grant_resource_reports_its_type_and_warehouse() {
        let warehouse_id = WarehouseId::new_random();
        assert_eq!(GrantResource::Server.resource_type(), ResourceType::Server);
        assert_eq!(GrantResource::Server.warehouse_id(), None);
        assert_eq!(
            GrantResource::Tag(TagDefinitionId::new_random()).warehouse_id(),
            None
        );

        let table = GrantResource::Table {
            warehouse_id,
            table_id: TableId::new_random(),
        };
        assert_eq!(table.resource_type(), ResourceType::Table);
        assert_eq!(table.warehouse_id(), Some(warehouse_id));
    }

    #[test]
    fn invalid_privilege_is_a_client_error() {
        let err = ErrorModel::from(InvalidGrantPrivilege {
            resource_type: ResourceType::Warehouse,
            privilege: "nope".to_string(),
        });
        assert_eq!(err.code, 400);
        assert_eq!(err.r#type, "InvalidGrantPrivilege");
    }

    #[test]
    fn forbidden_grant_is_a_403_that_does_not_name_the_resource() {
        let resource = GrantResource::Warehouse(WarehouseId::new_random());
        let err = AuthZGrantActionForbidden::new(&resource, [(GrantOp::Grant, "select")])
            .into_error_model();
        assert_eq!(err.code, 403);
        assert_eq!(err.r#type, "GrantActionForbidden");
        assert_eq!(
            err.message,
            "Granting `select` on this warehouse is forbidden"
        );
    }

    /// The refusal names the directions it is actually about, per privilege. A caller
    /// refused only on one side must not be told the other is forbidden too — that
    /// reading was free while authority was symmetric, and wrong as soon as an
    /// authorizer separates the two.
    #[test]
    fn forbidden_grant_names_the_refused_directions() {
        let resource = GrantResource::Warehouse(WarehouseId::new_random());
        let err = AuthZGrantActionForbidden::new(&resource, [(GrantOp::Revoke, "select")])
            .into_error_model();
        assert_eq!(
            err.message,
            "Revoking `select` on this warehouse is forbidden"
        );

        // Refused in different directions: each privilege sits under its own verb, so
        // the message never claims a refusal that did not happen.
        let err = AuthZGrantActionForbidden::new(
            &resource,
            [(GrantOp::Grant, "select"), (GrantOp::Revoke, "modify")],
        )
        .into_error_model();
        assert_eq!(
            err.message,
            "Granting `select` and revoking `modify` on this warehouse is forbidden"
        );

        // All three groups at once, reading as one sentence.
        let err = AuthZGrantActionForbidden::new(
            &resource,
            [
                (GrantOp::Grant, "select"),
                (GrantOp::Revoke, "modify"),
                (GrantOp::Grant, "ownership"),
                (GrantOp::Revoke, "ownership"),
            ],
        )
        .into_error_model();
        assert_eq!(
            err.message,
            "Granting `select`, revoking `modify` and granting or revoking `ownership` \
             on this warehouse is forbidden"
        );
    }

    #[test]
    fn forbidden_grant_names_every_refused_privilege_bounded() {
        let resource = GrantResource::Warehouse(WarehouseId::new_random());
        let err = AuthZGrantActionForbidden::new(
            &resource,
            [(GrantOp::Grant, "select"), (GrantOp::Grant, "modify")],
        )
        .into_error_model();
        assert_eq!(
            err.message,
            "Granting `select`, `modify` on this warehouse is forbidden"
        );
        let err = AuthZGrantActionForbidden::new(
            &resource,
            ["a", "b", "c", "d", "e", "f", "g"].map(|p| (GrantOp::Grant, p)),
        )
        .into_error_model();
        assert_eq!(
            err.message,
            "Granting `a`, `b`, `c`, `d`, `e` and 2 more on this warehouse is forbidden"
        );
    }

    /// The name budget is shared across directions, so one direction can exhaust it and
    /// leave the other's names in the count. Under-reporting *which* direction the tail
    /// was refused in is the honest failure: the alternative — naming the budget's worth
    /// under a verb covering both — would claim refusals that never happened. Pinned
    /// because it is the one case where the message stops naming a direction it knows
    /// about.
    #[test]
    fn forbidden_grant_lets_one_direction_exhaust_the_name_budget() {
        let resource = GrantResource::Warehouse(WarehouseId::new_random());
        let refused = ["a", "b", "c", "d", "e"]
            .map(|p| (GrantOp::Grant, p))
            .into_iter()
            .chain(["x", "y"].map(|p| (GrantOp::Revoke, p)));
        let err = AuthZGrantActionForbidden::new(&resource, refused).into_error_model();
        assert_eq!(
            err.message,
            "Granting `a`, `b`, `c`, `d`, `e` and 2 more on this warehouse is forbidden"
        );

        // One name left over, so the second direction is still named — and the count
        // covers only what went unnamed.
        let refused = ["a", "b", "c", "d"]
            .map(|p| (GrantOp::Grant, p))
            .into_iter()
            .chain(["x", "y"].map(|p| (GrantOp::Revoke, p)));
        let err = AuthZGrantActionForbidden::new(&resource, refused).into_error_model();
        assert_eq!(
            err.message,
            "Granting `a`, `b`, `c`, `d` and revoking `x` and 1 more on this warehouse \
             is forbidden"
        );
    }

    /// One privilege refused in both directions is named once, not twice: it sits under
    /// the one verb that carries both directions.
    #[test]
    fn forbidden_grant_names_a_privilege_refused_both_ways_once() {
        let resource = GrantResource::Warehouse(WarehouseId::new_random());
        let err = AuthZGrantActionForbidden::new(
            &resource,
            [(GrantOp::Grant, "select"), (GrantOp::Revoke, "select")],
        )
        .into_error_model();
        assert_eq!(
            err.message,
            "Granting or revoking `select` on this warehouse is forbidden"
        );
    }

    mod bootstrap_grants {
        use super::*;
        use crate::{
            request_metadata::RequestMetadataTestBuilder,
            service::{
                Role, RoleId,
                authn::UserId,
                authz::{AllowAllAuthorizer, tests::HidingAuthorizer},
            },
        };

        fn as_user(user: &UserId) -> RequestMetadata {
            RequestMetadataTestBuilder::builder()
                .actor(Actor::Principal(user.clone()))
                .build()
        }

        #[test]
        fn a_full_vocabulary_alone_confers_no_ownership() {
            // AllowAll publishes every privilege at every level and stores grants in the
            // catalog, yet declares no bootstrap privileges: an authorizer has to opt in
            // before creation starts writing rows.
            let authorizer = AllowAllAuthorizer::default();
            let metadata = as_user(&UserId::new_unchecked("oidc", "alice"));
            assert_eq!(
                bootstrap_grant_specs(
                    &authorizer,
                    &metadata,
                    &GrantResource::Warehouse(WarehouseId::new_random())
                ),
                Vec::new()
            );
        }

        #[test]
        fn the_creating_user_gets_one_row_per_declared_privilege() {
            let authorizer = HidingAuthorizer::new()
                .with_bootstrap_grants(&[(ResourceType::Warehouse, &["ownership", "modify"])]);
            let alice = UserId::new_unchecked("oidc", "alice");
            let warehouse_id = WarehouseId::new_random();
            let resource = GrantResource::Warehouse(warehouse_id);

            assert_eq!(
                bootstrap_grant_specs(&authorizer, &as_user(&alice), &resource),
                vec![
                    GrantSpec {
                        principal: UserOrRoleId::User(alice.clone()),
                        resource: resource.clone(),
                        privilege: "ownership".to_string(),
                    },
                    GrantSpec {
                        principal: UserOrRoleId::User(alice),
                        resource,
                        privilege: "modify".to_string(),
                    },
                ]
            );
        }

        #[test]
        fn a_declaration_confers_only_on_the_type_it_names() {
            // The whole point of the resource type parameter: ownership of tables need
            // not imply ownership of the warehouse they are created in.
            let authorizer = HidingAuthorizer::new()
                .with_bootstrap_grants(&[(ResourceType::Table, &["ownership"])]);
            let alice = UserId::new_unchecked("oidc", "alice");
            let warehouse_id = WarehouseId::new_random();
            let table_id = TableId::new_random();

            let table = GrantResource::Table {
                warehouse_id,
                table_id,
            };
            assert_eq!(
                bootstrap_grant_specs(&authorizer, &as_user(&alice), &table),
                vec![GrantSpec {
                    principal: UserOrRoleId::User(alice.clone()),
                    resource: table,
                    privilege: "ownership".to_string(),
                }]
            );
            for undeclared in [
                GrantResource::Server,
                GrantResource::Warehouse(warehouse_id),
                GrantResource::Namespace {
                    warehouse_id,
                    namespace_id: NamespaceId::new_random(),
                },
                GrantResource::View {
                    warehouse_id,
                    view_id: ViewId::new_random(),
                },
            ] {
                assert_eq!(
                    bootstrap_grant_specs(&authorizer, &as_user(&alice), &undeclared),
                    Vec::new(),
                    "{undeclared:?} was not declared"
                );
            }
        }

        #[test]
        fn an_assumed_role_owns_what_it_creates() {
            // The acting identity, not the user behind it: a token narrowed to a role must
            // not make the whole user an owner.
            let authorizer = HidingAuthorizer::new()
                .with_bootstrap_grants(&[(ResourceType::Project, &["ownership"])]);
            let role_id = RoleId::new_random();
            let metadata = RequestMetadataTestBuilder::builder()
                .actor(Actor::Role {
                    principal: UserId::new_unchecked("oidc", "alice"),
                    assumed_role: Role::new_random_with_id(role_id).into(),
                })
                .build();

            let specs = bootstrap_grant_specs(
                &authorizer,
                &metadata,
                &GrantResource::Project(ProjectId::new_random()),
            );
            assert_eq!(
                specs
                    .iter()
                    .map(|spec| spec.principal.clone())
                    .collect::<Vec<_>>(),
                vec![UserOrRoleId::Role(role_id)]
            );
        }

        #[test]
        fn the_user_behind_an_assumed_role_owns_the_server() {
            // Server grants go to users only, so bootstrapping under an assumed role
            // names the user.
            let authorizer = HidingAuthorizer::new()
                .with_bootstrap_grants(&[(ResourceType::Server, &["ownership"])]);
            let alice = UserId::new_unchecked("oidc", "alice");
            let metadata = RequestMetadataTestBuilder::builder()
                .actor(Actor::Role {
                    principal: alice.clone(),
                    assumed_role: Role::new_random_with_id(RoleId::new_random()).into(),
                })
                .build();

            assert_eq!(
                bootstrap_grant_specs(&authorizer, &metadata, &GrantResource::Server),
                vec![GrantSpec {
                    principal: UserOrRoleId::User(alice),
                    resource: GrantResource::Server,
                    privilege: "ownership".to_string(),
                }]
            );
        }

        #[test]
        fn an_anonymous_create_leaves_no_owner() {
            // The server-bootstrap path creates the default project this way when
            // authentication is disabled: there is nobody to own it.
            let authorizer = HidingAuthorizer::new()
                .with_bootstrap_grants(&[(ResourceType::Warehouse, &["ownership"])]);
            let metadata = RequestMetadataTestBuilder::builder()
                .actor(Actor::Anonymous)
                .build();
            assert_eq!(
                bootstrap_grant_specs(
                    &authorizer,
                    &metadata,
                    &GrantResource::Warehouse(WarehouseId::new_random())
                ),
                Vec::new()
            );
        }

        #[test]
        fn declaring_nothing_writes_nothing() {
            let authorizer = HidingAuthorizer::new();
            assert_eq!(
                bootstrap_grant_specs(
                    &authorizer,
                    &as_user(&UserId::new_unchecked("oidc", "alice")),
                    &GrantResource::Warehouse(WarehouseId::new_random())
                ),
                Vec::new()
            );
        }
    }
}
