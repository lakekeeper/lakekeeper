//! Human-readable identity snapshots embedded in audit records.
//!
//! A snapshot records what a resource, role or user was called when the event happened, beside
//! its stable ids. Fields whose value is unknown are absent: never `null`, never an empty
//! string.

use std::borrow::Cow;

use iceberg::{NamespaceIdent, TableIdent};

use super::parts::{RoleSubjectRecord, UserSubjectRecord};
use crate::{
    ProjectId, WarehouseId,
    audit::{Wire, audit_part},
    service::{
        ArcResolvedWarehouse, AuthZGenericTableInfo, Namespace, NamespaceHierarchy, NamespaceId,
        NamespaceWithParent, ResolvedWarehouse, TableInfo, TagDefinition, ViewInfo,
        authz::{GrantTarget, ResourceType},
    },
};

/// A resource named in an audit record, with its stable ids and human-readable metadata as it
/// was known when the event happened.
#[audit_part]
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ResourceSnapshotRecord {
    /// Kind of resource, from the grant resource vocabulary: `server`, `project`, `warehouse`,
    /// `namespace`, `table`, `view`, `generic-table`, `tag-definition`.
    pub(crate) resource_type: Wire<ResourceType>,
    /// The resource's stable id. Absent for `server`, whose type is its identity.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub(crate) resource_id: Option<String>,
    /// The stable id of the warehouse that contains the resource.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub(crate) warehouse_id: Option<String>,
    /// The name of the warehouse that contains the resource, at event time.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub(crate) warehouse_name: Option<String>,
    /// Namespace levels, outermost first, as stored (actual state) or as requested (destination).
    /// Present for namespaces and for tabulars. Structural: never parse `full_name` instead.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub(crate) namespace: Option<Vec<String>>,
    /// The namespace's stable id when known. For a namespace this equals `resource_id`.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub(crate) namespace_id: Option<String>,
    /// The resource's own name: warehouse name, table/view/generic-table name, tag definition name,
    /// project name. Absent for a namespace (its path is in `namespace`) and for the server.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub(crate) name: Option<String>,
    /// A readable name built from the components known for the resource type, joined with `.`.
    /// Omitted when any required component for that type is unknown (see the matrix). Presentation
    /// only; ids and `namespace` are authoritative.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub(crate) full_name: Option<String>,
}

impl ResourceSnapshotRecord {
    /// The server: its type is its whole identity.
    #[must_use]
    pub fn server() -> Self {
        Self::new(ResourceType::Server)
    }

    /// A project, named when the handler holds its name.
    #[must_use]
    pub fn from_project(project_id: &ProjectId, project_name: Option<&str>) -> Self {
        let mut record = Self::new(ResourceType::Project).with_resource_id(project_id.to_string());
        if let Some(name) = project_name {
            record = record.with_name(name);
        }
        record
    }

    /// A resolved warehouse.
    #[must_use]
    pub fn from_warehouse(warehouse: &ResolvedWarehouse) -> Self {
        Self::new(ResourceType::Warehouse)
            .with_resource_id(warehouse.warehouse_id.to_string())
            .with_warehouse(warehouse.warehouse_id)
            .with_warehouse_name(warehouse.name.clone())
            .with_name(warehouse.name.clone())
    }

    /// A namespace with its warehouse.
    #[must_use]
    pub fn from_namespace(warehouse: &ResolvedWarehouse, namespace: &Namespace) -> Self {
        Self::from_namespace_parts(
            warehouse,
            namespace.namespace_id,
            &namespace.namespace_ident,
        )
    }

    /// A namespace with its parent and warehouse, using its canonical (stored) ident.
    #[must_use]
    pub fn from_namespace_with_parent(
        warehouse: &ResolvedWarehouse,
        namespace: &NamespaceWithParent,
    ) -> Self {
        Self::from_namespace_parts(
            warehouse,
            namespace.namespace_id(),
            namespace.canonical_ident(),
        )
    }

    /// A namespace hierarchy with its warehouse, using its canonical (stored) ident.
    #[must_use]
    pub fn from_namespace_hierarchy(
        warehouse: &ResolvedWarehouse,
        hierarchy: &NamespaceHierarchy,
    ) -> Self {
        Self::from_namespace_parts(
            warehouse,
            hierarchy.namespace_id(),
            hierarchy.canonical_ident(),
        )
    }

    /// A namespace hierarchy with a shared warehouse, using its canonical (stored) ident.
    #[must_use]
    pub fn from_namespace_hierarchy_arc(
        warehouse: &ArcResolvedWarehouse,
        hierarchy: &NamespaceHierarchy,
    ) -> Self {
        Self::from_namespace_hierarchy(warehouse, hierarchy)
    }

    /// A table with its warehouse, using its canonical ident and namespace id.
    #[must_use]
    pub fn from_table(warehouse: &ResolvedWarehouse, table: &TableInfo) -> Self {
        Self::from_tabular(
            warehouse,
            ResourceType::Table,
            table.tabular_id.to_string(),
            table.namespace_id,
            &table.canonical_ident,
        )
    }

    /// A view with its warehouse, using its canonical ident and namespace id.
    #[must_use]
    pub fn from_view(warehouse: &ResolvedWarehouse, view: &ViewInfo) -> Self {
        Self::from_tabular(
            warehouse,
            ResourceType::View,
            view.tabular_id.to_string(),
            view.namespace_id,
            &view.canonical_ident,
        )
    }

    /// A generic table with its warehouse, using its canonical ident and namespace id.
    #[must_use]
    pub fn from_generic_table(
        warehouse: &ResolvedWarehouse,
        table: &impl AuthZGenericTableInfo,
    ) -> Self {
        Self::from_tabular(
            warehouse,
            ResourceType::GenericTable,
            table.generic_table_id().to_string(),
            table.namespace_id(),
            table.canonical_generic_table_ident(),
        )
    }

    /// A tag definition.
    #[must_use]
    pub fn from_tag_definition(tag: &TagDefinition) -> Self {
        Self::new(ResourceType::Tag)
            .with_resource_id(tag.tag_definition_id.to_string())
            .with_name(tag.name.clone())
    }

    /// The resource a grant target opened, with a partial snapshot for a project and the
    /// type-only snapshot for the server.
    #[must_use]
    pub fn from_grant_target(target: &GrantTarget<'_>) -> Self {
        match target {
            GrantTarget::Server => Self::server(),
            GrantTarget::Project(project_id) => Self::from_project(project_id, None),
            GrantTarget::Warehouse(warehouse) => Self::from_warehouse(warehouse.warehouse()),
            GrantTarget::Namespace(namespace) => {
                Self::from_namespace_hierarchy_arc(namespace.warehouse(), namespace.namespace())
            }
            GrantTarget::Table(table) => Self::from_table(table.warehouse(), table.tabular()),
            GrantTarget::View(view) => Self::from_view(view.warehouse(), view.tabular()),
            GrantTarget::GenericTable(generic_table) => {
                Self::from_generic_table(generic_table.warehouse(), generic_table.tabular())
            }
            GrantTarget::Tag(tag) => Self::from_tag_definition(tag),
        }
    }

    /// An empty snapshot of `resource_type`, for partial snapshots built from request ids.
    #[must_use]
    pub fn new(resource_type: ResourceType) -> Self {
        let mut record = Self {
            resource_type: resource_type.as_wire(),
            resource_id: None,
            warehouse_id: None,
            warehouse_name: None,
            namespace: None,
            namespace_id: None,
            name: None,
            full_name: None,
        };
        record.recompute_full_name();
        record
    }

    /// This snapshot with `id` as its resource id.
    #[must_use]
    pub fn with_resource_id(mut self, id: impl Into<String>) -> Self {
        self.resource_id = non_empty(id);
        self.recompute_full_name();
        self
    }

    /// This snapshot with `warehouse_id` as its containing warehouse id.
    #[must_use]
    pub fn with_warehouse(mut self, warehouse_id: WarehouseId) -> Self {
        self.warehouse_id = Some(warehouse_id.to_string());
        self.recompute_full_name();
        self
    }

    /// This snapshot with `name` as its containing warehouse name.
    #[must_use]
    pub fn with_warehouse_name(mut self, name: impl Into<String>) -> Self {
        self.warehouse_name = non_empty(name);
        self.recompute_full_name();
        self
    }

    /// This snapshot with `namespace` as its namespace levels, outermost first.
    #[must_use]
    pub fn with_namespace(mut self, namespace: Vec<String>) -> Self {
        self.namespace = present_namespace(namespace);
        self.recompute_full_name();
        self
    }

    /// This snapshot with `namespace_id` as its namespace id.
    #[must_use]
    pub fn with_namespace_id(mut self, namespace_id: NamespaceId) -> Self {
        self.namespace_id = Some(namespace_id.to_string());
        self.recompute_full_name();
        self
    }

    /// This snapshot with `name` as its own name.
    #[must_use]
    pub fn with_name(mut self, name: impl Into<String>) -> Self {
        self.name = non_empty(name);
        self.recompute_full_name();
        self
    }

    fn from_namespace_parts(
        warehouse: &ResolvedWarehouse,
        namespace_id: NamespaceId,
        ident: &NamespaceIdent,
    ) -> Self {
        Self::new(ResourceType::Namespace)
            .with_resource_id(namespace_id.to_string())
            .with_warehouse(warehouse.warehouse_id)
            .with_warehouse_name(warehouse.name.clone())
            .with_namespace(ident.iter().cloned().collect())
            .with_namespace_id(namespace_id)
    }

    fn from_tabular(
        warehouse: &ResolvedWarehouse,
        resource_type: ResourceType,
        resource_id: String,
        namespace_id: NamespaceId,
        canonical_ident: &TableIdent,
    ) -> Self {
        Self::new(resource_type)
            .with_resource_id(resource_id)
            .with_warehouse(warehouse.warehouse_id)
            .with_warehouse_name(warehouse.name.clone())
            .with_namespace(canonical_ident.namespace().iter().cloned().collect())
            .with_namespace_id(namespace_id)
            .with_name(canonical_ident.name().to_string())
    }

    /// Recompute `full_name` from the components set on this snapshot.
    fn recompute_full_name(&mut self) {
        let Some(resource_type) = ResourceType::parse(self.resource_type.text()) else {
            self.full_name = None;
            return;
        };
        self.full_name = match resource_type {
            ResourceType::Server => None,
            ResourceType::Project | ResourceType::Tag => present_owned(self.name.as_deref()),
            ResourceType::Warehouse => present_owned(self.warehouse_name.as_deref()),
            ResourceType::Namespace => path_full_name(
                self.warehouse_name.as_deref(),
                self.namespace.as_deref(),
                None,
            ),
            ResourceType::Table | ResourceType::View | ResourceType::GenericTable => {
                let Some(name) = self.name.as_deref().filter(|name| is_present(name)) else {
                    self.full_name = None;
                    return;
                };
                path_full_name(
                    self.warehouse_name.as_deref(),
                    self.namespace.as_deref(),
                    Some(name),
                )
            }
        };
    }
}

/// A snapshot of a role or user named in an audit record, or of a resource.
#[audit_part]
#[serde(untagged)]
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum IdentitySnapshotRecord<'a> {
    /// A resource snapshot.
    Resource(ResourceSnapshotRecord),
    /// A role snapshot.
    Role(RoleSubjectRecord),
    /// A user snapshot.
    User(UserSubjectRecord<'a>),
}

impl IdentitySnapshotRecord<'_> {
    /// This snapshot, borrowing its user id from `self`.
    #[must_use]
    pub fn reborrow(&self) -> IdentitySnapshotRecord<'_> {
        match self {
            Self::Resource(resource) => IdentitySnapshotRecord::Resource(resource.clone()),
            Self::Role(role) => IdentitySnapshotRecord::Role(role.clone()),
            Self::User(user) => IdentitySnapshotRecord::User(UserSubjectRecord {
                user: Cow::Borrowed(&*user.user),
                email: user.email.clone(),
                provider_id: user.provider_id.clone(),
                subject: user.subject.clone(),
                display_name: user.display_name.clone(),
            }),
        }
    }
}

/// Whether `s` carries a value: not empty and not only whitespace.
fn is_present(s: &str) -> bool {
    !s.trim().is_empty()
}

/// `s` as a snapshot component, or `None` when it is empty or only whitespace.
fn non_empty(s: impl Into<String>) -> Option<String> {
    let s = s.into();
    is_present(&s).then_some(s)
}

/// The owned copy of `s` when it is present.
fn present_owned(s: Option<&str>) -> Option<String> {
    s.filter(|s| is_present(s)).map(str::to_owned)
}

/// A namespace's levels, or `None` when the path is empty or has a blank level.
fn present_namespace(namespace: Vec<String>) -> Option<Vec<String>> {
    (!namespace.is_empty() && namespace.iter().all(|level| is_present(level))).then_some(namespace)
}

/// `<warehouse_name>.<ns...>` and, when required, `.<name>`, or `None` when any required
/// component is unknown.
fn path_full_name(
    warehouse_name: Option<&str>,
    namespace: Option<&[String]>,
    name: Option<&str>,
) -> Option<String> {
    let warehouse_name = warehouse_name.filter(|s| is_present(s))?;
    let namespace = namespace?;
    if namespace.is_empty() || !namespace.iter().all(|level| is_present(level)) {
        return None;
    }
    let mut parts = Vec::with_capacity(namespace.len() + 2);
    parts.push(warehouse_name);
    parts.extend(namespace.iter().map(String::as_str));
    if let Some(name) = name {
        if !is_present(name) {
            return None;
        }
        parts.push(name);
    }
    Some(parts.join("."))
}

#[cfg(test)]
mod tests {
    use chrono::Utc;

    use super::*;
    use crate::service::{TableId, TagDefinitionId, TagValueKind};

    fn test_warehouse(name: &str) -> ResolvedWarehouse {
        let mut warehouse = ResolvedWarehouse::new_random();
        warehouse.name = name.to_string();
        warehouse
    }

    trait TestNamespaceIdent {
        fn ident(&self) -> &NamespaceIdent;
    }

    impl TestNamespaceIdent for Namespace {
        fn ident(&self) -> &NamespaceIdent {
            &self.namespace_ident
        }
    }

    fn test_namespace(outer: &str, inner: &str) -> Namespace {
        Namespace {
            namespace_ident: NamespaceIdent::from_vec(vec![outer.to_string(), inner.to_string()])
                .expect("two namespace levels"),
            protected: false,
            namespace_id: NamespaceId::new_random(),
            warehouse_id: WarehouseId::new_random(),
            properties: None,
            created_at: Utc::now(),
            updated_at: None,
            version: 0.into(),
        }
    }

    fn test_table(namespace: &NamespaceIdent, name: &str) -> TableInfo {
        let ident = TableIdent::new(namespace.clone(), name.to_string());
        TableInfo {
            warehouse_id: WarehouseId::new_random(),
            namespace_id: NamespaceId::new_random(),
            namespace_version: 0.into(),
            warehouse_version: 0.into(),
            requested_ident: ident.clone(),
            canonical_ident: ident,
            tabular_id: TableId::new_random(),
            location: "s3://bucket/table".parse().expect("valid location"),
            metadata_location: None,
            protected: false,
            properties: std::collections::HashMap::new(),
            updated_at: None,
        }
    }

    #[test]
    fn full_name_joins_required_components_with_dots() {
        let wh = test_warehouse("wh");
        let ns = test_namespace("sales", "2026");
        assert_eq!(
            ResourceSnapshotRecord::from_namespace(&wh, &ns)
                .full_name
                .as_deref(),
            Some("wh.sales.2026")
        );
        let table = ResourceSnapshotRecord::from_table(&wh, &test_table(ns.ident(), "orders"));
        assert_eq!(table.full_name.as_deref(), Some("wh.sales.2026.orders"));
        assert_eq!(
            table.namespace.as_deref(),
            Some(["sales".to_string(), "2026".to_string()].as_slice())
        );
    }

    #[test]
    fn full_name_is_omitted_when_a_required_component_is_unknown() {
        let partial = ResourceSnapshotRecord::new(ResourceType::Project).with_resource_id("p1");
        assert_eq!(partial.full_name, None);
        let ns_no_wh = ResourceSnapshotRecord::new(ResourceType::Namespace)
            .with_resource_id("n1")
            .with_namespace(vec!["sales".into()]);
        assert_eq!(ns_no_wh.full_name, None);
        let server = ResourceSnapshotRecord::server();
        assert_eq!(server.full_name, None);
        assert_eq!(server.resource_id, None);
    }

    #[test]
    fn empty_and_blank_components_are_absent() {
        // Project name "", "   " and a tag name with only spaces produce no name and no full_name.
        assert_eq!(
            ResourceSnapshotRecord::from_project(&ProjectId::new_random(), Some("")).name,
            None
        );
        assert_eq!(
            ResourceSnapshotRecord::from_project(&ProjectId::new_random(), Some("  ")).full_name,
            None
        );
        let tag = TagDefinition {
            tag_definition_id: TagDefinitionId::new_random(),
            project_id: ProjectId::new_random(),
            name: "   ".into(),
            description: None,
            scope: vec![],
            value_kind: TagValueKind::Marker,
            created_at: Utc::now(),
            updated_at: None,
        };
        let tag_snapshot = ResourceSnapshotRecord::from_tag_definition(&tag);
        assert_eq!(tag_snapshot.name, None);
        assert_eq!(tag_snapshot.full_name, None);
        // Empty namespace level makes full_name absent.
        let s = ResourceSnapshotRecord::new(ResourceType::Namespace)
            .with_warehouse_name("wh")
            .with_namespace(vec![String::new()]);
        assert_eq!(s.full_name, None);
        // from_warehouse with an empty name: warehouse name absent, no full_name.
        let mut wh = test_warehouse("");
        assert_eq!(ResourceSnapshotRecord::from_warehouse(&wh).full_name, None);
        wh.name = "wh".into();
        assert_eq!(
            ResourceSnapshotRecord::from_warehouse(&wh)
                .full_name
                .as_deref(),
            Some("wh")
        );
    }

    #[test]
    fn partial_snapshots_omit_unset_fields_on_the_wire() {
        let value = serde_json::to_value(
            ResourceSnapshotRecord::new(ResourceType::Warehouse)
                .with_resource_id("w1")
                .with_warehouse(WarehouseId::new_random()),
        )
        .unwrap();
        let obj = value.as_object().unwrap();
        assert_eq!(obj["resource_type"], "warehouse");
        assert!(
            obj.get("warehouse_name").is_none()
                && !obj.contains_key("name")
                && !obj.contains_key("full_name")
        );
        assert!(!value.to_string().contains("null"));
    }
}
