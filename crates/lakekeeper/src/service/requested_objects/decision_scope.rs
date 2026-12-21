//! The objects of one decision.
//!
//! Only the `resolve_…` functions build a decision scope: the constructors are open to code
//! in `service` only, so a handler cannot build a scope from objects it loaded itself. A
//! decision method takes the scope out of an
//! [`AwaitingAuthorization`](super::AwaitingAuthorization) and hands it back once the caller
//! may act on it. Tests outside `service` build scopes with the constructors of the
//! `test-utils` feature: `new_for_tests` reads the tags of the scope's objects as a resolve
//! does, with no tag on any of them, and `with_tags_for_tests` puts tags on them.

use std::{collections::HashMap, sync::Arc};

use lakekeeper_io::s3::S3Location;

use super::{ArcTagsOfRequestedObjects, MissingObject, ObjectBatchDecisionScope};
#[cfg(feature = "test-utils")]
use super::{TagsOfRequestedObjects, namespace_tag_targets, tabular_tag_targets};
#[cfg(feature = "test-utils")]
use crate::service::{BasicTabularInfo, TagTarget, TagWithName};
use crate::{
    WarehouseId,
    service::{
        ArcProjectId, ArcResolvedWarehouse, ArcRole, GenericTableIdentOrId, GenericTabularInfo,
        NamespaceHierarchy, NamespaceId, NamespaceIdentOrId, NamespaceWithParent, RoleId,
        TableIdentOrId, TableInfo, ViewIdentOrId, ViewInfo,
    },
};

/// Implemented by every decision scope that a resolve can return.
pub trait DecisionScope {
    /// How the request named the object of the decision.
    type Requested: Clone + std::fmt::Debug + Send + Sync;
    /// A missing object of the decision, with what its "not found" answer needs.
    type Missing: Clone + std::fmt::Debug + Send + Sync;
}

/// A warehouse, for a decision on it.
#[derive(Debug, Clone)]
pub struct WarehouseDecisionScope {
    warehouse: ArcResolvedWarehouse,
    /// The tags the round read, shared by the scopes of the round.
    tags: ArcTagsOfRequestedObjects,
}

impl WarehouseDecisionScope {
    pub(in crate::service) fn new(warehouse: ArcResolvedWarehouse) -> Self {
        Self {
            warehouse,
            tags: ArcTagsOfRequestedObjects::default(),
        }
    }

    /// The same scope, with the tags `tags` of its round.
    #[must_use]
    pub(in crate::service) fn with_tags(self, tags: ArcTagsOfRequestedObjects) -> Self {
        Self { tags, ..self }
    }

    /// A scope for `warehouse`, with no tag on it, for tests outside `service`.
    #[cfg(feature = "test-utils")]
    #[must_use]
    pub fn new_for_tests(warehouse: ArcResolvedWarehouse) -> Self {
        let targets = [TagTarget::Warehouse(warehouse.warehouse_id)];
        Self::new(warehouse).with_tags(TagsOfRequestedObjects::untagged_for_tests(targets))
    }

    /// The same scope, with the tags `rows` on the warehouse, for tests outside `service`.
    ///
    /// # Panics
    /// If a row is on another object than the warehouse.
    #[cfg(feature = "test-utils")]
    #[must_use]
    pub fn with_tags_for_tests(self, rows: impl IntoIterator<Item = TagWithName>) -> Self {
        let tags = self.tags.with_rows_for_tests(rows);
        self.with_tags(tags)
    }

    #[must_use]
    pub fn warehouse(&self) -> &ArcResolvedWarehouse {
        &self.warehouse
    }

    /// The tags its round read.
    #[must_use]
    pub fn tags(&self) -> &ArcTagsOfRequestedObjects {
        &self.tags
    }

    #[must_use]
    pub fn into_warehouse(self) -> ArcResolvedWarehouse {
        self.warehouse
    }
}

impl DecisionScope for WarehouseDecisionScope {
    type Requested = WarehouseId;
    type Missing = MissingObject<Self::Requested>;
}

/// A namespace with its parents and its warehouse, for a decision on the namespace.
#[derive(Debug, Clone)]
pub struct NamespaceDecisionScope {
    warehouse: ArcResolvedWarehouse,
    namespace: NamespaceHierarchy,
    requested: NamespaceIdentOrId,
    /// The tags the round read, shared by the scopes of the round.
    tags: ArcTagsOfRequestedObjects,
}

impl NamespaceDecisionScope {
    pub(in crate::service) fn new(
        warehouse: ArcResolvedWarehouse,
        namespace: NamespaceHierarchy,
        requested: NamespaceIdentOrId,
    ) -> Self {
        Self {
            warehouse,
            namespace,
            requested,
            tags: ArcTagsOfRequestedObjects::default(),
        }
    }

    /// The same scope, with the tags `tags` of its round.
    #[must_use]
    pub(in crate::service) fn with_tags(self, tags: ArcTagsOfRequestedObjects) -> Self {
        Self { tags, ..self }
    }

    /// A scope for `namespace` in `warehouse`, named by its id, with no tag on the warehouse,
    /// the namespace or its parents, for tests outside `service`.
    #[cfg(feature = "test-utils")]
    #[must_use]
    pub fn new_for_tests(warehouse: ArcResolvedWarehouse, namespace: NamespaceHierarchy) -> Self {
        let requested = NamespaceIdentOrId::Id(namespace.namespace_id());
        let targets = namespace_tag_targets(
            warehouse.warehouse_id,
            &namespace.namespace,
            &namespace.parents_by_id(),
        );
        Self::new(warehouse, namespace, requested)
            .with_tags(TagsOfRequestedObjects::untagged_for_tests(targets))
    }

    /// The same scope, with the tags `rows` on the warehouse, the namespace or its parents,
    /// for tests outside `service`.
    ///
    /// # Panics
    /// If a row is on another object than those.
    #[cfg(feature = "test-utils")]
    #[must_use]
    pub fn with_tags_for_tests(self, rows: impl IntoIterator<Item = TagWithName>) -> Self {
        let tags = self.tags.with_rows_for_tests(rows);
        self.with_tags(tags)
    }

    #[must_use]
    pub fn warehouse(&self) -> &ArcResolvedWarehouse {
        &self.warehouse
    }

    #[must_use]
    pub fn namespace(&self) -> &NamespaceHierarchy {
        &self.namespace
    }

    /// The namespace as the request named it.
    #[must_use]
    pub fn requested(&self) -> &NamespaceIdentOrId {
        &self.requested
    }

    /// The parents of the namespace, keyed by id, as the authorizer's `*_impl` methods take
    /// them.
    #[must_use]
    pub fn parent_namespaces(&self) -> HashMap<NamespaceId, NamespaceWithParent> {
        self.namespace.parents_by_id()
    }

    /// The tags its round read.
    #[must_use]
    pub fn tags(&self) -> &ArcTagsOfRequestedObjects {
        &self.tags
    }

    /// The scope of the warehouse, for a follow-up question in the same request.
    #[must_use]
    pub fn to_warehouse_scope(&self) -> WarehouseDecisionScope {
        WarehouseDecisionScope::new(self.warehouse.clone()).with_tags(self.tags.clone())
    }

    /// The scope of a page of the tabulars in the namespace, such as a page of a listing: the
    /// warehouse, and the namespace with its parents.
    #[must_use]
    pub fn to_batch(&self) -> ObjectBatchDecisionScope {
        let namespaces = std::iter::once(&self.namespace.namespace)
            .chain(&self.namespace.parents)
            .map(|namespace| (namespace.namespace_id(), namespace.clone()))
            .collect();
        ObjectBatchDecisionScope::new(self.warehouse.clone(), namespaces, Vec::new())
            .with_tags(self.tags.clone())
    }

    #[must_use]
    pub fn into_parts(self) -> (ArcResolvedWarehouse, NamespaceHierarchy) {
        (self.warehouse, self.namespace)
    }
}

impl DecisionScope for NamespaceDecisionScope {
    type Requested = NamespaceIdentOrId;
    type Missing = MissingObject<Self::Requested>;
}

/// A table, view or generic table with its namespace, the namespace's parents and its
/// warehouse, for a decision on the tabular.
#[derive(Debug, Clone)]
pub struct TabularDecisionScope<T, I> {
    warehouse: ArcResolvedWarehouse,
    namespace: NamespaceHierarchy,
    tabular: T,
    requested: I,
    /// The tags the round read, shared by the scopes of the round.
    tags: ArcTagsOfRequestedObjects,
}

/// The decision scope of a table.
pub type TableDecisionScope = TabularDecisionScope<TableInfo, TableIdentOrId>;
/// The decision scope of a view.
pub type ViewDecisionScope = TabularDecisionScope<ViewInfo, ViewIdentOrId>;
/// The decision scope of a generic table.
pub type GenericTableDecisionScope =
    TabularDecisionScope<GenericTabularInfo, GenericTableIdentOrId>;

impl<T, I> TabularDecisionScope<T, I> {
    pub(in crate::service) fn new(
        warehouse: ArcResolvedWarehouse,
        namespace: NamespaceHierarchy,
        tabular: T,
        requested: I,
    ) -> Self {
        Self {
            warehouse,
            namespace,
            tabular,
            requested,
            tags: ArcTagsOfRequestedObjects::default(),
        }
    }

    /// The same scope, with the tags `tags` of its round.
    #[must_use]
    pub(in crate::service) fn with_tags(self, tags: ArcTagsOfRequestedObjects) -> Self {
        Self { tags, ..self }
    }

    #[must_use]
    pub fn warehouse(&self) -> &ArcResolvedWarehouse {
        &self.warehouse
    }

    #[must_use]
    pub fn namespace(&self) -> &NamespaceHierarchy {
        &self.namespace
    }

    #[must_use]
    pub fn tabular(&self) -> &T {
        &self.tabular
    }

    /// The tabular as the request named it.
    #[must_use]
    pub fn requested(&self) -> &I {
        &self.requested
    }

    /// The parents of the namespace, keyed by id, as the authorizer's `*_impl` methods take
    /// them.
    #[must_use]
    pub fn parent_namespaces(&self) -> HashMap<NamespaceId, NamespaceWithParent> {
        self.namespace.parents_by_id()
    }

    /// The tags its round read.
    #[must_use]
    pub fn tags(&self) -> &ArcTagsOfRequestedObjects {
        &self.tags
    }

    /// The scope of the warehouse, for a follow-up question in the same request.
    #[must_use]
    pub fn to_warehouse_scope(&self) -> WarehouseDecisionScope {
        WarehouseDecisionScope::new(self.warehouse.clone()).with_tags(self.tags.clone())
    }

    #[must_use]
    pub fn into_parts(self) -> (ArcResolvedWarehouse, NamespaceHierarchy, T) {
        (self.warehouse, self.namespace, self.tabular)
    }
}

#[cfg(feature = "test-utils")]
impl<T: BasicTabularInfo, I> TabularDecisionScope<T, I> {
    /// A scope for `tabular` in `namespace` and `warehouse`, named as `requested`, with no
    /// tag on the warehouse, the namespace, its parents or the tabular, for tests outside
    /// `service`.
    #[must_use]
    pub fn new_for_tests(
        warehouse: ArcResolvedWarehouse,
        namespace: NamespaceHierarchy,
        tabular: T,
        requested: I,
    ) -> Self {
        let targets = tabular_tag_targets(
            tabular.warehouse_id(),
            &namespace.namespace,
            &namespace.parents_by_id(),
            tabular.tabular_id(),
        );
        Self::new(warehouse, namespace, tabular, requested)
            .with_tags(TagsOfRequestedObjects::untagged_for_tests(targets))
    }

    /// The same scope, with the tags `rows` on the warehouse, the namespace, its parents or
    /// the tabular, for tests outside `service`.
    ///
    /// # Panics
    /// If a row is on another object than those.
    #[must_use]
    pub fn with_tags_for_tests(self, rows: impl IntoIterator<Item = TagWithName>) -> Self {
        let tags = self.tags.with_rows_for_tests(rows);
        self.with_tags(tags)
    }
}

impl<T, I: Clone + std::fmt::Debug + Send + Sync> DecisionScope for TabularDecisionScope<T, I> {
    type Requested = I;
    type Missing = MissingObject<Self::Requested>;
}

/// A table or generic table that a sign request found at `location`, for a decision on it.
/// The request named the location, so a missing or hidden tabular answers like no tabular at
/// the location.
#[derive(Debug, Clone)]
pub struct TabularAtLocationDecisionScope<S> {
    tabular: S,
    location: Arc<S3Location>,
}

/// The decision scope of a table a sign request found at a location.
pub type TableAtLocationDecisionScope = TabularAtLocationDecisionScope<TableDecisionScope>;
/// The decision scope of a generic table a sign request found at a location.
pub type GenericTableAtLocationDecisionScope =
    TabularAtLocationDecisionScope<GenericTableDecisionScope>;

impl<S> TabularAtLocationDecisionScope<S> {
    pub(in crate::service) fn new(tabular: S, location: Arc<S3Location>) -> Self {
        Self { tabular, location }
    }

    /// The scope of the tabular, and the location the request named.
    pub(in crate::service) fn into_parts(self) -> (S, Arc<S3Location>) {
        (self.tabular, self.location)
    }
}

impl<S> DecisionScope for TabularAtLocationDecisionScope<S> {
    type Requested = Arc<S3Location>;
    type Missing = MissingObject<Self::Requested>;
}

/// The warehouses a listing returned, for a decision on each.
#[derive(Debug, Clone)]
pub struct ListedWarehousesDecisionScope {
    warehouses: Vec<ArcResolvedWarehouse>,
    /// The tags the round read.
    tags: ArcTagsOfRequestedObjects,
}

impl ListedWarehousesDecisionScope {
    pub(in crate::service) fn new(warehouses: Vec<ArcResolvedWarehouse>) -> Self {
        Self {
            warehouses,
            tags: ArcTagsOfRequestedObjects::default(),
        }
    }

    /// The same scope, with the tags `tags` of its round.
    #[must_use]
    pub(in crate::service) fn with_tags(self, tags: ArcTagsOfRequestedObjects) -> Self {
        Self { tags, ..self }
    }

    /// The tags its round read.
    #[must_use]
    pub fn tags(&self) -> &ArcTagsOfRequestedObjects {
        &self.tags
    }

    #[must_use]
    pub fn warehouses(&self) -> &[ArcResolvedWarehouse] {
        &self.warehouses
    }

    #[must_use]
    pub fn into_warehouses(self) -> Vec<ArcResolvedWarehouse> {
        self.warehouses
    }
}

/// A role, for a decision on it.
#[derive(Debug, Clone)]
pub struct RoleDecisionScope {
    role: ArcRole,
}

impl RoleDecisionScope {
    pub(in crate::service) fn new(role: ArcRole) -> Self {
        Self { role }
    }

    /// A scope for `role`, for tests outside `service`.
    #[cfg(feature = "test-utils")]
    #[must_use]
    pub fn new_for_tests(role: ArcRole) -> Self {
        Self::new(role)
    }

    #[must_use]
    pub fn role(&self) -> &ArcRole {
        &self.role
    }

    #[must_use]
    pub fn into_role(self) -> ArcRole {
        self.role
    }
}

impl DecisionScope for RoleDecisionScope {
    type Requested = RoleId;
    type Missing = MissingRole;
}

/// A role the request named that does not exist where it was looked for.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum MissingRole {
    /// Answers `RoleIdNotFoundInProject`: no role, or a role of another project.
    InProject {
        project_id: ArcProjectId,
        role_id: RoleId,
    },
    /// Answers `RoleIdNotFound`: no role in any project.
    AcrossProjects { role_id: RoleId },
}

/// Helpers for the unit tests of the resolve functions and the decisions.
#[cfg(test)]
pub(crate) mod test_objects {
    use crate::service::{
        authz::AuthZError,
        events::{AuthorizationFailureReason, AuthorizationFailureSource as _},
    };

    /// The client's status and error type for a refusal, and the reason its record carries.
    pub(crate) fn answer(
        error: impl Into<AuthZError>,
    ) -> (u16, String, AuthorizationFailureReason) {
        let error = error.into();
        let reason = error.to_failure_reason();
        let model = error.into_error_model();
        (model.code, model.r#type, reason)
    }
}
