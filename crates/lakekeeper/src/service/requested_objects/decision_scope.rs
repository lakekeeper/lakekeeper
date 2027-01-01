//! The objects of one decision.
//!
//! The `resolve_…` functions build the decision scopes: the constructors are open to code
//! in `service` only, so a handler cannot build a scope from objects it loaded itself. The one
//! exception is a table that is not stored yet:
//! [`NamespaceDecisionScope::scope_of_table_to_create`] builds its scope in a resolved namespace.
//! A decision method takes the scope out of an
//! [`AwaitingAuthorization`](super::AwaitingAuthorization) and hands it back once the caller
//! may act on it. Tests outside `service` build scopes with the
//! constructors of the `test-utils` feature: `new_for_tests` reads the tags of the scope's
//! objects as a resolve does, with no tag on any of them, and `with_tags_for_tests` puts tags
//! on them.

use std::{collections::HashMap, sync::Arc};

use super::{ArcTagsOfRequestedObjects, ObjectBatchDecisionScope, TagsOfRequestedObjects};
#[cfg(feature = "test-utils")]
use super::{namespace_tag_targets, tabular_tag_targets};
#[cfg(feature = "test-utils")]
use crate::service::BasicTabularInfo;
use crate::{
    WarehouseId,
    service::{
        ArcResolvedWarehouse, GenericTableIdentOrId, GenericTabularInfo, NamespaceHierarchy,
        NamespaceId, NamespaceIdentOrId, NamespaceWithParent, TableIdentOrId, TableInfo, TabularId,
        TagTarget, TagWithName, TagsToRead, ViewIdentOrId, ViewInfo,
    },
};

/// Implemented by every decision scope that a resolve can return.
pub trait DecisionScope {
    /// How the request named the object of the decision.
    type Requested: Clone + std::fmt::Debug + Send + Sync;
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

    /// The scope of `table`, which the request is about to create in this namespace with
    /// `direct_tags`. A decision on it counts these tags and those of the namespace, its parents
    /// and the warehouse. For a table that is already stored, use
    /// [`resolve_created_table`](super::resolve_created_table).
    ///
    /// `table` must name this namespace and warehouse. A tag in `direct_tags` that names another
    /// table, such as the one it was copied from, counts as a tag of `table`. Column tags do not
    /// count.
    #[must_use]
    pub fn scope_of_table_to_create(
        &self,
        table: TableInfo,
        direct_tags: impl IntoIterator<Item = TagWithName>,
    ) -> TableDecisionScope {
        let target = TagTarget::Tabular {
            warehouse_id: self.warehouse.warehouse_id,
            tabular_id: TabularId::Table(table.tabular_id),
        };
        let direct_tags = direct_tags.into_iter().map(|mut row| {
            if matches!(row.tag.target, TagTarget::Tabular { .. }) {
                row.tag.target = target;
            }
            row
        });
        let table_tags =
            TagsOfRequestedObjects::from_rows(&[TagsToRead::Target(target)], direct_tags);
        let tags = Arc::new(self.tags.as_ref().clone().merged_with(table_tags));
        let requested = TableIdentOrId::from(table.requested_ident.clone());
        TableDecisionScope::new(
            self.warehouse.clone(),
            self.namespace.clone(),
            table,
            requested,
        )
        .with_tags(tags)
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
