//! The tags of the objects a request names.
//!
//! A round reads them once, for every consumer of the round, and the decision scopes of the
//! round share them. They are never cached across requests, so a removed tag stops counting
//! with the next request.

use std::{
    collections::{HashMap, HashSet},
    sync::Arc,
};

use iceberg_ext::catalog::rest::ErrorModel;

use crate::{
    WarehouseId,
    service::{
        AuthZNamespaceInfo, CatalogBackendError, CatalogStore, EffectiveTagCandidate,
        NamespaceHierarchy, NamespaceId, NamespaceWithParent, SecretStore, State, TabularId,
        TagReadRecency, TagTarget, TagWithName, TagsToRead,
        authz::{AuthorizationInternalError, Authorizer, IsAllowedActionError},
        resolve_effective_tags_from_chain,
    },
};

/// The direct tags of the objects a round read, keyed by object.
///
/// "No tags" and "not read" are different answers. An object that was read and carries no
/// tags has an empty list. Every question about an object that was not read fails with
/// [`TagTargetNotRead`], so a gap in the read never looks like an untagged object.
///
/// A tabular is keyed with its kind, as the round read it.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct TagsOfRequestedObjects {
    /// The direct tags of each object that was read. An object that was read and carries
    /// no tags maps to an empty list. A tagged column of a tabular in `columns_read` is
    /// here as well.
    objects: HashMap<TagTarget, Vec<TagWithName>>,
    /// The tabulars whose column tags were all read, as [`TagTarget::Tabular`].
    columns_read: HashSet<TagTarget>,
}

/// Reference to [`TagsOfRequestedObjects`] that can be cheaply cloned and shared.
pub type ArcTagsOfRequestedObjects = Arc<TagsOfRequestedObjects>;

impl TagsOfRequestedObjects {
    /// The tags of `reads`, from the rows a read of them returned. A row that belongs to
    /// none of them is dropped. The tags of each object are ordered by when they were set.
    #[must_use]
    pub fn from_rows(reads: &[TagsToRead], rows: impl IntoIterator<Item = TagWithName>) -> Self {
        let mut tags = Self::default();
        for read in reads {
            match *read {
                TagsToRead::Target(target) => {
                    tags.objects.entry(target).or_default();
                }
                TagsToRead::AllColumnsOf {
                    warehouse_id,
                    tabular_id,
                } => {
                    tags.columns_read.insert(TagTarget::Tabular {
                        warehouse_id,
                        tabular_id,
                    });
                }
            }
        }
        for row in rows {
            let target = row.tag.target;
            if tags.contains_column_tags_of_tabular_of(target) {
                tags.objects.entry(target).or_default().push(row);
            } else if let Some(rows) = tags.objects.get_mut(&target) {
                rows.push(row);
            }
        }
        for rows in tags.objects.values_mut() {
            rows.sort_by_key(|row| (row.tag.created_at, *row.tag.tag_id));
        }
        tags
    }

    /// Whether the tags of `target` were read. A column was read if all columns of its
    /// tabular were read.
    #[must_use]
    pub fn contains_tags_of(&self, target: TagTarget) -> bool {
        self.objects.contains_key(&target) || self.contains_column_tags_of_tabular_of(target)
    }

    /// The tags attached to `target` itself, ordered by when they were set.
    ///
    /// # Errors
    /// [`TagTargetNotRead`] if `target` was not read.
    pub fn direct_tags(&self, target: TagTarget) -> Result<&[TagWithName], TagTargetNotRead> {
        match self.objects.get(&target) {
            Some(rows) => Ok(rows),
            None if self.contains_tags_of(target) => Ok(&[]),
            None => Err(TagTargetNotRead::Tags(target)),
        }
    }

    /// The effective tags of `target`: its own and those it inherits from `ancestors`, the
    /// nearest attachment winning. `ancestors` lists what the object sits in, nearest
    /// first; [`tag_ancestors`] builds it for an object in a namespace.
    ///
    /// # Errors
    /// [`TagTargetNotRead`] if `target` or one of `ancestors` was not read.
    pub fn effective_tags(
        &self,
        target: TagTarget,
        ancestors: &[TagTarget],
    ) -> Result<Vec<EffectiveTagCandidate>, TagTargetNotRead> {
        let mut rows = self.direct_tags(target)?.to_vec();
        for ancestor in ancestors {
            rows.extend_from_slice(self.direct_tags(*ancestor)?);
        }
        Ok(resolve_effective_tags_from_chain(target, ancestors, &rows))
    }

    /// The column tags of `tabular`, ordered by field id, then by when they were set.
    ///
    /// # Errors
    /// [`TagTargetNotRead`] if the columns of `tabular` were not all read.
    pub fn column_tags(&self, tabular: TagTarget) -> Result<Vec<&TagWithName>, TagTargetNotRead> {
        if !self.columns_read.contains(&tabular) {
            return Err(TagTargetNotRead::ColumnTags(tabular));
        }
        let mut rows: Vec<&TagWithName> = self
            .objects
            .iter()
            .filter(|(target, _)| tabular_of_column(**target) == Some(tabular))
            .flat_map(|(_, rows)| rows)
            .collect();
        rows.sort_by_key(|row| {
            let field_id = match row.tag.target {
                TagTarget::Column { field_id, .. } => field_id,
                _ => 0,
            };
            (field_id, row.tag.created_at, *row.tag.tag_id)
        });
        Ok(rows)
    }

    /// Fails with the first of `targets` that was not read.
    ///
    /// # Errors
    /// [`TagTargetNotRead`] naming that target.
    pub fn require_tags_of(
        &self,
        targets: impl IntoIterator<Item = TagTarget>,
    ) -> Result<(), TagTargetNotRead> {
        match targets
            .into_iter()
            .find(|target| !self.contains_tags_of(*target))
        {
            Some(target) => Err(TagTargetNotRead::Tags(target)),
            None => Ok(()),
        }
    }

    /// Whether `read` was read: the tags of its target, or every column tag of its tabular.
    fn covers(&self, read: &TagsToRead) -> bool {
        match *read {
            TagsToRead::Target(target) => self.contains_tags_of(target),
            TagsToRead::AllColumnsOf {
                warehouse_id,
                tabular_id,
            } => self.columns_read.contains(&TagTarget::Tabular {
                warehouse_id,
                tabular_id,
            }),
        }
    }

    /// These tags together with `later`, which a later round of the same request read.
    #[must_use]
    fn merged_with(mut self, later: TagsOfRequestedObjects) -> Self {
        for (target, rows) in later.objects {
            self.objects.entry(target).or_insert(rows);
        }
        self.columns_read.extend(later.columns_read);
        self
    }

    fn contains_column_tags_of_tabular_of(&self, target: TagTarget) -> bool {
        tabular_of_column(target).is_some_and(|tabular| self.columns_read.contains(&tabular))
    }
}

#[cfg(feature = "test-utils")]
impl TagsOfRequestedObjects {
    /// The tags of `targets`, read with no tag on any of them, for a scope that a test builds.
    pub(super) fn untagged_for_tests(
        targets: impl IntoIterator<Item = TagTarget>,
    ) -> ArcTagsOfRequestedObjects {
        let reads: Vec<TagsToRead> = targets.into_iter().map(TagsToRead::Target).collect();
        Arc::new(Self::from_rows(&reads, []))
    }

    /// The tags of the same objects, read with `rows` on them, for a scope that a test builds.
    ///
    /// # Panics
    /// If a row is on an object that these tags do not hold.
    pub(super) fn with_rows_for_tests(
        &self,
        rows: impl IntoIterator<Item = TagWithName>,
    ) -> ArcTagsOfRequestedObjects {
        let rows: Vec<TagWithName> = rows.into_iter().collect();
        for row in &rows {
            let target = row.tag.target;
            assert!(
                self.objects.contains_key(&target),
                "The scope holds no object {target:?} that a test could tag"
            );
        }
        let reads: Vec<TagsToRead> = self
            .objects
            .keys()
            .copied()
            .map(TagsToRead::Target)
            .collect();
        Arc::new(Self::from_rows(&reads, rows))
    }
}

/// The tabular of a column, as [`TagTarget::Tabular`]; `None` for any other target.
fn tabular_of_column(target: TagTarget) -> Option<TagTarget> {
    match target {
        TagTarget::Column {
            warehouse_id,
            tabular_id,
            ..
        } => Some(TagTarget::Tabular {
            warehouse_id,
            tabular_id,
        }),
        TagTarget::Warehouse(_) | TagTarget::Namespace { .. } | TagTarget::Tabular { .. } => None,
    }
}

/// What an object in `namespace` inherits tags from, nearest first: the namespace, each of
/// its parents up to the root, then the warehouse.
#[must_use]
pub fn tag_ancestors(namespace: &NamespaceHierarchy) -> Vec<TagTarget> {
    let warehouse_id = namespace.namespace.warehouse_id();
    namespace
        .namespace_ids()
        .map(|namespace_id| TagTarget::Namespace {
            warehouse_id,
            namespace_id,
        })
        .chain(std::iter::once(TagTarget::Warehouse(warehouse_id)))
        .collect()
}

/// A decision or a later step asked for tags that were not read for this request.
#[derive(Debug, Clone, PartialEq, Eq, thiserror::Error)]
pub enum TagTargetNotRead {
    #[error("The tags of {0:?} were not read for this request")]
    Tags(TagTarget),
    #[error("The column tags of {0:?} were not read for this request")]
    ColumnTags(TagTarget),
}

impl From<TagTargetNotRead> for IsAllowedActionError {
    fn from(err: TagTargetNotRead) -> Self {
        AuthorizationInternalError::new(err).into()
    }
}

impl From<TagTargetNotRead> for ErrorModel {
    fn from(err: TagTargetNotRead) -> Self {
        ErrorModel::internal(
            "The tags a response needs were not read",
            "TagTargetNotRead",
            Some(Box::new(err)),
        )
    }
}

/// Whether a resolve reads the tags of its target for the route, whatever the authorizer
/// decides on.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum TargetTags {
    /// Read the target's own tags, those it inherits and a table's column tags, which may lag
    /// behind the latest write: the labels of `loadTable` and `loadView`, and the tag lists.
    Read,
    /// Read the tags of [`Self::Read`] with every committed write, and the tags of the
    /// decision with them: the current tag a tag change decides on and its write compares
    /// against.
    ReadLatest,
    /// Read none for the route.
    Skip,
}

impl TargetTags {
    /// How recent the tags of a round that reads `self` must be.
    pub(in crate::service) fn recency(self) -> TagReadRecency {
        match self {
            Self::ReadLatest => TagReadRecency::Latest,
            Self::Read | Self::Skip => TagReadRecency::MayLag,
        }
    }
}

/// The reads `target_tags` asks for: unless [`TargetTags::Skip`], the tags of `chain`, the
/// target and what it inherits tags from, and the column tags of a table in it.
pub(in crate::service) fn target_tag_reads(
    target_tags: TargetTags,
    chain: &[TagTarget],
) -> Vec<TagsToRead> {
    if target_tags == TargetTags::Skip {
        return Vec::new();
    }
    let columns = chain.iter().filter_map(|target| match *target {
        TagTarget::Tabular {
            warehouse_id,
            tabular_id: tabular_id @ TabularId::Table(_),
        } => Some(TagsToRead::AllColumnsOf {
            warehouse_id,
            tabular_id,
        }),
        _ => None,
    });
    chain
        .iter()
        .copied()
        .map(TagsToRead::Target)
        .chain(columns)
        .collect()
}

/// The objects whose tags a decision on `namespace` needs: the warehouse, the namespace and
/// each of its parents up to the root, as `parents` holds them. A parent that `parents`
/// does not hold is named, and ends the walk.
pub(crate) fn namespace_tag_targets(
    warehouse_id: WarehouseId,
    namespace: &impl AuthZNamespaceInfo,
    parents: &HashMap<NamespaceId, NamespaceWithParent>,
) -> Vec<TagTarget> {
    let namespace_target = |namespace_id| TagTarget::Namespace {
        warehouse_id,
        namespace_id,
    };
    let mut targets = vec![
        TagTarget::Warehouse(warehouse_id),
        namespace_target(namespace.namespace_id()),
    ];
    let mut parent = namespace.parent().map(|(parent_id, _)| parent_id);
    while let Some(parent_id) = parent {
        targets.push(namespace_target(parent_id));
        parent = parents
            .get(&parent_id)
            .and_then(AuthZNamespaceInfo::parent)
            .map(|(grandparent_id, _)| grandparent_id);
    }
    targets
}

/// The objects whose tags a decision on the tabular `tabular_id` in `namespace` needs: those
/// of [`namespace_tag_targets`], and the tabular.
pub(crate) fn tabular_tag_targets(
    warehouse_id: WarehouseId,
    namespace: &impl AuthZNamespaceInfo,
    parents: &HashMap<NamespaceId, NamespaceWithParent>,
    tabular_id: TabularId,
) -> Vec<TagTarget> {
    let mut targets = namespace_tag_targets(warehouse_id, namespace, parents);
    targets.push(TagTarget::Tabular {
        warehouse_id,
        tabular_id,
    });
    targets
}

/// Fails unless `tags` hold the tags of each of `targets`, for an authorizer that decides on
/// tags. An authorizer that decides on no tags needs none. Ask only for the actions that go
/// to the authorizer: an action decided without it needs no tags.
///
/// # Errors
/// [`TagTargetNotRead`] for the first target that was not read.
pub(crate) fn require_decision_tags<A: Authorizer>(
    authorizer: &A,
    tags: &TagsOfRequestedObjects,
    targets: impl IntoIterator<Item = TagTarget>,
) -> Result<(), TagTargetNotRead> {
    if !authorizer.needs_tags_for_decisions() {
        return Ok(());
    }
    tags.require_tags_of(targets)
}

/// The tags a decision on `targets` needs, when the authorizer decides on tags: those of
/// `earlier`, which an earlier round of the same request read, and those of the targets it
/// does not cover, read in one statement. An authorizer that decides on no tags causes no
/// read: the set is `earlier`, or empty.
///
/// # Errors
/// The store's error if the read fails. Never an empty set in its place.
pub(in crate::service) async fn read_decision_tags<A, C, S>(
    state: &State<A, C, S>,
    earlier: Option<&ArcTagsOfRequestedObjects>,
    targets: impl IntoIterator<Item = TagTarget>,
) -> Result<ArcTagsOfRequestedObjects, CatalogBackendError>
where
    A: Authorizer + Clone,
    C: CatalogStore,
    S: SecretStore,
{
    read_tags(state, earlier, targets, [], TagReadRecency::MayLag).await
}

/// The tags of a round: [`read_decision_tags`] for `decision_targets`, and in the same
/// statement `response_reads`, which the response needs whether or not the authorizer
/// decides on tags, such as the labels of a load. The statement reads as recent as
/// `recency` asks. Nothing `earlier` covers is read again.
///
/// # Errors
/// The store's error if the read fails. Never an empty set in its place.
pub(in crate::service) async fn read_tags<A, C, S>(
    state: &State<A, C, S>,
    earlier: Option<&ArcTagsOfRequestedObjects>,
    decision_targets: impl IntoIterator<Item = TagTarget>,
    response_reads: impl IntoIterator<Item = TagsToRead>,
    recency: TagReadRecency,
) -> Result<ArcTagsOfRequestedObjects, CatalogBackendError>
where
    A: Authorizer + Clone,
    C: CatalogStore,
    S: SecretStore,
{
    let earlier = earlier.cloned().unwrap_or_default();
    let decision_reads = state
        .authz
        .needs_tags_for_decisions()
        .then_some(decision_targets.into_iter().map(TagsToRead::Target))
        .into_iter()
        .flatten();
    let mut asked = HashSet::new();
    let reads: Vec<TagsToRead> = decision_reads
        .chain(response_reads)
        .filter(|read| !earlier.covers(read) && asked.insert(*read))
        .collect();
    if reads.is_empty() {
        return Ok(earlier);
    }
    #[cfg(any(test, feature = "test-utils"))]
    let _ = TAG_STATEMENTS.try_with(|sent| sent.set(sent.get() + 1));
    let rows = C::list_tags_on_targets_impl(&reads, recency, state.catalog.clone()).await?;
    let read = TagsOfRequestedObjects::from_rows(&reads, rows);
    Ok(Arc::new(earlier.as_ref().clone().merged_with(read)))
}

#[cfg(any(test, feature = "test-utils"))]
tokio::task_local! {
    static TAG_STATEMENTS: std::cell::Cell<usize>;
}

/// Runs `future` and counts the statements that read tags for its decisions, on its own
/// task. Tasks it spawns are not counted.
#[cfg(any(test, feature = "test-utils"))]
pub async fn count_tag_statements<F: std::future::Future>(future: F) -> (F::Output, usize) {
    TAG_STATEMENTS
        .scope(std::cell::Cell::new(0), async {
            let output = future.await;
            (output, TAG_STATEMENTS.with(std::cell::Cell::get))
        })
        .await
}

#[cfg(test)]
mod tests {
    use iceberg::NamespaceIdent;
    use uuid::Uuid;

    use super::*;
    use crate::service::{Namespace, TableId, TagId};

    fn wh() -> WarehouseId {
        WarehouseId::new(Uuid::from_u128(1))
    }

    fn table() -> TagTarget {
        TagTarget::Tabular {
            warehouse_id: wh(),
            tabular_id: TabularId::Table(TableId::from(Uuid::from_u128(2))),
        }
    }

    fn all_columns_of_table() -> TagsToRead {
        TagsToRead::AllColumnsOf {
            warehouse_id: wh(),
            tabular_id: TabularId::Table(TableId::from(Uuid::from_u128(2))),
        }
    }

    fn namespace_target(id: u128) -> TagTarget {
        TagTarget::Namespace {
            warehouse_id: wh(),
            namespace_id: NamespaceId::new(Uuid::from_u128(id)),
        }
    }

    fn column(field_id: i32) -> TagTarget {
        TagTarget::Column {
            warehouse_id: wh(),
            tabular_id: TabularId::Table(TableId::from(Uuid::from_u128(2))),
            field_id,
        }
    }

    fn row(target: TagTarget, name: &str, value: &str) -> TagWithName {
        TagWithName::new_for_tests(target, name, Some(value))
    }

    fn names(rows: &[TagWithName]) -> Vec<&str> {
        rows.iter()
            .map(|row| row.definition_name.as_str())
            .collect()
    }

    fn targets(targets: &[TagTarget]) -> Vec<TagsToRead> {
        targets.iter().copied().map(TagsToRead::Target).collect()
    }

    /// A namespace nested `ids.len()` levels deep, `ids` listed from the leaf up to the root.
    fn hierarchy(ids: &[u128]) -> NamespaceHierarchy {
        let level = |index: usize| {
            let parent = ids
                .get(index + 1)
                .map(|id| (NamespaceId::new(Uuid::from_u128(*id)), 0.into()));
            NamespaceWithParent {
                namespace: Arc::new(Namespace {
                    namespace_ident: NamespaceIdent::new(format!("level-{index}")),
                    namespace_id: NamespaceId::new(Uuid::from_u128(ids[index])),
                    warehouse_id: wh(),
                    protected: false,
                    properties: None,
                    created_at: chrono::Utc::now(),
                    updated_at: None,
                    version: 0.into(),
                }),
                parent,
                requested_ident: None,
            }
        };
        NamespaceHierarchy {
            namespace: level(0),
            parents: (1..ids.len()).map(level).collect(),
        }
    }

    #[test]
    fn test_an_object_read_without_tags_differs_from_one_not_read() {
        let tags = TagsOfRequestedObjects::from_rows(&targets(&[table()]), []);

        assert_eq!(tags.direct_tags(table()), Ok([].as_slice()));
        assert_eq!(
            tags.direct_tags(namespace_target(3)),
            Err(TagTargetNotRead::Tags(namespace_target(3)))
        );
        assert!(tags.contains_tags_of(table()));
        assert!(!tags.contains_tags_of(namespace_target(3)));
    }

    #[test]
    fn test_a_row_of_an_object_that_was_not_read_is_dropped() {
        let tags = TagsOfRequestedObjects::from_rows(
            &targets(&[table()]),
            [
                row(table(), "pii", "yes"),
                row(namespace_target(3), "owner", "x"),
            ],
        );

        assert_eq!(names(tags.direct_tags(table()).unwrap()), ["pii"]);
        assert!(!tags.contains_tags_of(namespace_target(3)));
    }

    #[test]
    fn test_the_nearest_attachment_wins_among_effective_tags() {
        let namespace = hierarchy(&[3, 4]);
        let ancestors = tag_ancestors(&namespace);
        assert_eq!(
            ancestors,
            vec![
                namespace_target(3),
                namespace_target(4),
                TagTarget::Warehouse(wh())
            ]
        );

        let mut near = row(namespace_target(3), "sensitivity", "near");
        let mut far = row(TagTarget::Warehouse(wh()), "sensitivity", "far");
        far.tag.tag_definition_id = near.tag.tag_definition_id;
        near.tag.tag_id = TagId::new_random();
        let reads: Vec<TagTarget> = std::iter::once(table()).chain(ancestors.clone()).collect();
        let tags = TagsOfRequestedObjects::from_rows(&targets(&reads), [far, near]);

        let effective = tags.effective_tags(table(), &ancestors).unwrap();
        let values: Vec<_> = effective.iter().map(|tag| tag.value.as_deref()).collect();
        assert_eq!(values, [Some("near")]);
    }

    #[test]
    fn test_effective_tags_need_every_ancestor_read() {
        let namespace = hierarchy(&[3, 4]);
        let ancestors = tag_ancestors(&namespace);
        let tags = TagsOfRequestedObjects::from_rows(&targets(&[table(), namespace_target(3)]), []);

        assert_eq!(
            tags.effective_tags(table(), &ancestors),
            Err(TagTargetNotRead::Tags(namespace_target(4)))
        );
    }

    #[test]
    fn test_column_tags_come_ordered_by_field_id_once_all_columns_are_read() {
        let tags = TagsOfRequestedObjects::from_rows(
            &[all_columns_of_table()],
            [row(column(7), "b", "x"), row(column(2), "a", "y")],
        );

        let rows = tags.column_tags(table()).unwrap();
        let fields: Vec<_> = rows
            .iter()
            .map(|row| match row.tag.target {
                TagTarget::Column { field_id, .. } => field_id,
                _ => panic!("not a column: {:?}", row.tag.target),
            })
            .collect();
        assert_eq!(fields, [2, 7]);
        assert!(tags.contains_tags_of(column(99)));
        assert_eq!(tags.direct_tags(column(99)), Ok([].as_slice()));
    }

    #[test]
    fn test_column_tags_of_a_tabular_whose_columns_were_not_read_fail() {
        let tags = TagsOfRequestedObjects::from_rows(&targets(&[table()]), []);

        assert_eq!(
            tags.column_tags(table()),
            Err(TagTargetNotRead::ColumnTags(table()))
        );
        assert!(!tags.contains_tags_of(column(1)));
    }

    #[test]
    fn test_require_names_the_first_target_not_read() {
        let tags = TagsOfRequestedObjects::from_rows(&targets(&[table()]), []);

        assert_eq!(tags.require_tags_of([table()]), Ok(()));
        assert_eq!(
            tags.require_tags_of([table(), namespace_target(9), namespace_target(8)]),
            Err(TagTargetNotRead::Tags(namespace_target(9)))
        );
    }

    #[test]
    fn test_a_namespace_decision_needs_the_warehouse_and_each_namespace_up_to_the_root() {
        let namespace = hierarchy(&[3, 4, 5]);

        assert_eq!(
            namespace_tag_targets(wh(), &namespace.namespace, &namespace.parents_by_id()),
            vec![
                TagTarget::Warehouse(wh()),
                namespace_target(3),
                namespace_target(4),
                namespace_target(5),
            ]
        );
        // A parent that the map does not hold is named, so the check fails on it.
        let parents = hierarchy(&[4, 5]).parents_by_id();
        assert_eq!(
            namespace_tag_targets(wh(), &namespace.namespace, &parents),
            vec![
                TagTarget::Warehouse(wh()),
                namespace_target(3),
                namespace_target(4),
            ]
        );
    }
}
