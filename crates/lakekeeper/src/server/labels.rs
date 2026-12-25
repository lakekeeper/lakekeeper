//! Governance Tags as Iceberg REST Catalog labels on `loadTable` and `loadView`, and the running
//! labels of the tasks that work on a table.

use std::collections::BTreeMap;

use iceberg::spec::TableMetadata;
use iceberg_ext::catalog::rest::Labels;

use crate::service::{
    EffectiveTagCandidate, NamespaceHierarchy, TabularId, TagTarget, TagWithName,
    requested_objects::{
        TableDecisionScope, TagTargetNotRead, TagsOfRequestedObjects, tag_ancestors,
    },
    tasks::RunningTaskLabels,
};

/// Label value for a marker tag, which has no value of its own.
const MARKER_VALUE: &str = "true";

/// The labels of the table or view `tabular_id` in `namespace`, in the canonical form of
/// [`Labels::from_maps`], from the tags its load read.
///
/// Object labels are the object's effective tags: its own and those it inherits from the
/// namespaces of `namespace` and its warehouse, the nearest attachment winning. Like the
/// Management API's effective tags, they are visible to anyone who may load the object. A
/// table also has field labels: its direct column tags, keyed by field id; columns inherit
/// nothing. A view has none.
///
/// # Errors
/// [`TagTargetNotRead`] if `tags` miss the object, one of its ancestors or, for a table, its
/// column tags: a response without its labels could leave unmasked what they classify.
pub(crate) fn build_labels_from_tags(
    tags: &TagsOfRequestedObjects,
    namespace: &NamespaceHierarchy,
    tabular_id: TabularId,
) -> Result<Option<Labels>, TagTargetNotRead> {
    let target = TagTarget::Tabular {
        warehouse_id: namespace.namespace.warehouse_id(),
        tabular_id,
    };
    let effective = tags.effective_tags(target, &tag_ancestors(namespace))?;
    let column_tags = match tabular_id {
        TabularId::Table(_) => tags.column_tags(target)?,
        TabularId::View(_) | TabularId::GenericTable(_) => Vec::new(),
    };
    Ok(governance_tags_to_labels(effective, &column_tags))
}

/// The labels of a loaded table: those [`build_labels_from_tags`] builds from the tags the
/// load read, and the running labels of the table as this process last read them.
///
/// # Errors
/// As [`build_labels_from_tags`].
pub(crate) fn build_table_labels(
    scope: &TableDecisionScope,
    running_task_labels: &RunningTaskLabels,
) -> Result<Option<Labels>, TagTargetNotRead> {
    let namespace = scope.namespace();
    let table_id = scope.tabular().tabular_id;
    let labels = build_labels_from_tags(scope.tags(), namespace, TabularId::Table(table_id))?;
    let warehouse_id = namespace.namespace.warehouse_id();
    let running =
        running_task_labels.labels_of(warehouse_id, table_id, tokio::time::Instant::now());
    Ok(with_running_task_labels(labels, running))
}

/// Project resolved effective tags and direct column tags onto [`Labels`].
///
/// Tag names are label keys unchanged. A marker tag maps to `"true"`; free-text
/// and enumerated tags keep their value. Rows that are not column tags are not
/// field labels and are skipped.
fn governance_tags_to_labels(
    effective_object_tags: Vec<EffectiveTagCandidate>,
    column_tags: &[&TagWithName],
) -> Option<Labels> {
    let object_labels = effective_object_tags
        .into_iter()
        .map(|tag| (tag.name, label_value(tag.value)))
        .collect();
    let mut fields = BTreeMap::<i32, BTreeMap<String, String>>::new();
    for row in column_tags {
        let TagTarget::Column { field_id, .. } = row.tag.target else {
            continue;
        };
        fields.entry(field_id).or_default().insert(
            row.definition_name.clone(),
            label_value(row.tag.value.clone()),
        );
    }
    Labels::from_maps(object_labels, fields)
}

fn label_value(value: Option<String>) -> String {
    value.unwrap_or_else(|| MARKER_VALUE.to_string())
}

/// `labels` with the running labels `names` of a table's tasks as object labels with value
/// `"true"`.
fn with_running_task_labels(labels: Option<Labels>, names: Vec<String>) -> Option<Labels> {
    if names.is_empty() {
        return labels;
    }
    let mut labels = labels.unwrap_or_default();
    labels.object_labels.extend(
        names
            .into_iter()
            .map(|name| (name, MARKER_VALUE.to_string())),
    );
    Some(labels)
}

/// Drop field labels whose field id is in no schema of `metadata`, keeping labels
/// for fields any schema of the table still has. A column tag outlives its column, so
/// this is where a dropped field leaves the response.
pub(crate) fn retain_schema_fields(
    labels: Option<Labels>,
    metadata: &TableMetadata,
) -> Option<Labels> {
    let mut labels = labels?;
    labels.fields.retain(|field| {
        metadata
            .schemas_iter()
            .any(|schema| schema.field_by_id(field.field_id).is_some())
    });
    (!labels.is_empty()).then_some(labels)
}

/// A label map from string pairs, for tests.
#[cfg(test)]
pub(crate) fn label_map(pairs: &[(&str, &str)]) -> BTreeMap<String, String> {
    pairs
        .iter()
        .map(|(k, v)| ((*k).to_string(), (*v).to_string()))
        .collect()
}

#[cfg(test)]
mod tests {
    use std::collections::HashMap;

    use chrono::DateTime;
    use iceberg::spec::{
        FormatVersion, NestedField, PrimitiveType, Schema, SortOrder, TableMetadataBuilder, Type,
        UnboundPartitionSpec,
    };
    use iceberg_ext::catalog::rest::FieldLabels;
    use uuid::Uuid;

    use super::*;
    use crate::{
        WarehouseId,
        service::{
            EffectiveTagSource, NamespaceId, TableId, TagDefinitionId, TagId, TagSource,
            TagsToRead, ViewId,
        },
    };

    fn wh() -> WarehouseId {
        WarehouseId::new(Uuid::from_u128(1))
    }

    fn table() -> TabularId {
        TabularId::Table(TableId::from(Uuid::from_u128(2)))
    }

    fn effective(name: &str, value: Option<&str>) -> EffectiveTagCandidate {
        EffectiveTagCandidate {
            tag_id: TagId::new_random(),
            tag_definition_id: TagDefinitionId::new_random(),
            name: name.to_string(),
            value: value.map(str::to_string),
            source: TagSource::Manual,
            created_at: DateTime::from_timestamp(0, 0).unwrap(),
            updated_at: None,
            distance: 1,
            origin: EffectiveTagSource::Namespace {
                warehouse_id: wh(),
                namespace_id: NamespaceId::new(Uuid::from_u128(3)),
            },
        }
    }

    fn column_tag(field_id: i32, name: &str, value: Option<&str>) -> TagWithName {
        row(
            TagTarget::Column {
                warehouse_id: wh(),
                tabular_id: table(),
                field_id,
            },
            name,
            value,
        )
    }

    fn row(target: TagTarget, name: &str, value: Option<&str>) -> TagWithName {
        TagWithName::new_for_tests(target, name, value)
    }

    /// The labels of `effective` object tags and the column tags `columns`.
    fn labels_of(effective: Vec<EffectiveTagCandidate>, columns: &[TagWithName]) -> Option<Labels> {
        let columns: Vec<&TagWithName> = columns.iter().collect();
        governance_tags_to_labels(effective, &columns)
    }

    fn field(field_id: i32, pairs: &[(&str, &str)]) -> FieldLabels {
        FieldLabels::builder()
            .field_id(field_id)
            .labels(label_map(pairs))
            .build()
    }

    #[test]
    fn test_value_kinds_map_to_label_values() {
        let labels = labels_of(
            vec![
                effective("pii", None),
                effective("owner", Some("team-payments")),
                effective("classification", Some("restricted")),
            ],
            &[],
        )
        .unwrap();
        assert_eq!(
            labels.object_labels,
            label_map(&[
                ("classification", "restricted"),
                ("owner", "team-payments"),
                ("pii", "true"),
            ])
        );
        assert_eq!(labels.fields, vec![]);
    }

    #[test]
    fn test_column_tags_group_per_field_in_id_order() {
        let labels = labels_of(
            vec![],
            &[
                column_tag(9, "pii-type", Some("email")),
                column_tag(2, "pii", None),
                column_tag(9, "classification", Some("restricted")),
            ],
        )
        .unwrap();
        assert_eq!(labels.object_labels, BTreeMap::new());
        assert_eq!(
            labels.fields,
            vec![
                field(2, &[("pii", "true")]),
                field(
                    9,
                    &[("classification", "restricted"), ("pii-type", "email")]
                ),
            ]
        );
    }

    #[test]
    fn test_input_order_does_not_change_labels() {
        let forward = labels_of(
            vec![effective("a", Some("1")), effective("b", Some("2"))],
            &[column_tag(1, "x", None), column_tag(5, "y", Some("v"))],
        );
        let reversed = labels_of(
            vec![effective("b", Some("2")), effective("a", Some("1"))],
            &[column_tag(5, "y", Some("v")), column_tag(1, "x", None)],
        );
        assert_eq!(forward, reversed);
    }

    #[test]
    fn test_rows_that_are_not_column_tags_are_skipped() {
        let labels = labels_of(
            vec![],
            &[row(
                TagTarget::Tabular {
                    warehouse_id: wh(),
                    tabular_id: table(),
                },
                "pii",
                None,
            )],
        );
        assert_eq!(labels, None);
    }

    #[test]
    fn test_no_tags_give_no_labels() {
        assert_eq!(labels_of(vec![], &[]), None);
    }

    #[test]
    fn running_task_labels_join_the_tag_labels() {
        let running = vec!["lakekeeper.q.running".to_string()];
        let tags = Labels::from_maps(label_map(&[("pii", "true")]), BTreeMap::new());
        assert_eq!(
            with_running_task_labels(tags, running.clone()),
            Labels::from_maps(
                label_map(&[("lakekeeper.q.running", "true"), ("pii", "true")]),
                BTreeMap::new()
            )
        );
        assert_eq!(
            with_running_task_labels(None, running),
            Labels::from_maps(
                label_map(&[("lakekeeper.q.running", "true")]),
                BTreeMap::new()
            )
        );
        assert_eq!(with_running_task_labels(None, vec![]), None);
    }

    /// Metadata whose first schema has fields 1 and 2 and whose current schema has
    /// fields 1 and 3: field 2 was dropped, field 3 added.
    fn metadata_with_dropped_field() -> TableMetadata {
        let int = |id, name| NestedField::optional(id, name, Type::Primitive(PrimitiveType::Int));
        let first = Schema::builder()
            .with_schema_id(0)
            .with_fields(vec![int(1, "id").into(), int(2, "dropped").into()])
            .build()
            .unwrap();
        let current = Schema::builder()
            .with_schema_id(1)
            .with_fields(vec![int(1, "id").into(), int(3, "added").into()])
            .build()
            .unwrap();
        let sort_order = SortOrder::builder().with_order_id(0).build(&first).unwrap();
        TableMetadataBuilder::new(
            first,
            UnboundPartitionSpec::default(),
            sort_order,
            "memory://table".to_string(),
            FormatVersion::V2,
            HashMap::new(),
        )
        .unwrap()
        .add_current_schema(current)
        .unwrap()
        .build()
        .unwrap()
        .metadata
    }

    #[test]
    fn test_field_labels_kept_for_any_schema_and_dropped_for_none() {
        let metadata = metadata_with_dropped_field();
        assert_eq!(metadata.schemas_iter().len(), 2);
        let labels = Labels::from_maps(
            label_map(&[("domain", "payments")]),
            BTreeMap::from([
                (1, label_map(&[("a", "1")])),
                (2, label_map(&[("b", "2")])),
                (3, label_map(&[("c", "3")])),
                (99, label_map(&[("d", "4")])),
            ]),
        );
        let retained = retain_schema_fields(labels, &metadata).unwrap();
        assert_eq!(retained.object_labels, label_map(&[("domain", "payments")]));
        assert_eq!(
            retained.fields,
            vec![
                field(1, &[("a", "1")]),
                field(2, &[("b", "2")]),
                field(3, &[("c", "3")]),
            ]
        );
    }

    #[test]
    fn test_only_unknown_field_labels_give_no_labels() {
        let labels = Labels::from_maps(
            BTreeMap::new(),
            BTreeMap::from([(99, label_map(&[("d", "4")]))]),
        );
        assert_eq!(
            retain_schema_fields(labels, &metadata_with_dropped_field()),
            None
        );
    }

    /// The labels from a load's tag set: a table's effective tags, the nearest attachment
    /// winning, and its column tags; a view has no field labels. A set that misses an
    /// ancestor or a table's columns gives no labels but an error.
    #[test]
    fn test_labels_come_from_the_tags_the_load_read() {
        let namespace = NamespaceHierarchy::new_with_id(wh(), NamespaceId::new(Uuid::from_u128(3)));
        let namespace_target = TagTarget::Namespace {
            warehouse_id: wh(),
            namespace_id: namespace.namespace_id(),
        };
        let table_target = TagTarget::Tabular {
            warehouse_id: wh(),
            tabular_id: table(),
        };
        let view = TabularId::View(ViewId::from(Uuid::from_u128(4)));
        let view_target = TagTarget::Tabular {
            warehouse_id: wh(),
            tabular_id: view,
        };
        let chain = [TagTarget::Warehouse(wh()), namespace_target];
        let reads = |target: TagTarget, columns: bool| -> Vec<TagsToRead> {
            let mut reads: Vec<TagsToRead> = chain
                .iter()
                .copied()
                .chain([target])
                .map(TagsToRead::Target)
                .collect();
            if columns {
                reads.push(TagsToRead::AllColumnsOf {
                    warehouse_id: wh(),
                    tabular_id: table(),
                });
            }
            reads
        };
        let mut near = row(namespace_target, "sensitivity", Some("near"));
        let far = row(TagTarget::Warehouse(wh()), "sensitivity", Some("far"));
        near.tag.tag_definition_id = far.tag.tag_definition_id;
        let rows = vec![near, far, column_tag(7, "pii", None)];

        let tags = TagsOfRequestedObjects::from_rows(&reads(table_target, true), rows.clone());
        assert_eq!(
            build_labels_from_tags(&tags, &namespace, table()).unwrap(),
            Labels::from_maps(
                label_map(&[("sensitivity", "near")]),
                [(7, label_map(&[("pii", "true")]))].into_iter().collect(),
            )
        );

        let tags = TagsOfRequestedObjects::from_rows(&reads(view_target, false), rows.clone());
        assert_eq!(
            build_labels_from_tags(&tags, &namespace, view).unwrap(),
            Labels::from_maps(label_map(&[("sensitivity", "near")]), BTreeMap::new())
        );

        let tags = TagsOfRequestedObjects::from_rows(&reads(table_target, false), rows.clone());
        assert_eq!(
            build_labels_from_tags(&tags, &namespace, table()),
            Err(TagTargetNotRead::ColumnTags(table_target))
        );
        let without_namespace: Vec<TagsToRead> = [TagTarget::Warehouse(wh()), table_target]
            .map(TagsToRead::Target)
            .into_iter()
            .collect();
        let tags = TagsOfRequestedObjects::from_rows(&without_namespace, rows);
        assert_eq!(
            build_labels_from_tags(&tags, &namespace, table()),
            Err(TagTargetNotRead::Tags(namespace_target))
        );
    }
}
