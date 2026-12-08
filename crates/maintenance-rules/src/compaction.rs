//! Which commits compaction looks at, and which files it rewrites.

use iceberg::spec::{Operation, Snapshot, SnapshotRef, TableMetadata};

/// Compaction walks back at most this many snapshots, to bound the work per commit.
pub const REWRITE_WALK_LIMIT: usize = 10_000;

/// The value of a snapshot-summary key, `None` if missing or not a whole number.
#[must_use]
pub fn summary_value(snapshot: &Snapshot, key: &str) -> Option<u64> {
    snapshot
        .summary()
        .additional_properties
        .get(key)
        .and_then(|value| value.parse().ok())
}

/// The current snapshot and its ancestors in the metadata, newest first, at most
/// [`REWRITE_WALK_LIMIT`].
pub fn ancestors(metadata: &TableMetadata) -> impl Iterator<Item = &SnapshotRef> {
    std::iter::successors(metadata.current_snapshot(), |snapshot| {
        snapshot
            .parent_snapshot_id()
            .and_then(|id| metadata.snapshot_by_id(id))
    })
    .take(REWRITE_WALK_LIMIT)
}

/// A `replace` that removed data files: a compaction, by Lakekeeper or another engine.
#[must_use]
pub fn is_rewrite(snapshot: &Snapshot) -> bool {
    snapshot.summary().operation == Operation::Replace
        && summary_value(snapshot, "deleted-data-files").is_some_and(|n| n > 0)
}

/// Whether a writer's snapshot added delete files other than deletion vectors; a missing key
/// reads as 0. A data file has at most one deletion vector, so they never reach the threshold.
#[must_use]
pub fn adds_delete_files(snapshot: &Snapshot) -> bool {
    snapshot.summary().operation != Operation::Replace
        && summary_value(snapshot, "added-delete-files").unwrap_or(0)
            > summary_value(snapshot, "added-dvs").unwrap_or(0)
}

/// The snapshots since the last rewrite, newest first, or all of [`ancestors`] if there is none.
pub fn since_last_rewrite(metadata: &TableMetadata) -> impl Iterator<Item = &SnapshotRef> {
    ancestors(metadata).take_while(|snapshot| !is_rewrite(snapshot))
}

/// Default size below which a data file is rewritten: 3/4 of the target, rounded down,
/// as Java's `SizeBasedFileRewritePlanner`. Computed without overflow.
#[must_use]
pub fn default_min_file_size_bytes(target_file_size_bytes: u64) -> u64 {
    target_file_size_bytes - target_file_size_bytes.div_ceil(4)
}

/// Whether compaction re-partitions a data file of `spec_id`: the file was written under a spec
/// other than the current one, and the current spec is partitioned. Under an unpartitioned
/// current spec every file falls into its single partition.
#[must_use]
pub fn needs_repartitioning(metadata: &TableMetadata, spec_id: i32) -> bool {
    spec_id != metadata.default_partition_spec_id()
        && !metadata.default_partition_spec().is_unpartitioned()
}

#[cfg(test)]
mod tests {
    use std::{collections::HashMap, sync::Arc};

    use iceberg::spec::{
        FormatVersion, NestedField, Operation, PartitionSpec, PrimitiveType, Schema, Snapshot,
        SortOrder, Summary, TableMetadataBuilder, Transform, Type,
    };

    use super::*;

    /// A table created with spec 0 whose current spec is spec 1, each partitioned by `id` or
    /// unpartitioned.
    fn metadata(spec_0_partitioned: bool, spec_1_partitioned: bool) -> TableMetadata {
        let schema = Schema::builder()
            .with_fields([Arc::new(NestedField::required(
                1,
                "id",
                Type::Primitive(PrimitiveType::Long),
            ))])
            .build()
            .unwrap();
        let spec = |partitioned| {
            let builder = PartitionSpec::builder(schema.clone());
            let builder = if partitioned {
                builder
                    .add_partition_field("id", "id", Transform::Identity)
                    .unwrap()
            } else {
                builder
            };
            builder.build().unwrap().into_unbound()
        };
        TableMetadataBuilder::new(
            schema.clone(),
            spec(spec_0_partitioned),
            SortOrder::unsorted_order(),
            "memory://t".to_string(),
            FormatVersion::V2,
            HashMap::new(),
        )
        .unwrap()
        .build()
        .unwrap()
        .metadata
        .into_builder(None)
        .add_default_partition_spec(spec(spec_1_partitioned))
        .unwrap()
        .build()
        .unwrap()
        .metadata
    }

    #[test]
    fn a_file_of_an_earlier_spec_needs_repartitioning_under_a_partitioned_current_spec() {
        let metadata = metadata(false, true);
        assert_eq!(metadata.default_partition_spec_id(), 1);

        assert!(needs_repartitioning(&metadata, 0));
        assert!(!needs_repartitioning(&metadata, 1));
    }

    #[test]
    fn no_file_needs_repartitioning_under_an_unpartitioned_current_spec() {
        let metadata = metadata(true, false);
        assert_eq!(metadata.default_partition_spec_id(), 1);

        assert!(!needs_repartitioning(&metadata, 0));
    }

    fn snapshot(operation: Operation, summary: &[(&str, &str)]) -> Snapshot {
        Snapshot::builder()
            .with_snapshot_id(1)
            .with_sequence_number(1)
            .with_timestamp_ms(0)
            .with_manifest_list(String::new())
            .with_summary(Summary {
                operation,
                additional_properties: summary
                    .iter()
                    .map(|(key, value)| ((*key).to_string(), (*value).to_string()))
                    .collect(),
            })
            .build()
    }

    #[test]
    fn default_min_file_size_is_three_quarters_of_the_target_rounded_down() {
        assert_eq!(
            default_min_file_size_bytes(512 * 1024 * 1024),
            384 * 1024 * 1024
        );
        assert_eq!(default_min_file_size_bytes(7), 5);
        assert_eq!(
            default_min_file_size_bytes(u64::MAX),
            13_835_058_055_282_163_711
        );
    }

    #[test]
    fn a_rewrite_is_a_replace_that_removed_data_files() {
        let deleted = |n| [("deleted-data-files", n)];
        assert!(is_rewrite(&snapshot(Operation::Replace, &deleted("2"))));
        assert!(!is_rewrite(&snapshot(Operation::Replace, &deleted("0"))));
        assert!(!is_rewrite(&snapshot(Operation::Replace, &[])));
        assert!(!is_rewrite(&snapshot(Operation::Overwrite, &deleted("2"))));
    }

    #[test]
    fn a_writer_adds_delete_files_when_it_added_more_than_deletion_vectors() {
        let adds = |operation, summary| adds_delete_files(&snapshot(operation, summary));
        assert!(adds(Operation::Overwrite, &[("added-delete-files", "1")]));
        assert!(adds(
            Operation::Delete,
            &[("added-delete-files", "2"), ("added-dvs", "1")]
        ));
        assert!(!adds(
            Operation::Delete,
            &[("added-delete-files", "1"), ("added-dvs", "1")]
        ));
        assert!(!adds(Operation::Append, &[]));
        assert!(!adds(Operation::Replace, &[("added-delete-files", "1")]));
    }
}
