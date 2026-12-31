//! Which commits compaction looks at, and which files it rewrites.

use iceberg::spec::{Operation, Snapshot, SnapshotRef, TableMetadata};

use crate::snapshot::ancestors_from;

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
/// [`REWRITE_WALK_LIMIT`]. Ends at a snapshot already walked.
pub fn ancestors(metadata: &TableMetadata) -> impl Iterator<Item = &SnapshotRef> {
    ancestors_from(metadata.current_snapshot(), |id| {
        metadata.snapshot_by_id(id)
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

/// Default size above which a data file is rewritten: 1.8 times the target, rounded down, as
/// Java's `SizeBasedFileRewritePlanner`. Saturates instead of overflowing.
#[must_use]
pub fn default_max_file_size_bytes(target_file_size_bytes: u64) -> u64 {
    u64::try_from(u128::from(target_file_size_bytes) * 9 / 5).unwrap_or(u64::MAX)
}

/// Whether compaction selects a data file of `bytes` for its size: below the min file size or
/// above the max file size, as Java's `SizeBasedFileRewritePlanner`.
#[must_use]
pub fn is_rewrite_candidate(
    bytes: u64,
    min_file_size_bytes: u64,
    max_file_size_bytes: u64,
) -> bool {
    bytes < min_file_size_bytes || max_file_size_bytes < bytes
}

/// Whether compaction rewrites a rewrite group of `files` candidates ([`is_rewrite_candidate`])
/// of `bytes` in total for their sizes: at least two files, and `min_input_files` of them or
/// more than the target in total; or more than the max file size in total. Java's
/// `enoughInputFiles`, `enoughContent` and `tooMuchContent`.
#[must_use]
pub fn is_viable_by_size(
    files: u64,
    bytes: u64,
    min_input_files: u32,
    target_file_size_bytes: u64,
    max_file_size_bytes: u64,
) -> bool {
    (files > 1 && (files >= u64::from(min_input_files) || bytes > target_file_size_bytes))
        || bytes > max_file_size_bytes
}

/// How compaction puts the data files of a partition spec into rewrite groups.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Grouping {
    /// One group per partition value: files of the current spec, which is partitioned.
    ByPartition,
    /// One group for every file: the current spec is unpartitioned, so every row falls into its
    /// single partition.
    Single,
    /// One group for every file that compaction re-partitions ([`needs_repartitioning`]), also
    /// a file whose spec is unknown.
    Repartition,
}

/// The [`Grouping`] of the data files of `spec_id`, `None` if unknown.
#[must_use]
pub fn grouping(metadata: &TableMetadata, spec_id: Option<i32>) -> Grouping {
    if metadata.default_partition_spec().is_unpartitioned() {
        Grouping::Single
    } else if spec_id.is_some_and(|spec_id| !needs_repartitioning(metadata, spec_id)) {
        Grouping::ByPartition
    } else {
        Grouping::Repartition
    }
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

    #[test]
    fn files_of_the_current_partitioned_spec_are_grouped_by_partition_and_others_together() {
        let metadata = metadata(false, true);

        assert_eq!(grouping(&metadata, Some(1)), Grouping::ByPartition);
        assert_eq!(grouping(&metadata, Some(0)), Grouping::Repartition);
        assert_eq!(grouping(&metadata, None), Grouping::Repartition);
    }

    #[test]
    fn every_file_is_in_one_group_under_an_unpartitioned_current_spec() {
        let metadata = metadata(true, false);

        for spec_id in [Some(0), Some(1), None] {
            assert_eq!(
                grouping(&metadata, spec_id),
                Grouping::Single,
                "{spec_id:?}"
            );
        }
    }

    #[test]
    fn default_max_file_size_is_nine_fifths_of_the_target_rounded_down() {
        assert_eq!(default_max_file_size_bytes(512 * 1024 * 1024), 966_367_641);
        assert_eq!(default_max_file_size_bytes(7), 12);
        assert_eq!(default_max_file_size_bytes(u64::MAX), u64::MAX);
    }

    #[test]
    fn a_candidate_is_below_the_min_or_above_the_max_file_size() {
        assert!(is_rewrite_candidate(74, 75, 180));
        assert!(!is_rewrite_candidate(75, 75, 180));
        assert!(!is_rewrite_candidate(180, 75, 180));
        assert!(is_rewrite_candidate(181, 75, 180));
    }

    /// At a target of 100 and a max file size of 180.
    #[test]
    fn a_group_is_viable_by_its_file_count_its_bytes_over_the_target_or_over_the_max() {
        let viable = |files, bytes| is_viable_by_size(files, bytes, 5, 100, 180);

        assert!(viable(5, 50), "enough files");
        assert!(
            !viable(4, 100),
            "neither enough files nor more than the target"
        );
        assert!(viable(2, 101), "more than the target");
        assert!(!viable(1, 101), "one file, not above the max");
        assert!(!viable(1, 180), "one file at the max");
        assert!(viable(1, 181), "one file above the max");
        assert!(!viable(0, 0));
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

    #[test]
    fn since_last_rewrite_stops_before_the_newest_rewrite() {
        let rewrite = (Operation::Replace, [("deleted-data-files", "2")]);
        let append = (Operation::Append, [("added-data-files", "1")]);
        let mut builder = metadata(false, false).into_builder(None);
        for (id, (operation, summary)) in
            (1..).zip([&append, &rewrite, &append, &rewrite, &append, &append])
        {
            let snapshot = Snapshot::builder()
                .with_snapshot_id(id)
                .with_parent_snapshot_id((id > 1).then(|| id - 1))
                .with_sequence_number(id)
                .with_timestamp_ms(i64::MAX / 2 + id)
                .with_manifest_list(String::new())
                .with_summary(snapshot(operation.clone(), summary).summary().clone())
                .build();
            builder = builder.set_branch_snapshot(snapshot, "main").unwrap();
        }
        let metadata = builder.build().unwrap().metadata;

        let ids: Vec<_> = since_last_rewrite(&metadata)
            .map(|snapshot| snapshot.snapshot_id())
            .collect();

        assert_eq!(ids, [6, 5]);
    }
}
