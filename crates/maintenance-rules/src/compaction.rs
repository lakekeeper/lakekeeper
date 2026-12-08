//! Which commits compaction looks at: those since the last rewrite.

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

#[cfg(test)]
mod tests {
    use iceberg::spec::{Operation, Snapshot, Summary};

    use super::*;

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
