//! The rules that turn what a scan read into [`Finding`]s. No I/O.

use std::collections::HashMap;

use iceberg::spec::{DataContentType, Snapshot, TableMetadata};
use lakekeeper_maintenance_rules::{
    rewrite_manifests::{MIN_INPUT_MANIFESTS, has_work, manifest_target_count},
    table_properties::property_warnings,
};
use lakekeeper_manifest::manifest_decode::ManifestEntryStats;
use serde_json::json;

use super::{Finding, FindingKind, Severity};

/// Examples a finding lists.
const MAX_EXAMPLES: usize = 5;

/// The totals of a snapshot summary, each with the keys of what a commit adds to and removes from
/// it.
const TOTALS: [[&str; 3]; 6] = [
    ["total-data-files", "added-data-files", "deleted-data-files"],
    [
        "total-delete-files",
        "added-delete-files",
        "removed-delete-files",
    ],
    ["total-records", "added-records", "deleted-records"],
    ["total-files-size", "added-files-size", "removed-files-size"],
    [
        "total-position-deletes",
        "added-position-deletes",
        "removed-position-deletes",
    ],
    [
        "total-equality-deletes",
        "added-equality-deletes",
        "removed-equality-deletes",
    ],
];

/// The [`TOTALS`] of the alive manifest entries, counted as Java's snapshot summary counts them.
/// A total is `None` once an entry lacks its value.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(super) struct ScannedTotals([Option<i64>; 6]);

impl Default for ScannedTotals {
    fn default() -> Self {
        Self([Some(0); 6])
    }
}

impl ScannedTotals {
    /// Count an alive entry whose file has `bytes` bytes.
    pub(super) fn add(&mut self, entry: &ManifestEntryStats<'_>, bytes: i64) {
        let [
            data_files,
            delete_files,
            records,
            files_size,
            position_deletes,
            equality_deletes,
        ] = &mut self.0;
        let (files, entry_records) = match entry.content {
            DataContentType::Data => (data_files, records),
            DataContentType::PositionDeletes => (delete_files, position_deletes),
            DataContentType::EqualityDeletes => (delete_files, equality_deletes),
        };
        add(files, Some(1));
        add(
            entry_records,
            entry.record_count.filter(|count| *count >= 0),
        );
        // Java counts a deletion vector at its blob size, not at its Puffin file's.
        let size = if entry.content == DataContentType::PositionDeletes
            && entry.content_offset.is_some()
        {
            entry.content_size_in_bytes.filter(|size| *size >= 0)
        } else {
            Some(bytes)
        };
        add(files_size, size);
    }

    pub(super) fn merge(&mut self, other: Self) {
        for (total, value) in self.0.iter_mut().zip(other.0) {
            add(total, value);
        }
    }
}

fn add(total: &mut Option<i64>, value: Option<i64>) {
    *total = total
        .zip(value)
        .map(|(total, value)| total.saturating_add(value));
}

fn summary_value(snapshot: &Snapshot, key: &str) -> Option<i64> {
    snapshot
        .summary()
        .additional_properties
        .get(key)
        .and_then(|value| value.parse().ok())
}

/// [`FindingKind::InconsistentSnapshotSummary`] if a total in the current snapshot's summary is
/// missing or differs from the scan's. See [`snapshot_summary_finding`].
pub(super) fn inconsistent_snapshot_summary(
    metadata: &TableMetadata,
    scanned: ScannedTotals,
) -> Option<Finding> {
    let snapshot = metadata.current_snapshot()?;
    let parent = match snapshot.parent_snapshot_id() {
        None => Parent::None,
        Some(id) => metadata
            .snapshot_by_id(id)
            .map_or(Parent::Expired, |parent| Parent::Snapshot(parent)),
    };
    snapshot_summary_finding(snapshot, parent, scanned)
}

/// The parent of a snapshot.
#[derive(Debug, Clone, Copy)]
enum Parent<'a> {
    /// The snapshot is the table's first: its totals build on 0.
    None,
    /// The parent is no longer in the metadata.
    Expired,
    Snapshot(&'a Snapshot),
}

/// The finding for `snapshot`. The evidence names the number of wrong totals, the first [`MAX_EXAMPLES`] in
/// [`TOTALS`] order, the writer, and whether each total equals the parent's plus what the commit
/// added minus what it removed (`null` if the parent expired). A total the scan couldn't count is
/// not compared.
fn snapshot_summary_finding(
    snapshot: &Snapshot,
    parent: Parent<'_>,
    scanned: ScannedTotals,
) -> Option<Finding> {
    let wrong: Vec<_> = TOTALS
        .iter()
        .zip(scanned.0)
        .filter_map(|([total, ..], actual)| {
            let actual = actual?;
            let recorded = summary_value(snapshot, total);
            (recorded != Some(actual))
                .then(|| json!({"key": total, "recorded": recorded, "actual": actual}))
        })
        .collect();
    if wrong.is_empty() {
        return None;
    }
    let before = |total| match parent {
        Parent::None => Some(0),
        Parent::Expired => None,
        Parent::Snapshot(parent) => summary_value(parent, total),
    };
    let commit_adds_up = (!matches!(parent, Parent::Expired)).then(|| {
        TOTALS.iter().all(|[total, added, removed]| {
            let change = |key| summary_value(snapshot, key).unwrap_or(0);
            let expected = before(total)
                .and_then(|before| before.checked_add(change(added)))
                .and_then(|sum| sum.checked_sub(change(removed)));
            expected.is_some() && expected == summary_value(snapshot, total)
        })
    });
    let writer = |key| snapshot.summary().additional_properties.get(key);
    Some(Finding {
        kind: FindingKind::InconsistentSnapshotSummary,
        severity: Severity::Info,
        evidence: json!({
            "snapshot-id": snapshot.snapshot_id(),
            "engine-name": writer("engine-name"),
            "engine-version": writer("engine-version"),
            "commit-adds-up": commit_adds_up,
            "count": wrong.len(),
            "examples": wrong.into_iter().take(MAX_EXAMPLES).collect::<Vec<_>>(),
        }),
        thresholds: json!({}),
    })
}

/// A manifest whose length in the manifest list is missing, not positive, or differs from its
/// bytes.
#[derive(Debug, Clone, PartialEq, Eq)]
pub(super) struct LengthMismatch {
    path: String,
    recorded: Option<i64>,
    actual: u64,
}

impl LengthMismatch {
    /// The mismatch of a manifest, if its `recorded` length is wrong.
    pub(super) fn of(path: &str, recorded: Option<i64>, actual: u64) -> Option<Self> {
        let correct = recorded
            .filter(|recorded| *recorded > 0)
            .is_some_and(|recorded| u64::try_from(recorded) == Ok(actual));
        (!correct).then(|| Self {
            path: path.to_string(),
            recorded,
            actual,
        })
    }
}

/// [`FindingKind::ManifestLengthMismatch`] if any manifest has a wrong length. The evidence names
/// the number of such manifests and the first [`MAX_EXAMPLES`] by path.
pub(super) fn manifest_length_mismatch(mut mismatches: Vec<LengthMismatch>) -> Option<Finding> {
    if mismatches.is_empty() {
        return None;
    }
    mismatches.sort_unstable_by(|a, b| a.path.cmp(&b.path));
    let examples: Vec<_> = mismatches
        .iter()
        .take(MAX_EXAMPLES)
        .map(|mismatch| {
            json!({
                "path": mismatch.path,
                "recorded": mismatch.recorded,
                "actual": mismatch.actual,
            })
        })
        .collect();
    Some(Finding {
        kind: FindingKind::ManifestLengthMismatch,
        severity: Severity::Warning,
        evidence: json!({
            "count": mismatches.len(),
            "examples": examples,
        }),
        thresholds: json!({}),
    })
}

/// [`FindingKind::ManifestFragmentation`] if a manifest rewrite at `target` bytes would pack the
/// `small` manifests (path and bytes) into fewer. The evidence names their number and bytes, the
/// fewest manifests they pack into, and the first [`MAX_EXAMPLES`] by path.
pub(super) fn manifest_fragmentation(
    mut small: Vec<(String, u64)>,
    target: u64,
) -> Option<Finding> {
    let bytes = small
        .iter()
        .fold(0_u64, |sum, (_, bytes)| sum.saturating_add(*bytes));
    let total_len = i64::try_from(bytes).unwrap_or(i64::MAX);
    if !has_work(small.len(), total_len, target, MIN_INPUT_MANIFESTS) {
        return None;
    }
    small.sort_unstable();
    let examples: Vec<_> = small
        .iter()
        .take(MAX_EXAMPLES)
        .map(|(path, bytes)| json!({"path": path, "bytes": bytes}))
        .collect();
    Some(Finding {
        kind: FindingKind::ManifestFragmentation,
        severity: Severity::Info,
        evidence: json!({
            "count": small.len(),
            "bytes": bytes,
            "manifests-after-rewrite": manifest_target_count(total_len, target),
            "examples": examples,
        }),
        thresholds: json!({
            "target-manifest-size-bytes": target,
            "min-manifests": MIN_INPUT_MANIFESTS,
        }),
    })
}

/// Longest property value the evidence repeats, so that a huge value can't push the stored result
/// past its size limit.
const MAX_VALUE_CHARS: usize = 256;

/// [`FindingKind::TablePropertiesNotUnderstood`] if an Iceberg table property that maintenance
/// reads has a value that isn't used as written, see [`property_warnings`]. The
/// evidence names the number of such properties and the first [`MAX_EXAMPLES`]: each key, its
/// value (cut to [`MAX_VALUE_CHARS`]) and what happens instead.
pub(super) fn table_properties_not_understood(
    properties: &HashMap<String, String>,
) -> Option<Finding> {
    let warnings = property_warnings(properties);
    if warnings.is_empty() {
        return None;
    }
    let examples: Vec<_> = warnings
        .iter()
        .take(MAX_EXAMPLES)
        .map(|warning| {
            json!({
                "key": warning.key,
                "value": warning.value.chars().take(MAX_VALUE_CHARS).collect::<String>(),
                "effect": warning.effect,
            })
        })
        .collect();
    Some(Finding {
        kind: FindingKind::TablePropertiesNotUnderstood,
        severity: Severity::Warning,
        evidence: json!({
            "count": warnings.len(),
            "examples": examples,
        }),
        thresholds: json!({}),
    })
}

#[cfg(test)]
mod tests {
    use iceberg::spec::TableProperties;

    use super::*;

    fn properties(key: &str, value: &str) -> HashMap<String, String> {
        HashMap::from([(key.to_string(), value.to_string())])
    }

    #[test]
    fn a_manifest_target_that_is_no_positive_whole_number_is_not_understood() {
        let key = TableProperties::PROPERTY_COMMIT_MANIFEST_TARGET_SIZE_BYTES;

        assert_eq!(
            table_properties_not_understood(&properties(key, "8MB")),
            Some(Finding {
                kind: FindingKind::TablePropertiesNotUnderstood,
                severity: Severity::Warning,
                evidence: json!({
                    "count": 1,
                    "examples": [{
                        "key": key,
                        "value": "8MB",
                        "effect": "not a positive whole number, so the default of 8388608 bytes \
                                   is used",
                    }],
                }),
                thresholds: json!({}),
            })
        );
        for value in ["0", "-1", ""] {
            assert!(
                table_properties_not_understood(&properties(key, value)).is_some(),
                "{value:?}"
            );
        }
        assert_eq!(
            table_properties_not_understood(&properties(key, "1048576")),
            None
        );
        assert_eq!(table_properties_not_understood(&HashMap::new()), None);
        assert_eq!(
            table_properties_not_understood(&properties("other", "8MB")),
            None
        );
    }

    #[test]
    fn a_long_value_not_understood_is_cut_in_the_evidence() {
        let key = TableProperties::PROPERTY_COMMIT_MANIFEST_TARGET_SIZE_BYTES;

        let finding =
            table_properties_not_understood(&properties(key, &"x".repeat(10_000))).unwrap();

        assert_eq!(
            finding.evidence["examples"][0]["value"],
            "x".repeat(MAX_VALUE_CHARS)
        );
    }

    #[test]
    fn the_finding_names_every_property_not_understood_in_order() {
        let keys = [
            TableProperties::PROPERTY_COMMIT_MANIFEST_TARGET_SIZE_BYTES,
            TableProperties::PROPERTY_WRITE_TARGET_FILE_SIZE_BYTES,
            TableProperties::PROPERTY_MAX_SNAPSHOT_AGE_MS,
            TableProperties::PROPERTY_MAX_REF_AGE_MS,
            TableProperties::PROPERTY_MIN_SNAPSHOTS_TO_KEEP,
        ];
        let properties = keys
            .iter()
            .map(|key| ((*key).to_string(), "x".to_string()))
            .collect();

        let finding = table_properties_not_understood(&properties).unwrap();

        assert_eq!(finding.evidence["count"], 5);
        let named: Vec<_> = finding.evidence["examples"]
            .as_array()
            .unwrap()
            .iter()
            .map(|example| example["key"].as_str().unwrap())
            .collect();
        assert_eq!(named, keys);
    }

    #[test]
    fn a_length_equal_to_the_bytes_is_correct() {
        assert_eq!(LengthMismatch::of("m", Some(100), 100), None);
    }

    #[test]
    fn a_different_missing_or_non_positive_length_is_a_mismatch() {
        for recorded in [Some(99), Some(101), None, Some(0), Some(-100)] {
            assert_eq!(
                LengthMismatch::of("m", recorded, 100),
                Some(LengthMismatch {
                    path: "m".to_string(),
                    recorded,
                    actual: 100,
                }),
                "{recorded:?}"
            );
        }
    }

    #[test]
    fn a_zero_length_of_an_empty_file_is_a_mismatch() {
        assert!(LengthMismatch::of("m", Some(0), 0).is_some());
    }

    #[test]
    fn no_mismatch_is_no_finding() {
        assert_eq!(manifest_length_mismatch(Vec::new()), None);
    }

    #[test]
    fn the_finding_counts_every_mismatch_and_names_the_first_five_by_path() {
        let mismatches = (0..7)
            .rev()
            .map(|i| LengthMismatch::of(&format!("m{i}"), Some(10), 20).unwrap())
            .collect();

        let finding = manifest_length_mismatch(mismatches).unwrap();

        assert_eq!(
            finding,
            Finding {
                kind: FindingKind::ManifestLengthMismatch,
                severity: Severity::Warning,
                evidence: json!({
                    "count": 7,
                    "examples": (0..5)
                        .map(|i| json!({"path": format!("m{i}"), "recorded": 10, "actual": 20}))
                        .collect::<Vec<_>>(),
                }),
                thresholds: json!({}),
            }
        );
    }

    #[test]
    fn small_manifests_that_pack_into_fewer_are_a_finding_with_the_first_five_by_path() {
        let small = (0..7).rev().map(|i| (format!("m{i}"), 1000)).collect();

        let finding = manifest_fragmentation(small, 8000).unwrap();

        assert_eq!(
            finding,
            Finding {
                kind: FindingKind::ManifestFragmentation,
                severity: Severity::Info,
                evidence: json!({
                    "count": 7,
                    "bytes": 7000,
                    "manifests-after-rewrite": 1,
                    "examples": (0..5)
                        .map(|i| json!({"path": format!("m{i}"), "bytes": 1000}))
                        .collect::<Vec<_>>(),
                }),
                thresholds: json!({
                    "target-manifest-size-bytes": 8000,
                    "min-manifests": 5,
                }),
            }
        );
    }

    #[test]
    fn too_few_small_manifests_are_no_finding() {
        let small = (0..4).map(|i| (format!("m{i}"), 1000)).collect();

        assert_eq!(manifest_fragmentation(small, 8000), None);
    }

    #[test]
    fn a_missing_length_is_null_in_the_evidence() {
        let finding =
            manifest_length_mismatch(vec![LengthMismatch::of("m", None, 20).unwrap()]).unwrap();

        assert_eq!(
            finding.evidence,
            json!({"count": 1, "examples": [{"path": "m", "recorded": null, "actual": 20}]})
        );
    }

    fn snapshot(id: i64, parent: Option<i64>, summary: &[(&str, &str)]) -> Snapshot {
        Snapshot::builder()
            .with_snapshot_id(id)
            .with_parent_snapshot_id(parent)
            .with_sequence_number(id)
            .with_timestamp_ms(0)
            .with_manifest_list(String::new())
            .with_summary(iceberg::spec::Summary {
                operation: iceberg::spec::Operation::Append,
                additional_properties: summary
                    .iter()
                    .map(|(key, value)| ((*key).to_string(), (*value).to_string()))
                    .collect(),
            })
            .build()
    }

    /// A summary with every total, each `value`, added in one commit.
    fn complete(value: &str) -> Vec<(&'static str, &str)> {
        TOTALS
            .iter()
            .flat_map(|[total, added, _]| [(*total, value), (*added, value)])
            .collect()
    }

    fn entry(content: DataContentType, records: Option<i64>) -> ManifestEntryStats<'static> {
        ManifestEntryStats {
            alive: true,
            status: None,
            content,
            file_path: "f",
            file_size_in_bytes: Some(100),
            record_count: records,
            referenced_data_file: None,
            content_offset: None,
            content_size_in_bytes: None,
        }
    }

    #[test]
    fn the_scan_counts_files_records_and_bytes_as_the_summary_does() {
        let mut totals = ScannedTotals::default();
        totals.add(&entry(DataContentType::Data, Some(10)), 100);
        totals.add(&entry(DataContentType::EqualityDeletes, Some(3)), 100);
        let mut other = ScannedTotals::default();
        other.add(&entry(DataContentType::PositionDeletes, Some(2)), 100);
        other.add(
            &ManifestEntryStats {
                content_offset: Some(4),
                content_size_in_bytes: Some(40),
                ..entry(DataContentType::PositionDeletes, Some(1))
            },
            100,
        );

        totals.merge(other);

        assert_eq!(
            totals,
            ScannedTotals([Some(1), Some(3), Some(10), Some(340), Some(3), Some(3)])
        );
    }

    #[test]
    fn a_missing_value_leaves_its_total_uncounted() {
        let mut totals = ScannedTotals::default();
        totals.add(&entry(DataContentType::Data, None), 100);
        totals.add(
            &ManifestEntryStats {
                content_offset: Some(4),
                ..entry(DataContentType::PositionDeletes, Some(1))
            },
            100,
        );

        assert_eq!(
            totals,
            ScannedTotals([Some(1), Some(1), None, None, Some(1), Some(0)])
        );
    }

    #[test]
    fn totals_equal_to_the_scan_are_no_finding() {
        let current = snapshot(1, None, &complete("7"));

        assert_eq!(
            snapshot_summary_finding(&current, Parent::None, ScannedTotals([Some(7); 6])),
            None
        );
    }

    #[test]
    fn a_total_the_scan_could_not_count_is_not_compared() {
        let current = snapshot(1, None, &complete("7"));
        let mut scanned = ScannedTotals([Some(7); 6]);
        scanned.0[2] = None;

        assert_eq!(
            snapshot_summary_finding(&current, Parent::None, scanned),
            None
        );
    }

    #[test]
    fn missing_totals_are_a_finding_with_the_writer() {
        let current = snapshot(
            1,
            None,
            &[("engine-name", "duckdb"), ("engine-version", "1.4.5")],
        );

        let finding = snapshot_summary_finding(&current, Parent::None, ScannedTotals([Some(7); 6]));

        assert_eq!(
            finding,
            Some(Finding {
                kind: FindingKind::InconsistentSnapshotSummary,
                severity: Severity::Info,
                evidence: json!({
                    "snapshot-id": 1,
                    "engine-name": "duckdb",
                    "engine-version": "1.4.5",
                    "commit-adds-up": false,
                    "count": 6,
                    "examples": TOTALS[..5]
                        .iter()
                        .map(|[key, ..]| json!({"key": key, "recorded": null, "actual": 7}))
                        .collect::<Vec<_>>(),
                }),
                thresholds: json!({}),
            })
        );
    }

    /// A parent with a wrong total leaves the child off by the same amount, though its commit
    /// adds up.
    #[test]
    fn a_total_off_since_an_earlier_commit_is_a_finding_whose_commit_adds_up() {
        let parent = snapshot(1, None, &complete("6"));
        let mut summary = complete("7");
        for (key, value) in &mut summary {
            if key.starts_with("added-") {
                *value = "1";
            }
        }
        let current = snapshot(2, Some(1), &summary);
        let mut scanned = ScannedTotals([Some(7); 6]);
        scanned.0[2] = Some(8);

        let finding =
            snapshot_summary_finding(&current, Parent::Snapshot(&parent), scanned).unwrap();

        assert_eq!(
            finding.evidence,
            json!({
                "snapshot-id": 2,
                "engine-name": null,
                "engine-version": null,
                "commit-adds-up": true,
                "count": 1,
                "examples": [{"key": "total-records", "recorded": 7, "actual": 8}],
            })
        );
    }

    #[test]
    fn a_commit_that_counts_only_itself_does_not_add_up() {
        let parent = snapshot(1, None, &complete("6"));
        let current = snapshot(2, Some(1), &complete("1"));

        let finding = snapshot_summary_finding(
            &current,
            Parent::Snapshot(&parent),
            ScannedTotals([Some(7); 6]),
        )
        .unwrap();

        assert_eq!(finding.evidence["commit-adds-up"], json!(false));
    }

    #[test]
    fn an_expired_parent_leaves_the_commit_unchecked() {
        let current = snapshot(2, Some(1), &complete("1"));

        let finding =
            snapshot_summary_finding(&current, Parent::Expired, ScannedTotals([Some(7); 6]))
                .unwrap();

        assert_eq!(finding.evidence["commit-adds-up"], json!(null));
    }
}
