//! The rules that turn what an evaluation read into [`Finding`]s. No I/O.

use std::collections::{BTreeSet, HashMap};

use iceberg::spec::{DataContentType, Snapshot, Struct, TableMetadata};
use lakekeeper_maintenance_rules::{
    DEFAULT_MIN_INPUT_FILES, DELETE_FILE_THRESHOLD, MAX_SORTED_SINGLE_FILE_BYTES,
    compaction::{
        adds_delete_files, default_max_file_size_bytes, default_min_file_size_bytes,
        is_rewrite_candidate, is_viable_by_size, since_last_rewrite,
    },
    expire_snapshots::{
        RetentionPolicy, is_expire_snapshots_enabled, is_gc_enabled, keeps_paimon_snapshot,
        snapshots_to_retain,
    },
    rewrite_manifests::{MIN_INPUT_MANIFESTS, has_work, manifest_target_count},
    table_properties::{property_warnings, table_min_snapshots_to_expire},
    targets::TableHealthTargets,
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
pub(super) struct CountedTotals([Option<i64>; 6]);

impl Default for CountedTotals {
    fn default() -> Self {
        Self([Some(0); 6])
    }
}

impl CountedTotals {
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
/// missing or differs from the total the evaluation counted. See [`snapshot_summary_finding`].
pub(super) fn inconsistent_snapshot_summary(
    metadata: &TableMetadata,
    counted: CountedTotals,
) -> Option<Finding> {
    let snapshot = metadata.current_snapshot()?;
    let parent = match snapshot.parent_snapshot_id() {
        None => Parent::None,
        Some(id) => metadata
            .snapshot_by_id(id)
            .map_or(Parent::Expired, |parent| Parent::Snapshot(parent)),
    };
    snapshot_summary_finding(snapshot, parent, counted)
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
/// [`TOTALS`] order, the writer (cut to [`MAX_VALUE_CHARS`]), and whether each total equals the
/// parent's plus what the commit added minus what it removed (`null` if the parent expired). A
/// total the evaluation couldn't count is not compared.
fn snapshot_summary_finding(
    snapshot: &Snapshot,
    parent: Parent<'_>,
    counted: CountedTotals,
) -> Option<Finding> {
    let wrong: Vec<_> = TOTALS
        .iter()
        .zip(counted.0)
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
    let writer = |key| {
        let value = snapshot.summary().additional_properties.get(key)?;
        Some(value.chars().take(MAX_VALUE_CHARS).collect::<String>())
    };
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

/// [`FindingKind::TablePropertiesNotUnderstood`] if a table property has a value that isn't
/// used as written, see [`property_warnings`]. The evidence names the number of such properties
/// and the first [`MAX_EXAMPLES`]: each key, its value (cut to [`MAX_VALUE_CHARS`]) and what
/// happens instead.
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

/// [`FindingKind::SnapshotsPastRetention`] if snapshot expiry would remove snapshots or refs at
/// `now_ms`, under the table's retention properties and then `targets`. None for a table that
/// expiry refuses: `gc.enabled` or the Lakekeeper expire switch off, a snapshot written by Paimon,
/// or a retention value that isn't used as written (see [`table_properties_not_understood`]).
///
/// The evidence names the number of such snapshots and the oldest [`MAX_EXAMPLES`], and the
/// number of such refs and the first [`MAX_EXAMPLES`] by name. A `warning` from the number of
/// snapshots on at which an expiry is due.
pub(super) fn snapshots_past_retention(
    metadata: &TableMetadata,
    targets: &TableHealthTargets,
    now_ms: i64,
) -> Option<Finding> {
    let properties = metadata.properties();
    if !is_gc_enabled(properties)
        || is_expire_snapshots_enabled(properties) == Some(false)
        || keeps_paimon_snapshot(metadata)
    {
        return None;
    }
    let policy = RetentionPolicy::resolve(properties, &targets.retention)
        .ok()
        .filter(|policy| policy.min_snapshots_to_keep >= 1)?;
    let (retained_refs, retained) = snapshots_to_retain(metadata, &policy, now_ms);
    let mut snapshots: Vec<_> = metadata
        .snapshots()
        .filter(|snapshot| !retained.contains(&snapshot.snapshot_id()))
        .collect();
    let mut refs: Vec<_> = metadata
        .refs()
        .keys()
        .filter(|name| !retained_refs.contains_key(*name))
        .collect();
    if snapshots.is_empty() && refs.is_empty() {
        return None;
    }
    snapshots.sort_unstable_by_key(|snapshot| (snapshot.timestamp_ms(), snapshot.snapshot_id()));
    refs.sort_unstable();
    let warning_count = table_min_snapshots_to_expire(properties, &mut Vec::new())
        .unwrap_or(targets.min_snapshots_to_expire);
    let severity = if snapshots.len() >= warning_count as usize {
        Severity::Warning
    } else {
        Severity::Info
    };
    Some(Finding {
        kind: FindingKind::SnapshotsPastRetention,
        severity,
        evidence: json!({
            "count": snapshots.len(),
            "examples": snapshots
                .iter()
                .take(MAX_EXAMPLES)
                .map(|s| json!({"snapshot-id": s.snapshot_id(), "timestamp-ms": s.timestamp_ms()}))
                .collect::<Vec<_>>(),
            "ref-count": refs.len(),
            // A ref name can be long; cut it like a property value.
            "ref-examples": refs
                .iter()
                .take(MAX_EXAMPLES)
                .map(|name| name.chars().take(MAX_VALUE_CHARS).collect::<String>())
                .collect::<Vec<_>>(),
        }),
        thresholds: json!({
            "max-snapshot-age-ms": policy.max_snapshot_age_ms,
            "max-ref-age-ms": policy.max_ref_age_ms,
            "min-snapshots-to-keep": policy.min_snapshots_to_keep,
            "warning-count": warning_count,
        }),
    })
}

/// The alive equality-delete files of the current snapshot.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(super) struct EqualityDeleteFiles {
    count: u64,
    /// `None` once a file lacks its record count.
    records: Option<i64>,
    bytes: i64,
}

impl Default for EqualityDeleteFiles {
    fn default() -> Self {
        Self {
            count: 0,
            records: Some(0),
            bytes: 0,
        }
    }
}

impl EqualityDeleteFiles {
    /// Count an alive equality-delete entry whose file has `bytes` bytes.
    pub(super) fn add(&mut self, entry: &ManifestEntryStats<'_>, bytes: i64) {
        self.count += 1;
        add(
            &mut self.records,
            entry.record_count.filter(|count| *count >= 0),
        );
        self.bytes = self.bytes.saturating_add(bytes);
    }

    pub(super) fn merge(&mut self, other: Self) {
        self.count += other.count;
        add(&mut self.records, other.records);
        self.bytes = self.bytes.saturating_add(other.bytes);
    }
}

/// [`FindingKind::EqualityDeletes`] if the current snapshot has live equality-delete `files`.
/// The evidence names their number, records and bytes, and the commits since the last rewrite that added delete files other than deletion vectors
/// ([`adds_delete_files`]). A `warning` from [`DELETE_FILE_THRESHOLD`] such commits on, the
/// delete-commit trigger of compaction: a data file collects about one delete file per commit,
/// and compaction rewrites a file with that many.
pub(super) fn equality_deletes(
    metadata: &TableMetadata,
    files: &EqualityDeleteFiles,
) -> Option<Finding> {
    if files.count == 0 {
        return None;
    }
    let commits = since_last_rewrite(metadata)
        .filter(|snapshot| adds_delete_files(snapshot))
        .count();
    let severity = if commits >= DELETE_FILE_THRESHOLD as usize {
        Severity::Warning
    } else {
        Severity::Info
    };
    Some(Finding {
        kind: FindingKind::EqualityDeletes,
        severity,
        evidence: json!({
            "count": files.count,
            "records": files.records,
            "bytes": files.bytes,
            "delete-commits": commits,
        }),
        thresholds: json!({"delete-file-threshold": DELETE_FILE_THRESHOLD}),
    })
}

/// The sizes by which compaction selects data files, at a target size.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(super) struct FileSizes {
    target: u64,
    min: u64,
    max: u64,
}

impl FileSizes {
    /// The default min and max file sizes of `target`.
    pub(super) fn of(target: u64) -> Self {
        Self {
            target,
            min: default_min_file_size_bytes(target),
            max: default_max_file_size_bytes(target),
        }
    }

    /// Whether compaction selects a file of `bytes` for its size ([`is_rewrite_candidate`]).
    pub(super) fn is_candidate(self, bytes: i64) -> bool {
        u64::try_from(bytes).is_ok_and(|bytes| is_rewrite_candidate(bytes, self.min, self.max))
    }

    /// Whether compaction rewrites a rewrite group of `files` candidates of `bytes` in total
    /// ([`is_viable_by_size`]).
    fn is_viable(self, files: u64, bytes: i64) -> bool {
        is_viable_by_size(
            files,
            u64::try_from(bytes).unwrap_or(0),
            DEFAULT_MIN_INPUT_FILES,
            self.target,
            self.max,
        )
    }

    fn thresholds(self) -> serde_json::Value {
        json!({
            "target-file-size-bytes": self.target,
            "min-file-size-bytes": self.min,
            "max-file-size-bytes": self.max,
            "min-files": DEFAULT_MIN_INPUT_FILES,
        })
    }
}

/// The candidate data files of the current snapshot ([`FileSizes::is_candidate`]) in the one
/// rewrite group of the files that compaction re-partitions
/// ([`lakekeeper_maintenance_rules::compaction::Grouping::Repartition`]).
#[derive(Debug, Default, Clone, PartialEq, Eq)]
pub(super) struct FilesToRepartition {
    count: u64,
    bytes: i64,
    spec_ids: BTreeSet<i32>,
}

impl FilesToRepartition {
    /// Count a candidate of `bytes` and of `spec_id`, unless it is above
    /// [`MAX_SORTED_SINGLE_FILE_BYTES`]: compaction sorts every file it re-partitions, so it
    /// skips such a file.
    pub(super) fn add(&mut self, bytes: i64, spec_id: Option<i32>) {
        if u64::try_from(bytes).is_ok_and(|bytes| bytes > MAX_SORTED_SINGLE_FILE_BYTES) {
            return;
        }
        self.count += 1;
        self.bytes = self.bytes.saturating_add(bytes);
        self.spec_ids.extend(spec_id);
    }

    pub(super) fn merge(&mut self, other: Self) {
        self.count += other.count;
        self.bytes = self.bytes.saturating_add(other.bytes);
        self.spec_ids.extend(other.spec_ids);
    }
}

/// [`FindingKind::FilesToRepartition`] if compaction rewrites the rewrite group of `files` at
/// `sizes`. The evidence names their number, bytes and spec ids.
pub(super) fn files_to_repartition(
    files: &FilesToRepartition,
    sizes: FileSizes,
) -> Option<Finding> {
    if !sizes.is_viable(files.count, files.bytes) {
        return None;
    }
    let mut thresholds = sizes.thresholds();
    thresholds["max-sorted-file-size-bytes"] = json!(MAX_SORTED_SINGLE_FILE_BYTES);
    Some(Finding {
        kind: FindingKind::FilesToRepartition,
        severity: Severity::Info,
        evidence: json!({
            "count": files.count,
            "bytes": files.bytes,
            "spec-ids": files.spec_ids,
        }),
        thresholds,
    })
}

/// The candidate data files of the current snapshot ([`FileSizes::is_candidate`]) in the rewrite
/// groups of [`lakekeeper_maintenance_rules::compaction::Grouping::ByPartition`] and `Single`:
/// their number and bytes by partition value.
#[derive(Debug, Default, Clone, PartialEq, Eq)]
pub(super) struct FilesToCompact(HashMap<Struct, (u64, i64)>);

impl FilesToCompact {
    /// Count a candidate of `bytes` in the rewrite group of `partition`.
    pub(super) fn add(&mut self, partition: &Struct, bytes: i64) {
        // Clones the partition value only for the first file of a group.
        if !self.0.contains_key(partition) {
            self.0.insert(partition.clone(), (0, 0));
        }
        if let Some((files, total)) = self.0.get_mut(partition) {
            *files += 1;
            *total = total.saturating_add(bytes);
        }
    }

    pub(super) fn merge(&mut self, other: Self) {
        for (partition, (files, bytes)) in other.0 {
            let (total_files, total_bytes) = self.0.entry(partition).or_default();
            *total_files += files;
            *total_bytes = total_bytes.saturating_add(bytes);
        }
    }
}

/// [`FindingKind::FilesToCompact`] if compaction rewrites at least one rewrite group of `files`
/// at `sizes`. The evidence names the number of such groups, their files and bytes, and the files
/// and bytes of the [`MAX_EXAMPLES`] with the most bytes. It leaves out partition values: they
/// are table data, and health needs only `describe`.
pub(super) fn files_to_compact(files: &FilesToCompact, sizes: FileSizes) -> Option<Finding> {
    let mut groups: Vec<_> = files
        .0
        .values()
        .filter(|(count, bytes)| sizes.is_viable(*count, *bytes))
        .map(|(count, bytes)| (*bytes, *count))
        .collect();
    if groups.is_empty() {
        return None;
    }
    let files_count: u64 = groups.iter().map(|(_, count)| count).sum();
    let bytes = groups
        .iter()
        .fold(0_i64, |sum, (bytes, _)| sum.saturating_add(*bytes));
    groups.sort_unstable_by(|a, b| b.cmp(a));
    Some(Finding {
        kind: FindingKind::FilesToCompact,
        severity: Severity::Info,
        evidence: json!({
            "groups": groups.len(),
            "files": files_count,
            "bytes": bytes,
            "examples": groups
                .into_iter()
                .take(MAX_EXAMPLES)
                .map(|(bytes, count)| json!({"files": count, "bytes": bytes}))
                .collect::<Vec<_>>(),
        }),
        thresholds: sizes.thresholds(),
    })
}

#[cfg(test)]
mod tests {
    use iceberg::spec::{Literal, TableProperties};
    use lakekeeper_maintenance_rules::targets::TableHealthTargetOverrides;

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
                        "effect": "not a positive whole number; the warehouse default is used",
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
        assert_eq!(
            LengthMismatch::of("m", Some(0), 0),
            Some(LengthMismatch {
                path: "m".to_string(),
                recorded: Some(0),
                actual: 0,
            })
        );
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
            partition: None,
        }
    }

    #[test]
    fn the_evaluation_counts_files_records_and_bytes_as_the_summary_does() {
        let mut totals = CountedTotals::default();
        totals.add(&entry(DataContentType::Data, Some(10)), 100);
        totals.add(&entry(DataContentType::EqualityDeletes, Some(3)), 100);
        let mut other = CountedTotals::default();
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
            CountedTotals([Some(1), Some(3), Some(10), Some(340), Some(3), Some(3)])
        );
    }

    #[test]
    fn a_missing_value_leaves_its_total_uncounted() {
        let mut totals = CountedTotals::default();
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
            CountedTotals([Some(1), Some(1), None, None, Some(1), Some(0)])
        );
    }

    #[test]
    fn totals_equal_to_the_counted_ones_are_no_finding() {
        let current = snapshot(1, None, &complete("7"));

        assert_eq!(
            snapshot_summary_finding(&current, Parent::None, CountedTotals([Some(7); 6])),
            None
        );
    }

    #[test]
    fn a_total_the_evaluation_could_not_count_is_not_compared() {
        let current = snapshot(1, None, &complete("7"));
        let mut counted = CountedTotals([Some(7); 6]);
        counted.0[2] = None;

        assert_eq!(
            snapshot_summary_finding(&current, Parent::None, counted),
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

        let finding = snapshot_summary_finding(&current, Parent::None, CountedTotals([Some(7); 6]));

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

    #[test]
    fn the_writer_is_cut_in_the_evidence() {
        let name = "x".repeat(MAX_VALUE_CHARS + 1);
        let current = snapshot(
            1,
            None,
            &[("engine-name", &name), ("engine-version", "1.4.5")],
        );

        let finding =
            snapshot_summary_finding(&current, Parent::None, CountedTotals([Some(7); 6])).unwrap();

        assert_eq!(
            finding.evidence["engine-name"],
            json!("x".repeat(MAX_VALUE_CHARS))
        );
        assert_eq!(finding.evidence["engine-version"], json!("1.4.5"));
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
        let mut counted = CountedTotals([Some(7); 6]);
        counted.0[2] = Some(8);

        let finding =
            snapshot_summary_finding(&current, Parent::Snapshot(&parent), counted).unwrap();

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
            CountedTotals([Some(7); 6]),
        )
        .unwrap();

        assert_eq!(finding.evidence["commit-adds-up"], json!(false));
    }

    #[test]
    fn an_expired_parent_leaves_the_commit_unchecked() {
        let current = snapshot(2, Some(1), &complete("1"));

        let finding =
            snapshot_summary_finding(&current, Parent::Expired, CountedTotals([Some(7); 6]))
                .unwrap();

        assert_eq!(finding.evidence["commit-adds-up"], json!(null));
    }

    const NOW_MS: i64 = 1_700_000_000_000;
    const DAY_MS: i64 = 86_400_000;

    /// A table with a snapshot per `(id, parent, age in ms)`, `main` on the first one, and `refs`
    /// as JSON. Built from JSON: the metadata builder refuses snapshots older than the table.
    fn retention_metadata(
        properties: &[(&str, &str)],
        snapshots: &[(i64, Option<i64>, i64)],
        refs: serde_json::Value,
    ) -> TableMetadata {
        let mut refs = refs;
        refs["main"] = json!({"snapshot-id": snapshots[0].0, "type": "branch"});
        serde_json::from_value(json!({
            "format-version": 2,
            "table-uuid": "fb072c92-a02b-11e9-ae9c-1bb7bc9eca94",
            "location": "memory://t",
            "last-sequence-number": snapshots.iter().map(|(id, ..)| *id).max(),
            "last-updated-ms": NOW_MS,
            "last-column-id": 0,
            "current-schema-id": 0,
            "schemas": [{"type": "struct", "schema-id": 0, "fields": []}],
            "default-spec-id": 0,
            "partition-specs": [{"spec-id": 0, "fields": []}],
            "last-partition-id": 999,
            "default-sort-order-id": 0,
            "sort-orders": [{"order-id": 0, "fields": []}],
            "properties": properties.iter().copied().collect::<HashMap<_, _>>(),
            "current-snapshot-id": snapshots[0].0,
            "snapshots": snapshots.iter().map(|(id, parent, age)| json!({
                "snapshot-id": id,
                "parent-snapshot-id": parent,
                "sequence-number": id,
                "timestamp-ms": NOW_MS - age,
                "manifest-list": format!("memory://t/snap-{id}.avro"),
                "summary": {"operation": "append"},
                "schema-id": 0,
            })).collect::<Vec<_>>(),
            "refs": refs,
        }))
        .unwrap()
    }

    /// `main` at 3, one hour old; its ancestors 2 and 1 are six and seven days old.
    const CHAIN: [(i64, Option<i64>, i64); 3] = [
        (3, Some(2), DAY_MS / 24),
        (2, Some(1), 6 * DAY_MS),
        (1, None, 7 * DAY_MS),
    ];

    #[test]
    fn snapshots_older_than_the_retention_are_a_finding_oldest_first() {
        let metadata = retention_metadata(&[], &CHAIN, json!({}));

        assert_eq!(
            snapshots_past_retention(&metadata, &TableHealthTargets::default(), NOW_MS),
            Some(Finding {
                kind: FindingKind::SnapshotsPastRetention,
                severity: Severity::Info,
                evidence: json!({
                    "count": 2,
                    "examples": [
                        {"snapshot-id": 1, "timestamp-ms": NOW_MS - 7 * DAY_MS},
                        {"snapshot-id": 2, "timestamp-ms": NOW_MS - 6 * DAY_MS},
                    ],
                    "ref-count": 0,
                    "ref-examples": [],
                }),
                thresholds: json!({
                    "max-snapshot-age-ms": 5 * DAY_MS,
                    "max-ref-age-ms": i64::MAX,
                    "min-snapshots-to-keep": 1,
                    "warning-count": 20,
                }),
            })
        );
    }

    #[test]
    fn a_ref_past_its_max_age_is_a_finding_and_a_ref_keeps_its_snapshot() {
        let metadata = retention_metadata(
            &[],
            &CHAIN,
            json!({
                "old": {"snapshot-id": 1, "type": "tag", "max-ref-age-ms": DAY_MS},
                "kept": {"snapshot-id": 2, "type": "tag"},
            }),
        );

        let finding =
            snapshots_past_retention(&metadata, &TableHealthTargets::default(), NOW_MS).unwrap();

        assert_eq!(
            finding.evidence,
            json!({
                "count": 1,
                "examples": [{"snapshot-id": 1, "timestamp-ms": NOW_MS - 7 * DAY_MS}],
                "ref-count": 1,
                "ref-examples": ["old"],
            })
        );
    }

    #[test]
    fn table_properties_set_the_retention() {
        let metadata = retention_metadata(
            &[
                (TableProperties::PROPERTY_MAX_SNAPSHOT_AGE_MS, "604800001"),
                (TableProperties::PROPERTY_MIN_SNAPSHOTS_TO_KEEP, "2"),
            ],
            &CHAIN,
            json!({}),
        );

        assert_eq!(
            snapshots_past_retention(&metadata, &TableHealthTargets::default(), NOW_MS),
            None
        );
    }

    /// A table value below a day is raised to a day, unless the table's switch allows it.
    #[test]
    fn the_floor_keeps_snapshots_younger_than_a_day() {
        let chain = [(2, Some(1), 1), (1, None, DAY_MS / 2)];
        let short = (TableProperties::PROPERTY_MAX_SNAPSHOT_AGE_MS, "1");

        let raised = retention_metadata(&[short], &chain, json!({}));
        assert_eq!(
            snapshots_past_retention(&raised, &TableHealthTargets::default(), NOW_MS),
            None
        );

        let switch = ("lakekeeper.history.expire.disable-min-age-check", "true");
        let allowed = retention_metadata(&[short, switch], &chain, json!({}));
        let finding =
            snapshots_past_retention(&allowed, &TableHealthTargets::default(), NOW_MS).unwrap();
        assert_eq!(finding.evidence["count"], 1);
        assert_eq!(finding.thresholds["max-snapshot-age-ms"], 1);
    }

    #[test]
    fn nothing_past_retention_is_no_finding() {
        let metadata = retention_metadata(&[], &CHAIN, json!({}));

        assert_eq!(
            snapshots_past_retention(
                &metadata,
                &TableHealthTargets::default(),
                NOW_MS - 6 * DAY_MS
            ),
            None
        );
        assert_eq!(
            snapshots_past_retention(
                &retention_metadata(&[], &CHAIN[..1], json!({})),
                &TableHealthTargets::default(),
                NOW_MS
            ),
            None
        );
    }

    #[test]
    fn a_table_that_expiry_refuses_is_no_finding() {
        for properties in [
            [(TableProperties::PROPERTY_GC_ENABLED, "false")],
            [("lakekeeper.history.expire.enabled", "false")],
            [(TableProperties::PROPERTY_MAX_SNAPSHOT_AGE_MS, "5d")],
            [(TableProperties::PROPERTY_MIN_SNAPSHOTS_TO_KEEP, "0")],
        ] {
            let metadata = retention_metadata(&properties, &CHAIN, json!({}));
            assert_eq!(
                snapshots_past_retention(&metadata, &TableHealthTargets::default(), NOW_MS),
                None,
                "{properties:?}"
            );
        }
    }

    #[test]
    fn a_snapshot_written_by_paimon_is_no_finding() {
        let mut metadata =
            serde_json::to_value(retention_metadata(&[], &CHAIN, json!({}))).unwrap();
        metadata["snapshots"][2]["summary"]["paimon-commit-identity"] = json!("1");
        let metadata: TableMetadata = serde_json::from_value(metadata).unwrap();

        assert_eq!(
            snapshots_past_retention(&metadata, &TableHealthTargets::default(), NOW_MS),
            None
        );
    }

    #[test]
    fn twenty_snapshots_past_retention_are_a_warning() {
        let chain = |old: i64| {
            let mut chain = vec![(old + 1, Some(old), 0)];
            chain.extend(
                (1..=old)
                    .rev()
                    .map(|id| (id, (id > 1).then(|| id - 1), 6 * DAY_MS)),
            );
            chain
        };

        let severity = |old| {
            snapshots_past_retention(
                &retention_metadata(&[], &chain(old), json!({})),
                &TableHealthTargets::default(),
                NOW_MS,
            )
            .unwrap()
            .severity
        };

        assert_eq!(severity(19), Severity::Info);
        assert_eq!(severity(20), Severity::Warning);
    }

    #[test]
    fn warehouse_targets_set_the_retention_of_a_table_without_properties() {
        let metadata = retention_metadata(
            &[],
            &CHAIN,
            json!({"tag": {"snapshot-id": 1, "type": "tag"}}),
        );
        let finding = |targets: TableHealthTargetOverrides| {
            snapshots_past_retention(&metadata, &targets.into(), NOW_MS)
        };
        let none = TableHealthTargetOverrides::default();

        // Snapshot 1 is kept by its tag, snapshot 2 is six days old.
        let default = finding(none).unwrap();
        assert_eq!(default.evidence["count"], 1);
        assert_eq!(default.evidence["ref-count"], 0);

        assert_eq!(
            finding(TableHealthTargetOverrides {
                max_snapshot_age_ms: Some(30 * DAY_MS),
                ..none
            }),
            None
        );
        assert_eq!(
            finding(TableHealthTargetOverrides {
                min_snapshots_to_keep: Some(2),
                ..none
            }),
            None
        );
        assert_eq!(
            finding(TableHealthTargetOverrides {
                max_ref_age_ms: Some(2 * DAY_MS),
                ..none
            }),
            Some(Finding {
                kind: FindingKind::SnapshotsPastRetention,
                severity: Severity::Info,
                evidence: json!({
                    "count": 2,
                    "examples": [
                        {"snapshot-id": 1, "timestamp-ms": NOW_MS - 7 * DAY_MS},
                        {"snapshot-id": 2, "timestamp-ms": NOW_MS - 6 * DAY_MS},
                    ],
                    "ref-count": 1,
                    "ref-examples": ["tag"],
                }),
                thresholds: json!({
                    "max-snapshot-age-ms": 5 * DAY_MS,
                    "max-ref-age-ms": 2 * DAY_MS,
                    "min-snapshots-to-keep": 1,
                    "warning-count": 20,
                }),
            })
        );
    }

    #[test]
    fn retention_properties_win_over_warehouse_targets() {
        let targets = TableHealthTargetOverrides {
            max_snapshot_age_ms: Some(30 * DAY_MS),
            min_snapshots_to_keep: Some(3),
            max_ref_age_ms: Some(30 * DAY_MS),
            min_snapshots_to_expire: Some(5),
            ..TableHealthTargetOverrides::default()
        }
        .into();
        let metadata = retention_metadata(
            &[
                (TableProperties::PROPERTY_MAX_SNAPSHOT_AGE_MS, "172800000"),
                (TableProperties::PROPERTY_MIN_SNAPSHOTS_TO_KEEP, "1"),
                (TableProperties::PROPERTY_MAX_REF_AGE_MS, "259200000"),
                ("lakekeeper.history.expire.min-snapshots-to-expire", "2"),
            ],
            &CHAIN,
            json!({}),
        );

        let finding = snapshots_past_retention(&metadata, &targets, NOW_MS).unwrap();

        assert_eq!(finding.severity, Severity::Warning);
        assert_eq!(
            finding.thresholds,
            json!({
                "max-snapshot-age-ms": 2 * DAY_MS,
                "max-ref-age-ms": 3 * DAY_MS,
                "min-snapshots-to-keep": 1,
                "warning-count": 2,
            })
        );
    }

    /// Two snapshots are past retention. The table property wins over the warehouse's number, and
    /// a property that is no whole number is ignored.
    #[test]
    fn min_snapshots_to_expire_sets_the_warning_boundary() {
        let result = |property: Option<&str>, warehouse| {
            let properties: Vec<_> = property
                .map(|value| ("lakekeeper.history.expire.min-snapshots-to-expire", value))
                .into_iter()
                .collect();
            let targets = TableHealthTargetOverrides {
                min_snapshots_to_expire: warehouse,
                ..TableHealthTargetOverrides::default()
            }
            .into();
            let finding = snapshots_past_retention(
                &retention_metadata(&properties, &CHAIN, json!({})),
                &targets,
                NOW_MS,
            )
            .unwrap();
            (
                finding.severity,
                finding.thresholds["warning-count"].clone(),
            )
        };

        assert_eq!(result(None, Some(2)), (Severity::Warning, json!(2)));
        assert_eq!(result(None, Some(3)), (Severity::Info, json!(3)));
        assert_eq!(result(Some("2"), Some(3)), (Severity::Warning, json!(2)));
        assert_eq!(result(Some("3"), Some(2)), (Severity::Info, json!(3)));
        assert_eq!(result(Some("0"), None), (Severity::Warning, json!(0)));
        assert_eq!(result(Some("x"), Some(2)), (Severity::Warning, json!(2)));
        assert_eq!(result(Some("x"), None), (Severity::Info, json!(20)));
    }

    /// A snapshot's id, parent, operation and summary.
    type Commit<'a> = (i64, Option<i64>, &'a str, &'a [(&'a str, &'a str)]);

    /// A table whose `main` is the first of `commits`.
    fn commits_metadata(commits: &[Commit<'_>]) -> TableMetadata {
        serde_json::from_value(json!({
            "format-version": 2,
            "table-uuid": "fb072c92-a02b-11e9-ae9c-1bb7bc9eca94",
            "location": "memory://t",
            "last-sequence-number": commits.iter().map(|(id, ..)| *id).max(),
            "last-updated-ms": NOW_MS,
            "last-column-id": 0,
            "current-schema-id": 0,
            "schemas": [{"type": "struct", "schema-id": 0, "fields": []}],
            "default-spec-id": 0,
            "partition-specs": [{"spec-id": 0, "fields": []}],
            "last-partition-id": 999,
            "default-sort-order-id": 0,
            "sort-orders": [{"order-id": 0, "fields": []}],
            "current-snapshot-id": commits[0].0,
            "snapshots": commits.iter().map(|(id, parent, operation, summary)| {
                let mut summary: serde_json::Map<_, _> = summary
                    .iter()
                    .map(|(key, value)| ((*key).to_string(), json!(value)))
                    .collect();
                summary.insert("operation".to_string(), json!(operation));
                json!({
                    "snapshot-id": id,
                    "parent-snapshot-id": parent,
                    "sequence-number": id,
                    "timestamp-ms": NOW_MS,
                    "manifest-list": format!("memory://t/snap-{id}.avro"),
                    "summary": summary,
                    "schema-id": 0,
                })
            }).collect::<Vec<_>>(),
            "refs": {"main": {"snapshot-id": commits[0].0, "type": "branch"}},
        }))
        .unwrap()
    }

    const ADDS_DELETES: &[(&str, &str)] = &[("added-delete-files", "1")];

    fn equality_delete_files(paths: &[&str]) -> EqualityDeleteFiles {
        let mut files = EqualityDeleteFiles::default();
        for path in paths {
            files.add(
                &ManifestEntryStats {
                    file_path: path,
                    ..entry(DataContentType::EqualityDeletes, Some(10))
                },
                100,
            );
        }
        files
    }

    #[test]
    fn no_equality_delete_files_are_no_finding() {
        let metadata = commits_metadata(&[(1, None, "append", ADDS_DELETES)]);

        assert_eq!(
            equality_deletes(&metadata, &EqualityDeleteFiles::default()),
            None
        );
    }

    /// Only 6 counts: the `replace` 5 doesn't, 3 added only a deletion vector, and 2 is before
    /// the rewrite 4.
    #[test]
    fn equality_delete_files_are_a_finding_with_the_commits_since_the_last_rewrite() {
        let metadata = commits_metadata(&[
            (6, Some(5), "overwrite", ADDS_DELETES),
            (5, Some(4), "replace", ADDS_DELETES),
            (4, Some(3), "replace", &[("deleted-data-files", "3")]),
            (
                3,
                Some(2),
                "delete",
                &[("added-delete-files", "1"), ("added-dvs", "1")],
            ),
            (2, None, "append", ADDS_DELETES),
        ]);

        assert_eq!(
            equality_deletes(&metadata, &equality_delete_files(&["b", "a"])),
            Some(Finding {
                kind: FindingKind::EqualityDeletes,
                severity: Severity::Info,
                evidence: json!({
                    "count": 2,
                    "records": 20,
                    "bytes": 200,
                    "delete-commits": 1,
                }),
                thresholds: json!({"delete-file-threshold": 3}),
            })
        );
    }

    #[test]
    fn three_delete_commits_since_the_last_rewrite_are_a_warning() {
        let metadata = commits_metadata(&[
            (4, Some(3), "append", ADDS_DELETES),
            (3, Some(2), "overwrite", ADDS_DELETES),
            (2, Some(1), "delete", ADDS_DELETES),
            (1, None, "append", &[]),
        ]);

        let finding = equality_deletes(&metadata, &equality_delete_files(&["a"])).unwrap();

        assert_eq!(finding.severity, Severity::Warning);
        assert_eq!(finding.evidence["delete-commits"], 3);
    }

    #[test]
    fn merged_files_add_up_and_a_missing_record_count_is_null() {
        let mut files = equality_delete_files(&["f", "d", "b"]);
        let mut other = equality_delete_files(&["e", "c", "a", "g"]);
        other.add(&entry(DataContentType::EqualityDeletes, None), 100);
        files.merge(other);

        let metadata = commits_metadata(&[(1, None, "append", &[])]);
        let finding = equality_deletes(&metadata, &files).unwrap();

        assert_eq!(finding.evidence["count"], 8);
        assert_eq!(finding.evidence["records"], serde_json::Value::Null);
        assert_eq!(finding.evidence["bytes"], 800);
    }

    /// At a target of 100: min file size 75, max file size 180.
    const SIZES: u64 = 100;

    #[test]
    fn files_to_repartition_are_a_finding_once_their_group_is_viable() {
        let sizes = FileSizes::of(SIZES);
        let mut files = FilesToRepartition::default();
        files.add(10, Some(2));
        assert_eq!(files_to_repartition(&files, sizes), None, "a single file");

        let too_large = i64::try_from(MAX_SORTED_SINGLE_FILE_BYTES).unwrap() + 1;
        files.add(too_large, Some(2));
        for _ in 0..2 {
            files.add(10, Some(2));
        }
        let mut other = FilesToRepartition::default();
        for _ in 0..3 {
            other.add(20, None);
        }
        other.add(20, Some(0));
        files.merge(other);

        assert_eq!(
            files_to_repartition(&files, sizes),
            Some(Finding {
                kind: FindingKind::FilesToRepartition,
                severity: Severity::Info,
                evidence: json!({
                    "count": 7,
                    "bytes": 110,
                    "spec-ids": [0, 2],
                }),
                thresholds: json!({
                    "target-file-size-bytes": 100,
                    "min-file-size-bytes": 75,
                    "max-file-size-bytes": 180,
                    "min-files": 5,
                    "max-sorted-file-size-bytes": MAX_SORTED_SINGLE_FILE_BYTES,
                }),
            })
        );
    }

    fn day(day: i32) -> Struct {
        Struct::from_iter([Some(Literal::date(day))])
    }

    #[test]
    fn files_to_compact_are_the_viable_groups_with_the_largest_as_examples() {
        let sizes = FileSizes::of(SIZES);
        let mut files = FilesToCompact::default();
        // Not viable: 4 small files, a single one, and one at the max file size.
        for _ in 0..4 {
            files.add(&day(1), 10);
        }
        files.add(&day(2), 10);
        files.add(&day(3), 180);
        assert_eq!(files_to_compact(&files, sizes), None);

        // Day 1 gets its fifth file from another manifest. The rest are viable by bytes.
        let mut other = FilesToCompact::default();
        other.add(&day(1), 10);
        for d in 4..=8 {
            other.add(&day(d), 60);
            other.add(&day(d), 60);
        }
        other.add(&day(9), 181);
        other.add(&Struct::from_iter([None]), 200);
        files.merge(other);

        assert_eq!(
            files_to_compact(&files, sizes),
            Some(Finding {
                kind: FindingKind::FilesToCompact,
                severity: Severity::Info,
                evidence: json!({
                    "groups": 8,
                    "files": 17,
                    "bytes": 50 + 5 * 120 + 181 + 200,
                    "examples": [
                        {"files": 1, "bytes": 200},
                        {"files": 1, "bytes": 181},
                        {"files": 2, "bytes": 120},
                        {"files": 2, "bytes": 120},
                        {"files": 2, "bytes": 120},
                    ],
                }),
                thresholds: json!({
                    "target-file-size-bytes": 100,
                    "min-file-size-bytes": 75,
                    "max-file-size-bytes": 180,
                    "min-files": 5,
                }),
            })
        );
    }
}
