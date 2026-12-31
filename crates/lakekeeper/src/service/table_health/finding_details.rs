//! The kinds of findings and the data of each. The API returns all of it to callers with only
//! `describe`, so it must not hold table data, such as partition values.

use std::collections::BTreeSet;

use serde::Serialize;

/// The kind of a finding, with the evidence for the problem and the thresholds that decide whether
/// there is a finding. Some kinds have no thresholds.
#[derive(Debug, Clone, PartialEq, Eq, Serialize)]
#[cfg_attr(feature = "open-api", derive(utoipa::ToSchema))]
#[cfg_attr(feature = "open-api", schema(as = TableHealthFindingDetails))]
#[serde(tag = "kind", rename_all = "kebab-case")]
pub enum FindingDetails {
    /// The `kind` and `evidence` of a `TableHealthFinding` of kind `manifest-length-mismatch`. The
    /// manifest list of the current snapshot records a wrong size for some manifests, or no size.
    ManifestLengthMismatch {
        evidence: ManifestLengthMismatchEvidence,
    },
    /// The `kind` and `evidence` of a `TableHealthFinding` of kind `inconsistent-snapshot-summary`.
    /// Totals in the summary of the current snapshot, such as `total-records`, are missing or
    /// differ from what the manifests contain.
    InconsistentSnapshotSummary {
        evidence: InconsistentSnapshotSummaryEvidence,
    },
    /// The `kind`, `evidence` and `thresholds` of a `TableHealthFinding` of kind
    /// `manifest-fragmentation`. The table has many small data manifests, and a manifest rewrite
    /// would pack them into fewer.
    ManifestFragmentation {
        evidence: ManifestFragmentationEvidence,
        thresholds: ManifestFragmentationThresholds,
    },
    /// The `kind` and `evidence` of a `TableHealthFinding` of kind
    /// `table-properties-not-understood`. Table properties that control maintenance have values
    /// that cannot be used as written.
    TablePropertiesNotUnderstood {
        evidence: TablePropertiesNotUnderstoodEvidence,
    },
    /// The `kind`, `evidence` and `thresholds` of a `TableHealthFinding` of kind
    /// `snapshots-past-retention`. The table has snapshots, branches or tags that are past their
    /// retention, and snapshot expiry would remove them.
    SnapshotsPastRetention {
        evidence: SnapshotsPastRetentionEvidence,
        thresholds: SnapshotsPastRetentionThresholds,
    },
    /// The `kind`, `evidence` and `thresholds` of a `TableHealthFinding` of kind
    /// `equality-deletes`. At least one data file of the current snapshot has several
    /// equality-delete files that apply to it, which makes reads of the data file slower. Some
    /// readers skip files whose column bounds show that they delete no row of the data file. These
    /// files are counted too.
    EqualityDeletes {
        evidence: EqualityDeletesEvidence,
        thresholds: EqualityDeletesThresholds,
    },
    /// The `kind`, `evidence` and `thresholds` of a `TableHealthFinding` of kind
    /// `files-to-repartition`. The table is partitioned and has data files that are too small or
    /// too large and were written with another partition spec than the current one. A compaction
    /// would rewrite them with the current spec.
    FilesToRepartition {
        evidence: FilesToRepartitionEvidence,
        thresholds: FilesToRepartitionThresholds,
    },
    /// The `kind`, `evidence` and `thresholds` of a `TableHealthFinding` of kind
    /// `files-to-compact`. The table has partitions with data files that are too small or too
    /// large. A compaction would rewrite them.
    FilesToCompact {
        evidence: FilesToCompactEvidence,
        thresholds: FilesToCompactThresholds,
    },
}

/// Evidence of a `manifest-length-mismatch` finding
#[derive(Debug, Clone, PartialEq, Eq, Serialize)]
#[cfg_attr(feature = "open-api", derive(utoipa::ToSchema))]
#[cfg_attr(feature = "open-api", schema(as = TableHealthManifestLengthMismatchEvidence))]
#[serde(rename_all = "kebab-case")]
pub struct ManifestLengthMismatchEvidence {
    /// Number of manifests with a wrong or missing size in the manifest list
    pub count: usize,
    /// Up to 5 of these manifests, sorted by path
    pub examples: Vec<ManifestWithWrongLength>,
}

/// A manifest whose size in the manifest list is wrong or missing
#[derive(Debug, Clone, PartialEq, Eq, Serialize)]
#[cfg_attr(feature = "open-api", derive(utoipa::ToSchema))]
#[cfg_attr(feature = "open-api", schema(as = TableHealthManifestWithWrongLength))]
#[serde(rename_all = "kebab-case")]
pub struct ManifestWithWrongLength {
    /// Location of the manifest
    pub path: String,
    /// Size according to the manifest list, in bytes. `null` if the list has no size.
    pub recorded: Option<i64>,
    /// Size of the manifest file, in bytes
    pub actual: u64,
}

/// Evidence of an `inconsistent-snapshot-summary` finding
#[derive(Debug, Clone, PartialEq, Eq, Serialize)]
#[cfg_attr(feature = "open-api", derive(utoipa::ToSchema))]
#[cfg_attr(feature = "open-api", schema(as = TableHealthInconsistentSnapshotSummaryEvidence))]
#[serde(rename_all = "kebab-case")]
pub struct InconsistentSnapshotSummaryEvidence {
    /// ID of the current snapshot, whose summary is wrong
    pub snapshot_id: i64,
    /// Engine that wrote the snapshot, according to the summary. Cut after 256 characters. `null`
    /// if the summary does not name it.
    pub engine_name: Option<String>,
    /// Version of that engine, according to the summary. Cut after 256 characters. `null` if the
    /// summary does not name it.
    pub engine_version: Option<String>,
    /// `true` if every total equals the total of the parent snapshot, plus what the summary says
    /// was added, minus what it says was removed. The error then comes from an earlier snapshot, or
    /// from wrong added or removed numbers in this summary. For the first snapshot of a table, the
    /// parent totals are 0. `null` if the parent snapshot is expired.
    pub commit_adds_up: Option<bool>,
    /// Number of totals that are wrong or missing
    pub count: usize,
    /// Up to 5 of these totals
    pub examples: Vec<WrongSummaryTotal>,
}

/// A total in a snapshot summary that is wrong or missing
#[derive(Debug, Clone, PartialEq, Eq, Serialize)]
#[cfg_attr(feature = "open-api", derive(utoipa::ToSchema))]
#[cfg_attr(feature = "open-api", schema(as = TableHealthWrongSummaryTotal))]
#[serde(rename_all = "kebab-case")]
pub struct WrongSummaryTotal {
    /// Key of the total in the summary, e.g. `total-records`
    pub key: &'static str,
    /// Value in the summary. `null` if it is missing or not a number.
    pub recorded: Option<i64>,
    /// Correct value, counted from the manifests
    pub actual: i64,
}

/// Evidence of a `manifest-fragmentation` finding. It covers the small data manifests: those that
/// were written with the current partition spec, contain live files and are smaller than half the
/// target size.
#[derive(Debug, Clone, PartialEq, Eq, Serialize)]
#[cfg_attr(feature = "open-api", derive(utoipa::ToSchema))]
#[cfg_attr(feature = "open-api", schema(as = TableHealthManifestFragmentationEvidence))]
#[serde(rename_all = "kebab-case")]
pub struct ManifestFragmentationEvidence {
    /// Number of small manifests
    pub count: usize,
    /// Total size of the small manifests, in bytes
    pub bytes: u64,
    /// Smallest number of manifests that a rewrite would pack the small ones into
    pub manifests_after_rewrite: usize,
    /// Up to 5 of the small manifests, sorted by path
    pub examples: Vec<SmallManifest>,
}

/// A small manifest
#[derive(Debug, Clone, PartialEq, Eq, Serialize)]
#[cfg_attr(feature = "open-api", derive(utoipa::ToSchema))]
#[cfg_attr(feature = "open-api", schema(as = TableHealthSmallManifest))]
#[serde(rename_all = "kebab-case")]
pub struct SmallManifest {
    /// Location of the manifest
    pub path: String,
    /// Size of the manifest, in bytes
    pub bytes: u64,
}

/// Thresholds of a `manifest-fragmentation` finding
#[derive(Debug, Clone, PartialEq, Eq, Serialize)]
#[cfg_attr(feature = "open-api", derive(utoipa::ToSchema))]
#[cfg_attr(feature = "open-api", schema(as = TableHealthManifestFragmentationThresholds))]
#[serde(rename_all = "kebab-case")]
pub struct ManifestFragmentationThresholds {
    /// Size that a rewrite aims for, in bytes. A manifest below half of it is small.
    pub target_manifest_size_bytes: u64,
    /// There is a finding only if the table has at least this many small manifests
    pub min_manifests: u32,
}

/// Evidence of a `table-properties-not-understood` finding
#[derive(Debug, Clone, PartialEq, Eq, Serialize)]
#[cfg_attr(feature = "open-api", derive(utoipa::ToSchema))]
#[cfg_attr(feature = "open-api", schema(as = TableHealthTablePropertiesNotUnderstoodEvidence))]
#[serde(rename_all = "kebab-case")]
pub struct TablePropertiesNotUnderstoodEvidence {
    /// Number of table properties whose value cannot be used as written
    pub count: usize,
    /// Up to 5 of these properties
    pub examples: Vec<TablePropertyNotUnderstood>,
}

/// A table property whose value cannot be used as written
#[derive(Debug, Clone, PartialEq, Eq, Serialize)]
#[cfg_attr(feature = "open-api", derive(utoipa::ToSchema))]
#[cfg_attr(feature = "open-api", schema(as = TableHealthTablePropertyNotUnderstood))]
#[serde(rename_all = "kebab-case")]
pub struct TablePropertyNotUnderstood {
    /// Key of the table property
    pub key: &'static str,
    /// Value of the table property. Cut after 256 characters.
    pub value: String,
    /// What is wrong with the value and what happens because of it, e.g. `below 32 MiB; 32 MiB is
    /// used`
    pub effect: &'static str,
}

/// Evidence of a `snapshots-past-retention` finding
#[derive(Debug, Clone, PartialEq, Eq, Serialize)]
#[cfg_attr(feature = "open-api", derive(utoipa::ToSchema))]
#[cfg_attr(feature = "open-api", schema(as = TableHealthSnapshotsPastRetentionEvidence))]
#[serde(rename_all = "kebab-case")]
pub struct SnapshotsPastRetentionEvidence {
    /// Number of snapshots past retention
    pub count: usize,
    /// Up to 5 of these snapshots, oldest first
    pub examples: Vec<SnapshotPastRetention>,
    /// Number of branches and tags past retention
    pub ref_count: usize,
    /// Names of up to 5 of these branches and tags, sorted by name. Each name is cut after 256
    /// characters.
    pub ref_examples: Vec<String>,
}

/// A snapshot past retention
#[derive(Debug, Clone, PartialEq, Eq, Serialize)]
#[cfg_attr(feature = "open-api", derive(utoipa::ToSchema))]
#[cfg_attr(feature = "open-api", schema(as = TableHealthSnapshotPastRetention))]
#[serde(rename_all = "kebab-case")]
pub struct SnapshotPastRetention {
    /// ID of the snapshot
    pub snapshot_id: i64,
    /// When the snapshot was created, in milliseconds since the Unix epoch
    pub timestamp_ms: i64,
}

/// Thresholds of a `snapshots-past-retention` finding: the retention of the table. A branch or tag
/// can have its own retention, which wins over these values.
#[derive(Debug, Clone, PartialEq, Eq, Serialize)]
#[cfg_attr(feature = "open-api", derive(utoipa::ToSchema))]
#[cfg_attr(feature = "open-api", schema(as = TableHealthSnapshotsPastRetentionThresholds))]
#[serde(rename_all = "kebab-case")]
pub struct SnapshotsPastRetentionThresholds {
    /// Maximum age of a snapshot, in milliseconds. Older snapshots can expire.
    pub max_snapshot_age_ms: i64,
    /// Maximum age of a branch or tag, in milliseconds. Its age is the age of the snapshot it
    /// points to. Older branches and tags can expire, except the branch `main`. The largest
    /// 64-bit integer means that they do not expire by age.
    pub max_ref_age_ms: i64,
    /// Minimum number of snapshots that each branch keeps, even if they are older than the maximum
    /// age
    pub min_snapshots_to_keep: i32,
}

/// Evidence of an `equality-deletes` finding. It covers all equality-delete files of the current
/// snapshot, also those that apply to no data file anymore.
#[derive(Debug, Clone, PartialEq, Eq, Serialize)]
#[cfg_attr(feature = "open-api", derive(utoipa::ToSchema))]
#[cfg_attr(feature = "open-api", schema(as = TableHealthEqualityDeletesEvidence))]
#[serde(rename_all = "kebab-case")]
pub struct EqualityDeletesEvidence {
    /// Number of equality-delete files
    pub count: u64,
    /// Total number of records in these files. `null` if a file has no valid record count.
    pub records: Option<i64>,
    /// Total size of these files, in bytes
    pub bytes: i64,
}

/// Thresholds of an `equality-deletes` finding
#[derive(Debug, Clone, PartialEq, Eq, Serialize)]
#[cfg_attr(feature = "open-api", derive(utoipa::ToSchema))]
#[cfg_attr(feature = "open-api", schema(as = TableHealthEqualityDeletesThresholds))]
#[serde(rename_all = "kebab-case")]
pub struct EqualityDeletesThresholds {
    /// There is a finding if at least this many equality-delete files apply to one data file
    pub min_delete_files: u32,
}

/// Evidence of a `files-to-repartition` finding. It covers the data files that a compaction would
/// rewrite with the current partition spec because of their size.
#[derive(Debug, Clone, PartialEq, Eq, Serialize)]
#[cfg_attr(feature = "open-api", derive(utoipa::ToSchema))]
#[cfg_attr(feature = "open-api", schema(as = TableHealthFilesToRepartitionEvidence))]
#[serde(rename_all = "kebab-case")]
pub struct FilesToRepartitionEvidence {
    /// Number of these data files
    pub count: u64,
    /// Total size of these data files, in bytes
    pub bytes: i64,
    /// IDs of the partition specs that these data files were written with
    pub spec_ids: BTreeSet<i32>,
}

/// Thresholds of a `files-to-repartition` finding
#[derive(Debug, Clone, PartialEq, Eq, Serialize)]
#[cfg_attr(feature = "open-api", derive(utoipa::ToSchema))]
#[cfg_attr(feature = "open-api", schema(as = TableHealthFilesToRepartitionThresholds))]
#[serde(rename_all = "kebab-case")]
pub struct FilesToRepartitionThresholds {
    /// Data file size that a compaction aims for, in bytes
    pub target_file_size_bytes: u64,
    /// Minimum size of a data file, in bytes. Smaller files are too small.
    pub min_file_size_bytes: u64,
    /// Maximum size of a data file, in bytes. Larger files are too large.
    pub max_file_size_bytes: u64,
    /// There is a finding if there are at least this many data files to rewrite, or if they are
    /// together larger than the target size
    pub min_files: u32,
    /// Size up to which a compaction can rewrite a data file with another partition spec, in bytes.
    /// Larger files are skipped and not counted.
    pub max_sorted_file_size_bytes: u64,
}

/// Evidence of a `files-to-compact` finding. It covers the data files that a compaction would
/// rewrite because of their size.
#[derive(Debug, Clone, PartialEq, Eq, Serialize)]
#[cfg_attr(feature = "open-api", derive(utoipa::ToSchema))]
#[cfg_attr(feature = "open-api", schema(as = TableHealthFilesToCompactEvidence))]
#[serde(rename_all = "kebab-case")]
pub struct FilesToCompactEvidence {
    /// Number of partitions with such data files. An unpartitioned table counts as one partition.
    pub partitions: usize,
    /// Number of these data files
    pub count: u64,
    /// Total size of these data files, in bytes
    pub bytes: i64,
    /// Up to 5 of these partitions, sorted by `bytes`, largest first
    pub examples: Vec<PartitionToCompact>,
}

/// The data files of one partition that a compaction would rewrite because of their size. The
/// partition value is not included.
#[derive(Debug, Clone, PartialEq, Eq, Serialize)]
#[cfg_attr(feature = "open-api", derive(utoipa::ToSchema))]
#[cfg_attr(feature = "open-api", schema(as = TableHealthPartitionToCompact))]
#[serde(rename_all = "kebab-case")]
pub struct PartitionToCompact {
    /// Number of these data files
    pub count: u64,
    /// Total size of these data files, in bytes
    pub bytes: i64,
}

/// Thresholds of a `files-to-compact` finding
#[derive(Debug, Clone, PartialEq, Eq, Serialize)]
#[cfg_attr(feature = "open-api", derive(utoipa::ToSchema))]
#[cfg_attr(feature = "open-api", schema(as = TableHealthFilesToCompactThresholds))]
#[serde(rename_all = "kebab-case")]
pub struct FilesToCompactThresholds {
    /// Data file size that a compaction aims for, in bytes
    pub target_file_size_bytes: u64,
    /// Minimum size of a data file, in bytes. Smaller files are too small.
    pub min_file_size_bytes: u64,
    /// Maximum size of a data file, in bytes. Larger files are too large.
    pub max_file_size_bytes: u64,
    /// A partition is counted if it has at least this many data files that are too small or too
    /// large, or if these files are together larger than the target size
    pub min_files: u32,
}
