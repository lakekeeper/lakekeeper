//! Table health: the sizes of an Iceberg table and the problems found in its metadata.
//!
//! An evaluation reads only Iceberg metadata (metadata.json, the current snapshot's manifest list
//! and its manifests). It never lists storage and never estimates: a failed evaluation gets a
//! [`FailureReason`] and no sizes.

mod evaluate;
mod findings;

use std::{collections::HashMap, time::Duration};

use chrono::{DateTime, TimeDelta, Utc};
pub use evaluate::{EvaluationAborted, evaluate};
use lakekeeper_io::Location;
use serde::{Deserialize, Serialize};

use crate::{
    WarehouseId,
    service::{TableId, tasks::TaskId},
};

/// Version of the evaluation code. Stored with every result and in the task's execution details.
///
/// Raise it by hand in a change that moves a stored value:
/// - a size is computed differently, bug fixes included;
/// - a finding kind is added or removed;
/// - a finding's rule, threshold, severity or evidence shape changes;
/// - a run fills a new value, such as a new size.
///
/// Don't raise it for performance, refactoring, logging or values computed at read time. After a
/// raise, a table is evaluated again after its next commit or in an evaluation of its warehouse.
/// It is a plain number so that servers of the same release agree on it.
pub const EVALUATION_VERSION: i32 = 2;

/// Table property that turns health on or off for one table, whatever the warehouse switch says.
pub const PROPERTY_HEALTH_ENABLED: &str = "lakekeeper.health.enabled";

/// Whether a table is evaluated, see [`health_switch`].
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum HealthSwitch {
    On,
    /// The table property is false.
    OffForTable,
    /// The warehouse switch is off and the table has no property.
    OffForWarehouse,
}

/// Whether a table is evaluated. Its [`PROPERTY_HEALTH_ENABLED`] wins over the warehouse switch:
/// `true`, `t`, `1` and `on` in upper or lower case turn health on, any other value off. Without
/// the property, the warehouse switch decides.
#[must_use]
pub fn health_switch(warehouse_enabled: bool, table_property: Option<&str>) -> HealthSwitch {
    match table_property {
        Some(value) if ["true", "t", "1", "on"].contains(&value.to_lowercase().as_str()) => {
            HealthSwitch::On
        }
        Some(_) => HealthSwitch::OffForTable,
        None if warehouse_enabled => HealthSwitch::On,
        None => HealthSwitch::OffForWarehouse,
    }
}

/// Sizes of the current snapshot of a table, in bytes.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "kebab-case")]
pub struct Sizes {
    /// Data files of the alive manifest entries.
    pub live_data_bytes: i64,
    /// Position-delete, equality-delete and deletion-vector files of the alive manifest entries.
    /// A Puffin file that holds several deletion vectors counts once.
    pub live_delete_bytes: i64,
    /// metadata.json, the manifest list, the manifests, and the statistics and partition
    /// statistics files of the current snapshot.
    pub live_metadata_bytes: i64,
}

/// Kind of a [`Finding`].
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, Serialize, Deserialize, strum::Display)]
#[serde(rename_all = "kebab-case")]
#[strum(serialize_all = "kebab-case")]
pub enum FindingKind {
    /// The `manifest_length` in the manifest list differs from the bytes of the manifest, or is
    /// missing.
    ManifestLengthMismatch,
    /// A total in the current snapshot's summary is missing or differs from the manifests.
    InconsistentSnapshotSummary,
    /// Enough small data manifests of the current partition spec that a manifest rewrite would
    /// pack them into fewer.
    ManifestFragmentation,
    /// A table property that health reads has a value that health doesn't use as written.
    TablePropertiesNotUnderstood,
    /// Snapshots or refs that snapshot expiry would remove under the table's retention.
    SnapshotsPastRetention,
    /// Live equality-delete files, which every read of an older data file in their partition
    /// applies.
    EqualityDeletes,
    /// Data files written under an earlier partition spec than the current partitioned one,
    /// below the min or above the max file size, that a compaction run would re-partition: their
    /// one rewrite group has enough files or bytes.
    FilesToRepartition,
    /// Data files below the min or above the max file size that a compaction run would rewrite:
    /// at least one partition has enough of them, or enough bytes of them, for a rewrite group.
    FilesToCompact,
}

/// Severity of a [`Finding`].
#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Serialize, Deserialize)]
#[serde(rename_all = "kebab-case")]
pub enum Severity {
    Info,
    Warning,
    Critical,
}

/// What a [`SeverityBasis`] counts.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "kebab-case")]
pub enum SeverityMetric {
    /// How many fewer files the small data files would be after a compaction.
    ExcessDataFiles,
    /// Data files below the min file size.
    SmallDataFiles,
    /// How many fewer manifests the small ones would be after a rewrite.
    ExcessManifests,
    /// Equality-delete files that apply to the partition with the most of them.
    MaxEqualityDeleteFilesPerPartition,
    /// Snapshots that snapshot expiry would remove.
    SnapshotsPastRetention,
}

/// The number that decides the severity of a finding, and from which number on the finding is a
/// `warning` or `critical`.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "kebab-case")]
pub struct SeverityBasis {
    pub metric: SeverityMetric,
    pub value: u64,
    pub warning: u64,
    pub critical: u64,
}

impl SeverityBasis {
    #[must_use]
    pub fn severity(&self) -> Severity {
        if self.value >= self.critical {
            Severity::Critical
        } else if self.value >= self.warning {
            Severity::Warning
        } else {
            Severity::Info
        }
    }
}

/// A problem found in the metadata of a table. It does not stop the evaluation.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "kebab-case")]
pub struct Finding {
    pub kind: FindingKind,
    pub severity: Severity,
    /// `None` if the kind always has the same severity.
    pub severity_basis: Option<SeverityBasis>,
    /// Kind-specific data that shows the problem.
    pub evidence: serde_json::Value,
    /// The values that decide whether there is a finding.
    pub thresholds: serde_json::Value,
}

/// Why the evaluation of a table failed. The API returns every field to callers with only
/// `describe`, so a field must not hold table data, such as a data file path with partition values.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "kebab-case", tag = "reason")]
pub enum FailureReason {
    /// The table is encrypted.
    Encrypted,
    /// The evaluation ran over the run time limit of the queue.
    TimeLimit,
    /// An alive manifest entry or a statistics file has no valid file size. `path` is
    /// metadata.json if it has none, the statistics file if its size is negative, else the
    /// manifest of the entry.
    MissingFileSize { path: String },
    /// A manifest list or manifest can't be parsed, or isn't below the table location.
    MetadataUnreadable { path: String },
    /// A manifest list or manifest is larger than a size limit of the reader: a block or the
    /// writer schema of the file. The file can be valid.
    MetadataTooLarge { path: String },
    /// metadata.json, the manifest list or a manifest doesn't exist.
    MetadataMissing { path: String },
}

/// Result of evaluating one table.
#[derive(Debug, Clone, PartialEq)]
pub enum EvaluationOutcome {
    Evaluated(Evaluation),
    Failed(FailureReason),
}

/// Sizes and findings of an evaluated table.
#[derive(Debug, Clone, PartialEq)]
pub struct Evaluation {
    pub sizes: Sizes,
    pub findings: Vec<Finding>,
    /// The evaluated snapshot. `None` for a table without a current snapshot.
    pub snapshot_id: Option<i64>,
    /// Number of manifests read.
    pub manifests_read: u64,
}

/// The details a run stores for a table: findings, the reason the evaluation failed, and details
/// of the run.
#[derive(Debug, Clone, PartialEq, Serialize)]
#[serde(rename_all = "kebab-case")]
pub struct HealthResult<'a> {
    pub failure_reason: Option<&'a FailureReason>,
    pub findings: &'a [Finding],
    pub metadata_location: &'a str,
    /// `None` if the table has no current snapshot or the evaluation failed.
    pub snapshot_id: Option<i64>,
    pub run_duration_ms: i64,
    /// `None` if the evaluation failed.
    pub manifests_read: Option<u64>,
}

/// The result of one run on one table, as it is stored.
#[derive(Debug, Clone, PartialEq)]
pub struct TableHealthWrite {
    pub warehouse_id: WarehouseId,
    pub table_id: TableId,
    pub evaluation_version: i32,
    /// Time from the end of the run to the earliest start of the next run.
    pub next_run_delay: TimeDelta,
    pub outcome: EvaluationOutcome,
    /// The metadata location that was evaluated.
    pub metadata_location: Location,
    pub run_duration: Duration,
}

impl TableHealthWrite {
    /// Highest severity of the findings. Warning if the evaluation failed, so that the table ranks
    /// among the tables to look at.
    #[must_use]
    pub fn max_severity(&self) -> Option<Severity> {
        match &self.outcome {
            EvaluationOutcome::Evaluated(evaluation) => evaluation
                .findings
                .iter()
                .map(|finding| finding.severity)
                .max(),
            EvaluationOutcome::Failed(_) => Some(Severity::Warning),
        }
    }

    #[must_use]
    pub fn findings(&self) -> &[Finding] {
        match &self.outcome {
            EvaluationOutcome::Evaluated(evaluation) => &evaluation.findings,
            EvaluationOutcome::Failed(_) => &[],
        }
    }

    /// `None` if the evaluation failed.
    #[must_use]
    pub fn sizes(&self) -> Option<Sizes> {
        match &self.outcome {
            EvaluationOutcome::Evaluated(evaluation) => Some(evaluation.sizes),
            EvaluationOutcome::Failed(_) => None,
        }
    }

    #[must_use]
    pub fn result(&self) -> HealthResult<'_> {
        let (failure_reason, snapshot_id, manifests_read) = match &self.outcome {
            EvaluationOutcome::Evaluated(evaluation) => (
                None,
                evaluation.snapshot_id,
                Some(evaluation.manifests_read),
            ),
            EvaluationOutcome::Failed(reason) => (Some(reason), None, None),
        };
        HealthResult {
            failure_reason,
            findings: self.findings(),
            metadata_location: self.metadata_location.as_str(),
            snapshot_id,
            run_duration_ms: i64::try_from(self.run_duration.as_millis()).unwrap_or(i64::MAX),
            manifests_read,
        }
    }
}

/// The next run of a table, as a write sees it.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct NextRun {
    /// The end of the run, taken after commits to the table are held off, plus
    /// [`TableHealthWrite::next_run_delay`].
    pub not_before: DateTime<Utc>,
    /// The table's metadata location differs from the evaluated one: a commit changed the table
    /// during the run.
    pub location_changed: bool,
}

/// What a commit needs to schedule the evaluations of the tables it changed.
#[derive(Debug, Clone, PartialEq, Eq, Default)]
pub struct HealthCommitState {
    /// The warehouse switch `enable-table-health`.
    pub warehouse_enabled: bool,
    /// `next_not_before` of the committed tables that have a stored result.
    pub next_not_before: HashMap<TableId, DateTime<Utc>>,
    /// Waiting evaluations of the tables that are older than the table holding the id: they
    /// belong to an earlier table under the same id, such as the one a register with overwrite
    /// replaced. Task lists for the table leave them out.
    pub earlier_holder_tasks: Vec<TaskId>,
}

/// A waiting evaluation of a table to move earlier.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct EarlierEvaluation {
    pub table_id: TableId,
    /// The time to move a later waiting evaluation to.
    pub due: DateTime<Utc>,
    /// Also move a waiting retry of a failed run.
    pub retry: bool,
}

/// A table that a `schedule-evaluations` task schedules for evaluation where health is on for it.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct TableToEvaluate {
    pub table_id: TableId,
    /// Namespace and table name.
    pub name: Vec<String>,
    /// The table's [`PROPERTY_HEALTH_ENABLED`], if set.
    pub health_property: Option<String>,
}

/// Whether a run's result was stored.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum TableHealthWriteOutcome {
    /// The table does not exist or is staged. Nothing was written.
    TableGone,
    /// Health is off for the table. Nothing was written; if its property turned health off, its
    /// stored result was deleted.
    Skipped,
    /// A file was missing and a commit changed the table during the run: the commit can have
    /// deleted the file. Nothing was written.
    Raced(NextRun),
    Written(NextRun),
    /// The table's stored result comes from a newer evaluation version and was kept.
    NewerExists(NextRun),
}

#[cfg(test)]
mod tests {
    use super::*;

    /// The table property wins over the warehouse switch; only true values turn health on.
    #[test]
    fn the_table_property_wins_over_the_warehouse_switch() {
        for warehouse_enabled in [false, true] {
            for value in ["true", "TRUE", "t", "1", "On"] {
                assert_eq!(
                    health_switch(warehouse_enabled, Some(value)),
                    HealthSwitch::On,
                    "{value}"
                );
            }
            for value in ["false", "f", "0", "off", "yes", ""] {
                assert_eq!(
                    health_switch(warehouse_enabled, Some(value)),
                    HealthSwitch::OffForTable,
                    "{value}"
                );
            }
        }
        assert_eq!(health_switch(true, None), HealthSwitch::On);
        assert_eq!(health_switch(false, None), HealthSwitch::OffForWarehouse);
    }
}
