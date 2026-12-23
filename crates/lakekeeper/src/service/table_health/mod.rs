//! Table health: the sizes of an Iceberg table and the problems found in its metadata.
//!
//! A measurement reads only Iceberg metadata (metadata.json, the current snapshot's manifest list
//! and its manifests). It never lists storage and never estimates: a table that can't be measured
//! gets a [`NotMeasurableReason`] and no sizes.

mod findings;
mod measure;

use std::{collections::HashMap, time::Duration};

use chrono::{DateTime, TimeDelta, Utc};
use lakekeeper_io::Location;
pub use measure::{MeasureError, measure};
use serde::{Deserialize, Serialize};

use crate::{
    WarehouseId,
    service::{ArcProjectId, TableId, tasks::TaskId},
};

/// Version of the measurement code. Stored with every result and in the task's execution details.
///
/// Raise it by hand in a change that moves a stored value:
/// - a size is computed differently, bug fixes included;
/// - a finding kind is added or removed;
/// - a finding's rule, threshold, severity or evidence shape changes;
/// - a run fills a new value, such as a new size.
///
/// Don't raise it for performance, refactoring, logging or values computed at read time. A raise
/// enumerates the tables of every warehouse where health is on again. It is a plain number so that
/// servers of the same release agree on it.
pub const MEASUREMENT_VERSION: i32 = 1;

/// Table property that turns health on or off for one table, whatever the warehouse switch says.
pub const PROPERTY_HEALTH_ENABLED: &str = "lakekeeper.health.enabled";

/// Whether a table is measured, see [`health_switch`].
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum HealthSwitch {
    On,
    /// The table property is false.
    OffForTable,
    /// The warehouse switch is off and the table has no property.
    OffForWarehouse,
}

/// Whether a table is measured. Its [`PROPERTY_HEALTH_ENABLED`] wins over the warehouse switch:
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

/// A problem found in the metadata of a table. It does not stop the measurement.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "kebab-case")]
pub struct Finding {
    pub kind: FindingKind,
    pub severity: Severity,
    /// Kind-specific data that shows the problem.
    pub evidence: serde_json::Value,
    /// The values the decision used.
    pub thresholds: serde_json::Value,
}

/// Why a table can't be measured. The API returns every field to callers with only `describe`,
/// so a field must not hold table data, such as a data file path with partition values.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "kebab-case", tag = "reason")]
pub enum NotMeasurableReason {
    /// The table is encrypted.
    Encrypted,
    /// The scan ran over the run time limit of the queue.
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

/// Result of measuring one table.
#[derive(Debug, Clone, PartialEq)]
pub enum MeasureOutcome {
    Measured(Measurement),
    NotMeasurable(NotMeasurableReason),
}

/// Sizes and findings of a measured table.
#[derive(Debug, Clone, PartialEq)]
pub struct Measurement {
    pub sizes: Sizes,
    pub findings: Vec<Finding>,
    /// The measured snapshot. `None` for a table without a current snapshot.
    pub snapshot_id: Option<i64>,
    /// Number of manifests read.
    pub manifests_read: u64,
}

/// The details a run stores for a table: findings, the reason the table could not be measured,
/// and the scan.
#[derive(Debug, Clone, PartialEq, Serialize)]
#[serde(rename_all = "kebab-case")]
pub struct HealthResult<'a> {
    pub not_measurable: Option<&'a NotMeasurableReason>,
    pub findings: &'a [Finding],
    pub metadata_location: &'a str,
    /// `None` if the table has no current snapshot or could not be measured.
    pub snapshot_id: Option<i64>,
    pub scan_duration_ms: i64,
    /// `None` if the table could not be measured.
    pub manifests_read: Option<u64>,
}

/// The result of one run on one table, as it is stored.
#[derive(Debug, Clone, PartialEq)]
pub struct TableHealthWrite {
    pub warehouse_id: WarehouseId,
    pub table_id: TableId,
    pub measurement_version: i32,
    /// Time from the end of the run to the earliest start of the next run.
    pub next_run_delay: TimeDelta,
    pub outcome: MeasureOutcome,
    /// The metadata location that was measured.
    pub metadata_location: Location,
    pub scan_duration: Duration,
}

impl TableHealthWrite {
    /// Highest severity of the findings. Warning for a table that could not be measured, so that
    /// it ranks among the tables to look at.
    #[must_use]
    pub fn max_severity(&self) -> Option<Severity> {
        match &self.outcome {
            MeasureOutcome::Measured(measurement) => measurement
                .findings
                .iter()
                .map(|finding| finding.severity)
                .max(),
            MeasureOutcome::NotMeasurable(_) => Some(Severity::Warning),
        }
    }

    #[must_use]
    pub fn findings(&self) -> &[Finding] {
        match &self.outcome {
            MeasureOutcome::Measured(measurement) => &measurement.findings,
            MeasureOutcome::NotMeasurable(_) => &[],
        }
    }

    /// `None` if the table could not be measured.
    #[must_use]
    pub fn sizes(&self) -> Option<Sizes> {
        match &self.outcome {
            MeasureOutcome::Measured(measurement) => Some(measurement.sizes),
            MeasureOutcome::NotMeasurable(_) => None,
        }
    }

    #[must_use]
    pub fn result(&self) -> HealthResult<'_> {
        let (not_measurable, snapshot_id, manifests_read) = match &self.outcome {
            MeasureOutcome::Measured(measurement) => (
                None,
                measurement.snapshot_id,
                Some(measurement.manifests_read),
            ),
            MeasureOutcome::NotMeasurable(reason) => (Some(reason), None, None),
        };
        HealthResult {
            not_measurable,
            findings: self.findings(),
            metadata_location: self.metadata_location.as_str(),
            snapshot_id,
            scan_duration_ms: i64::try_from(self.scan_duration.as_millis()).unwrap_or(i64::MAX),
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
    /// The table's metadata location differs from the measured one: a commit changed the table
    /// during the run.
    pub location_changed: bool,
}

/// What a commit needs to schedule the measurements of the tables it changed.
#[derive(Debug, Clone, PartialEq, Eq, Default)]
pub struct HealthCommitState {
    /// The warehouse switch `enable-table-health`.
    pub warehouse_enabled: bool,
    /// `next_not_before` of the committed tables that have a stored result.
    pub next_not_before: HashMap<TableId, DateTime<Utc>>,
    /// Waiting measurements of the tables that are older than the table holding the id: they
    /// belong to an earlier table under the same id, such as the one a register with overwrite
    /// replaced. Task lists for the table leave them out.
    pub earlier_holder_tasks: Vec<TaskId>,
}

/// A waiting measurement of a table to move earlier.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct EarlierMeasurement {
    pub table_id: TableId,
    /// The time to move a later waiting measurement to.
    pub due: DateTime<Utc>,
    /// Also move a waiting retry of a failed run.
    pub retry: bool,
}

/// A table that an enumeration measures if health is on for it.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct TableNeedingMeasurement {
    pub table_id: TableId,
    /// Namespace and table name.
    pub name: Vec<String>,
    /// The table's [`PROPERTY_HEALTH_ENABLED`], if set.
    pub health_property: Option<String>,
}

/// A warehouse whose tables were not enumerated for the current measurement version.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct WarehouseToEnumerate {
    pub project_id: ArcProjectId,
    pub warehouse_id: WarehouseId,
    /// The warehouse switch `enable-table-health`.
    pub warehouse_enabled: bool,
    /// The distinct values of [`PROPERTY_HEALTH_ENABLED`] on the warehouse's tables.
    pub health_properties: Vec<String>,
    /// Waiting enumerations of the warehouse for an older measurement version.
    pub older_enumerations: Vec<TaskId>,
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
    /// The table's stored result comes from a newer measurement version and was kept.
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
