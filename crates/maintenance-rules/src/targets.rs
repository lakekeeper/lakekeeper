//! The desired state of tables that set no value of their own.

use crate::{
    DEFAULT_TARGET_FILE_SIZE_BYTES,
    expire_snapshots::{ExpireSnapshotsSettings, MIN_SNAPSHOTS_TO_EXPIRE_DEFAULT},
    rewrite_manifests::DEFAULT_TARGET_MANIFEST_SIZE_BYTES,
};

/// What maintenance aims for in tables that set no value of their own. A table property wins over
/// each value.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct TableHealthTargets {
    pub file_size_bytes: u64,
    pub manifest_size_bytes: u64,
    pub retention: ExpireSnapshotsSettings,
    /// Expirable snapshots from which an expiry is due.
    pub min_snapshots_to_expire: u32,
}

impl Default for TableHealthTargets {
    fn default() -> Self {
        Self {
            file_size_bytes: DEFAULT_TARGET_FILE_SIZE_BYTES,
            manifest_size_bytes: DEFAULT_TARGET_MANIFEST_SIZE_BYTES,
            retention: ExpireSnapshotsSettings::default(),
            min_snapshots_to_expire: MIN_SNAPSHOTS_TO_EXPIRE_DEFAULT,
        }
    }
}

/// The [`TableHealthTargets`] that a config declares. `None` where it has no opinion.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub struct TableHealthTargetOverrides {
    pub file_size_bytes: Option<u64>,
    pub manifest_size_bytes: Option<u64>,
    pub max_snapshot_age_ms: Option<i64>,
    pub min_snapshots_to_keep: Option<i32>,
    pub max_ref_age_ms: Option<i64>,
    pub min_snapshots_to_expire: Option<u32>,
}

impl TableHealthTargetOverrides {
    /// Each target of `self`, or that of `other` where `self` does not set one.
    #[must_use]
    pub fn or(self, other: Self) -> Self {
        Self {
            file_size_bytes: self.file_size_bytes.or(other.file_size_bytes),
            manifest_size_bytes: self.manifest_size_bytes.or(other.manifest_size_bytes),
            max_snapshot_age_ms: self.max_snapshot_age_ms.or(other.max_snapshot_age_ms),
            min_snapshots_to_keep: self.min_snapshots_to_keep.or(other.min_snapshots_to_keep),
            max_ref_age_ms: self.max_ref_age_ms.or(other.max_ref_age_ms),
            min_snapshots_to_expire: self
                .min_snapshots_to_expire
                .or(other.min_snapshots_to_expire),
        }
    }
}

impl From<TableHealthTargetOverrides> for TableHealthTargets {
    /// The overrides, with the default where one is not set.
    fn from(overrides: TableHealthTargetOverrides) -> Self {
        let TableHealthTargetOverrides {
            file_size_bytes,
            manifest_size_bytes,
            max_snapshot_age_ms,
            min_snapshots_to_keep,
            max_ref_age_ms,
            min_snapshots_to_expire,
        } = overrides;
        let default = Self::default();
        Self {
            file_size_bytes: file_size_bytes.unwrap_or(default.file_size_bytes),
            manifest_size_bytes: manifest_size_bytes.unwrap_or(default.manifest_size_bytes),
            retention: ExpireSnapshotsSettings {
                default_max_snapshot_age_ms: max_snapshot_age_ms
                    .unwrap_or(default.retention.default_max_snapshot_age_ms),
                default_min_snapshots_to_keep: min_snapshots_to_keep
                    .unwrap_or(default.retention.default_min_snapshots_to_keep),
                max_ref_age_ms: max_ref_age_ms.or(default.retention.max_ref_age_ms),
            },
            min_snapshots_to_expire: min_snapshots_to_expire
                .unwrap_or(default.min_snapshots_to_expire),
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    const ALL: TableHealthTargetOverrides = TableHealthTargetOverrides {
        file_size_bytes: Some(1),
        manifest_size_bytes: Some(2),
        max_snapshot_age_ms: Some(3),
        min_snapshots_to_keep: Some(4),
        max_ref_age_ms: Some(5),
        min_snapshots_to_expire: Some(6),
    };

    #[test]
    fn no_overrides_are_the_defaults() {
        let targets = TableHealthTargets::from(TableHealthTargetOverrides::default());

        assert_eq!(targets, TableHealthTargets::default());
        assert_eq!(
            targets,
            TableHealthTargets {
                file_size_bytes: 512 * 1024 * 1024,
                manifest_size_bytes: 8 * 1024 * 1024,
                retention: ExpireSnapshotsSettings {
                    default_max_snapshot_age_ms: 432_000_000,
                    default_min_snapshots_to_keep: 1,
                    max_ref_age_ms: None,
                },
                min_snapshots_to_expire: 20,
            }
        );
    }

    #[test]
    fn each_override_replaces_its_default() {
        assert_eq!(
            TableHealthTargets::from(ALL),
            TableHealthTargets {
                file_size_bytes: 1,
                manifest_size_bytes: 2,
                retention: ExpireSnapshotsSettings {
                    default_max_snapshot_age_ms: 3,
                    default_min_snapshots_to_keep: 4,
                    max_ref_age_ms: Some(5),
                },
                min_snapshots_to_expire: 6,
            }
        );
    }

    #[test]
    fn or_fills_only_the_targets_that_are_not_set() {
        let some = TableHealthTargetOverrides {
            file_size_bytes: Some(10),
            max_ref_age_ms: Some(50),
            ..TableHealthTargetOverrides::default()
        };

        assert_eq!(
            some.or(ALL),
            TableHealthTargetOverrides {
                file_size_bytes: Some(10),
                max_ref_age_ms: Some(50),
                ..ALL
            }
        );
        assert_eq!(TableHealthTargetOverrides::default().or(ALL), ALL);
        assert_eq!(ALL.or(TableHealthTargetOverrides::default()), ALL);
    }
}
