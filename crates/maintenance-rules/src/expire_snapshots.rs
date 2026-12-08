//! Which snapshots and refs of a table are past its retention, and so would be expired.

use std::collections::{HashMap, HashSet};

use iceberg::spec::{
    MAIN_BRANCH, SnapshotRef, SnapshotReference, SnapshotRetention, TableMetadata, TableProperties,
};

use crate::table_properties::{InvalidTablePropertyError, is_truthy, whole_number_property};

pub const LAKEKEEPER_EXPIRE_SNAPSHOTS_ENABLED_PROPERTY: &str = "lakekeeper.history.expire.enabled";

/// When truthy, the table's own snapshot and ref ages may be below 24 hours.
pub const LAKEKEEPER_EXPIRE_SNAPSHOTS_DISABLE_MIN_AGE_CHECK_PROPERTY: &str =
    "lakekeeper.history.expire.disable-min-age-check";

/// Floor for the table's own snapshot and ref ages: 24 hours.
pub const MIN_AGE_MS: i64 = 86_400_000;

/// Expirable snapshots from which an expiry is due when neither the table nor the warehouse sets
/// a number.
pub const MIN_SNAPSHOTS_TO_EXPIRE_DEFAULT: u32 = 20;

/// Written by Paimon 2.1 and later into the summary of each snapshot of a mirror.
pub const SUMMARY_PAIMON_COMMIT_IDENTITY: &str = "paimon-commit-identity";

/// Retention defaults that apply where the table sets no value.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ExpireSnapshotsSettings {
    pub default_max_snapshot_age_ms: i64,
    pub default_min_snapshots_to_keep: i32,
    pub max_ref_age_ms: Option<i64>,
}

impl Default for ExpireSnapshotsSettings {
    /// Iceberg's defaults.
    fn default() -> Self {
        Self {
            default_max_snapshot_age_ms: TableProperties::PROPERTY_MAX_SNAPSHOT_AGE_MS_DEFAULT,
            default_min_snapshots_to_keep: 1,
            max_ref_age_ms: None,
        }
    }
}

#[must_use]
pub fn is_gc_enabled<S: ::std::hash::BuildHasher>(properties: &HashMap<String, String, S>) -> bool {
    properties
        .get(TableProperties::PROPERTY_GC_ENABLED)
        .is_none_or(|value| is_truthy(value))
}

#[must_use]
pub fn is_expire_snapshots_enabled<S: ::std::hash::BuildHasher>(
    properties: &HashMap<String, String, S>,
) -> Option<bool> {
    properties
        .get(LAKEKEEPER_EXPIRE_SNAPSHOTS_ENABLED_PROPERTY)
        .map(|s| is_truthy(s))
}

/// Whether the table keeps a snapshot written by Apache Paimon, which may still need files in the
/// table location.
#[must_use]
pub fn keeps_paimon_snapshot(metadata: &TableMetadata) -> bool {
    metadata.snapshots().any(|snapshot| {
        snapshot
            .summary()
            .additional_properties
            .contains_key(SUMMARY_PAIMON_COMMIT_IDENTITY)
    })
}

/// The retention properties of a table that expiry reads. `None` where the table does not set
/// one.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub struct TableRetention {
    pub max_snapshot_age_ms: Option<i64>,
    pub max_ref_age_ms: Option<i64>,
    pub min_snapshots_to_keep: Option<i32>,
}

impl TableRetention {
    /// # Errors
    /// A value that is not a whole number in the range of its type. A table with such a value
    /// is refused, so that a typo does not delete what the table means to keep.
    pub fn from_properties<S: ::std::hash::BuildHasher>(
        properties: &HashMap<String, String, S>,
    ) -> Result<Self, InvalidTablePropertyError> {
        Ok(Self {
            max_snapshot_age_ms: whole_number_property(
                properties,
                TableProperties::PROPERTY_MAX_SNAPSHOT_AGE_MS,
            )?,
            max_ref_age_ms: whole_number_property(
                properties,
                TableProperties::PROPERTY_MAX_REF_AGE_MS,
            )?,
            min_snapshots_to_keep: whole_number_property(
                properties,
                TableProperties::PROPERTY_MIN_SNAPSHOTS_TO_KEEP,
            )?,
        })
    }
}

/// The retention an expiry applies to a table: its properties, then `settings`, then Iceberg's
/// default for the max ref age.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct RetentionPolicy {
    pub max_snapshot_age_ms: i64,
    pub max_ref_age_ms: i64,
    pub min_snapshots_to_keep: i32,
    /// [`MIN_AGE_MS`], or `None` when the table's switch allows shorter table values.
    pub min_age_ms: Option<i64>,
}

impl RetentionPolicy {
    /// A table value below [`MIN_AGE_MS`] (`history.expire.max-snapshot-age-ms`,
    /// `history.expire.max-ref-age-ms`) is raised to it unless the table sets
    /// [`LAKEKEEPER_EXPIRE_SNAPSHOTS_DISABLE_MIN_AGE_CHECK_PROPERTY`]. The floor never applies to
    /// `settings`.
    ///
    /// # Errors
    /// See [`TableRetention::from_properties`].
    pub fn resolve<S: ::std::hash::BuildHasher>(
        properties: &HashMap<String, String, S>,
        settings: &ExpireSnapshotsSettings,
    ) -> Result<Self, InvalidTablePropertyError> {
        let min_age_ms = (!properties
            .get(LAKEKEEPER_EXPIRE_SNAPSHOTS_DISABLE_MIN_AGE_CHECK_PROPERTY)
            .is_some_and(|value| is_truthy(value)))
        .then_some(MIN_AGE_MS);
        let retention = TableRetention::from_properties(properties)?;
        let table_age = |value: Option<i64>| value.map(|value| floored(value, min_age_ms));
        Ok(Self {
            max_snapshot_age_ms: table_age(retention.max_snapshot_age_ms)
                .unwrap_or(settings.default_max_snapshot_age_ms),
            max_ref_age_ms: table_age(retention.max_ref_age_ms)
                .or(settings.max_ref_age_ms)
                .unwrap_or(TableProperties::PROPERTY_MAX_REF_AGE_MS_DEFAULT),
            min_snapshots_to_keep: retention
                .min_snapshots_to_keep
                .unwrap_or(settings.default_min_snapshots_to_keep),
            min_age_ms,
        })
    }
}

/// `value`, raised to `min_age_ms` if set.
#[must_use]
fn floored(value: i64, min_age_ms: Option<i64>) -> i64 {
    min_age_ms.map_or(value, |minimum| value.max(minimum))
}

/// The refs that `policy` retains at `now_ms`, and the ids of the snapshots it retains. Every
/// other snapshot and ref of `metadata` is past retention.
#[must_use]
pub fn snapshots_to_retain(
    metadata: &TableMetadata,
    policy: &RetentionPolicy,
    now_ms: i64,
) -> (HashMap<String, SnapshotReference>, HashSet<i64>) {
    let lookup = |id: i64| metadata.snapshot_by_id(id).cloned();
    let retained_refs = compute_retained_refs(
        metadata.refs(),
        lookup,
        policy.max_ref_age_ms,
        now_ms,
        policy.min_age_ms,
    );
    let expire_older_than_ms = now_ms.saturating_sub(policy.max_snapshot_age_ms);
    let mut ids_to_retain: HashSet<i64> = retained_refs.values().map(|r| r.snapshot_id).collect();
    ids_to_retain.extend(compute_all_branch_snapshots_to_retain(
        &retained_refs,
        now_ms,
        expire_older_than_ms,
        policy.min_snapshots_to_keep,
        policy.min_age_ms,
        lookup,
    ));
    ids_to_retain.extend(unreferenced_snapshots_to_retain(
        &retained_refs,
        metadata.snapshots().cloned(),
        expire_older_than_ms,
        lookup,
    ));
    (retained_refs, ids_to_retain)
}

/// Computes which snapshot references should be retained based on their age
/// and branch configuration.
///
/// # Arguments
///
/// * `refs` - A `HashMap` of snapshot references
/// * `snapshot_lookup` - A function that looks up a snapshot by ID
/// * `default_max_ref_age_ms` - Default maximum age for references without specific retention
/// * `now_reference_timestamp_ms` - Current timestamp in milliseconds
/// * `min_age_ms` - Floor for a reference's own maximum age
///
/// # Returns
///
/// A `HashMap` of references that should be retained
fn compute_retained_refs<F>(
    refs: &HashMap<String, SnapshotReference>,
    snapshot_lookup: F,
    default_max_ref_age_ms: i64,
    now_reference_timestamp_ms: i64,
    min_age_ms: Option<i64>,
) -> HashMap<String, SnapshotReference>
where
    F: Fn(i64) -> Option<SnapshotRef>,
{
    refs.iter()
            .filter_map(|(name, ref_entry)| {
                // Always retain main branch
                if name == MAIN_BRANCH {
                    return Some((name.clone(), ref_entry.clone()));
                }

                // Look up the snapshot by ID
                let snapshot_id = ref_entry.snapshot_id;
                let snapshot = snapshot_lookup(snapshot_id);

                // Get the max reference age configuration, fallback to table default or global default
                // if no specific retention policy is set for the branch or tag
                let max_ref_age_ms = match &ref_entry.retention {
                    SnapshotRetention::Branch { max_ref_age_ms, .. } | SnapshotRetention::Tag { max_ref_age_ms } => {
                        if let Some(max_ref_age_ms) = max_ref_age_ms {
                            tracing::debug!(
                                "Using branch/tag specific max ref age for {name}: {max_ref_age_ms} ms",
                            );
                        }
                        max_ref_age_ms
                            .map_or(default_max_ref_age_ms, |age| floored(age, min_age_ms))
                    }
                };

                // Check if the snapshot exists and is within the age limit
                if let Some(snapshot) = snapshot {
                    let ref_age_ms = now_reference_timestamp_ms.saturating_sub(snapshot.timestamp_ms());
                    if ref_age_ms <= max_ref_age_ms {
                        Some((name.clone(), ref_entry.clone()))
                    } else {
                        tracing::debug!(
                            "Removing expired ref {name}: snapshot {snapshot_id} is too old (age: {ref_age_ms} ms, max: {max_ref_age_ms} ms)",
                        );
                        None
                    }
                } else {
                    tracing::warn!("Removing invalid ref {name}: snapshot {snapshot_id} does not exist");
                    None
                }
            })
            .collect()
}

/// Computes the set of all snapshot IDs that should be retained across all branches.
/// Snapshots are retained without history, which is handled by [`compute_retained_refs`].
///
/// # Arguments
///
/// * `refs` - Collection of snapshot references to check
/// * `now_ms` - Current timestamp in milliseconds
/// * `default_expire_older_than_ms` - Default expiration cutoff timestamp
/// * `default_min_snapshots_to_keep` - Default minimum number of snapshots to keep
/// * `min_age_ms` - Floor for a branch's own maximum snapshot age
/// * `snapshot_lookup` - A function that looks up a snapshot by ID
///
/// # Returns
///
/// A `HashSet` of snapshot IDs that should be retained across all branches
fn compute_all_branch_snapshots_to_retain<F, S: ::std::hash::BuildHasher>(
    refs: &HashMap<String, SnapshotReference, S>,
    now_ms: i64,
    default_expire_older_than_ms: i64,
    default_min_snapshots_to_keep: i32,
    min_age_ms: Option<i64>,
    snapshot_lookup: F,
) -> HashSet<i64>
where
    F: Fn(i64) -> Option<SnapshotRef>,
{
    let mut branch_snapshots_to_retain = HashSet::new();

    // Iterate through all snapshot references
    for ref_entry in refs.values() {
        // Check if this is a branch reference
        if let SnapshotRetention::Branch {
            max_snapshot_age_ms,
            min_snapshots_to_keep,
            ..
        } = ref_entry.retention
        {
            let expire_snapshots_older_than = match max_snapshot_age_ms {
                Some(age) => now_ms.saturating_sub(floored(age, min_age_ms)),
                None => default_expire_older_than_ms,
            };
            let min_snapshots_to_keep_for_branch =
                min_snapshots_to_keep.unwrap_or(default_min_snapshots_to_keep);

            let branch_retained = compute_branch_snapshots_to_retain(
                ref_entry.snapshot_id,
                expire_snapshots_older_than,
                min_snapshots_to_keep_for_branch,
                &snapshot_lookup,
            );

            branch_snapshots_to_retain.extend(branch_retained);
        }
    }

    branch_snapshots_to_retain
}

/// Computes which snapshots in a branch should be retained based on:
/// - A minimum number of snapshots to keep
/// - A cutoff timestamp (snapshots older than this will be expired unless needed to meet the minimum)
///
/// # Arguments
///
/// * `snapshot_id` - The starting snapshot ID (typically the current branch head)
/// * `expire_snapshots_older_than` - Timestamp cutoff in milliseconds
/// * `min_snapshots_to_keep` - Minimum number of snapshots to keep regardless of age
/// * `snapshot_lookup` - A function that looks up a snapshot by ID
///
/// # Returns
///
/// A `HashSet` of snapshot IDs that should be retained
fn compute_branch_snapshots_to_retain<F>(
    snapshot_id: i64,
    expire_snapshots_older_than: i64,
    min_snapshots_to_keep: i32,
    snapshot_lookup: F,
) -> HashSet<i64>
where
    F: Fn(i64) -> Option<SnapshotRef>,
{
    let mut ids_to_retain = HashSet::new();

    if let Ok(ancestors) = ancestors_of(snapshot_id, &snapshot_lookup) {
        for ancestor in ancestors {
            // Keep if we haven't reached min snapshots to keep
            // or if the snapshot is newer than the cutoff timestamp
            if i32::try_from(ids_to_retain.len()).unwrap_or(i32::MAX) < min_snapshots_to_keep
                || ancestor.timestamp_ms() >= expire_snapshots_older_than
            {
                ids_to_retain.insert(ancestor.snapshot_id());
            } else {
                // If we've satisfied both conditions, we can stop traversing ancestors
                break;
            }
        }
    } else {
        // If snapshot doesn't exist or has no ancestors, return empty set
        tracing::warn!("Failed to find ancestors for snapshot {}", snapshot_id);
    }

    ids_to_retain
}

/// Computes which snapshots should be retained based on:
/// - Snapshots not referenced by any branch (including ancestors) or tag
/// - Snapshots not old enough to expire
///
/// # Arguments
///
/// * `refs` - Collection of snapshot references to check
/// * `snapshots` - Collection of all snapshots
/// * `default_expire_older_than` - Default expiration cutoff timestamp
/// * `snapshot_lookup` - A function that looks up a snapshot by ID
///
/// # Returns
///
/// A `HashSet` of unreferenced snapshot IDs that should be retained
fn unreferenced_snapshots_to_retain<F>(
    refs: &HashMap<String, SnapshotReference>,
    snapshots: impl Iterator<Item = SnapshotRef>,
    default_expire_older_than: i64,
    snapshot_lookup: F,
) -> HashSet<i64>
where
    F: Fn(i64) -> Option<SnapshotRef>,
{
    // Collect all referenced snapshot IDs
    let mut referenced_snapshots = HashSet::new();

    // Collect all snapshots referenced by branches (including their ancestors)
    // and tags (just the snapshot itself)
    for ref_entry in refs.values() {
        match ref_entry.retention {
            SnapshotRetention::Branch { .. } => {
                // For branches, include all ancestors
                if let Ok(ancestors) = ancestors_of(ref_entry.snapshot_id, &snapshot_lookup) {
                    for ancestor in ancestors {
                        referenced_snapshots.insert(ancestor.snapshot_id());
                    }
                }
            }
            SnapshotRetention::Tag { .. } => {
                // For tags, include just the referenced snapshot
                referenced_snapshots.insert(ref_entry.snapshot_id);
            }
        }
    }

    // Find all unreferenced snapshots that are not old enough to expire
    snapshots
        .filter_map(|snapshot| {
            if !referenced_snapshots.contains(&snapshot.snapshot_id())
                && snapshot.timestamp_ms() >= default_expire_older_than
            {
                Some(snapshot.snapshot_id())
            } else {
                None
            }
        })
        .collect()
}

#[derive(thiserror::Error, Debug)]
enum SnapshotError {
    #[error("Cannot find initial snapshot with id: {0}")]
    MissingInitialSnapshot(i64),
}

/// Returns an iterable of snapshots, starting from the snapshot with the specified ID and following
/// the parent relationship until a snapshot with no parent is found.
///
/// # Arguments
///
/// * `snapshot_id` - The ID of the snapshot to start from
/// * `lookup` - A function that looks up a snapshot by ID
///
/// # Returns
///
/// An iterator over snapshots, from the given snapshot to its oldest ancestor
///
/// # Errors
/// If the initial snapshot with the given ID cannot be found, returns a [`SnapshotError::MissingInitialSnapshot`].
fn ancestors_of<F>(
    snapshot_id: i64,
    lookup: F,
) -> Result<impl Iterator<Item = SnapshotRef>, SnapshotError>
where
    F: Fn(i64) -> Option<SnapshotRef>,
{
    let start = lookup(snapshot_id).ok_or(SnapshotError::MissingInitialSnapshot(snapshot_id))?;
    Ok(ancestors_of_inner(Some(start), lookup))
}

/// Returns an iterable of snapshots, starting from the specified snapshot and following the parent
/// relationship until a snapshot with no parent is found.
///
/// # Arguments
///
/// * `start` - The snapshot to start from. If this is None, returns an empty iterator.
/// * `lookup` - A function that looks up a snapshot by ID
///
/// # Returns
///
/// An iterator over snapshots, from the given snapshot to its oldest ancestor
fn ancestors_of_inner<F>(start: Option<SnapshotRef>, lookup: F) -> impl Iterator<Item = SnapshotRef>
where
    F: Fn(i64) -> Option<SnapshotRef>,
{
    // Use a struct to hold the iterator state
    struct AncestorIterator<F>
    where
        F: Fn(i64) -> Option<SnapshotRef>,
    {
        lookup: F,
        current: Option<SnapshotRef>,
        // Parents come from client commits and may loop back.
        visited: HashSet<i64>,
    }

    impl<F> Iterator for AncestorIterator<F>
    where
        F: Fn(i64) -> Option<SnapshotRef>,
    {
        type Item = SnapshotRef;

        fn next(&mut self) -> Option<Self::Item> {
            // If there's no current snapshot, we're at the end
            let current_id = self.current.as_ref()?.snapshot_id();
            if !self.visited.insert(current_id) {
                tracing::warn!("Snapshot {current_id} is its own ancestor; stopping the walk");
                self.current = None;
                return None;
            }

            // Get the current snapshot to return
            let snapshot = self.current.clone();

            // Move to the parent for the next iteration
            if let Some(current_snapshot) = &self.current {
                if let Some(parent_id) = current_snapshot.parent_snapshot_id() {
                    self.current = (self.lookup)(parent_id);
                } else {
                    // This snapshot has no parent, so we're at the end
                    self.current = None;
                }
            }

            // Return the current snapshot
            snapshot
        }
    }

    // Create and return the iterator
    AncestorIterator {
        lookup,
        current: start,
        visited: HashSet::new(),
    }
}

#[cfg(test)]
mod tests {
    use std::sync::Arc;

    use iceberg::spec::{Operation, Snapshot, Summary};

    use super::*;

    const NOW_MS: i64 = 1_700_000_000_000;
    const HOUR_MS: i64 = 3_600_000;

    fn create_snapshot(
        id: i64,
        parent_id: Option<i64>,
        timestamp_ms: i64,
        sequence_number: Option<i64>,
    ) -> Snapshot {
        Snapshot::builder()
            .with_snapshot_id(id)
            .with_parent_snapshot_id(parent_id)
            .with_timestamp_ms(timestamp_ms)
            .with_sequence_number(sequence_number.unwrap_or(id))
            .with_schema_id(0)
            .with_manifest_list(format!("/snap-{id}.avro"))
            .with_summary(Summary {
                operation: Operation::Append,
                additional_properties: HashMap::new(),
            })
            .build()
    }

    fn properties(pairs: &[(&str, &str)]) -> HashMap<String, String> {
        pairs
            .iter()
            .map(|(key, value)| ((*key).to_string(), (*value).to_string()))
            .collect()
    }

    #[test]
    fn table_retention_reads_each_property_into_its_field() {
        assert_eq!(
            TableRetention::from_properties(&HashMap::<String, String>::new()),
            Ok(TableRetention::default())
        );
        assert_eq!(
            TableRetention::from_properties(&properties(&[
                (TableProperties::PROPERTY_MAX_SNAPSHOT_AGE_MS, "1"),
                (TableProperties::PROPERTY_MAX_REF_AGE_MS, "2"),
                (TableProperties::PROPERTY_MIN_SNAPSHOTS_TO_KEEP, "3"),
            ])),
            Ok(TableRetention {
                max_snapshot_age_ms: Some(1),
                max_ref_age_ms: Some(2),
                min_snapshots_to_keep: Some(3),
            })
        );
    }

    #[test]
    fn retention_values_that_do_not_parse_refuse_the_table() {
        for (key, value) in [
            (TableProperties::PROPERTY_MAX_SNAPSHOT_AGE_MS, "30d"),
            (
                TableProperties::PROPERTY_MAX_SNAPSHOT_AGE_MS,
                "9223372036854775808",
            ),
            (TableProperties::PROPERTY_MAX_REF_AGE_MS, "2592000000L"),
            (TableProperties::PROPERTY_MIN_SNAPSHOTS_TO_KEEP, " 5"),
            (
                TableProperties::PROPERTY_MIN_SNAPSHOTS_TO_KEEP,
                "2147483648",
            ),
        ] {
            assert_eq!(
                RetentionPolicy::resolve(
                    &properties(&[(key, value)]),
                    &ExpireSnapshotsSettings::default()
                ),
                Err(InvalidTablePropertyError {
                    key,
                    value: value.to_string()
                }),
                "{key}={value}"
            );
        }
    }

    /// Table values win over the settings, and only table values are raised to the floor.
    #[test]
    fn the_floor_applies_to_table_values_only() {
        let settings = ExpireSnapshotsSettings {
            default_max_snapshot_age_ms: 1000,
            default_min_snapshots_to_keep: 2,
            max_ref_age_ms: Some(1000),
        };
        assert_eq!(
            RetentionPolicy::resolve(&HashMap::<String, String>::new(), &settings),
            Ok(RetentionPolicy {
                max_snapshot_age_ms: 1000,
                max_ref_age_ms: 1000,
                min_snapshots_to_keep: 2,
                min_age_ms: Some(MIN_AGE_MS),
            })
        );
        let table = [
            (TableProperties::PROPERTY_MAX_SNAPSHOT_AGE_MS, "1"),
            (TableProperties::PROPERTY_MAX_REF_AGE_MS, "2"),
            (TableProperties::PROPERTY_MIN_SNAPSHOTS_TO_KEEP, "3"),
        ];
        assert_eq!(
            RetentionPolicy::resolve(&properties(&table), &settings),
            Ok(RetentionPolicy {
                max_snapshot_age_ms: MIN_AGE_MS,
                max_ref_age_ms: MIN_AGE_MS,
                min_snapshots_to_keep: 3,
                min_age_ms: Some(MIN_AGE_MS),
            })
        );
        let mut switched = table.to_vec();
        switched.push((
            LAKEKEEPER_EXPIRE_SNAPSHOTS_DISABLE_MIN_AGE_CHECK_PROPERTY,
            "true",
        ));
        assert_eq!(
            RetentionPolicy::resolve(&properties(&switched), &settings),
            Ok(RetentionPolicy {
                max_snapshot_age_ms: 1,
                max_ref_age_ms: 2,
                min_snapshots_to_keep: 3,
                min_age_ms: None,
            })
        );
    }

    #[test]
    fn default_settings_are_icebergs() {
        assert_eq!(
            RetentionPolicy::resolve(
                &HashMap::<String, String>::new(),
                &ExpireSnapshotsSettings::default()
            ),
            Ok(RetentionPolicy {
                max_snapshot_age_ms: 5 * 24 * HOUR_MS,
                max_ref_age_ms: i64::MAX,
                min_snapshots_to_keep: 1,
                min_age_ms: Some(MIN_AGE_MS),
            })
        );
    }

    #[test]
    fn gc_and_the_expire_switch_read_truthy_values() {
        assert!(is_gc_enabled(&HashMap::<String, String>::new()));
        assert!(is_gc_enabled(&properties(&[(
            TableProperties::PROPERTY_GC_ENABLED,
            "TRUE"
        )])));
        assert!(!is_gc_enabled(&properties(&[(
            TableProperties::PROPERTY_GC_ENABLED,
            "false"
        )])));
        assert_eq!(
            is_expire_snapshots_enabled(&HashMap::<String, String>::new()),
            None
        );
        assert_eq!(
            is_expire_snapshots_enabled(&properties(&[(
                LAKEKEEPER_EXPIRE_SNAPSHOTS_ENABLED_PROPERTY,
                "off"
            )])),
            Some(false)
        );
    }

    #[test]
    fn test_compute_retained_refs_always_keeps_main() {
        let now_reference_timestamp_ms = NOW_MS;

        // Create a sample snapshot
        let snapshot = create_snapshot(2, None, now_reference_timestamp_ms - 1_000_000, Some(0));

        // Create a reference for the main branch
        let snapshot_ref = SnapshotReference {
            snapshot_id: 2,
            retention: SnapshotRetention::Branch {
                max_ref_age_ms: None,
                min_snapshots_to_keep: None,
                max_snapshot_age_ms: None,
            },
        };

        // Create the references map and snapshots map
        let refs_map = HashMap::from([(MAIN_BRANCH.to_string(), snapshot_ref)]);
        let snapshots_map = HashMap::from([(2, Arc::new(snapshot) as SnapshotRef)]);

        // Use HashMap's get method for snapshot lookup
        let snapshot_lookup = |id: i64| snapshots_map.get(&id).cloned();

        let retained_refs = compute_retained_refs(
            &refs_map,
            snapshot_lookup,
            10,
            now_reference_timestamp_ms,
            None,
        );
        assert_eq!(retained_refs.len(), 1);
        assert!(retained_refs.contains_key(MAIN_BRANCH));
    }

    #[test]
    fn test_compute_retained_refs_with_branch_custom_retention() {
        let now_reference_timestamp_ms = NOW_MS;

        let old_snapshot =
            create_snapshot(2, None, now_reference_timestamp_ms - 1_000_000, Some(1)); // 1000 seconds old

        // Create snapshots with different ages
        let recent_snapshot =
            create_snapshot(3, None, now_reference_timestamp_ms - 100_000, Some(2)); // 100 seconds old

        // Branch with custom retention: max age 500 seconds
        let custom_ref = SnapshotReference {
            snapshot_id: 3,
            retention: SnapshotRetention::Branch {
                max_ref_age_ms: Some(500_000), // 500 seconds
                min_snapshots_to_keep: None,
                max_snapshot_age_ms: None,
            },
        };

        // Branch with custom retention but expired: max age 50 seconds, snapshot is 100 seconds old
        let expired_custom_ref = SnapshotReference {
            snapshot_id: 3,
            retention: SnapshotRetention::Branch {
                max_ref_age_ms: Some(50_000), // 50 seconds
                min_snapshots_to_keep: None,
                max_snapshot_age_ms: None,
            },
        };

        // Branch with default retention - should use the default max_ref_age_ms of 10 seconds
        let old_ref = SnapshotReference {
            snapshot_id: 2,
            retention: SnapshotRetention::Branch {
                max_ref_age_ms: None,
                min_snapshots_to_keep: None,
                max_snapshot_age_ms: None,
            },
        };

        // Create references map and snapshots map
        let refs_map = HashMap::from([
            ("custom-branch".to_string(), custom_ref),
            ("expired-custom-branch".to_string(), expired_custom_ref),
            ("old-branch".to_string(), old_ref),
        ]);

        // Create a map of snapshot IDs to snapshots
        let snapshots_map = HashMap::from([
            (2, Arc::new(old_snapshot) as SnapshotRef),
            (3, Arc::new(recent_snapshot) as SnapshotRef),
        ]);

        // Use HashMap's get method for snapshot lookup
        let snapshot_lookup = |id: i64| snapshots_map.get(&id).cloned();

        let default_max_ref_age_ms = 10_000; // 10 seconds

        let retained_refs = compute_retained_refs(
            &refs_map,
            snapshot_lookup,
            default_max_ref_age_ms,
            now_reference_timestamp_ms,
            None,
        );

        // Only the custom-branch with 500 second retention should be kept
        assert_eq!(retained_refs.len(), 1);
        assert!(retained_refs.contains_key("custom-branch"));
        assert!(!retained_refs.contains_key("expired-custom-branch"));
        assert!(!retained_refs.contains_key("old-branch"));
    }

    #[test]
    fn test_compute_retained_refs_with_tag_retention() {
        let now_reference_timestamp_ms = NOW_MS;

        // Create snapshots with different ages
        let snapshot = create_snapshot(2, None, now_reference_timestamp_ms - 100_000, Some(0)); // 100 seconds old

        // Tag with custom retention: max age 500 seconds
        let retained_tag_ref = SnapshotReference {
            snapshot_id: 2,
            retention: SnapshotRetention::Tag {
                max_ref_age_ms: Some(500_000), // 500 seconds
            },
        };

        // Tag with custom retention but expired: max age 50 seconds, snapshot is 100 seconds old
        let expired_tag_ref = SnapshotReference {
            snapshot_id: 2,
            retention: SnapshotRetention::Tag {
                max_ref_age_ms: Some(50_000), // 50 seconds
            },
        };

        // Tag with default retention - should use the default max_ref_age_ms of 10 seconds
        let default_tag_ref = SnapshotReference {
            snapshot_id: 2,
            retention: SnapshotRetention::Tag {
                max_ref_age_ms: None,
            },
        };

        // Create references map
        let refs_map = HashMap::from([
            ("retained-tag".to_string(), retained_tag_ref),
            ("expired-tag".to_string(), expired_tag_ref),
            ("default-tag".to_string(), default_tag_ref),
        ]);

        // Create a map of snapshot IDs to snapshots
        let snapshots_map = HashMap::from([(2, Arc::new(snapshot) as SnapshotRef)]);

        // Use HashMap's get method for snapshot lookup
        let snapshot_lookup = |id: i64| snapshots_map.get(&id).cloned();

        let default_max_ref_age_ms = 10_000; // 10 seconds

        let retained_refs = compute_retained_refs(
            &refs_map,
            snapshot_lookup,
            default_max_ref_age_ms,
            now_reference_timestamp_ms,
            None,
        );

        // Only the retained-tag with 500 second retention should be kept
        assert_eq!(retained_refs.len(), 1);
        assert!(retained_refs.contains_key("retained-tag"));
        assert!(!retained_refs.contains_key("expired-tag"));
        assert!(!retained_refs.contains_key("default-tag"));
    }

    #[test]
    fn test_compute_retained_refs_exact_age_boundary() {
        let now_reference_timestamp_ms = NOW_MS;

        // Snapshot exactly at the boundary
        let boundary_snapshot =
            create_snapshot(2, None, now_reference_timestamp_ms - 100_000, Some(3));

        // Reference with retention exactly matching snapshot age
        let boundary_ref = SnapshotReference {
            snapshot_id: 2,
            retention: SnapshotRetention::Branch {
                max_ref_age_ms: Some(100_000), // Exactly 100 seconds, same as snapshot age
                min_snapshots_to_keep: None,
                max_snapshot_age_ms: None,
            },
        };

        // Create references map with just the boundary reference
        let refs_map = HashMap::from([("boundary-ref".to_string(), boundary_ref)]);

        // Create a map of snapshot IDs to snapshots
        let snapshots_map = HashMap::from([(2, Arc::new(boundary_snapshot) as SnapshotRef)]);

        // Use HashMap's get method for snapshot lookup
        let snapshot_lookup = |id: i64| snapshots_map.get(&id).cloned();

        let retained_refs = compute_retained_refs(
            &refs_map,
            snapshot_lookup,
            10_000, // Default doesn't matter here
            now_reference_timestamp_ms,
            None,
        );

        // Boundary-ref should be kept as the age is exactly at the retention limit
        assert_eq!(retained_refs.len(), 1);
        assert!(retained_refs.contains_key("boundary-ref"));
    }

    #[test]
    fn test_compute_branch_snapshots_to_retain() {
        let now_ms = NOW_MS;

        // Create a chain of snapshots with different ages
        let snapshot1 = create_snapshot(1, None, now_ms - 1_000_000, None); // 1000 seconds old (oldest)
        let snapshot2 = create_snapshot(2, Some(1), now_ms - 500_000, None); // 500 seconds old (middle)
        let snapshot3 = create_snapshot(3, Some(2), now_ms - 100_000, None); // 100 seconds old (newest)

        // Create a map of snapshot IDs to snapshots
        let snapshots_map = HashMap::from([
            (1, Arc::new(snapshot1) as SnapshotRef),
            (2, Arc::new(snapshot2) as SnapshotRef),
            (3, Arc::new(snapshot3) as SnapshotRef),
        ]);

        // Use HashMap's get method for snapshot lookup
        let snapshot_lookup = |id: i64| snapshots_map.get(&id).cloned();

        // Compute snapshots to retain for a branch with custom retention policy
        let retained_snapshots = compute_branch_snapshots_to_retain(
            3,                // Start with the latest snapshot ID
            now_ms - 200_000, // Cutoff timestamp: 200 seconds before now
            2,                // Minimum snapshots to keep
            snapshot_lookup,  // Snapshot lookup function
        );

        // Snapshot 3 should be retained as it's the latest
        assert!(retained_snapshots.contains(&3));
        // Snapshot 2 should be retained to satisfy the minimum snapshot requirement
        assert!(retained_snapshots.contains(&2));
        // Snapshot 1 should NOT be retained as it's older than the cutoff and not needed for min count
        assert!(!retained_snapshots.contains(&1));
    }

    #[test]
    fn test_compute_all_branch_snapshots_to_retain() {
        let now_ms = NOW_MS;

        // Create snapshots with different ages
        let snapshot1 = create_snapshot(1, None, now_ms - 1_000_000, None); // 1000 seconds old
        let snapshot2 = create_snapshot(2, Some(1), now_ms - 500_000, None); // 500 seconds old
        let snapshot3 = create_snapshot(3, Some(2), now_ms - 100_000, None); // 100 seconds old
        let snapshot4 = create_snapshot(4, None, now_ms - 100_000, None); // 100 seconds old (different branch)
        let snapshot5 = create_snapshot(5, Some(4), now_ms - 50_000, None); // 50 seconds old

        // Create snapshot references map
        let refs = HashMap::from([
            // Branch with custom retention policy - max age: 200s, min snapshots: 1
            (
                "branch-1".to_string(),
                SnapshotReference {
                    snapshot_id: 3,
                    retention: SnapshotRetention::Branch {
                        max_ref_age_ms: None, // Use default
                        min_snapshots_to_keep: None,
                        max_snapshot_age_ms: None,
                    },
                },
            ),
            // Branch with different retention policy - max age: 600s, min snapshots: 2
            (
                "branch-2".to_string(),
                SnapshotReference {
                    snapshot_id: 5,
                    retention: SnapshotRetention::Branch {
                        max_ref_age_ms: None,
                        min_snapshots_to_keep: Some(1), // Overwrite default, branch has precedence
                        max_snapshot_age_ms: Some(75_000), // 75 seconds
                    },
                },
            ),
            // Tag reference (should be ignored by this function)
            (
                "tag".to_string(),
                SnapshotReference {
                    snapshot_id: 2,
                    retention: SnapshotRetention::Tag {
                        max_ref_age_ms: Some(1_000_000),
                    },
                },
            ),
        ]);

        // Create snapshots map
        let snapshots_map = HashMap::from([
            (1, Arc::new(snapshot1) as SnapshotRef),
            (2, Arc::new(snapshot2) as SnapshotRef),
            (3, Arc::new(snapshot3) as SnapshotRef),
            (4, Arc::new(snapshot4) as SnapshotRef),
            (5, Arc::new(snapshot5) as SnapshotRef),
        ]);

        // Use HashMap's get method for snapshot lookup
        let snapshot_lookup = |id: i64| snapshots_map.get(&id).cloned();

        // Default values
        let default_expire_older_than_ms = now_ms - 300_000; // 300 seconds
        let default_min_snapshots_to_keep = 2;

        // Calculate all branch snapshots to retain
        let retained = compute_all_branch_snapshots_to_retain(
            &refs,
            now_ms,
            default_expire_older_than_ms,
            default_min_snapshots_to_keep,
            None,
            snapshot_lookup,
        );

        // Expected to retain:
        // - From branch-1: snapshot 3 & 2
        // - From branch-2: snapshot 5 (older than the 600s limit but kept due to min count)
        assert_eq!(retained, HashSet::from([2, 3, 5]));
    }

    #[test]
    fn test_unreferenced_snapshots_to_retain() {
        let now_ms = NOW_MS;
        let cutoff = now_ms - 500_000; // 500 seconds ago

        // Create snapshots with different ages
        let old_snapshot = create_snapshot(1, None, now_ms - 600_000, None); // 600 seconds old (older than cutoff, but ancestor of branch)
        let recent_snapshot1 = create_snapshot(2, Some(1), now_ms - 550_000, None); // 550 seconds old (older than cutoff)
        let recent_snapshot2 = create_snapshot(3, Some(2), now_ms - 200_000, None); // 200 seconds old (newer than cutoff)
        let branch_snapshot = create_snapshot(4, Some(1), now_ms - 100_000, None); // 100 seconds old (in a branch)

        // Create snapshots map
        let snapshots_map = HashMap::from([
            (1, Arc::new(old_snapshot) as SnapshotRef),
            (2, Arc::new(recent_snapshot1) as SnapshotRef),
            (3, Arc::new(recent_snapshot2) as SnapshotRef),
            (4, Arc::new(branch_snapshot) as SnapshotRef),
        ]);

        // Create reference for one branch only
        let refs_map = HashMap::from([(
            "branch".to_string(),
            SnapshotReference {
                snapshot_id: 4,
                retention: SnapshotRetention::Branch {
                    max_ref_age_ms: None,
                    min_snapshots_to_keep: None,
                    max_snapshot_age_ms: None,
                },
            },
        )]);

        // Use HashMap's get method for snapshot lookup
        let snapshot_lookup = |id: i64| snapshots_map.get(&id).cloned();

        // Calculate unreferenced snapshots to retain
        let retained = unreferenced_snapshots_to_retain(
            &refs_map,
            snapshots_map.values().cloned(),
            cutoff,
            snapshot_lookup,
        );

        assert_eq!(retained, HashSet::from([3]));
    }

    /// The floor raises a ref's own `max-ref-age-ms`. The default comes floored from `try_new`.
    #[test]
    fn compute_retained_refs_raises_a_ref_age_below_the_floor() {
        let now_ms = NOW_MS;
        let two_hours_old = create_snapshot(2, None, now_ms - 2 * HOUR_MS, Some(0));
        let snapshots_map = HashMap::from([(2, Arc::new(two_hours_old) as SnapshotRef)]);
        let refs = HashMap::from([
            (
                "own".to_string(),
                SnapshotReference {
                    snapshot_id: 2,
                    retention: SnapshotRetention::Tag {
                        max_ref_age_ms: Some(HOUR_MS),
                    },
                },
            ),
            (
                "default".to_string(),
                SnapshotReference {
                    snapshot_id: 2,
                    retention: SnapshotRetention::Tag {
                        max_ref_age_ms: None,
                    },
                },
            ),
        ]);
        for (min_age_ms, kept) in [(None, vec![]), (Some(MIN_AGE_MS), vec!["own"])] {
            let mut retained: Vec<String> = compute_retained_refs(
                &refs,
                |id| snapshots_map.get(&id).cloned(),
                HOUR_MS,
                now_ms,
                min_age_ms,
            )
            .into_keys()
            .collect();
            retained.sort();
            assert_eq!(retained, kept, "{min_age_ms:?}");
        }
    }

    /// The floor raises a branch's own `max-snapshot-age-ms`.
    #[test]
    fn branch_snapshot_age_below_the_floor_is_raised() {
        let now_ms = NOW_MS;
        let snapshots_map = HashMap::from([
            (
                1,
                Arc::new(create_snapshot(1, None, now_ms - 3 * HOUR_MS, None)) as SnapshotRef,
            ),
            (
                2,
                Arc::new(create_snapshot(2, Some(1), now_ms - 2 * HOUR_MS, None)) as SnapshotRef,
            ),
        ]);
        let refs = HashMap::from([(
            "dev".to_string(),
            SnapshotReference {
                snapshot_id: 2,
                retention: SnapshotRetention::branch(Some(1), Some(HOUR_MS), None),
            },
        )]);
        for (min_age_ms, kept) in [
            (None, HashSet::from([2])),
            (Some(MIN_AGE_MS), HashSet::from([1, 2])),
        ] {
            let retained = compute_all_branch_snapshots_to_retain(
                &refs,
                now_ms,
                now_ms,
                1,
                min_age_ms,
                |id| snapshots_map.get(&id).cloned(),
            );
            assert_eq!(retained, kept, "{min_age_ms:?}");
        }
    }

    // Helper function to set up a chain of snapshots for testing
    fn setup_snapshot_chain() -> (
        HashMap<i64, SnapshotRef>,
        impl Fn(i64) -> Option<SnapshotRef>,
    ) {
        // Create a chain of snapshots: 4 <- 3 <- 2 <- 1 (where 1 is the oldest)
        let snapshot1 = create_snapshot(1, None, 1000, None);
        let snapshot2 = create_snapshot(2, Some(1), 2000, None);
        let snapshot3 = create_snapshot(3, Some(2), 3000, None);
        let snapshot4 = create_snapshot(4, Some(3), 4000, None);

        let snapshots_map = HashMap::from([
            (1, Arc::new(snapshot1) as SnapshotRef),
            (2, Arc::new(snapshot2) as SnapshotRef),
            (3, Arc::new(snapshot3) as SnapshotRef),
            (4, Arc::new(snapshot4) as SnapshotRef),
        ]);

        // Clone the map so we can move one instance into the closure
        let snapshots_map_for_lookup = snapshots_map.clone();
        let lookup = move |id: i64| snapshots_map_for_lookup.get(&id).cloned();

        (snapshots_map, lookup)
    }

    #[test]
    fn test_ancestors_of() {
        let (_, lookup) = setup_snapshot_chain();

        // Start with snapshot 4 and traverse ancestors
        let ancestors: Vec<i64> = ancestors_of(4, &lookup)
            .unwrap()
            .map(|snapshot| snapshot.snapshot_id())
            .collect();

        // Should include the starting snapshot and all its ancestors
        assert_eq!(ancestors, vec![4, 3, 2, 1]);

        // Start with snapshot 2 and traverse ancestors
        let ancestors: Vec<i64> = ancestors_of(2, &lookup)
            .unwrap()
            .map(|snapshot| snapshot.snapshot_id())
            .collect();

        // Should include the starting snapshot 2 and its ancestor 1
        assert_eq!(ancestors, vec![2, 1]);

        // Start with snapshot 1 (no ancestors)
        let ancestors: Vec<i64> = ancestors_of(1, &lookup)
            .unwrap()
            .map(|snapshot| snapshot.snapshot_id())
            .collect();

        // Should include only the starting snapshot 1
        assert_eq!(ancestors, vec![1]);

        // Returns an error if the starting snapshot doesn't exist.
        let res = ancestors_of(42, &lookup);
        assert!(res.is_err_and(|e| matches!(e, SnapshotError::MissingInitialSnapshot(42))));
    }

    #[test]
    fn test_ancestors_of_with_missing_parent() {
        let (_, lookup) = setup_snapshot_chain();

        // Create a lookup function that will fail to find snapshot 2
        let custom_lookup = |id: i64| -> Option<SnapshotRef> {
            if id == 2 {
                None // Simulating a missing snapshot
            } else {
                lookup(id)
            }
        };

        // Start with snapshot 3
        let ancestors: Vec<i64> = ancestors_of(3, &custom_lookup)
            .unwrap()
            .map(|snapshot| snapshot.snapshot_id())
            .collect();

        // Should only include 3 since its parent (2) is "missing"
        assert_eq!(ancestors, vec![3]);
    }

    #[test]
    fn test_ancestors_of_first_element_is_starting_snapshot() {
        let (_, lookup) = setup_snapshot_chain();

        // Start with snapshot 3 and traverse ancestors
        let mut ancestors_iter = ancestors_of(3, &lookup).unwrap();

        // First element should be the starting snapshot
        let first = ancestors_iter.next();
        assert!(first.is_some());
        assert_eq!(first.unwrap().snapshot_id(), 3);

        // Second element should be its parent
        let second = ancestors_iter.next();
        assert!(second.is_some());
        assert_eq!(second.unwrap().snapshot_id(), 2);
    }

    /// Parents come from client commits. A chain that loops back must still end.
    #[test]
    fn test_ancestor_walks_stop_on_cycles() {
        let snapshots: HashMap<i64, SnapshotRef> = [
            create_snapshot(1, Some(1), 1000, None),
            create_snapshot(2, Some(3), 2000, None),
            create_snapshot(3, Some(2), 3000, None),
        ]
        .into_iter()
        .map(|snapshot| (snapshot.snapshot_id(), Arc::new(snapshot)))
        .collect();
        let lookup = |id: i64| snapshots.get(&id).cloned();
        let ancestor_ids = |start: i64| {
            ancestors_of(start, lookup)
                .expect("snapshot exists")
                .map(|snapshot| snapshot.snapshot_id())
                .collect::<Vec<_>>()
        };

        assert_eq!(ancestor_ids(1), vec![1]);
        assert_eq!(ancestor_ids(3), vec![3, 2]);
    }
}
