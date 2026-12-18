use std::{
    collections::{BTreeSet, HashMap, HashSet},
    fmt::Write as _,
    str::FromStr as _,
    sync::LazyLock,
};

use axum_prometheus::metrics;
use iceberg::{
    TableRequirement, TableUpdate,
    spec::{FormatVersion, MAIN_BRANCH, SchemaRef, Snapshot, SnapshotLog, TableMetadata},
};
use iceberg_ext::{
    catalog::TableUpdateKind,
    spec::{TableMetadataBuildResult, TableMetadataBuilder},
};
use lakekeeper_io::Location;

use crate::{
    CONFIG, WarehouseId,
    server::tables::create_table::ensure_format_version_allowed,
    service::{AllowedFormatVersions, ErrorModel, IcebergErrorResponse, Result},
};

/// Table properties that must not be modified or removed once set.
///
/// Per the Iceberg spec, catalogs must ensure these properties are immutable
/// after table creation. See: <https://iceberg.apache.org/docs/nightly/encryption/#catalog-security-requirements>
const IMMUTABLE_TABLE_PROPERTIES: &[&str] = &["encryption.key-id"];

/// Reject any `UpgradeFormatVersion` update whose target version is not permitted
/// by the warehouse policy. Only the upgrade action is checked, so tightening a
/// policy does not retroactively block writes to existing tables.
pub(crate) fn ensure_format_version_upgrades_allowed(
    updates: &[TableUpdate],
    allowed_format_versions: &AllowedFormatVersions,
) -> Result<()> {
    for update in updates {
        if let TableUpdate::UpgradeFormatVersion { format_version } = update {
            ensure_format_version_allowed(*format_version, allowed_format_versions)?;
        }
    }
    Ok(())
}

/// Reject a commit that would rebind an existing schema id to different content.
///
/// Iceberg treats a schema id as an immutable handle to a fixed set of columns, and the
/// normalized schema store diffs stored schemas by id — so silently changing the content of a
/// shared id would leave stale columns persisted (and desync any identity keyed on them).
/// Ordinary schema evolution never trips this (new content always gets a fresh id), but a commit
/// that removes a schema and adds another in the same request can make the builder recycle the
/// freed id onto different content. Compare by structural content (fields + identifier ids),
/// ignoring the id itself — mirrors iceberg's own `is_same_schema`.
pub(crate) fn ensure_schema_content_stable<'a>(
    previous: impl Iterator<Item = &'a SchemaRef>,
    new: impl Iterator<Item = &'a SchemaRef>,
) -> Result<()> {
    let previous: HashMap<i32, &SchemaRef> = previous.map(|s| (s.schema_id(), s)).collect();
    for n in new {
        let Some(p) = previous.get(&n.schema_id()) else {
            continue;
        };
        // Compare identifier fields as a SET: `identifier_field_ids()` iterates a randomized HashSet,
        // so an order-sensitive comparison would spuriously differ for the same set. Sort both.
        let (mut p_ids, mut n_ids): (Vec<i32>, Vec<i32>) = (
            p.identifier_field_ids().collect(),
            n.identifier_field_ids().collect(),
        );
        p_ids.sort_unstable();
        n_ids.sort_unstable();
        if p.as_struct() != n.as_struct() || p_ids != n_ids {
            return Err(ErrorModel::bad_request(
                format!(
                    "Commit would reassign schema id {} to different content; schema ids are immutable.",
                    n.schema_id()
                ),
                "SchemaIdContentChanged",
                None,
            )
            .into());
        }
    }
    Ok(())
}

/// Apply the commits to table metadata.
///
/// Snapshot times and `last-updated-ms` follow [`CommitTimes`]. A new snapshot must continue
/// the table ([`ensure_snapshot_continues_table`]), and the files that new snapshots and
/// statistics name must be inside the table location.
pub(super) fn apply_commit(
    metadata: TableMetadata,
    metadata_location: Option<&Location>,
    requirements: &[TableRequirement],
    updates: Vec<TableUpdate>,
    clock: CommitClock,
) -> Result<AppliedCommit> {
    // Check requirements
    requirements
        .iter()
        .map(|r| {
            r.check(metadata_location.map(|_| &metadata)).map_err(|e| {
                ErrorModel::conflict(e.to_string(), e.kind().to_string(), Some(Box::new(e))).into()
            })
        })
        .collect::<Result<Vec<_>>>()?;

    // Store data of current metadata to prevent disallowed changes
    let previous = PreviousTable::of(&metadata)?;
    // Snapshot the persisted schemas before the builder consumes `metadata`, to guard against a
    // commit that recycles a schema id onto different content (see `ensure_schema_content_stable`).
    let previous_schemas: Vec<SchemaRef> = metadata.schemas_iter().cloned().collect();
    let mut checks = CommitChecks {
        refs: CommitRefs::new(&metadata, &updates),
        times: CommitTimes::new(&metadata, clock),
        counters: TableCounters::of(&metadata),
    };

    let mut builder = TableMetadataBuilder::new_from_metadata(
        metadata,
        metadata_location.map(std::string::ToString::to_string),
    );

    // Update!
    for update in updates {
        tracing::debug!("Applying update: '{}'", TableUpdateKind::from(&update));
        builder = apply_checked_update(update, builder, &previous, &mut checks)?;
    }
    let TableMetadataBuildResult {
        metadata: built,
        changes,
        expired_metadata_logs,
    } = builder.build().map_err(|e| {
        tracing::debug!("Table metadata build failed: {}", e);
        let msg = e.message().to_string();
        IcebergErrorResponse::from(ErrorModel::bad_request(
            msg,
            "InvalidTableMetadata",
            Some(Box::new(e)),
        ))
    })?;
    let build_result = TableMetadataBuildResult {
        metadata: checks.times.with_commit_times(built)?,
        changes,
        expired_metadata_logs,
    };
    checks
        .counters
        .ensure_built_as_counted(&build_result.metadata)?;
    checks
        .times
        .ensure_added_snapshot_schemas_exist(&build_result.metadata)?;
    ensure_schema_content_stable(
        previous_schemas.iter(),
        build_result.metadata.schemas_iter(),
    )?;
    tracing::debug!(
        "Table metadata updated, at: {}",
        build_result.metadata.last_updated_ms()
    );
    Ok(AppliedCommit {
        build: build_result,
        moved_snapshot_times: checks.times.moved,
    })
}

/// The result of [`apply_commit`].
#[derive(Debug)]
pub(super) struct AppliedCommit {
    pub(super) build: TableMetadataBuildResult,
    /// Snapshot times the commit moved by more than clients tolerate. Report them with
    /// [`MovedTime::report`] once the commit is stored.
    pub(super) moved_snapshot_times: Vec<MovedTime>,
}

/// What a commit must not change, captured before the builder consumes the metadata.
struct PreviousTable {
    location: Location,
    uuid: uuid::Uuid,
    immutable_properties: HashMap<&'static str, String>,
    /// Paths of the statistics and partition statistics files the table references.
    statistics_paths: HashSet<String>,
}

impl PreviousTable {
    fn of(metadata: &TableMetadata) -> Result<Self> {
        let location = Location::from_str(metadata.location()).map_err(|e| {
            ErrorModel::internal(
                format!("Invalid table location in DB: {e}"),
                "InvalidTableLocation",
                Some(Box::new(e)),
            )
        })?;
        Ok(Self {
            location,
            uuid: metadata.uuid(),
            immutable_properties: IMMUTABLE_TABLE_PROPERTIES
                .iter()
                .filter_map(|&key| metadata.properties().get(key).map(|val| (key, val.clone())))
                .collect(),
            statistics_paths: metadata
                .statistics_iter()
                .map(|s| s.statistics_path.clone())
                .chain(
                    metadata
                        .partition_statistics_iter()
                        .map(|s| s.statistics_path.clone()),
                )
                .collect(),
        })
    }

    /// Refuse a statistics file outside the table location, unless the table already
    /// references it.
    fn ensure_statistics_path_allowed(&self, path: &str, kind: &str) -> Result<()> {
        if self.statistics_paths.contains(path) {
            return Ok(());
        }
        ensure_inside_table_location(
            path,
            &self.location,
            kind,
            "StatisticsFileOutsideTableLocation",
        )
    }
}

/// Check one update of a commit and apply it to `builder`.
fn apply_checked_update(
    update: TableUpdate,
    builder: TableMetadataBuilder,
    previous: &PreviousTable,
    checks: &mut CommitChecks,
) -> Result<TableMetadataBuilder> {
    let update = match update {
        TableUpdate::AddSnapshot { snapshot } => TableUpdate::AddSnapshot {
            snapshot: admit_snapshot(&snapshot, previous, checks)?,
        },
        update => update,
    };
    match &update {
        TableUpdate::SetSnapshotRef {
            ref_name,
            reference,
        } => {
            if ref_name == MAIN_BRANCH && !reference.is_branch() {
                return Err(ErrorModel::bad_request(
                    "Cannot set main to a tag, it must be a branch",
                    "MainRefMustBeBranch",
                    None,
                )
                .into());
            }
            checks.times.set_ref(ref_name, reference.snapshot_id)?;
            checks.refs.set(ref_name, reference.snapshot_id);
        }
        TableUpdate::RemoveSnapshotRef { ref_name } => checks.refs.remove(ref_name),
        TableUpdate::RemoveSnapshots { snapshot_ids } => {
            checks.refs.remove_snapshots(snapshot_ids)?;
            checks.times.remove_snapshots(snapshot_ids);
        }
        TableUpdate::UpgradeFormatVersion { format_version } => {
            checks.counters.upgrade_format_version(*format_version);
        }
        TableUpdate::AddEncryptionKey { .. } => {
            checks.counters.ensure_format_version_3("Encryption keys")?;
        }
        TableUpdate::SetStatistics { statistics } => {
            previous
                .ensure_statistics_path_allowed(&statistics.statistics_path, "statistics file")?;
        }
        TableUpdate::SetPartitionStatistics {
            partition_statistics,
        } => {
            previous.ensure_statistics_path_allowed(
                &partition_statistics.statistics_path,
                "partition statistics file",
            )?;
        }
        TableUpdate::AssignUuid { uuid } => {
            if uuid != &previous.uuid {
                return Err(ErrorModel::bad_request(
                    "Cannot assign a new UUID",
                    "AssignUuidNotAllowed",
                    None,
                )
                .into());
            }
            return Ok(builder);
        }
        TableUpdate::SetLocation { location } => {
            // Trailing slashes are trimmed on both sides: the stored spelling never
            // carries one, and a client may echo its location back with one.
            if location.trim_end_matches('/') != previous.location.to_string().trim_end_matches('/')
            {
                return Err(ErrorModel::bad_request(
                    "Cannot change table location",
                    "SetLocationNotAllowed",
                    None,
                )
                .into());
            }
            return Ok(builder);
        }
        TableUpdate::SetProperties { updates } => {
            check_immutable_properties_not_modified(&previous.immutable_properties, updates)?;
        }
        TableUpdate::RemoveProperties { removals } => {
            check_immutable_properties_not_removed(&previous.immutable_properties, removals)?;
        }
        _ => {}
    }
    apply_update(update, builder)
}

/// Check a snapshot the commit adds and give it its time.
fn admit_snapshot(
    snapshot: &Snapshot,
    previous: &PreviousTable,
    checks: &mut CommitChecks,
) -> Result<Snapshot> {
    checks.times.ensure_new_snapshot_id(snapshot)?;
    let parent_ms = checks.times.parent_ms(snapshot)?;
    ensure_inside_table_location(
        snapshot.manifest_list(),
        &previous.location,
        "manifest list",
        "ManifestListOutsideTableLocation",
    )?;
    checks.counters.admit(snapshot)?;
    let timestamp_ms = checks.times.assign(snapshot, parent_ms)?;
    Ok(snapshot_with_timestamp(snapshot, timestamp_ms))
}

/// `snapshot` with `timestamp-ms` replaced, every other field kept.
fn snapshot_with_timestamp(snapshot: &Snapshot, timestamp_ms: i64) -> Snapshot {
    let builder = Snapshot::builder()
        .with_snapshot_id(snapshot.snapshot_id())
        .with_parent_snapshot_id(snapshot.parent_snapshot_id())
        .with_sequence_number(snapshot.sequence_number())
        .with_timestamp_ms(timestamp_ms)
        .with_manifest_list(snapshot.manifest_list())
        .with_summary(snapshot.summary().clone())
        .schema_id_opt(snapshot.schema_id())
        .with_encryption_key_id(snapshot.encryption_key_id().map(str::to_string));
    match snapshot.row_range() {
        Some((first_row_id, added_rows)) => {
            builder.with_row_range(first_row_id, added_rows).build()
        }
        None => builder.build(),
    }
}

/// What a commit checks across its updates.
struct CommitChecks {
    refs: CommitRefs,
    times: CommitTimes,
    counters: TableCounters,
}

/// Format version, last sequence number and next row id of the table as the updates so far
/// leave them, counted the way the metadata builder counts them.
struct TableCounters {
    format_version: FormatVersion,
    last_sequence_number: i64,
    next_row_id: u64,
}

impl TableCounters {
    fn of(base: &TableMetadata) -> Self {
        Self {
            format_version: base.format_version(),
            last_sequence_number: base.last_sequence_number(),
            next_row_id: base.next_row_id(),
        }
    }

    /// Follow an `upgrade-format-version`: an upgrade to format version 3 starts row ids at
    /// 0, an upgrade to the current or an older version changes nothing.
    fn upgrade_format_version(&mut self, format_version: FormatVersion) {
        if format_version > self.format_version {
            if format_version >= FormatVersion::V3 {
                self.next_row_id = 0;
            }
            self.format_version = format_version;
        }
    }

    /// Refuse a snapshot that does not continue the table's sequence numbers and row ids, and
    /// count an accepted one.
    ///
    /// The client writes both into the manifest list, so Lakekeeper cannot assign them. A
    /// value behind the table means another commit came first, and the client must reload the
    /// table and retry (409). A value ahead of the table is refused (400).
    fn admit(&mut self, snapshot: &Snapshot) -> Result<()> {
        let snapshot_id = snapshot.snapshot_id();
        if snapshot.row_range().is_some() {
            self.ensure_format_version_3("Snapshot row ranges (first-row-id, added-rows)")?;
        }
        if snapshot.encryption_key_id().is_some() {
            self.ensure_format_version_3("Snapshot key-id")?;
        }
        let sequence_number = snapshot.sequence_number();
        if self.format_version == FormatVersion::V1 {
            if sequence_number != 0 {
                return Err(invalid_snapshot(
                    format!(
                        "Snapshot {snapshot_id} has sequence number {sequence_number}, but format version 1 requires 0"
                    ),
                    "InvalidSnapshotSequenceNumber",
                ));
            }
        } else {
            let last = self.last_sequence_number;
            let next = last.checked_add(1).ok_or_else(|| {
                invalid_snapshot(
                    format!("The table's sequence numbers are exhausted at {last}"),
                    "InvalidSnapshotSequenceNumber",
                )
            })?;
            if sequence_number < 0 || sequence_number > next {
                return Err(invalid_snapshot(
                    format!(
                        "Snapshot {snapshot_id} has sequence number {sequence_number}, but the next sequence number is {next}"
                    ),
                    "InvalidSnapshotSequenceNumber",
                ));
            }
            if sequence_number < next {
                return Err(commit_failed(format!(
                    "Cannot add snapshot {snapshot_id} with sequence number {sequence_number}: the next sequence number is {next}. Reload the table and retry."
                )));
            }
        }
        let mut next_row_id = self.next_row_id;
        if self.format_version >= FormatVersion::V3
            && let Some((first_row_id, added_rows)) = snapshot.row_range()
        {
            next_row_id = self.next_row_id_after(snapshot_id, first_row_id, added_rows)?;
        }
        self.last_sequence_number = sequence_number;
        self.next_row_id = next_row_id;
        Ok(())
    }

    fn next_row_id_after(
        &self,
        snapshot_id: i64,
        first_row_id: u64,
        added_rows: u64,
    ) -> Result<u64> {
        let next_row_id = self.next_row_id;
        if first_row_id < next_row_id {
            return Err(commit_failed(format!(
                "Cannot add snapshot {snapshot_id}, first-row-id is behind table next-row-id: {first_row_id} < {next_row_id}. Reload the table and retry."
            )));
        }
        if first_row_id > next_row_id {
            return Err(invalid_snapshot(
                format!(
                    "Snapshot {snapshot_id} has first-row-id {first_row_id}, but the table's next-row-id is {next_row_id}"
                ),
                "InvalidSnapshotRowRange",
            ));
        }
        next_row_id
            .checked_add(added_rows)
            .filter(|end| *end <= MAX_ROW_ID)
            .ok_or_else(|| {
                invalid_snapshot(
                    format!(
                        "Snapshot {snapshot_id} adds {added_rows} rows, which would move next-row-id past {MAX_ROW_ID}"
                    ),
                    "InvalidSnapshotRowRange",
                )
            })
    }

    /// Refuse (400) a field the table's format version does not have: `what` exists from
    /// format version 3 on.
    fn ensure_format_version_3(&self, what: &str) -> Result<()> {
        if self.format_version >= FormatVersion::V3 {
            return Ok(());
        }
        Err(invalid_snapshot(
            format!(
                "{what} require format version 3, but the table has format version {}",
                self.format_version
            ),
            "UnsupportedByFormatVersion",
        ))
    }

    /// Refuse (500) built metadata whose counters differ from the counted ones.
    fn ensure_built_as_counted(&self, built: &TableMetadata) -> Result<()> {
        if built.format_version() == self.format_version
            && built.last_sequence_number() == self.last_sequence_number
            && built.next_row_id() == self.next_row_id
        {
            return Ok(());
        }
        Err(ErrorModel::internal(
            format!(
                "Table metadata counters differ from the counted ones: format version {} (counted {}), last sequence number {} (counted {}), next row id {} (counted {})",
                built.format_version(),
                self.format_version,
                built.last_sequence_number(),
                self.last_sequence_number,
                built.next_row_id(),
                self.next_row_id
            ),
            "CommitCountersMismatch",
            None,
        )
        .into())
    }
}

/// The refs of the table while a commit applies.
///
/// `RemoveSnapshots` silently drops every ref that points to a removed snapshot. A ref created
/// or moved after the client planned the removal would be lost, and the client's file cleanup
/// would delete files only its snapshot uses, so the client must reload and plan again.
struct CommitRefs {
    /// Snapshot id of each ref, as the updates so far left it.
    current: HashMap<String, i64>,
    /// Refs of the table the commit does not remove by name.
    keep: BTreeSet<String>,
}

impl CommitRefs {
    fn new(base: &TableMetadata, updates: &[TableUpdate]) -> Self {
        Self {
            current: base
                .refs()
                .iter()
                .map(|(name, reference)| (name.clone(), reference.snapshot_id))
                .collect(),
            keep: refs_not_removed_by_name(base, updates)
                .into_iter()
                .collect(),
        }
    }

    fn set(&mut self, name: &str, snapshot_id: i64) {
        self.current.insert(name.to_string(), snapshot_id);
    }

    fn remove(&mut self, name: &str) {
        self.current.remove(name);
    }

    /// Refuse (409) removing snapshots that a ref points to, unless the commit also removes
    /// that ref by name.
    fn remove_snapshots(&mut self, snapshot_ids: &[i64]) -> Result<()> {
        let dropped: Vec<&str> = self
            .current
            .iter()
            .filter(|(name, id)| snapshot_ids.contains(id) && self.keep.contains(*name))
            .map(|(name, _)| name.as_str())
            .collect();
        if !dropped.is_empty() {
            let mut dropped = dropped;
            dropped.sort_unstable();
            return Err(commit_failed(format!(
                "Cannot remove snapshots that the refs [{}] point to unless the commit also removes these refs. Reload the table and retry.",
                dropped.join(", ")
            )));
        }
        self.current.retain(|_, id| !snapshot_ids.contains(id));
        Ok(())
    }
}

fn apply_update(
    update: TableUpdate,
    builder: TableMetadataBuilder,
) -> Result<TableMetadataBuilder> {
    update.apply(builder).map_err(|e| {
        let msg = e.message().to_string();
        ErrorModel::bad_request(msg, "InvalidTableUpdate", Some(Box::new(e))).into()
    })
}

/// How far Iceberg clients let times go back, or run ahead of their own clock, before they
/// refuse table metadata.
const CLIENT_CLOCK_TOLERANCE_MS: u64 = 60_000;

/// The highest row id Iceberg clients can read (`long` in Java).
const MAX_ROW_ID: u64 = i64::MAX.unsigned_abs();

/// The server clock for one commit attempt.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) struct CommitClock {
    /// Server time, in milliseconds since the Unix epoch.
    pub(crate) now_ms: i64,
    /// How far a snapshot time sent by a client may be ahead of the server time.
    pub(crate) max_future_ms: i64,
}

impl CommitClock {
    /// The time to store for something its client dated `client_ms` and that must not be
    /// before `floor_ms`: the client time, raised to `floor_ms` and lowered to the server
    /// time. `None` if the client time is more than [`Self::max_future_ms`] ahead of both.
    pub(crate) fn place(self, client_ms: i64, floor_ms: i64) -> Option<i64> {
        let reference_ms = self.now_ms.max(floor_ms);
        (client_ms <= reference_ms.saturating_add(self.max_future_ms))
            .then(|| floor_ms.max(client_ms.min(self.now_ms)))
    }

    /// The current server time and the configured tolerance.
    pub(crate) fn now() -> Self {
        Self {
            now_ms: chrono::Utc::now().timestamp_millis(),
            max_future_ms: i64::try_from(CONFIG.max_future_commit_timestamp.as_millis())
                .unwrap_or(i64::MAX),
        }
    }
}

/// Snapshot times and `last-updated-ms` of one commit.
///
/// Iceberg clients refuse metadata whose snapshot log, metadata log or `last-updated-ms` goes
/// back in time by more than a minute, and refuse to commit on top of times more than a minute
/// ahead of their own clock. A snapshot keeps the time its client sent if that time is after
/// the latest time of the table, not before its parent or an earlier snapshot of the commit,
/// and not ahead of the server clock. Otherwise the time is raised to the earliest time that
/// keeps this order, or lowered to the server time. All snapshots of a commit may share one
/// time, so a commit moves the table's history at most one millisecond past the later of the
/// server time and the table's latest time. A snapshot dated more than
/// [`CommitClock::max_future_ms`] ahead is refused.
struct CommitTimes {
    clock: CommitClock,
    /// Latest of `last-updated-ms`, the snapshot log and the metadata log before the commit.
    history_end_ms: i64,
    /// Times of the snapshots the table has, as the updates so far left it.
    base_snapshot_ms: HashMap<i64, i64>,
    /// Ids of the snapshots the table had before the commit, and of the snapshots the commit
    /// removed. A new snapshot must not reuse one.
    used_snapshot_ids: HashSet<i64>,
    /// Snapshot-log entries the table had before the commit, as (snapshot id, time), in order.
    base_log: Vec<(i64, i64)>,
    /// Times this commit assigned to the snapshots it adds.
    added_snapshot_ms: HashMap<i64, i64>,
    /// Latest time this commit recorded so far: an added snapshot or a snapshot-log entry.
    latest_ms: Option<i64>,
    /// `last-updated-ms` of the builder, as `add_snapshot` and `set_ref` leave it.
    builder_last_updated_ms: Option<i64>,
    /// Snapshot times moved by more than clients tolerate.
    moved: Vec<MovedTime>,
}

impl CommitTimes {
    fn new(base: &TableMetadata, clock: CommitClock) -> Self {
        let history_end_ms = std::iter::once(base.last_updated_ms())
            .chain(base.history().iter().map(|entry| entry.timestamp_ms))
            .chain(base.metadata_log().iter().map(|entry| entry.timestamp_ms))
            .max()
            .unwrap_or(i64::MIN);
        Self {
            clock,
            history_end_ms,
            base_snapshot_ms: base
                .snapshots()
                .map(|s| (s.snapshot_id(), s.timestamp_ms()))
                .collect(),
            used_snapshot_ids: base.snapshots().map(|s| s.snapshot_id()).collect(),
            base_log: base
                .history()
                .iter()
                .map(|entry| (entry.snapshot_id, entry.timestamp_ms))
                .collect(),
            added_snapshot_ms: HashMap::new(),
            latest_ms: None,
            builder_last_updated_ms: None,
            moved: Vec::new(),
        }
    }

    /// The time of a change that is not a new snapshot: the server time, raised to just
    /// after the latest time of the table.
    fn metadata_change_ms(&self) -> Result<i64> {
        Ok(self.clock.now_ms.max(just_after(self.history_end_ms)?))
    }

    /// Refuse (400) a snapshot whose id the table had before the commit or the commit
    /// removed.
    fn ensure_new_snapshot_id(&self, snapshot: &Snapshot) -> Result<()> {
        let snapshot_id = snapshot.snapshot_id();
        if self.used_snapshot_ids.contains(&snapshot_id) {
            return Err(invalid_snapshot(
                format!("Snapshot id {snapshot_id} is already used by the table"),
                "SnapshotIdAlreadyUsed",
            ));
        }
        Ok(())
    }

    /// Follow a `remove-snapshots`: the removed snapshots are not parents for later updates, and
    /// their ids stay used.
    fn remove_snapshots(&mut self, snapshot_ids: &[i64]) {
        for snapshot_id in snapshot_ids {
            self.base_snapshot_ms.remove(snapshot_id);
            self.added_snapshot_ms.remove(snapshot_id);
            self.used_snapshot_ids.insert(*snapshot_id);
        }
    }

    /// The time of the parent of `snapshot`, which must be a snapshot of the table or one
    /// this commit added before, and not removed by the commit.
    fn parent_ms(&self, snapshot: &Snapshot) -> Result<Option<i64>> {
        let Some(parent_id) = snapshot.parent_snapshot_id() else {
            return Ok(None);
        };
        self.added_snapshot_ms
            .get(&parent_id)
            .or_else(|| self.base_snapshot_ms.get(&parent_id))
            .map(|&ms| Some(ms))
            .ok_or_else(|| {
                commit_failed(format!(
                    "Cannot add snapshot {}: its parent snapshot {parent_id} is not a snapshot of the table. Reload the table and retry.",
                    snapshot.snapshot_id()
                ))
            })
    }

    /// The time of `snapshot`, which the commit adds next.
    fn assign(&mut self, snapshot: &Snapshot, parent_ms: Option<i64>) -> Result<i64> {
        let floor_ms = [
            Some(just_after(self.history_end_ms)?),
            parent_ms,
            self.latest_ms,
        ]
        .into_iter()
        .flatten()
        .max()
        .unwrap_or(i64::MIN);
        let client_ms = snapshot.timestamp_ms();
        let assigned_ms = self.clock.place(client_ms, floor_ms).ok_or_else(|| {
            too_far_ahead(
                TimedEntity::Snapshot,
                snapshot.snapshot_id(),
                client_ms,
                self.clock,
                floor_ms,
            )
        })?;
        self.moved.extend(MovedTime::if_moved(
            TimedEntity::Snapshot,
            snapshot.snapshot_id(),
            client_ms,
            assigned_ms,
        ));
        self.added_snapshot_ms
            .insert(snapshot.snapshot_id(), assigned_ms);
        self.used_snapshot_ids.insert(snapshot.snapshot_id());
        self.latest_ms = Some(self.latest_ms.map_or(assigned_ms, |l| l.max(assigned_ms)));
        self.builder_last_updated_ms = Some(assigned_ms);
        Ok(assigned_ms)
    }

    /// Follow a `set-snapshot-ref` to `snapshot_id`: setting `main` to a snapshot this commit
    /// did not add writes a snapshot-log entry, which later snapshots of the commit must not
    /// precede.
    fn set_ref(&mut self, ref_name: &str, snapshot_id: i64) -> Result<()> {
        if let Some(&added_ms) = self.added_snapshot_ms.get(&snapshot_id) {
            self.builder_last_updated_ms = Some(added_ms);
            return Ok(());
        }
        if ref_name != MAIN_BRANCH {
            return Ok(());
        }
        let log_ms = match self.builder_last_updated_ms {
            Some(ms) => ms,
            None => self.metadata_change_ms()?,
        };
        self.builder_last_updated_ms = Some(log_ms);
        self.latest_ms = Some(self.latest_ms.map_or(log_ms, |latest| latest.max(log_ms)));
        Ok(())
    }

    /// `built` with the times of this commit.
    ///
    /// The metadata builder writes its own clock reading into `last-updated-ms` of a commit
    /// that adds no snapshot, and into the snapshot-log entry of a `main` change to a snapshot
    /// the commit did not add. The entries the commit appends to the snapshot log are raised
    /// to just after the table's latest time and to at least the entry before them, so they
    /// never step back. `last-updated-ms` becomes the latest time of the commit. Times are
    /// only raised, never lowered.
    fn with_commit_times(&self, built: TableMetadata) -> Result<TableMetadata> {
        let after_history_ms = just_after(self.history_end_ms)?;
        let mut raised_log_entries = Vec::new();
        let mut latest_ms = self
            .added_snapshot_ms
            .values()
            .copied()
            .fold(built.last_updated_ms().max(after_history_ms), i64::max);
        let new_entries_from = self.new_log_entries_from(built.history());
        let mut previous_entry_ms = after_history_ms;
        for (index, entry) in built.history().iter().enumerate().skip(new_entries_from) {
            let time_ms = entry.timestamp_ms.max(previous_entry_ms);
            previous_entry_ms = time_ms;
            if time_ms != entry.timestamp_ms {
                raised_log_entries.push((index, time_ms));
            }
            latest_ms = latest_ms.max(time_ms);
        }
        if latest_ms == built.last_updated_ms() && raised_log_entries.is_empty() {
            return Ok(built);
        }
        with_times(&built, latest_ms, &raised_log_entries)
    }

    /// The index of the first entry of `history` that this commit appended.
    ///
    /// The builder keeps the remaining entries of the table in their order and appends the
    /// entries of the commit after them, so the kept entries are the longest prefix of
    /// `history` that follows the table's log in order.
    fn new_log_entries_from(&self, history: &[SnapshotLog]) -> usize {
        let mut base = self.base_log.iter();
        history
            .iter()
            .position(|entry| {
                !base
                    .by_ref()
                    .any(|kept| *kept == (entry.snapshot_id, entry.timestamp_ms))
            })
            .unwrap_or(history.len())
    }

    /// Refuse (409) a snapshot this commit added whose schema is not a schema of `built`.
    fn ensure_added_snapshot_schemas_exist(&self, built: &TableMetadata) -> Result<()> {
        for snapshot_id in self.added_snapshot_ms.keys() {
            if let Some(snapshot) = built.snapshot_by_id(*snapshot_id)
                && let Some(schema_id) = snapshot.schema_id()
                && built.schema_by_id(schema_id).is_none()
            {
                return Err(commit_failed(format!(
                    "Cannot add snapshot {snapshot_id}: its schema {schema_id} is not a schema of the table. Reload the table and retry."
                )));
            }
        }
        Ok(())
    }
}

/// `metadata` with `last-updated-ms` and the given snapshot-log entries (by index) set to the
/// given times. Parsing the result checks it the way clients do.
fn with_times(
    metadata: &TableMetadata,
    last_updated_ms: i64,
    log_entries: &[(usize, i64)],
) -> Result<TableMetadata> {
    let mismatch = |e: serde_json::Error| -> IcebergErrorResponse {
        ErrorModel::internal(
            "Failed to set the commit times on the table metadata",
            "CommitTimesMismatch",
            Some(Box::new(e)),
        )
        .into()
    };
    let mut json = serde_json::to_value(metadata).map_err(mismatch)?;
    json["last-updated-ms"] = serde_json::Value::from(last_updated_ms);
    for (index, time_ms) in log_entries {
        json["snapshot-log"][*index]["timestamp-ms"] = serde_json::Value::from(*time_ms);
    }
    let timed: TableMetadata = serde_json::from_value(json).map_err(mismatch)?;
    if timed.last_updated_ms() != last_updated_ms {
        return Err(ErrorModel::internal(
            format!(
                "Table metadata kept last-updated-ms {} instead of {last_updated_ms}",
                timed.last_updated_ms()
            ),
            "CommitTimesMismatch",
            None,
        )
        .into());
    }
    Ok(timed)
}

/// What a commit stores a time for.
#[derive(Debug, Clone, Copy, PartialEq, Eq, strum_macros::IntoStaticStr)]
#[strum(serialize_all = "snake_case")]
pub(crate) enum TimedEntity {
    Snapshot,
    ViewVersion,
}

/// A time a commit moved by more than clients tolerate.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) struct MovedTime {
    entity: TimedEntity,
    id: i64,
    client_ms: i64,
    assigned_ms: i64,
}

impl MovedTime {
    /// The moved time, if `assigned_ms` is more than a minute away from `client_ms`.
    pub(crate) fn if_moved(
        entity: TimedEntity,
        id: i64,
        client_ms: i64,
        assigned_ms: i64,
    ) -> Option<Self> {
        (client_ms.abs_diff(assigned_ms) > CLIENT_CLOCK_TOLERANCE_MS).then_some(Self {
            entity,
            id,
            client_ms,
            assigned_ms,
        })
    }

    /// The time the commit stores.
    pub(crate) fn assigned_ms(&self) -> i64 {
        self.assigned_ms
    }

    /// This moved time, for the entity with `id`.
    #[must_use]
    pub(crate) fn with_id(self, id: i64) -> Self {
        Self { id, ..self }
    }

    /// Log and count the moved time of a stored commit.
    pub(crate) fn report(self, warehouse_id: WarehouseId, tabular_id: impl std::fmt::Display) {
        let outcome = if self.assigned_ms < self.client_ms {
            TimeOutcome::Lowered
        } else {
            TimeOutcome::Raised
        };
        let entity: &'static str = self.entity.into();
        let outcome_name: &'static str = outcome.into();
        tracing::warn!(
            %warehouse_id,
            %tabular_id,
            entity,
            id = self.id,
            client_timestamp_ms = self.client_ms,
            assigned_timestamp_ms = self.assigned_ms,
            outcome = outcome_name,
            "Commit time moved by more than a minute; the clock of the writing client or of a Lakekeeper instance is off"
        );
        count_time_outcome(self.entity, outcome);
    }
}

/// What happened to a time that was more than a minute off.
#[derive(Debug, Clone, Copy, PartialEq, Eq, strum_macros::IntoStaticStr)]
#[strum(serialize_all = "snake_case")]
enum TimeOutcome {
    /// The time was ahead of the server clock and was lowered to it.
    Lowered,
    /// The time was before the history and was raised.
    Raised,
    /// The time was too far ahead, and the commit was refused.
    Refused,
}

const METRIC_COMMIT_TIMESTAMPS_OFF: &str = "lakekeeper_commit_timestamps_off_total";

static METRICS_INITIALIZED: LazyLock<()> = LazyLock::new(|| {
    metrics::describe_counter!(
        METRIC_COMMIT_TIMESTAMPS_OFF,
        "Snapshot and view version times moved by more than a minute, or refused, by entity and outcome"
    );
});

fn count_time_outcome(entity: TimedEntity, outcome: TimeOutcome) {
    let () = &*METRICS_INITIALIZED;
    let entity: &'static str = entity.into();
    let outcome: &'static str = outcome.into();
    metrics::counter!(METRIC_COMMIT_TIMESTAMPS_OFF, "entity" => entity, "outcome" => outcome)
        .increment(1);
}

/// Refuse to register metadata that holds a time more than a minute ahead of the server time:
/// in `last-updated-ms`, a snapshot, the snapshot log or the metadata log.
///
/// Iceberg clients, and the metadata builder for commits without new snapshots, refuse to work
/// on top of times more than a minute ahead of their clock.
pub(super) fn ensure_registered_times_not_too_far_ahead(
    metadata: &TableMetadata,
    now_ms: i64,
) -> Result<()> {
    let latest_ms = std::iter::once(metadata.last_updated_ms())
        .chain(metadata.snapshots().map(|s| s.timestamp_ms()))
        .chain(metadata.history().iter().map(|entry| entry.timestamp_ms))
        .chain(
            metadata
                .metadata_log()
                .iter()
                .map(|entry| entry.timestamp_ms),
        )
        .max()
        .unwrap_or(i64::MIN);
    let tolerance_ms = i64::try_from(CLIENT_CLOCK_TOLERANCE_MS).unwrap_or(i64::MAX);
    if latest_ms <= now_ms.saturating_add(tolerance_ms) {
        return Ok(());
    }
    Err(ErrorModel::bad_request(
        format!(
            "The table metadata holds the time {}, more than {tolerance_ms} ms ahead of the server time {}. The clock of the client that wrote it or of this server is off.",
            format_ms(latest_ms),
            format_ms(now_ms),
        ),
        "TableMetadataTimestampTooFarInFuture",
        None,
    )
    .into())
}

pub(crate) fn just_after(ms: i64) -> Result<i64> {
    ms.checked_add(1).ok_or_else(|| {
        ErrorModel::bad_request(
            "The table's times reached the largest possible value",
            "TableTimestampOverflow",
            None,
        )
        .into()
    })
}

fn format_ms(ms: i64) -> String {
    chrono::DateTime::from_timestamp_millis(ms).map_or_else(
        || ms.to_string(),
        |time| format!("{ms} ({})", time.to_rfc3339()),
    )
}

/// Count and describe a client time too far ahead.
pub(crate) fn too_far_ahead(
    entity: TimedEntity,
    id: i64,
    client_ms: i64,
    clock: CommitClock,
    floor_ms: i64,
) -> IcebergErrorResponse {
    count_time_outcome(entity, TimeOutcome::Refused);
    let (name, error_type) = match entity {
        TimedEntity::Snapshot => ("Snapshot", "SnapshotTimestampTooFarInFuture"),
        TimedEntity::ViewVersion => ("View version", "ViewVersionTimestampTooFarInFuture"),
    };
    let mut message = format!(
        "{name} {id} has timestamp-ms {}, more than {} ms ahead of the server time {}",
        format_ms(client_ms),
        clock.max_future_ms,
        format_ms(clock.now_ms),
    );
    if floor_ms > clock.now_ms {
        let _ = write!(
            message,
            " and of the earliest time accepted, {}",
            format_ms(floor_ms)
        );
    }
    message.push_str(". The clock of the writing client or of this server is off.");
    ErrorModel::bad_request(message, error_type, None).into()
}

fn invalid_snapshot(message: String, error_type: &str) -> IcebergErrorResponse {
    ErrorModel::bad_request(message, error_type, None).into()
}

fn commit_failed(message: String) -> IcebergErrorResponse {
    ErrorModel::conflict(message, "CommitFailedException", None).into()
}

/// Whether `file` is inside `table_location` and not the location itself.
///
/// The locations are compared as written, except that an `s3a` or `s3n` scheme counts as
/// `s3`. Other spellings of the same place, such as `wasbs` for `abfss` or a scheme in
/// upper case, count as other locations.
pub(super) fn is_inside_table_location(file: &Location, table_location: &Location) -> bool {
    let mut table_location = with_canonical_s3_scheme(table_location);
    table_location.without_trailing_slash();
    let mut file = with_canonical_s3_scheme(file);
    file.without_trailing_slash();
    file != table_location && file.is_sublocation_of(&table_location)
}

/// `location` with an `s3a`/`s3n` scheme spelled `s3`, so the aliases compare equal.
fn with_canonical_s3_scheme(location: &Location) -> Location {
    let mut location = location.clone();
    if matches!(location.scheme(), "s3a" | "s3n") {
        location.set_scheme_unchecked_mut("s3");
    }
    location
}

/// Whether `path` has a spelling that a reader might resolve to another place than the
/// string says: a backslash, or a path segment that decodes to `.` or `..` or contains a
/// slash or backslash.
fn has_ambiguous_spelling(path: &str) -> bool {
    if path.contains('\\') {
        return true;
    }
    let Some((_scheme, rest)) = path.split_once("://") else {
        return true;
    };
    rest.split('/').skip(1).any(|segment| {
        let decoded = percent_encoding::percent_decode_str(segment).decode_utf8_lossy();
        decoded == "." || decoded == ".." || decoded.contains('/') || decoded.contains('\\')
    })
}

/// Refuse a file a commit references that is not inside the table location.
///
/// Readers and snapshot expiration open and delete the files a snapshot names, with access
/// to more than this table.
fn ensure_inside_table_location(
    path: &str,
    table_location: &Location,
    kind: &str,
    error_type: &str,
) -> Result<()> {
    let outside = |source: Option<Box<dyn std::error::Error + Send + Sync + 'static>>| {
        ErrorModel::bad_request(
            format!(
                "The {kind} '{path}' is not inside the table location '{table_location}'. Paths with a backslash, or with a segment that decodes to `.`, `..` or a slash, are refused."
            ),
            error_type,
            source,
        )
        .into()
    };
    if has_ambiguous_spelling(path) {
        return Err(outside(None));
    }
    let file = Location::from_str(path).map_err(|e| outside(Some(Box::new(e))))?;
    if is_inside_table_location(&file, table_location) {
        Ok(())
    } else {
        Err(outside(None))
    }
}

/// Names of the refs of `metadata` that no `RemoveSnapshotRef` in `updates` removes.
fn refs_not_removed_by_name(metadata: &TableMetadata, updates: &[TableUpdate]) -> Vec<String> {
    let removed_by_name: BTreeSet<&str> = updates
        .iter()
        .filter_map(|update| match update {
            TableUpdate::RemoveSnapshotRef { ref_name } => Some(ref_name.as_str()),
            _ => None,
        })
        .collect();
    metadata
        .refs()
        .keys()
        .filter(|name| !removed_by_name.contains(name.as_str()))
        .cloned()
        .collect()
}

/// Collect the branch/tag ref names a commit explicitly writes, from its
/// `SetSnapshotRef` / `RemoveSnapshotRef` updates.
///
/// A `RemoveSnapshots` update names no ref. [`apply_commit`] refuses one that would
/// drop a ref the commit does not remove by name, and [`update_kinds`] lets a policy
/// require table-wide authority for it.
pub(super) fn refs_from_updates(updates: &[TableUpdate]) -> BTreeSet<String> {
    updates
        .iter()
        .filter_map(|update| match update {
            TableUpdate::SetSnapshotRef { ref_name, .. }
            | TableUpdate::RemoveSnapshotRef { ref_name } => Some(ref_name.clone()),
            _ => None,
        })
        .collect()
}

/// Collect the distinct kinds of updates present in a commit.
///
/// Passed to the authorizer so a policy can require table-wide authority when a
/// commit contains table-global changes (schema/spec/sort-order/properties)
/// rather than only moving a branch ref.
pub(super) fn update_kinds(updates: &[TableUpdate]) -> BTreeSet<TableUpdateKind> {
    updates.iter().map(TableUpdateKind::from).collect()
}

/// Return an error if any immutable property that already exists on the table
/// is being changed to a different value.
fn check_immutable_properties_not_modified(
    previous_immutable_properties: &HashMap<&str, String>,
    updates: &HashMap<String, String>,
) -> Result<()> {
    for (&prop, previous_value) in previous_immutable_properties {
        if let Some(new_value) = updates.get(prop)
            && *new_value != *previous_value
        {
            return Err(ErrorModel::bad_request(
                format!("Cannot modify immutable property '{prop}'"),
                "ImmutablePropertyModification",
                None,
            )
            .into());
        }
    }
    Ok(())
}

/// Return an error if any immutable property that exists on the table
/// is being removed.
fn check_immutable_properties_not_removed(
    previous_immutable_properties: &HashMap<&str, String>,
    removals: &[String],
) -> Result<()> {
    for &prop in previous_immutable_properties.keys() {
        if removals.iter().any(|r| r == prop) {
            return Err(ErrorModel::bad_request(
                format!("Cannot remove immutable property '{prop}'"),
                "ImmutablePropertyRemoval",
                None,
            )
            .into());
        }
    }
    Ok(())
}

#[cfg(test)]
mod tests {
    use std::collections::{BTreeSet, HashMap};

    use iceberg::{
        TableUpdate,
        spec::{
            FormatVersion, MAIN_BRANCH, NestedField, Operation, PrimitiveType, Schema, Snapshot,
            SnapshotReference, SnapshotRetention, SortOrder, Summary, TableMetadata,
            UnboundPartitionSpec,
        },
    };
    use iceberg_ext::{catalog::TableUpdateKind, spec::TableMetadataBuilder};

    use super::{
        AllowedFormatVersions, CommitClock, apply_commit, ensure_format_version_upgrades_allowed,
        ensure_registered_times_not_too_far_ahead, ensure_schema_content_stable, refs_from_updates,
        update_kinds,
    };

    /// The value a commit produces, or its status code and error type.
    type Expected<T> = Result<T, (u16, &'static str)>;

    const ONE_HOUR_MS: i64 = 60 * 60 * 1000;
    const ONE_MINUTE_MS: i64 = 60 * 1000;

    fn test_clock() -> CommitClock {
        clock_at(chrono::Utc::now().timestamp_millis())
    }

    fn clock_at(now_ms: i64) -> CommitClock {
        CommitClock {
            now_ms,
            max_future_ms: ONE_HOUR_MS,
        }
    }

    fn test_metadata_with_properties(
        props: HashMap<String, String>,
    ) -> iceberg::spec::TableMetadata {
        test_metadata(FormatVersion::V2, props)
    }

    fn test_metadata(
        format_version: FormatVersion,
        props: HashMap<String, String>,
    ) -> iceberg::spec::TableMetadata {
        let schema = Schema::builder()
            .with_fields(vec![
                NestedField::required(1, "id", iceberg::spec::Type::Primitive(PrimitiveType::Int))
                    .into(),
            ])
            .build()
            .unwrap();

        TableMetadataBuilder::new(
            schema,
            UnboundPartitionSpec::builder().build(),
            SortOrder::unsorted_order(),
            "s3://bucket/table".to_string(),
            format_version,
            props,
        )
        .unwrap()
        .build()
        .unwrap()
        .metadata
    }

    fn branch_ref(snapshot_id: i64) -> SnapshotReference {
        SnapshotReference {
            snapshot_id,
            retention: SnapshotRetention::Branch {
                min_snapshots_to_keep: None,
                max_snapshot_age_ms: None,
                max_ref_age_ms: None,
            },
        }
    }

    /// A `set-location` naming the table's own location, with a trailing slash, is
    /// not a relocation and must not be refused.
    ///
    /// The stored spelling never carries a trailing slash, so comparing raw strings
    /// rejected a commit the client was entitled to make -- permanently, for any
    /// client that appends one.
    #[test]
    fn set_location_differing_only_by_a_trailing_slash_is_accepted() {
        let metadata = test_metadata_with_properties(HashMap::new());
        let result = apply_commit(
            metadata,
            None,
            &[],
            vec![TableUpdate::SetLocation {
                location: "s3://bucket/table/".to_string(),
            }],
            test_clock(),
        );
        assert!(
            result.is_ok(),
            "the table's own location was refused: {:?}",
            result.err()
        );
    }

    /// Moving a table to a genuinely different location is still refused.
    #[test]
    fn set_location_to_a_different_location_is_refused() {
        let metadata = test_metadata_with_properties(HashMap::new());
        let result = apply_commit(
            metadata,
            None,
            &[],
            vec![TableUpdate::SetLocation {
                location: "s3://bucket/elsewhere".to_string(),
            }],
            test_clock(),
        );
        assert!(result.is_err(), "a real relocation was accepted");
    }

    #[test]
    fn refs_from_updates_collects_set_and_remove_snapshot_ref() {
        let updates = vec![
            TableUpdate::SetSnapshotRef {
                ref_name: "dev".to_string(),
                reference: branch_ref(1),
            },
            TableUpdate::RemoveSnapshotRef {
                ref_name: "old".to_string(),
            },
            TableUpdate::UpgradeFormatVersion {
                format_version: FormatVersion::V2,
            },
        ];
        assert_eq!(
            refs_from_updates(&updates),
            BTreeSet::from(["dev".to_string(), "old".to_string()])
        );
    }

    #[test]
    fn refs_from_updates_ignores_removesnapshots_cascade() {
        // `RemoveSnapshots` names no ref; `apply_commit` refuses one that drops a ref.
        let updates = vec![TableUpdate::RemoveSnapshots {
            snapshot_ids: vec![1],
        }];
        assert!(refs_from_updates(&updates).is_empty());
    }

    #[test]
    fn update_kinds_collects_distinct_update_types() {
        let updates = vec![
            TableUpdate::SetSnapshotRef {
                ref_name: "dev".to_string(),
                reference: branch_ref(1),
            },
            TableUpdate::UpgradeFormatVersion {
                format_version: FormatVersion::V2,
            },
            TableUpdate::SetProperties {
                updates: HashMap::from([("k".to_string(), "v".to_string())]),
            },
        ];
        assert_eq!(
            update_kinds(&updates),
            BTreeSet::from([
                TableUpdateKind::SetSnapshotRef,
                TableUpdateKind::UpgradeFormatVersion,
                TableUpdateKind::SetProperties,
            ])
        );
    }

    #[test]
    fn test_immutable_property_cannot_be_modified() {
        let metadata = test_metadata_with_properties(HashMap::from([(
            "encryption.key-id".to_string(),
            "key-1".to_string(),
        )]));

        let result = apply_commit(
            metadata,
            None,
            &[],
            vec![TableUpdate::SetProperties {
                updates: HashMap::from([("encryption.key-id".to_string(), "key-2".to_string())]),
            }],
            test_clock(),
        );

        let err = result.unwrap_err();
        assert_eq!(err.error.r#type, "ImmutablePropertyModification");
    }

    #[test]
    fn test_immutable_property_cannot_be_removed() {
        let metadata = test_metadata_with_properties(HashMap::from([(
            "encryption.key-id".to_string(),
            "key-1".to_string(),
        )]));

        let result = apply_commit(
            metadata,
            None,
            &[],
            vec![TableUpdate::RemoveProperties {
                removals: vec!["encryption.key-id".to_string()],
            }],
            test_clock(),
        );

        let err = result.unwrap_err();
        assert_eq!(err.error.r#type, "ImmutablePropertyRemoval");
    }

    #[test]
    fn test_immutable_property_can_be_set_to_same_value() {
        let metadata = test_metadata_with_properties(HashMap::from([(
            "encryption.key-id".to_string(),
            "key-1".to_string(),
        )]));

        let result = apply_commit(
            metadata,
            None,
            &[],
            vec![TableUpdate::SetProperties {
                updates: HashMap::from([("encryption.key-id".to_string(), "key-1".to_string())]),
            }],
            test_clock(),
        );

        assert!(result.is_ok());
    }

    #[test]
    fn test_immutable_property_can_be_set_initially() {
        let metadata = test_metadata_with_properties(HashMap::new());

        let result = apply_commit(
            metadata,
            None,
            &[],
            vec![TableUpdate::SetProperties {
                updates: HashMap::from([("encryption.key-id".to_string(), "key-1".to_string())]),
            }],
            test_clock(),
        );

        assert!(result.is_ok());
    }

    #[test]
    fn test_removing_nonexistent_immutable_property_is_ok() {
        let metadata = test_metadata_with_properties(HashMap::new());

        let result = apply_commit(
            metadata,
            None,
            &[],
            vec![TableUpdate::RemoveProperties {
                removals: vec!["encryption.key-id".to_string()],
            }],
            test_clock(),
        );

        assert!(result.is_ok());
    }

    #[test]
    fn test_other_properties_remain_mutable() {
        let metadata = test_metadata_with_properties(HashMap::from([(
            "some.other.prop".to_string(),
            "old-value".to_string(),
        )]));

        let result = apply_commit(
            metadata,
            None,
            &[],
            vec![TableUpdate::SetProperties {
                updates: HashMap::from([("some.other.prop".to_string(), "new-value".to_string())]),
            }],
            test_clock(),
        );

        assert!(result.is_ok());
    }

    #[test]
    fn test_upgrade_to_allowed_format_version_succeeds() {
        let allowed = AllowedFormatVersions::try_new([FormatVersion::V2, FormatVersion::V3])
            .expect("non-empty");

        ensure_format_version_upgrades_allowed(
            &[TableUpdate::UpgradeFormatVersion {
                format_version: FormatVersion::V3,
            }],
            &allowed,
        )
        .expect("V3 upgrade is allowed");
    }

    #[test]
    fn test_upgrade_to_disallowed_format_version_is_rejected() {
        let allowed = AllowedFormatVersions::try_new([FormatVersion::V2]).expect("non-empty");

        let err = ensure_format_version_upgrades_allowed(
            &[TableUpdate::UpgradeFormatVersion {
                format_version: FormatVersion::V3,
            }],
            &allowed,
        )
        .unwrap_err();

        assert_eq!(err.error.r#type, "FormatVersionNotAllowed");
    }

    #[test]
    fn adding_a_new_schema_preserves_existing_content_ok() {
        // Base metadata has schema id 0 (current) = [1: id int]. Adding a structurally different
        // schema must NOT trip the stability guard — shared id 0 is unchanged.
        let metadata = test_metadata_with_properties(HashMap::new());
        let schema_b = Schema::builder()
            .with_fields(vec![
                NestedField::required(1, "id", iceberg::spec::Type::Primitive(PrimitiveType::Int))
                    .into(),
                NestedField::optional(
                    2,
                    "name",
                    iceberg::spec::Type::Primitive(PrimitiveType::String),
                )
                .into(),
            ])
            .build()
            .unwrap();

        let result = apply_commit(
            metadata,
            None,
            &[],
            vec![TableUpdate::AddSchema { schema: schema_b }],
            test_clock(),
        )
        .unwrap();
        // Builder assigned the new schema id 1; current stays 0.
        assert!(result.build.metadata.schema_by_id(1).is_some());
        assert_eq!(result.build.metadata.current_schema_id(), 0);
    }

    #[test]
    fn recycling_a_schema_id_onto_different_content_is_rejected() {
        // Base: schema 0 (current) = [1: id int].
        let metadata = test_metadata_with_properties(HashMap::new());
        let schema_b = Schema::builder()
            .with_fields(vec![
                NestedField::required(1, "id", iceberg::spec::Type::Primitive(PrimitiveType::Int))
                    .into(),
                NestedField::optional(
                    2,
                    "name",
                    iceberg::spec::Type::Primitive(PrimitiveType::String),
                )
                .into(),
            ])
            .build()
            .unwrap();
        // Add schema B: builder assigns it id 1 (highest+1), current stays 0.
        let m1 = apply_commit(
            metadata,
            None,
            &[],
            vec![TableUpdate::AddSchema { schema: schema_b }],
            test_clock(),
        )
        .unwrap()
        .build
        .metadata;
        assert!(m1.schema_by_id(1).is_some());
        assert_eq!(m1.current_schema_id(), 0);

        // In ONE commit: remove schema 1 and add a structurally different schema. Because 1 was the
        // highest (non-current) id, the builder recycles id 1 onto the new content. The normalized
        // store diffs schemas by id, so it would leave schema 1's old columns persisted — the guard
        // must reject this outright.
        let schema_c = Schema::builder()
            .with_fields(vec![
                NestedField::required(1, "id", iceberg::spec::Type::Primitive(PrimitiveType::Int))
                    .into(),
                NestedField::optional(
                    3,
                    "value",
                    iceberg::spec::Type::Primitive(PrimitiveType::Long),
                )
                .into(),
            ])
            .build()
            .unwrap();

        let err = apply_commit(
            m1,
            None,
            &[],
            vec![
                TableUpdate::RemoveSchemas {
                    schema_ids: vec![1],
                },
                TableUpdate::AddSchema { schema: schema_c },
            ],
            test_clock(),
        )
        .unwrap_err();

        assert_eq!(err.error.r#type, "SchemaIdContentChanged");
    }

    #[test]
    fn identical_composite_identifier_schema_is_not_flagged() {
        // Regression: identifier fields must compare as a SET. `identifier_field_ids()` iterates a
        // randomized HashSet, so an order-sensitive comparison would spuriously differ (~50% for a
        // 2-field identifier) and wrongly reject a legitimate remove-and-re-add of an identical
        // schema. Rebuild both schemas each iteration (fresh HashSet orders) and repeat so an
        // order-sensitive regression fails with overwhelming probability.
        let build = || -> iceberg::spec::SchemaRef {
            std::sync::Arc::new(
                Schema::builder()
                    .with_schema_id(1)
                    .with_identifier_field_ids(vec![1, 2])
                    .with_fields(vec![
                        NestedField::required(
                            1,
                            "a",
                            iceberg::spec::Type::Primitive(PrimitiveType::Int),
                        )
                        .into(),
                        NestedField::required(
                            2,
                            "b",
                            iceberg::spec::Type::Primitive(PrimitiveType::Int),
                        )
                        .into(),
                    ])
                    .build()
                    .unwrap(),
            )
        };
        for _ in 0..64 {
            let (p, n) = (build(), build());
            ensure_schema_content_stable(std::iter::once(&p), std::iter::once(&n))
                .expect("identical schemas with the same identifier set must not be flagged");
        }
    }

    fn tag_ref(snapshot_id: i64) -> SnapshotReference {
        SnapshotReference {
            snapshot_id,
            retention: SnapshotRetention::Tag {
                max_ref_age_ms: None,
            },
        }
    }

    /// Snapshots 1 -> 2 -> 3 with `main` at 3 and the tag `keep` at 2.
    fn metadata_with_tagged_snapshot() -> TableMetadata {
        let mut metadata = test_metadata_with_properties(HashMap::new());
        for snapshot_id in 1..=3 {
            let snapshot = Snapshot::builder()
                .with_snapshot_id(snapshot_id)
                .with_parent_snapshot_id((snapshot_id > 1).then_some(snapshot_id - 1))
                .with_timestamp_ms(metadata.last_updated_ms() + 1)
                .with_sequence_number(snapshot_id)
                .with_schema_id(0)
                .with_manifest_list(format!(
                    "s3://bucket/table/metadata/snap-{snapshot_id}.avro"
                ))
                .with_summary(Summary {
                    operation: Operation::Append,
                    additional_properties: HashMap::new(),
                })
                .build();
            metadata = apply_commit(
                metadata,
                None,
                &[],
                vec![
                    TableUpdate::AddSnapshot { snapshot },
                    TableUpdate::SetSnapshotRef {
                        ref_name: MAIN_BRANCH.to_string(),
                        reference: branch_ref(snapshot_id),
                    },
                ],
                test_clock(),
            )
            .unwrap()
            .build
            .metadata;
        }
        apply_commit(
            metadata,
            None,
            &[],
            vec![TableUpdate::SetSnapshotRef {
                ref_name: "keep".to_string(),
                reference: tag_ref(2),
            }],
            test_clock(),
        )
        .unwrap()
        .build
        .metadata
    }

    /// A commit may drop a ref only by removing it by name; a ref that `RemoveSnapshots` would
    /// drop silently, for example one created after the client planned the removal, fails the
    /// commit with a conflict so the client plans again.
    #[test]
    fn removing_snapshots_never_drops_a_ref_silently() {
        // Refs (name, snapshot id) after the commit, or the error type.
        type Expected = Result<Vec<(&'static str, i64)>, &'static str>;
        let remove = |ids: &[i64]| TableUpdate::RemoveSnapshots {
            snapshot_ids: ids.to_vec(),
        };
        let remove_keep = || TableUpdate::RemoveSnapshotRef {
            ref_name: "keep".to_string(),
        };
        let cases: Vec<(&str, Vec<TableUpdate>, Expected)> = vec![
            (
                "unreferenced snapshot",
                vec![remove(&[1])],
                Ok(vec![("keep", 2), ("main", 3)]),
            ),
            (
                "tagged snapshot",
                vec![remove(&[1, 2])],
                Err("CommitFailedException"),
            ),
            (
                "tag removed by name before",
                vec![remove_keep(), remove(&[1, 2])],
                Ok(vec![("main", 3)]),
            ),
            (
                "tag removed by name after",
                vec![remove(&[1, 2]), remove_keep()],
                Ok(vec![("main", 3)]),
            ),
            (
                "tag moved away",
                vec![
                    TableUpdate::SetSnapshotRef {
                        ref_name: "keep".to_string(),
                        reference: tag_ref(3),
                    },
                    remove(&[1, 2]),
                ],
                Ok(vec![("keep", 3), ("main", 3)]),
            ),
        ];
        for (case, updates, expected) in cases {
            let result = apply_commit(
                metadata_with_tagged_snapshot(),
                None,
                &[],
                updates,
                test_clock(),
            );
            match (result, expected) {
                (Ok(result), Ok(expected_refs)) => {
                    let mut refs: Vec<(&str, i64)> = result
                        .build
                        .metadata
                        .refs()
                        .iter()
                        .map(|(name, r)| (name.as_str(), r.snapshot_id))
                        .collect();
                    refs.sort_unstable();
                    assert_eq!(refs, expected_refs, "{case}");
                }
                (Err(e), Err(expected_type)) => {
                    assert_eq!(e.error.code, 409, "{case}");
                    assert_eq!(e.error.r#type, expected_type, "{case}");
                }
                (result, expected) => {
                    panic!(
                        "{case}: expected {expected:?}, got {:?}",
                        result.map(|_| ())
                    );
                }
            }
        }
    }

    const LOCATION: &str = "s3://bucket/table";

    /// A snapshot with its manifest list inside the table location.
    fn snapshot(snapshot_id: i64, parent: Option<i64>, sequence_number: i64, ts: i64) -> Snapshot {
        snapshot_with(
            snapshot_id,
            parent,
            sequence_number,
            ts,
            &format!("{LOCATION}/metadata/snap-{snapshot_id}.avro"),
            None,
        )
    }

    fn snapshot_v3(
        snapshot_id: i64,
        parent: Option<i64>,
        sequence_number: i64,
        ts: i64,
        row_range: (u64, u64),
    ) -> Snapshot {
        snapshot_with(
            snapshot_id,
            parent,
            sequence_number,
            ts,
            &format!("{LOCATION}/metadata/snap-{snapshot_id}.avro"),
            Some(row_range),
        )
    }

    fn snapshot_with(
        snapshot_id: i64,
        parent: Option<i64>,
        sequence_number: i64,
        ts: i64,
        manifest_list: &str,
        row_range: Option<(u64, u64)>,
    ) -> Snapshot {
        let builder = Snapshot::builder()
            .with_snapshot_id(snapshot_id)
            .with_parent_snapshot_id(parent)
            .with_sequence_number(sequence_number)
            .with_timestamp_ms(ts)
            .with_manifest_list(manifest_list)
            .with_summary(Summary {
                operation: Operation::Append,
                additional_properties: HashMap::new(),
            })
            .with_schema_id(0);
        match row_range {
            Some((first_row_id, added_rows)) => {
                builder.with_row_range(first_row_id, added_rows).build()
            }
            None => builder.build(),
        }
    }

    fn add_to_main(snapshot: Snapshot) -> Vec<TableUpdate> {
        let snapshot_id = snapshot.snapshot_id();
        vec![
            TableUpdate::AddSnapshot { snapshot },
            TableUpdate::SetSnapshotRef {
                ref_name: MAIN_BRANCH.to_string(),
                reference: branch_ref(snapshot_id),
            },
        ]
    }

    /// Iceberg clients parse metadata with the same checks Lakekeeper's load uses.
    fn assert_loadable(metadata: &TableMetadata) {
        let json = serde_json::to_value(metadata).unwrap();
        serde_json::from_value::<TableMetadata>(json).expect("clients must be able to load it");
    }

    fn metadata_location(n: u32) -> lakekeeper_io::Location {
        format!("{LOCATION}/metadata/{n:05}-0191fd2e-0000-7000-8000-000000000000.metadata.json")
            .parse()
            .unwrap()
    }

    fn snapshot_time(metadata: &TableMetadata, snapshot_id: i64) -> i64 {
        metadata.snapshot_by_id(snapshot_id).unwrap().timestamp_ms()
    }

    fn error_of(result: crate::service::Result<super::AppliedCommit>) -> (u16, String) {
        let err = result.expect_err("the commit must be refused");
        (err.error.code, err.error.r#type)
    }

    #[test]
    fn snapshot_dated_ahead_of_the_server_gets_the_server_time() {
        let base = test_metadata_with_properties(HashMap::new());
        let now = base.last_updated_ms() + 10_000;
        let metadata = apply_commit(
            base,
            None,
            &[],
            add_to_main(snapshot(1, None, 1, now + 30 * ONE_MINUTE_MS)),
            clock_at(now),
        )
        .unwrap()
        .build
        .metadata;
        assert_eq!(snapshot_time(&metadata, 1), now);
        assert_eq!(metadata.last_updated_ms(), now);
        assert_eq!(metadata.history().last().unwrap().timestamp_ms, now);
        assert_loadable(&metadata);
    }

    #[test]
    fn snapshot_dated_more_than_the_tolerance_ahead_is_refused() {
        let base = test_metadata_with_properties(HashMap::new());
        let now = base.last_updated_ms() + 10_000;
        let result = apply_commit(
            base,
            None,
            &[],
            add_to_main(snapshot(1, None, 1, now + ONE_HOUR_MS + 1)),
            clock_at(now),
        );
        assert_eq!(
            error_of(result),
            (400, "SnapshotTimestampTooFarInFuture".to_string())
        );
    }

    #[test]
    fn snapshot_dated_exactly_at_the_tolerance_is_clamped() {
        let base = test_metadata_with_properties(HashMap::new());
        let now = base.last_updated_ms() + 10_000;
        let metadata = apply_commit(
            base,
            None,
            &[],
            add_to_main(snapshot(1, None, 1, now + ONE_HOUR_MS)),
            clock_at(now),
        )
        .unwrap()
        .build
        .metadata;
        assert_eq!(snapshot_time(&metadata, 1), now);
    }

    #[test]
    fn time_of_a_client_behind_the_server_is_kept() {
        let base = test_metadata_with_properties(HashMap::new());
        let client = base.last_updated_ms() + 1_000;
        let now = client + 5 * ONE_MINUTE_MS;
        let metadata = apply_commit(
            base,
            None,
            &[],
            add_to_main(snapshot(1, None, 1, client)),
            clock_at(now),
        )
        .unwrap()
        .build
        .metadata;
        assert_eq!(snapshot_time(&metadata, 1), client);
        assert_eq!(metadata.last_updated_ms(), client);
    }

    #[test]
    fn time_before_the_table_history_is_raised_after_it() {
        let base = test_metadata_with_properties(HashMap::new());
        let last_updated = base.last_updated_ms();
        let metadata = apply_commit(
            base,
            None,
            &[],
            add_to_main(snapshot(1, None, 1, last_updated - 10 * ONE_MINUTE_MS)),
            clock_at(last_updated + 1_000),
        )
        .unwrap()
        .build
        .metadata;
        assert_eq!(snapshot_time(&metadata, 1), last_updated + 1);
        assert_eq!(metadata.last_updated_ms(), last_updated + 1);
    }

    #[test]
    fn snapshots_of_one_request_share_the_commit_time() {
        let base = test_metadata_with_properties(HashMap::new());
        let now = base.last_updated_ms() + 10_000;
        let mut updates = vec![
            TableUpdate::AddSnapshot {
                snapshot: snapshot(1, None, 1, now),
            },
            TableUpdate::AddSnapshot {
                snapshot: snapshot(2, Some(1), 2, now),
            },
        ];
        updates.push(TableUpdate::SetSnapshotRef {
            ref_name: MAIN_BRANCH.to_string(),
            reference: branch_ref(2),
        });
        let metadata = apply_commit(base, None, &[], updates, clock_at(now))
            .unwrap()
            .build
            .metadata;
        assert_eq!(snapshot_time(&metadata, 1), now);
        assert_eq!(snapshot_time(&metadata, 2), now);
        assert_eq!(metadata.last_updated_ms(), now);
        assert_eq!(metadata.history().last().unwrap().timestamp_ms, now);
        assert_loadable(&metadata);
    }

    /// A table whose history runs two hours ahead of the server clock, here from a server
    /// whose clock ran ahead.
    fn table_two_hours_ahead() -> (TableMetadata, i64) {
        let base = test_metadata_with_properties(HashMap::new());
        let ahead = base.last_updated_ms() + 2 * ONE_HOUR_MS;
        let ahead_table = apply_commit(
            base,
            None,
            &[],
            add_to_main(snapshot(1, None, 1, ahead)),
            clock_at(ahead),
        )
        .unwrap()
        .build
        .metadata;
        assert_eq!(ahead_table.last_updated_ms(), ahead);
        (ahead_table, ahead)
    }

    /// Snapshots continue right after a history that runs ahead of the server clock.
    #[test]
    fn table_with_history_ahead_of_the_server_accepts_snapshots() {
        let (ahead_table, ahead) = table_two_hours_ahead();
        let now = ahead - 2 * ONE_HOUR_MS + 10_000;
        let appended = apply_commit(
            ahead_table,
            Some(&metadata_location(1)),
            &[],
            add_to_main(snapshot(2, Some(1), 2, now)),
            clock_at(now),
        )
        .unwrap()
        .build
        .metadata;
        assert_eq!(snapshot_time(&appended, 2), ahead + 1);
        assert_eq!(appended.last_updated_ms(), ahead + 1);
        assert_eq!(appended.metadata_log().last().unwrap().timestamp_ms, ahead);
        assert_loadable(&appended);
    }

    /// The metadata builder dates a commit without new snapshots, and a rollback of `main`,
    /// with its own clock. If the table's history runs more than a minute ahead of that clock,
    /// the builder refuses the metadata.
    #[test]
    fn change_without_snapshot_on_history_more_than_a_minute_ahead_is_refused() {
        let (ahead_table, ahead) = table_two_hours_ahead();
        let now = ahead - 2 * ONE_HOUR_MS + 10_000;
        for updates in [
            vec![TableUpdate::SetProperties {
                updates: HashMap::from([("k".to_string(), "v".to_string())]),
            }],
            vec![TableUpdate::RemoveSnapshotRef {
                ref_name: MAIN_BRANCH.to_string(),
            }],
        ] {
            let result = apply_commit(
                ahead_table.clone(),
                Some(&metadata_location(1)),
                &[],
                updates,
                clock_at(now),
            );
            assert_eq!(error_of(result), (400, "InvalidTableMetadata".to_string()));
        }
    }

    /// Within a minute, the builder's clock reading is raised to just after the history.
    #[test]
    fn change_without_snapshot_on_history_less_than_a_minute_ahead_continues_it() {
        let base = metadata_with_tagged_snapshot();
        let ahead = base.last_updated_ms() + 30_000;
        let ahead_table = apply_commit(
            base,
            None,
            &[],
            add_to_main(snapshot(4, Some(3), 4, ahead)),
            clock_at(ahead),
        )
        .unwrap()
        .build
        .metadata;
        let properties = apply_commit(
            ahead_table,
            Some(&metadata_location(1)),
            &[],
            vec![TableUpdate::SetProperties {
                updates: HashMap::from([("k".to_string(), "v".to_string())]),
            }],
            test_clock(),
        )
        .unwrap()
        .build
        .metadata;
        assert_eq!(properties.last_updated_ms(), ahead + 1);
        assert_loadable(&properties);

        let rolled_back = apply_commit(
            properties,
            Some(&metadata_location(2)),
            &[],
            vec![TableUpdate::SetSnapshotRef {
                ref_name: MAIN_BRANCH.to_string(),
                reference: branch_ref(3),
            }],
            test_clock(),
        )
        .unwrap()
        .build
        .metadata;
        let last = rolled_back.history().last().unwrap();
        assert_eq!((last.snapshot_id, last.timestamp_ms), (3, ahead + 2));
        assert_eq!(rolled_back.last_updated_ms(), ahead + 2);
        assert_loadable(&rolled_back);
    }

    #[test]
    fn metadata_change_after_a_clamped_snapshot_keeps_the_logs_ordered() {
        let base = test_metadata_with_properties(HashMap::new());
        let now = base.last_updated_ms() + 10_000;
        let appended = apply_commit(
            base,
            Some(&metadata_location(0)),
            &[],
            add_to_main(snapshot(1, None, 1, now + 30 * ONE_MINUTE_MS)),
            clock_at(now),
        )
        .unwrap()
        .build
        .metadata;
        // The next commit runs on a replica whose clock is 20 seconds behind.
        let changed = apply_commit(
            appended,
            Some(&metadata_location(1)),
            &[],
            vec![TableUpdate::SetProperties {
                updates: HashMap::from([("k".to_string(), "v".to_string())]),
            }],
            clock_at(now - 20_000),
        )
        .unwrap()
        .build
        .metadata;
        assert_eq!(changed.last_updated_ms(), now + 1);
        assert_eq!(changed.metadata_log().last().unwrap().timestamp_ms, now);
        assert_loadable(&changed);
    }

    /// A rollback of `main` is logged at the commit time, which is also `last-updated-ms`.
    #[test]
    fn rollback_of_main_logs_the_commit_time() {
        let base = metadata_with_tagged_snapshot();
        let history_end = base.last_updated_ms();
        let metadata = apply_commit(
            base,
            None,
            &[],
            vec![TableUpdate::SetSnapshotRef {
                ref_name: MAIN_BRANCH.to_string(),
                reference: branch_ref(1),
            }],
            test_clock(),
        )
        .unwrap()
        .build
        .metadata;
        let last = metadata.history().last().unwrap();
        assert_eq!(last.snapshot_id, 1);
        assert_eq!(last.timestamp_ms, metadata.last_updated_ms());
        assert!(last.timestamp_ms > history_end);
    }

    /// The base has snapshots 1 -> 2 -> 3 with sequence numbers 1, 2, 3.
    #[test]
    fn sequence_numbers_must_continue_the_table() {
        let cases: Vec<(&str, Option<i64>, i64, Expected<()>)> = vec![
            ("parented, next", Some(3), 4, Ok(())),
            (
                "parented, last",
                Some(3),
                3,
                Err((409, "CommitFailedException")),
            ),
            (
                "parented, gap",
                Some(3),
                5,
                Err((400, "InvalidSnapshotSequenceNumber")),
            ),
            ("parentless, next", None, 4, Ok(())),
            (
                "parentless, last",
                None,
                3,
                Err((409, "CommitFailedException")),
            ),
            (
                "parentless, older",
                None,
                2,
                Err((409, "CommitFailedException")),
            ),
            (
                "parentless, gap",
                None,
                5,
                Err((400, "InvalidSnapshotSequenceNumber")),
            ),
            (
                "parentless, negative",
                None,
                -1,
                Err((400, "InvalidSnapshotSequenceNumber")),
            ),
        ];
        for (case, parent, sequence_number, expected) in cases {
            let base = metadata_with_tagged_snapshot();
            let now = base.last_updated_ms() + 10_000;
            let result = apply_commit(
                base,
                None,
                &[],
                vec![TableUpdate::AddSnapshot {
                    snapshot: snapshot(10, parent, sequence_number, now),
                }],
                clock_at(now),
            );
            match (result, expected) {
                (Ok(result), Ok(())) => {
                    assert_eq!(result.build.metadata.last_sequence_number(), 4, "{case}");
                }
                (Err(e), Err((code, error_type))) => {
                    assert_eq!(
                        (e.error.code, e.error.r#type.as_str()),
                        (code, error_type),
                        "{case}"
                    );
                }
                (result, expected) => {
                    panic!(
                        "{case}: expected {expected:?}, got {:?}",
                        result.map(|_| ())
                    );
                }
            }
        }
    }

    #[test]
    fn snapshots_of_one_request_continue_each_other() {
        let base = metadata_with_tagged_snapshot();
        let now = base.last_updated_ms() + 10_000;
        let updates = |second_sequence_number: i64| {
            vec![
                TableUpdate::AddSnapshot {
                    snapshot: snapshot(10, Some(3), 4, now),
                },
                TableUpdate::AddSnapshot {
                    snapshot: snapshot(11, Some(10), second_sequence_number, now),
                },
            ]
        };
        let metadata = apply_commit(base.clone(), None, &[], updates(5), clock_at(now))
            .unwrap()
            .build
            .metadata;
        assert_eq!(metadata.last_sequence_number(), 5);
        assert_eq!(
            error_of(apply_commit(base, None, &[], updates(4), clock_at(now))),
            (409, "CommitFailedException".to_string())
        );
    }

    #[test]
    fn format_version_1_requires_sequence_number_0() {
        for (sequence_number, expected) in [(0, Ok(())), (1, Err(400))] {
            let base = test_metadata(FormatVersion::V1, HashMap::new());
            let now = base.last_updated_ms() + 10_000;
            let result = apply_commit(
                base,
                None,
                &[],
                add_to_main(snapshot(1, None, sequence_number, now)),
                clock_at(now),
            );
            match expected {
                Ok(()) => assert_eq!(result.unwrap().build.metadata.last_sequence_number(), 0),
                Err(code) => assert_eq!(
                    error_of(result),
                    (code, "InvalidSnapshotSequenceNumber".to_string())
                ),
            }
        }
    }

    /// The base is a v3 table with `next-row-id` 10.
    #[test]
    fn first_row_id_must_be_the_next_row_id() {
        let base = test_metadata(FormatVersion::V3, HashMap::new());
        let now = base.last_updated_ms() + 10_000;
        let base = apply_commit(
            base,
            None,
            &[],
            add_to_main(snapshot_v3(1, None, 1, now, (0, 10))),
            clock_at(now),
        )
        .unwrap()
        .build
        .metadata;
        assert_eq!(base.next_row_id(), 10);
        let max_rows = i64::MAX.unsigned_abs() - 10;
        let cases: Vec<(&str, (u64, u64), Expected<u64>)> = vec![
            ("next", (10, 5), Ok(15)),
            ("behind", (5, 5), Err((409, "CommitFailedException"))),
            ("ahead", (15, 5), Err((400, "InvalidSnapshotRowRange"))),
            (
                "up to the largest row id",
                (10, max_rows),
                Ok(i64::MAX.unsigned_abs()),
            ),
            (
                "past the largest row id",
                (10, max_rows + 1),
                Err((400, "InvalidSnapshotRowRange")),
            ),
            (
                "u64 overflow",
                (10, u64::MAX),
                Err((400, "InvalidSnapshotRowRange")),
            ),
        ];
        for (case, row_range, expected) in cases {
            let result = apply_commit(
                base.clone(),
                None,
                &[],
                add_to_main(snapshot_v3(2, Some(1), 2, now + 1, row_range)),
                clock_at(now + 1),
            );
            match (result, expected) {
                (Ok(result), Ok(next_row_id)) => {
                    assert_eq!(result.build.metadata.next_row_id(), next_row_id, "{case}");
                }
                (Err(e), Err((code, error_type))) => {
                    assert_eq!(
                        (e.error.code, e.error.r#type.as_str()),
                        (code, error_type),
                        "{case}"
                    );
                }
                (result, expected) => {
                    panic!(
                        "{case}: expected {expected:?}, got {:?}",
                        result.map(|_| ())
                    );
                }
            }
        }
    }

    #[test]
    fn upgrade_to_v3_in_the_same_request_starts_row_ids_at_0() {
        let base = metadata_with_tagged_snapshot();
        let now = base.last_updated_ms() + 10_000;
        let mut updates = vec![TableUpdate::UpgradeFormatVersion {
            format_version: FormatVersion::V3,
        }];
        updates.extend(add_to_main(snapshot_v3(10, Some(3), 4, now, (0, 7))));
        let upgraded = apply_commit(base, None, &[], updates, clock_at(now))
            .unwrap()
            .build
            .metadata;
        assert_eq!(upgraded.next_row_id(), 7);

        // Upgrading to the version the table already has keeps next-row-id.
        let mut updates = vec![TableUpdate::UpgradeFormatVersion {
            format_version: FormatVersion::V3,
        }];
        updates.extend(add_to_main(snapshot_v3(11, Some(10), 5, now + 1, (7, 3))));
        let again = apply_commit(upgraded, None, &[], updates, clock_at(now + 1))
            .unwrap()
            .build
            .metadata;
        assert_eq!(again.next_row_id(), 10);
    }

    #[test]
    fn manifest_list_must_be_inside_the_table_location() {
        let cases = [
            ("s3://bucket/table/metadata/snap.avro", true),
            ("s3a://bucket/table/metadata/snap.avro", true),
            ("s3://bucket/table/snap.avro", true),
            ("s3://bucket/other/metadata/snap.avro", false),
            ("s3://bucket/table_other/metadata/snap.avro", false),
            ("s3://bucket/table", false),
            ("s3://bucket/table/", false),
            ("S3://bucket/table/metadata/snap.avro", false),
            ("s3://bucket/table/../other/snap.avro", false),
            ("/snap.avro", false),
            ("snap.avro", false),
        ];
        for (manifest_list, inside) in cases {
            let base = test_metadata_with_properties(HashMap::new());
            let now = base.last_updated_ms() + 10_000;
            let snapshot = snapshot_with(1, None, 1, now, manifest_list, None);
            let result = apply_commit(base, None, &[], add_to_main(snapshot), clock_at(now));
            if inside {
                assert!(result.is_ok(), "{manifest_list}: {:?}", result.err());
            } else {
                assert_eq!(
                    error_of(result),
                    (400, "ManifestListOutsideTableLocation".to_string()),
                    "{manifest_list}"
                );
            }
        }
    }

    #[test]
    fn statistics_files_must_be_inside_the_table_location() {
        let statistics = |path: &str| TableUpdate::SetStatistics {
            statistics: iceberg::spec::StatisticsFile {
                snapshot_id: 3,
                statistics_path: path.to_string(),
                file_size_in_bytes: 1,
                file_footer_size_in_bytes: 1,
                key_metadata: None,
                blob_metadata: vec![],
            },
        };
        let partition_statistics = |path: &str| TableUpdate::SetPartitionStatistics {
            partition_statistics: iceberg::spec::PartitionStatisticsFile {
                snapshot_id: 3,
                statistics_path: path.to_string(),
                file_size_in_bytes: 1,
            },
        };
        let inside = "s3://bucket/table/metadata/stats.puffin";
        let outside = "s3://bucket/other/metadata/stats.puffin";
        for update in [statistics(inside), partition_statistics(inside)] {
            apply_commit(
                metadata_with_tagged_snapshot(),
                None,
                &[],
                vec![update],
                test_clock(),
            )
            .unwrap();
        }
        for update in [statistics(outside), partition_statistics(outside)] {
            assert_eq!(
                error_of(apply_commit(
                    metadata_with_tagged_snapshot(),
                    None,
                    &[],
                    vec![update],
                    test_clock()
                )),
                (400, "StatisticsFileOutsideTableLocation".to_string())
            );
        }
    }

    /// Only new snapshots are checked: a table that already references a manifest list
    /// elsewhere, for example a registered one, stays writable.
    #[test]
    fn existing_snapshot_outside_the_table_location_is_kept() {
        let base = test_metadata_with_properties(HashMap::new());
        let elsewhere = snapshot_with(
            1,
            None,
            1,
            base.last_updated_ms() + 1,
            "s3://bucket/migrated/snap-1.avro",
            None,
        );
        let base = TableMetadataBuilder::new_from_metadata(base, None)
            .set_branch_snapshot(elsewhere, MAIN_BRANCH)
            .unwrap()
            .build()
            .unwrap()
            .metadata;
        let now = base.last_updated_ms() + 10_000;
        let metadata = apply_commit(
            base,
            None,
            &[],
            add_to_main(snapshot(2, Some(1), 2, now)),
            clock_at(now),
        )
        .unwrap()
        .build
        .metadata;
        assert_eq!(
            metadata.snapshot_by_id(1).unwrap().manifest_list(),
            "s3://bucket/migrated/snap-1.avro"
        );
    }

    #[test]
    fn main_must_stay_a_branch() {
        let result = apply_commit(
            metadata_with_tagged_snapshot(),
            None,
            &[],
            vec![TableUpdate::SetSnapshotRef {
                ref_name: MAIN_BRANCH.to_string(),
                reference: tag_ref(3),
            }],
            test_clock(),
        );
        assert_eq!(error_of(result), (400, "MainRefMustBeBranch".to_string()));
    }

    #[test]
    fn registered_metadata_more_than_a_minute_ahead_of_the_server_is_refused() {
        let metadata = metadata_with_tagged_snapshot();
        let latest = metadata.last_updated_ms();
        ensure_registered_times_not_too_far_ahead(&metadata, latest - ONE_MINUTE_MS).unwrap();
        let err = ensure_registered_times_not_too_far_ahead(&metadata, latest - ONE_MINUTE_MS - 1)
            .unwrap_err();
        assert_eq!(
            (err.error.code, err.error.r#type.as_str()),
            (400, "TableMetadataTimestampTooFarInFuture")
        );
    }

    /// Five chained snapshots of one commit.
    fn chain_of_five(client_ms: i64) -> Vec<TableUpdate> {
        let mut updates: Vec<TableUpdate> = (1..=5)
            .map(|id| TableUpdate::AddSnapshot {
                snapshot: snapshot(id, (id > 1).then_some(id - 1), id, client_ms),
            })
            .collect();
        updates.push(TableUpdate::SetSnapshotRef {
            ref_name: MAIN_BRANCH.to_string(),
            reference: branch_ref(5),
        });
        updates
    }

    /// However many snapshots a commit adds, it moves the history at most one millisecond
    /// past the later of the server time and the table's latest time.
    #[test]
    fn a_commit_moves_the_history_at_most_one_millisecond() {
        // History behind the server clock.
        let base = test_metadata_with_properties(HashMap::new());
        let now = base.last_updated_ms() + 10_000;
        let metadata = apply_commit(
            base,
            None,
            &[],
            chain_of_five(now + 30 * ONE_MINUTE_MS),
            clock_at(now),
        )
        .unwrap()
        .build
        .metadata;
        for id in 1..=5 {
            assert_eq!(snapshot_time(&metadata, id), now);
        }
        assert_eq!(metadata.last_updated_ms(), now);
        assert_loadable(&metadata);

        // History ahead of the server clock.
        let base = test_metadata_with_properties(HashMap::new());
        let history_end = base.last_updated_ms() + 2 * ONE_HOUR_MS;
        let base = super::with_times(&base, history_end, &[]).unwrap();
        let now = history_end - 2 * ONE_HOUR_MS + 10_000;
        let metadata = apply_commit(base, None, &[], chain_of_five(now), clock_at(now))
            .unwrap()
            .build
            .metadata;
        for id in 1..=5 {
            assert_eq!(snapshot_time(&metadata, id), history_end + 1);
        }
        assert_eq!(metadata.last_updated_ms(), history_end + 1);
        assert_loadable(&metadata);
    }

    #[test]
    fn client_time_equal_to_the_history_end_is_raised_by_one() {
        let base = test_metadata_with_properties(HashMap::new());
        let history_end = base.last_updated_ms();
        let metadata = apply_commit(
            base,
            None,
            &[],
            add_to_main(snapshot(1, None, 1, history_end)),
            clock_at(history_end + 10_000),
        )
        .unwrap()
        .build
        .metadata;
        assert_eq!(snapshot_time(&metadata, 1), history_end + 1);
    }

    /// On a table whose history is ahead of the server, the tolerance counts from the
    /// earliest time the table accepts.
    #[test]
    fn tolerance_counts_from_a_history_ahead_of_the_server() {
        let base = test_metadata_with_properties(HashMap::new());
        let history_end = base.last_updated_ms() + 2 * ONE_HOUR_MS;
        let base = apply_commit(
            base,
            None,
            &[],
            add_to_main(snapshot(1, None, 1, history_end)),
            clock_at(history_end),
        )
        .unwrap()
        .build
        .metadata;
        let now = history_end - 2 * ONE_HOUR_MS + 10_000;
        let floor = history_end + 1;
        for (client, expected) in [
            (now + 90 * ONE_MINUTE_MS, Ok(floor)),
            (floor + ONE_HOUR_MS, Ok(floor)),
            (floor + ONE_HOUR_MS + 1, Err(400)),
        ] {
            let result = apply_commit(
                base.clone(),
                None,
                &[],
                add_to_main(snapshot(2, Some(1), 2, client)),
                clock_at(now),
            );
            match expected {
                Ok(assigned) => {
                    assert_eq!(snapshot_time(&result.unwrap().build.metadata, 2), assigned);
                }
                Err(code) => assert_eq!(
                    error_of(result),
                    (code, "SnapshotTimestampTooFarInFuture".to_string())
                ),
            }
        }
    }

    /// A branch head dated after the table's latest time is the earliest time its child
    /// may have.
    #[test]
    fn parent_time_bounds_a_branch_commit() {
        let base = test_metadata_with_properties(HashMap::new());
        let start = base.last_updated_ms() + 1;
        let base = TableMetadataBuilder::new_from_metadata(base, None)
            .add_snapshot(snapshot(1, None, 1, start + 10_000))
            .unwrap()
            .set_ref("branch", branch_ref(1))
            .unwrap()
            .set_branch_snapshot(snapshot(2, None, 2, start), MAIN_BRANCH)
            .unwrap()
            .build()
            .unwrap()
            .metadata;
        assert_eq!(base.last_updated_ms(), start);
        let now = start + 5_000;
        let metadata = apply_commit(
            base,
            None,
            &[],
            vec![
                TableUpdate::AddSnapshot {
                    snapshot: snapshot(3, Some(1), 3, now),
                },
                TableUpdate::SetSnapshotRef {
                    ref_name: "branch".to_string(),
                    reference: branch_ref(3),
                },
            ],
            clock_at(now),
        )
        .unwrap()
        .build
        .metadata;
        assert_eq!(snapshot_time(&metadata, 3), start + 10_000);
        assert_eq!(metadata.last_updated_ms(), start + 10_000);
        assert_loadable(&metadata);
    }

    #[test]
    fn upgrade_to_v2_and_a_snapshot_in_one_request() {
        let base = test_metadata(FormatVersion::V1, HashMap::new());
        let now = base.last_updated_ms() + 10_000;
        let mut updates = vec![TableUpdate::UpgradeFormatVersion {
            format_version: FormatVersion::V2,
        }];
        updates.extend(add_to_main(snapshot(1, None, 1, now)));
        let metadata = apply_commit(base.clone(), None, &[], updates, clock_at(now))
            .unwrap()
            .build
            .metadata;
        assert_eq!(metadata.format_version(), FormatVersion::V2);
        assert_eq!(metadata.last_sequence_number(), 1);

        // Without the upgrade, the v1 table requires sequence number 0.
        assert_eq!(
            error_of(apply_commit(
                base,
                None,
                &[],
                add_to_main(snapshot(1, None, 1, now)),
                clock_at(now)
            )),
            (400, "InvalidSnapshotSequenceNumber".to_string())
        );
    }

    /// The base has snapshots 1 -> 2 -> 3.
    #[test]
    fn parent_must_be_a_snapshot_of_the_table() {
        let cases: Vec<(&str, Vec<TableUpdate>)> = vec![
            (
                "unknown parent",
                vec![TableUpdate::AddSnapshot {
                    snapshot: snapshot(10, Some(99), 4, 0),
                }],
            ),
            (
                "own id as parent",
                vec![TableUpdate::AddSnapshot {
                    snapshot: snapshot(10, Some(10), 4, 0),
                }],
            ),
            (
                "cycle",
                vec![
                    TableUpdate::AddSnapshot {
                        snapshot: snapshot(7, Some(8), 4, 0),
                    },
                    TableUpdate::AddSnapshot {
                        snapshot: snapshot(8, Some(7), 5, 0),
                    },
                ],
            ),
        ];
        for (case, updates) in cases {
            let result = apply_commit(
                metadata_with_tagged_snapshot(),
                None,
                &[],
                updates,
                test_clock(),
            );
            assert_eq!(
                error_of(result),
                (409, "CommitFailedException".to_string()),
                "{case}"
            );
        }
        // A parent added earlier in the same request is known.
        let base = metadata_with_tagged_snapshot();
        let now = base.last_updated_ms() + 10_000;
        apply_commit(
            base,
            None,
            &[],
            vec![
                TableUpdate::AddSnapshot {
                    snapshot: snapshot(8, Some(3), 4, now),
                },
                TableUpdate::AddSnapshot {
                    snapshot: snapshot(7, Some(8), 5, now),
                },
            ],
            clock_at(now),
        )
        .unwrap();
    }

    #[test]
    fn snapshot_schema_must_be_a_schema_of_the_table() {
        let base = test_metadata_with_properties(HashMap::new());
        let now = base.last_updated_ms() + 10_000;
        let with_schema = |schema_id: i32| {
            Snapshot::builder()
                .with_snapshot_id(1)
                .with_sequence_number(1)
                .with_timestamp_ms(now)
                .with_manifest_list(format!("{LOCATION}/metadata/snap-1.avro"))
                .with_summary(Summary {
                    operation: Operation::Append,
                    additional_properties: HashMap::new(),
                })
                .with_schema_id(schema_id)
                .build()
        };
        assert_eq!(
            error_of(apply_commit(
                base.clone(),
                None,
                &[],
                add_to_main(with_schema(1)),
                clock_at(now)
            )),
            (409, "CommitFailedException".to_string())
        );

        // A schema added earlier in the same request is known.
        let schema = Schema::builder()
            .with_fields(vec![
                NestedField::required(1, "id", iceberg::spec::Type::Primitive(PrimitiveType::Int))
                    .into(),
                NestedField::optional(2, "v", iceberg::spec::Type::Primitive(PrimitiveType::Int))
                    .into(),
            ])
            .build()
            .unwrap();
        let mut updates = vec![TableUpdate::AddSchema { schema }];
        updates.extend(add_to_main(with_schema(1)));
        apply_commit(base, None, &[], updates, clock_at(now)).unwrap();
    }

    #[test]
    fn manifest_list_with_an_ambiguous_spelling_is_refused() {
        for manifest_list in [
            "s3://user@bucket/table/metadata/snap.avro",
            "s3://bucket:9000/table/metadata/snap.avro",
            "s3://bucket/table\\metadata/snap.avro",
            "s3://bucket/table/%2e%2e/other/snap.avro",
            "s3://bucket/table/%2E/snap.avro",
            "s3://bucket/table/.%2e/other/snap.avro",
        ] {
            let base = test_metadata_with_properties(HashMap::new());
            let now = base.last_updated_ms() + 10_000;
            let snapshot = snapshot_with(1, None, 1, now, manifest_list, None);
            assert_eq!(
                error_of(apply_commit(
                    base,
                    None,
                    &[],
                    add_to_main(snapshot),
                    clock_at(now)
                )),
                (400, "ManifestListOutsideTableLocation".to_string()),
                "{manifest_list}"
            );
        }
    }

    /// A statistics file the table already references may be set again, wherever it is.
    #[test]
    fn statistics_file_the_table_references_is_not_checked() {
        let outside = "s3://bucket/migrated/stats.puffin";
        let statistics = |snapshot_id: i64, path: &str| iceberg::spec::StatisticsFile {
            snapshot_id,
            statistics_path: path.to_string(),
            file_size_in_bytes: 1,
            file_footer_size_in_bytes: 1,
            key_metadata: None,
            blob_metadata: vec![],
        };
        let base = TableMetadataBuilder::new_from_metadata(metadata_with_tagged_snapshot(), None)
            .set_statistics(statistics(3, outside))
            .build()
            .unwrap()
            .metadata;
        apply_commit(
            base.clone(),
            None,
            &[],
            vec![TableUpdate::SetStatistics {
                statistics: statistics(2, outside),
            }],
            test_clock(),
        )
        .unwrap();
        assert_eq!(
            error_of(apply_commit(
                base,
                None,
                &[],
                vec![TableUpdate::SetStatistics {
                    statistics: statistics(2, "s3://bucket/migrated/other.puffin"),
                }],
                test_clock(),
            )),
            (400, "StatisticsFileOutsideTableLocation".to_string())
        );
    }

    /// The builder's own clock reading in `last-updated-ms` is raised to just after the
    /// table's latest time.
    #[test]
    fn builder_clock_reading_is_raised_after_the_history() {
        let base = test_metadata_with_properties(HashMap::new());
        let history_end = base.last_updated_ms() + 30_000;
        let base = super::with_times(&base, history_end, &[]).unwrap();
        let times = super::CommitTimes::new(&base, test_clock());
        let built = TableMetadataBuilder::new_from_metadata(base, None)
            .build()
            .unwrap()
            .metadata;
        assert_ne!(built.last_updated_ms(), history_end + 1);
        let with_commit_times = times.with_commit_times(built).unwrap();
        assert_eq!(with_commit_times.last_updated_ms(), history_end + 1);
    }

    /// Times that clients would refuse to load are an internal error.
    #[test]
    fn setting_times_clients_refuse_is_an_error() {
        let metadata = metadata_with_tagged_snapshot();
        let last_log = metadata.history().last().unwrap().timestamp_ms;
        let err = super::with_times(&metadata, last_log - 2 * ONE_MINUTE_MS, &[]).unwrap_err();
        assert_eq!(
            (err.error.code, err.error.r#type.as_str()),
            (500, "CommitTimesMismatch")
        );
    }

    #[test]
    fn table_times_at_the_largest_value_refuse_commits() {
        let base = super::with_times(
            &test_metadata_with_properties(HashMap::new()),
            i64::MAX,
            &[],
        )
        .unwrap();
        assert_eq!(
            error_of(apply_commit(
                base,
                None,
                &[],
                vec![TableUpdate::SetProperties {
                    updates: HashMap::from([("k".to_string(), "v".to_string())]),
                }],
                test_clock(),
            )),
            (400, "TableTimestampOverflow".to_string())
        );
    }

    /// Every time in the metadata counts, also a snapshot that is not in the snapshot log.
    #[test]
    fn registered_snapshot_far_ahead_of_the_server_is_refused() {
        let base = test_metadata_with_properties(HashMap::new());
        let start = base.last_updated_ms() + 1;
        let metadata = TableMetadataBuilder::new_from_metadata(base, None)
            .add_snapshot(snapshot(1, None, 1, start + 2 * ONE_HOUR_MS))
            .unwrap()
            .set_ref("branch", branch_ref(1))
            .unwrap()
            .build()
            .unwrap()
            .metadata;
        let metadata = super::with_times(&metadata, start, &[]).unwrap();
        let err = ensure_registered_times_not_too_far_ahead(&metadata, start).unwrap_err();
        assert_eq!(
            (err.error.code, err.error.r#type.as_str()),
            (400, "TableMetadataTimestampTooFarInFuture")
        );
    }

    fn metadata_at(location: &str) -> TableMetadata {
        let schema = Schema::builder()
            .with_fields(vec![
                NestedField::required(1, "id", iceberg::spec::Type::Primitive(PrimitiveType::Int))
                    .into(),
            ])
            .build()
            .unwrap();
        TableMetadataBuilder::new(
            schema,
            UnboundPartitionSpec::builder().build(),
            SortOrder::unsorted_order(),
            location.to_string(),
            FormatVersion::V2,
            HashMap::new(),
        )
        .unwrap()
        .build()
        .unwrap()
        .metadata
    }

    #[test]
    fn manifest_list_location_is_compared_as_written() {
        let abfss = "abfss://fs@account.dfs.core.windows.net/table";
        let cases = [
            (abfss, format!("{abfss}/metadata/snap.avro"), true),
            (
                abfss,
                "abfss://fs@account.dfs.core.windows.net/other/snap.avro".to_string(),
                false,
            ),
            (
                abfss,
                "wasbs://fs@account.blob.core.windows.net/table/metadata/snap.avro".to_string(),
                false,
            ),
            (
                "gs://bucket/table",
                "gs://bucket/table/metadata/snap.avro".to_string(),
                true,
            ),
            (
                "s3://bucket/table",
                "s3a://bucket/table/metadata/snap.avro".to_string(),
                true,
            ),
            (
                "s3a://bucket/table",
                "s3://bucket/table/metadata/snap.avro".to_string(),
                true,
            ),
            (
                "s3://bucket/table",
                "s3://user@bucket/table/metadata/snap.avro".to_string(),
                false,
            ),
            (
                "s3://bucket/table",
                "s3://bucket/table/a%2F..%2F..%2Fother/snap.avro".to_string(),
                false,
            ),
            (
                "s3://bucket/table",
                "s3://bucket/table/a%5C..%5Cother/snap.avro".to_string(),
                false,
            ),
        ];
        for (table_location, manifest_list, inside) in cases {
            let base = metadata_at(table_location);
            let now = base.last_updated_ms() + 10_000;
            let snapshot = snapshot_with(1, None, 1, now, &manifest_list, None);
            let result = apply_commit(base, None, &[], add_to_main(snapshot), clock_at(now));
            if inside {
                assert!(result.is_ok(), "{manifest_list}: {:?}", result.err());
            } else {
                assert_eq!(
                    error_of(result),
                    (400, "ManifestListOutsideTableLocation".to_string()),
                    "{manifest_list}"
                );
            }
        }
    }

    /// The base has snapshots 1 -> 2 -> 3, `main` at 3 and the tag `keep` at 2.
    #[test]
    fn snapshot_ids_are_never_reused() {
        let base = metadata_with_tagged_snapshot();
        let now = base.last_updated_ms() + 10_000;
        let cases: Vec<(&str, Vec<TableUpdate>, (u16, &str))> = vec![
            (
                "id of a snapshot the table has",
                vec![TableUpdate::AddSnapshot {
                    snapshot: snapshot(2, Some(3), 4, now),
                }],
                (400, "SnapshotIdAlreadyUsed"),
            ),
            (
                "id removed earlier in the request",
                vec![
                    TableUpdate::RemoveSnapshots {
                        snapshot_ids: vec![1],
                    },
                    TableUpdate::AddSnapshot {
                        snapshot: snapshot(1, Some(3), 4, now),
                    },
                ],
                (400, "SnapshotIdAlreadyUsed"),
            ),
            (
                "id added earlier in the request",
                vec![
                    TableUpdate::AddSnapshot {
                        snapshot: snapshot(10, Some(3), 4, now),
                    },
                    TableUpdate::AddSnapshot {
                        snapshot: snapshot(10, Some(3), 5, now),
                    },
                ],
                (400, "SnapshotIdAlreadyUsed"),
            ),
            (
                "parent removed earlier in the request",
                vec![
                    TableUpdate::RemoveSnapshots {
                        snapshot_ids: vec![1],
                    },
                    TableUpdate::AddSnapshot {
                        snapshot: snapshot(10, Some(1), 4, now),
                    },
                ],
                (409, "CommitFailedException"),
            ),
        ];
        for (case, updates, (code, error_type)) in cases {
            let result = apply_commit(base.clone(), None, &[], updates, clock_at(now));
            assert_eq!(error_of(result), (code, error_type.to_string()), "{case}");
        }
    }

    /// An expiration planned while `main` was at 3 removes 1, but a rollback of `main` to 1
    /// came first: the client must reload and plan again.
    #[test]
    fn removing_the_snapshot_of_a_ref_moved_since_is_a_conflict() {
        let base = metadata_with_tagged_snapshot();
        let now = base.last_updated_ms() + 10_000;
        let rolled_back = apply_commit(
            base,
            None,
            &[],
            vec![TableUpdate::SetSnapshotRef {
                ref_name: MAIN_BRANCH.to_string(),
                reference: branch_ref(1),
            }],
            clock_at(now),
        )
        .unwrap()
        .build
        .metadata;
        let result = apply_commit(
            rolled_back,
            None,
            &[],
            vec![TableUpdate::RemoveSnapshots {
                snapshot_ids: vec![1],
            }],
            clock_at(now + 1),
        );
        assert_eq!(error_of(result), (409, "CommitFailedException".to_string()));
    }

    /// Metadata the builder refuses to build is a bad request: retrying the same updates
    /// cannot succeed.
    #[test]
    fn metadata_that_does_not_build_is_a_bad_request() {
        let schema = Schema::builder()
            .with_fields(vec![
                NestedField::required(1, "id", iceberg::spec::Type::Primitive(PrimitiveType::Int))
                    .into(),
            ])
            .build()
            .unwrap();
        let sorted = SortOrder::builder()
            .with_order_id(1)
            .with_sort_field(
                iceberg::spec::SortField::builder()
                    .source_id(1)
                    .direction(iceberg::spec::SortDirection::Ascending)
                    .null_order(iceberg::spec::NullOrder::First)
                    .transform(iceberg::spec::Transform::Identity)
                    .build(),
            )
            .build(&schema)
            .unwrap();
        let base = TableMetadataBuilder::new(
            schema,
            UnboundPartitionSpec::builder().build(),
            sorted,
            LOCATION.to_string(),
            FormatVersion::V2,
            HashMap::new(),
        )
        .unwrap()
        .build()
        .unwrap()
        .metadata;
        let without_sort_column = Schema::builder()
            .with_fields(vec![
                NestedField::required(2, "x", iceberg::spec::Type::Primitive(PrimitiveType::Int))
                    .into(),
            ])
            .build()
            .unwrap();
        let result = apply_commit(
            base,
            None,
            &[],
            vec![
                TableUpdate::AddSchema {
                    schema: without_sort_column,
                },
                TableUpdate::SetCurrentSchema { schema_id: -1 },
            ],
            test_clock(),
        );
        assert_eq!(error_of(result), (400, "InvalidTableMetadata".to_string()));
    }

    /// The history end is the latest time of the logs, even if an earlier entry is later
    /// than the last one.
    #[test]
    fn history_end_is_the_latest_log_time() {
        let base = test_metadata_with_properties(HashMap::new());
        let start = base.last_updated_ms() + 1;
        // main: 1 at start + 30 s, then 2 at start (within the one-minute tolerance).
        let base = TableMetadataBuilder::new_from_metadata(base, None)
            .set_branch_snapshot(snapshot(1, None, 1, start + 30_000), MAIN_BRANCH)
            .unwrap()
            .build()
            .unwrap()
            .metadata;
        let base = TableMetadataBuilder::new_from_metadata(base, None)
            .set_branch_snapshot(snapshot(2, Some(1), 2, start), MAIN_BRANCH)
            .unwrap()
            .build()
            .unwrap()
            .metadata;
        assert_eq!(base.last_updated_ms(), start);
        let metadata = apply_commit(
            base,
            None,
            &[],
            vec![TableUpdate::SetProperties {
                updates: HashMap::from([("k".to_string(), "v".to_string())]),
            }],
            clock_at(start + 10_000),
        )
        .unwrap()
        .build
        .metadata;
        assert_eq!(metadata.last_updated_ms(), start + 30_001);
    }

    /// Rebuilding a snapshot with another time keeps every other field.
    #[test]
    fn snapshot_with_timestamp_keeps_every_other_field() {
        let full = Snapshot::builder()
            .with_snapshot_id(7)
            .with_parent_snapshot_id(Some(6))
            .with_sequence_number(3)
            .with_timestamp_ms(1)
            .with_manifest_list("s3://bucket/table/metadata/snap-7.avro")
            .with_summary(Summary {
                operation: Operation::Overwrite,
                additional_properties: HashMap::from([("k".to_string(), "v".to_string())]),
            })
            .with_schema_id(4)
            .with_encryption_key_id(Some("key".to_string()))
            .with_row_range(5, 6)
            .build();
        let moved = super::snapshot_with_timestamp(&full, 2);
        assert_eq!(moved.timestamp_ms(), 2);
        assert_eq!(super::snapshot_with_timestamp(&moved, 1), full);

        let minimal = snapshot(8, None, 1, 1);
        let minimal = Snapshot::builder()
            .with_snapshot_id(minimal.snapshot_id())
            .with_sequence_number(1)
            .with_timestamp_ms(1)
            .with_manifest_list(minimal.manifest_list())
            .with_summary(minimal.summary().clone())
            .build();
        assert_eq!(
            super::snapshot_with_timestamp(&super::snapshot_with_timestamp(&minimal, 2), 1),
            minimal
        );
    }

    /// A snapshot whose schema the same request removes is refused.
    #[test]
    fn snapshot_schema_removed_in_the_same_request_is_refused() {
        let base = test_metadata_with_properties(HashMap::new());
        let now = base.last_updated_ms() + 10_000;
        let schema = Schema::builder()
            .with_fields(vec![
                NestedField::required(1, "id", iceberg::spec::Type::Primitive(PrimitiveType::Int))
                    .into(),
                NestedField::optional(2, "v", iceberg::spec::Type::Primitive(PrimitiveType::Int))
                    .into(),
            ])
            .build()
            .unwrap();
        let with_schema_1 = Snapshot::builder()
            .with_snapshot_id(1)
            .with_sequence_number(1)
            .with_timestamp_ms(now)
            .with_manifest_list(format!("{LOCATION}/metadata/snap-1.avro"))
            .with_summary(Summary {
                operation: Operation::Append,
                additional_properties: HashMap::new(),
            })
            .with_schema_id(1)
            .build();
        let mut updates = vec![TableUpdate::AddSchema { schema }];
        updates.extend(add_to_main(with_schema_1));
        updates.push(TableUpdate::RemoveSchemas {
            schema_ids: vec![1],
        });
        assert_eq!(
            error_of(apply_commit(base, None, &[], updates, clock_at(now))),
            (409, "CommitFailedException".to_string())
        );
    }

    #[test]
    fn built_counters_must_match_the_counted_ones() {
        let base = metadata_with_tagged_snapshot();
        let mut counters = super::TableCounters::of(&base);
        counters.ensure_built_as_counted(&base).unwrap();
        counters.upgrade_format_version(FormatVersion::V3);
        let err = counters.ensure_built_as_counted(&base).unwrap_err();
        assert_eq!(
            (err.error.code, err.error.r#type.as_str()),
            (500, "CommitCountersMismatch")
        );
    }

    /// An appended entry equal to an entry of the table is still recognised as appended.
    #[test]
    fn appended_log_entries_are_the_suffix_after_the_kept_ones() {
        let base = metadata_with_tagged_snapshot();
        let times = super::CommitTimes::new(&base, test_clock());
        let log: Vec<_> = base.history().to_vec();
        assert_eq!(log.len(), 3);
        let cases = [
            (log.clone(), 3),
            ([log.clone(), vec![log[2].clone()]].concat(), 3),
            ([log.clone(), vec![log[0].clone()]].concat(), 3),
            (vec![log[1].clone(), log[2].clone(), log[0].clone()], 2),
            (vec![log[0].clone()], 1),
        ];
        for (history, expected) in cases {
            assert_eq!(
                times.new_log_entries_from(&history),
                expected,
                "{history:?}"
            );
        }
    }

    /// Setting `main` to an existing snapshot logs the builder's own clock reading; a snapshot
    /// added after it in the same request must not step the log back.
    #[test]
    fn snapshot_log_entries_of_a_commit_never_step_back() {
        let base = metadata_with_tagged_snapshot();
        let history_end = base.last_updated_ms();
        // The commit clock was read before the builder reads its own.
        let clock = clock_at(history_end + 1);
        std::thread::sleep(std::time::Duration::from_millis(20));
        let metadata = apply_commit(
            base,
            None,
            &[],
            vec![
                TableUpdate::SetSnapshotRef {
                    ref_name: MAIN_BRANCH.to_string(),
                    reference: branch_ref(1),
                },
                TableUpdate::AddSnapshot {
                    snapshot: snapshot(10, Some(1), 4, history_end + 1),
                },
                TableUpdate::SetSnapshotRef {
                    ref_name: MAIN_BRANCH.to_string(),
                    reference: branch_ref(10),
                },
            ],
            clock,
        )
        .unwrap()
        .build
        .metadata;
        let appended: Vec<(i64, i64)> = metadata
            .history()
            .iter()
            .skip(3)
            .map(|entry| (entry.snapshot_id, entry.timestamp_ms))
            .collect();
        assert_eq!(appended.len(), 2);
        assert_eq!(appended[0].0, 1);
        assert_eq!(appended[1].0, 10);
        assert!(appended[0].1 > history_end + 1, "{appended:?}");
        assert_eq!(appended[1].1, appended[0].1);
        assert_eq!(metadata.last_updated_ms(), appended[1].1);
        assert_loadable(&metadata);
    }

    /// Fields that exist only from format version 3 on are refused on older tables.
    #[test]
    fn format_version_3_fields_are_refused_on_older_tables() {
        let base = metadata_with_tagged_snapshot();
        let now = base.last_updated_ms() + 10_000;
        let with_key = Snapshot::builder()
            .with_snapshot_id(10)
            .with_parent_snapshot_id(Some(3))
            .with_sequence_number(4)
            .with_timestamp_ms(now)
            .with_manifest_list(format!("{LOCATION}/metadata/snap-10.avro"))
            .with_summary(Summary {
                operation: Operation::Append,
                additional_properties: HashMap::new(),
            })
            .with_schema_id(0)
            .with_encryption_key_id(Some("key".to_string()))
            .build();
        let cases: Vec<(&str, Vec<TableUpdate>)> = vec![
            (
                "encryption key",
                vec![TableUpdate::AddEncryptionKey {
                    encryption_key: iceberg::spec::EncryptedKey::builder()
                        .key_id("key")
                        .encrypted_key_metadata(b"key".to_vec())
                        .build(),
                }],
            ),
            (
                "row range",
                vec![TableUpdate::AddSnapshot {
                    snapshot: snapshot_v3(10, Some(3), 4, now, (0, 1)),
                }],
            ),
            (
                "key id",
                vec![TableUpdate::AddSnapshot { snapshot: with_key }],
            ),
        ];
        for (case, updates) in cases {
            let result = apply_commit(base.clone(), None, &[], updates, clock_at(now));
            assert_eq!(
                error_of(result),
                (400, "UnsupportedByFormatVersion".to_string()),
                "{case}"
            );
        }
        // After an upgrade in the same request, the fields are accepted.
        let mut updates = vec![TableUpdate::UpgradeFormatVersion {
            format_version: FormatVersion::V3,
        }];
        updates.extend(add_to_main(snapshot_v3(10, Some(3), 4, now, (0, 1))));
        apply_commit(base, None, &[], updates, clock_at(now)).unwrap();
    }

    /// Default values of a v3 schema survive the metadata round trip that sets the times.
    #[test]
    fn schema_defaults_survive_setting_the_commit_times() {
        let schema = Schema::builder()
            .with_fields(vec![
                NestedField::required(1, "id", iceberg::spec::Type::Primitive(PrimitiveType::Int))
                    .into(),
                NestedField::optional(2, "v", iceberg::spec::Type::Primitive(PrimitiveType::Int))
                    .with_initial_default(iceberg::spec::Literal::int(5))
                    .with_write_default(iceberg::spec::Literal::int(7))
                    .into(),
            ])
            .build()
            .unwrap();
        let base = TableMetadataBuilder::new(
            schema,
            UnboundPartitionSpec::builder().build(),
            SortOrder::unsorted_order(),
            LOCATION.to_string(),
            FormatVersion::V3,
            HashMap::new(),
        )
        .unwrap()
        .build()
        .unwrap()
        .metadata;
        // A history slightly ahead makes the commit raise the builder's time.
        let history_end = base.last_updated_ms() + 30_000;
        let base = super::with_times(&base, history_end, &[]).unwrap();
        let before = base.current_schema().clone();
        let metadata = apply_commit(
            base,
            None,
            &[],
            vec![TableUpdate::SetProperties {
                updates: HashMap::from([("k".to_string(), "v".to_string())]),
            }],
            test_clock(),
        )
        .unwrap()
        .build
        .metadata;
        assert_eq!(metadata.last_updated_ms(), history_end + 1);
        assert_eq!(metadata.current_schema(), &before);
    }
}
