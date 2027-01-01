use std::{
    collections::{BTreeSet, HashMap, HashSet},
    str::FromStr as _,
    sync::Arc,
};

use iceberg::{
    TableRequirement, TableUpdate,
    spec::{FormatVersion, MAIN_BRANCH, SchemaRef, Snapshot, TableMetadata},
};
use iceberg_ext::{
    catalog::TableUpdateKind,
    spec::{TableMetadataBuildResult, TableMetadataBuilder},
};
use lakekeeper_io::{Location, LocationParseError};

use crate::{
    server::{
        commit_times::table_commit_time_ms,
        tables::{create_table::ensure_format_version_allowed, parse_table_property_updates},
    },
    service::{
        AllowedFormatVersions, ErrorModel, IcebergErrorResponse, Result,
        authz::{CatalogTableAction, CommitFacts},
    },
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
/// Iceberg treats a schema id as an immutable handle to a fixed set of columns. The normalized
/// view schema store diffs stored schemas by id, so changing the content of a shared view schema
/// id would leave stale columns persisted. The table store rewrites such a schema in place.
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

/// Validates file paths in an update against the table location.
///
/// # Errors
///
/// Returns an error for malformed locations, paths outside or equal to the table location,
/// or ambiguous path segments below it. Ambiguous-path errors include the file and table locations.
fn check_file_in_table_location(update: &TableUpdate, table_location: &Location) -> Result<()> {
    let (kind, path) = match update {
        TableUpdate::AddSnapshot { snapshot } => ("manifest list", snapshot.manifest_list()),
        TableUpdate::SetStatistics { statistics } => {
            ("statistics file", statistics.statistics_path.as_str())
        }
        TableUpdate::SetPartitionStatistics {
            partition_statistics,
        } => (
            "statistics file",
            partition_statistics.statistics_path.as_str(),
        ),
        _ => return Ok(()),
    };
    check_file_below_table_location(kind, path, table_location)
}

/// Checks that the file at `path` is below `table_location`, with no ambiguous path segment.
///
/// # Errors
///
/// Returns an error for a malformed `path`, a path outside or equal to the table location, or an
/// ambiguous path segment below it.
pub(crate) fn check_file_below_table_location(
    kind: &'static str,
    path: &str,
    table_location: &Location,
) -> Result<()> {
    let file_location = Location::from_str(path).map_err(|err| FileLocationError::Parse {
        kind,
        path: path.to_string(),
        source: err,
    })?;

    let suffix = file_location
        .path_below(table_location)
        .filter(|&suffix| !suffix.is_empty())
        .ok_or_else(|| FileLocationError::NotBelowTableLocation {
            kind,
            file: file_location.clone(),
            table: table_location.clone(),
        })?;

    for segment in suffix.split('/') {
        check_unambiguous_path_segment(segment).map_err(|err| {
            FileLocationError::InvalidPathSegment {
                kind,
                file: file_location.clone(),
                table: table_location.clone(),
                segment: err,
            }
        })?;
    }
    Ok(())
}

/// Checks that a segment is unambiguous after one percent-decoding pass.
///
/// # Errors
///
/// Returns the original, encoded `segment` if its decoded value is `.` or `..`, or contains
/// a slash or backslash.
fn check_unambiguous_path_segment(segment: &str) -> Result<(), String> {
    let decoded = percent_encoding::percent_decode_str(segment).decode_utf8_lossy();

    if decoded == "." || decoded == ".." {
        return Err(segment.to_string());
    }

    if decoded.contains(['/', '\\']) {
        return Err(segment.to_string());
    }
    Ok(())
}

#[derive(Debug, thiserror::Error)]
enum FileLocationError {
    #[error("Failed to parse {kind} path '{path}' as location")]
    Parse {
        kind: &'static str,
        path: String,
        #[source]
        source: LocationParseError,
    },
    #[error(
        "Cannot set {kind} whose file '{file}' \
        is not below the table location: '{table}'"
    )]
    NotBelowTableLocation {
        kind: &'static str,
        file: Location,
        table: Location,
    },
    #[error(
        "Cannot set {kind} whose file '{file}' \
         contains an ambiguous path segment: '{segment}' below the table location: '{table}'"
    )]
    InvalidPathSegment {
        kind: &'static str,
        file: Location,
        table: Location,
        segment: String,
    },
}

impl From<FileLocationError> for IcebergErrorResponse {
    fn from(error: FileLocationError) -> Self {
        let error_type = match &error {
            FileLocationError::Parse { .. } => "FailedToParseFileLocation",
            FileLocationError::NotBelowTableLocation { .. }
            | FileLocationError::InvalidPathSegment { .. } => "FileOutsideTableLocation",
        };

        ErrorModel::bad_request(error.to_string(), error_type, Some(Box::new(error))).into()
    }
}

/// `updates` with the parent -1 of a new snapshot removed. Some clients send it for the first
/// snapshot of a table, and readers expect no parent there.
///
/// Refused (409) if `base` has a current snapshot: the client wrote the snapshot for an empty
/// table, and may send no requirement that says so. Without a parent, the snapshot would replace
/// the current one.
pub(super) fn store_parent_minus_one_as_none(
    updates: Vec<TableUpdate>,
    base: &TableMetadata,
) -> Result<Vec<TableUpdate>> {
    updates
        .into_iter()
        .map(|update| match update {
            TableUpdate::AddSnapshot { snapshot } if snapshot.parent_snapshot_id() == Some(-1) => {
                if let Some(current) = base.current_snapshot_id() {
                    return Err(commit_failed(
                        format!(
                            "Cannot add snapshot {} with parent -1: the table has the current snapshot {current}. Reload the table and retry.",
                            snapshot.snapshot_id()
                        ),
                        None,
                    ));
                }
                Ok(TableUpdate::AddSnapshot {
                    snapshot: snapshot.with_parent_snapshot_id(None),
                })
            }
            update => Ok(update),
        })
        .collect()
}

/// Apply the commits to table metadata.
///
/// `now_ms` is the server clock, read once per commit attempt; [`table_commit_time_ms`] makes it
/// the new `last-updated-ms`. The snapshot times in `updates` are stored as they are: correct them
/// with [`place_snapshot_times`](crate::server::commit_times::place_snapshot_times) first.
pub(super) fn apply_commit(
    metadata: TableMetadata,
    metadata_location: Option<&Location>,
    requirements: &[TableRequirement],
    updates: Vec<TableUpdate>,
    now_ms: i64,
) -> Result<TableMetadataBuildResult> {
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
    let previous_location = Location::from_str(metadata.location()).map_err(|e| {
        ErrorModel::internal(
            format!("Invalid table location in DB: {e}"),
            "InvalidTableLocation",
            Some(Box::new(e)),
        )
    })?;
    let previous_uuid = metadata.uuid();
    let previous_immutable_properties: HashMap<&'static str, String> = IMMUTABLE_TABLE_PROPERTIES
        .iter()
        .filter_map(|&key| metadata.properties().get(key).map(|val| (key, val.clone())))
        .collect();
    // Snapshot the persisted schemas before the builder consumes `metadata`, to guard against a
    // commit that recycles a schema id onto different content (see `ensure_schema_content_stable`).
    let previous_schemas: Vec<SchemaRef> = metadata.schemas_iter().cloned().collect();
    let refs_to_keep = refs_not_removed_by_name(&metadata, &updates);
    let commit_ms = table_commit_time_ms(&metadata, now_ms);
    let mut so_far = TableSoFar::of(&metadata);

    let mut builder = TableMetadataBuilder::new_from_metadata(
        metadata,
        metadata_location.map(std::string::ToString::to_string),
    )
    .set_last_updated_ms(commit_ms);

    // Update!
    for update in updates {
        tracing::debug!("Applying update: '{}'", TableUpdateKind::from(&update));
        so_far.check_and_apply(&update)?;
        match &update {
            TableUpdate::AssignUuid { uuid } => {
                if uuid != &previous_uuid {
                    return Err(ErrorModel::bad_request(
                        "Cannot assign a new UUID",
                        "AssignUuidNotAllowed",
                        None,
                    )
                    .into());
                }
            }
            TableUpdate::SetLocation { location } => {
                // Trailing slashes trimmed on both sides: the stored spelling never
                // carries one, so a client echoing back its own location with a
                // slash would otherwise be refused a commit it is entitled to.
                if location.trim_end_matches('/')
                    != previous_location.to_string().trim_end_matches('/')
                {
                    return Err(ErrorModel::bad_request(
                        "Cannot change table location",
                        "SetLocationNotAllowed",
                        None,
                    )
                    .into());
                }
            }
            // Iceberg clients append to `main` and refuse to append to a tag.
            TableUpdate::SetSnapshotRef {
                ref_name,
                reference,
            } if ref_name == MAIN_BRANCH && !reference.is_branch() => {
                return Err(ErrorModel::bad_request(
                    "Cannot set main to a tag, it must be a branch",
                    "SetMainToTagNotAllowed",
                    None,
                )
                .into());
            }
            TableUpdate::SetProperties { updates } => {
                check_immutable_properties_not_modified(&previous_immutable_properties, updates)?;
                builder = TableUpdate::apply(update, builder).map_err(update_error)?;
            }
            TableUpdate::RemoveProperties { removals } => {
                check_immutable_properties_not_removed(&previous_immutable_properties, removals)?;
                builder = TableUpdate::apply(update, builder).map_err(update_error)?;
            }
            TableUpdate::AddSnapshot { .. }
            | TableUpdate::SetStatistics { .. }
            | TableUpdate::SetPartitionStatistics { .. } => {
                check_file_in_table_location(&update, &previous_location)?;
                builder = TableUpdate::apply(update, builder).map_err(update_error)?;
            }
            _ => {
                builder = TableUpdate::apply(update, builder).map_err(update_error)?;
            }
        }
    }
    let build_result = builder.build().map_err(|e| {
        tracing::debug!("Table metadata build failed: {}", e);
        // The build checks the metadata as a whole, so a commit stored since the client loaded the
        // table can make it fail, for example through the sequence number of a snapshot without a
        // parent.
        commit_failed(e.message().to_string(), Some(Box::new(e)))
    })?;
    ensure_added_snapshot_schemas_exist(&build_result)?;
    ensure_schema_content_stable(
        previous_schemas.iter(),
        build_result.metadata.schemas_iter(),
    )?;
    ensure_refs_kept(refs_to_keep, &build_result.metadata)?;
    tracing::debug!(
        "Table metadata updated, at: {}",
        build_result.metadata.last_updated_ms()
    );
    Ok(build_result)
}

/// The parts of the table that the checks of a new snapshot read, as the updates applied so far
/// leave them. [`TableSoFar::check_and_apply`] changes them the way the builder does.
struct TableSoFar {
    format_version: FormatVersion,
    snapshot_ids: HashSet<i64>,
    last_sequence_number: i64,
}

impl TableSoFar {
    fn of(metadata: &TableMetadata) -> Self {
        Self {
            format_version: metadata.format_version(),
            snapshot_ids: metadata.snapshots().map(|s| s.snapshot_id()).collect(),
            last_sequence_number: metadata.last_sequence_number(),
        }
    }

    /// Format version 1 has no sequence numbers: its snapshots carry 0.
    fn next_sequence_number(&self) -> i64 {
        match self.format_version {
            FormatVersion::V1 => 0,
            FormatVersion::V2 | FormatVersion::V3 => self.last_sequence_number + 1,
        }
    }

    /// Refuse `update` if it adds a snapshot that does not continue the table, or a field the
    /// format version does not have. Otherwise follow it.
    fn check_and_apply(&mut self, update: &TableUpdate) -> Result<()> {
        match update {
            TableUpdate::UpgradeFormatVersion { format_version } => {
                self.format_version = *format_version;
            }
            TableUpdate::AddEncryptionKey { .. } => {
                ensure_format_version_3(self.format_version, "encryption keys")?;
            }
            TableUpdate::AddSnapshot { snapshot } => {
                ensure_snapshot_continues_table(self, snapshot)?;
                self.snapshot_ids.insert(snapshot.snapshot_id());
                self.last_sequence_number = snapshot.sequence_number();
            }
            TableUpdate::RemoveSnapshots { snapshot_ids } => {
                for snapshot_id in snapshot_ids {
                    self.snapshot_ids.remove(snapshot_id);
                }
            }
            _ => {}
        }
        Ok(())
    }
}

/// Answer an update the builder refused.
///
/// A retryable error means the update was built on outdated table metadata, for example a
/// sequence number another branch already used: the client must reload and retry, so 409.
fn update_error(e: iceberg::Error) -> IcebergErrorResponse {
    let msg = e.message().to_string();
    if e.retryable() {
        commit_failed(msg, Some(Box::new(e)))
    } else {
        ErrorModel::bad_request(msg, "InvalidTableUpdate", Some(Box::new(e))).into()
    }
}

/// Refuse a snapshot that does not continue the table as the updates before it leave it. The
/// client writes the sequence number and the row ids into the manifest list, so Lakekeeper
/// cannot assign them. The builder answers values behind the table with 409, and accepts a first
/// row id ahead of it.
fn ensure_snapshot_continues_table(so_far: &TableSoFar, snapshot: &Snapshot) -> Result<()> {
    let snapshot_id = snapshot.snapshot_id();
    if let Some(parent_id) = snapshot.parent_snapshot_id()
        && !so_far.snapshot_ids.contains(&parent_id)
    {
        return Err(commit_failed(
            format!(
                "Cannot add snapshot {snapshot_id}: its parent snapshot {parent_id} is not a snapshot of the table. Reload the table and retry."
            ),
            None,
        ));
    }
    if snapshot.encryption_key_id().is_some() {
        ensure_format_version_3(so_far.format_version, "a snapshot key-id")?;
    }
    if snapshot.row_range().is_some() {
        ensure_format_version_3(
            so_far.format_version,
            "snapshot row ranges (first-row-id, added-rows)",
        )?;
    }
    ensure_sequence_number_not_ahead(snapshot, so_far)
}

/// Refuse (400) a field a table of `format_version` does not have: `what` exists from format
/// version 3 on. Format versions 1 and 2 do not define it, and their metadata files are written
/// without it, so it would be lost without an error.
fn ensure_format_version_3(format_version: FormatVersion, what: &str) -> Result<()> {
    if format_version >= FormatVersion::V3 {
        return Ok(());
    }
    Err(ErrorModel::bad_request(
        format!(
            "Format version 3 is required for {what}, but the table has format version {}",
            format_version as u8
        ),
        "UnsupportedByFormatVersion",
        None,
    )
    .into())
}

/// Refuse (409) a snapshot the commit added whose schema is not a schema of the table. This needs
/// the built metadata: a later update of the commit can add or remove the schema.
fn ensure_added_snapshot_schemas_exist(built: &TableMetadataBuildResult) -> Result<()> {
    for update in &built.changes {
        if let TableUpdate::AddSnapshot { snapshot } = update
            && let Some(snapshot) = built.metadata.snapshot_by_id(snapshot.snapshot_id())
            && let Some(schema_id) = snapshot.schema_id()
            && built.metadata.schema_by_id(schema_id).is_none()
        {
            return Err(commit_failed(
                format!(
                    "Cannot add snapshot {}: its schema {schema_id} is not a schema of the table. Reload the table and retry.",
                    snapshot.snapshot_id()
                ),
                None,
            ));
        }
    }
    Ok(())
}

/// Refuse (400) a negative sequence number, or one above the next sequence number of the table
/// as `so_far` leaves it.
fn ensure_sequence_number_not_ahead(snapshot: &Snapshot, so_far: &TableSoFar) -> Result<()> {
    let sequence_number = snapshot.sequence_number();
    let next = so_far.next_sequence_number();
    if (0..=next).contains(&sequence_number) {
        return Ok(());
    }
    Err(ErrorModel::bad_request(
        format!(
            "Snapshot {} has sequence number {sequence_number}, but the next sequence number is {next}",
            snapshot.snapshot_id()
        ),
        "InvalidSnapshotSequenceNumber",
        None,
    )
    .into())
}

fn commit_failed(
    message: String,
    source: Option<Box<dyn std::error::Error + Send + Sync + 'static>>,
) -> IcebergErrorResponse {
    ErrorModel::conflict(message, "CommitFailedException", source).into()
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

/// Refuse a commit that drops a ref without removing it by name.
///
/// `RemoveSnapshots` silently drops every ref that points to a removed snapshot. A ref created
/// or moved after the client planned the removal would be lost, and the client's file cleanup
/// would delete files only its snapshot uses, so the client must reload and plan again.
fn ensure_refs_kept(refs_to_keep: Vec<String>, new_metadata: &TableMetadata) -> Result<()> {
    let dropped: Vec<String> = refs_to_keep
        .into_iter()
        .filter(|name| !new_metadata.refs().contains_key(name))
        .collect();
    if dropped.is_empty() {
        return Ok(());
    }
    Err(commit_failed(
        format!(
            "Cannot remove snapshots that the refs [{}] point to unless the commit also removes these refs. Reload the table and retry.",
            dropped.join(", ")
        ),
        None,
    ))
}

/// The action to authorize for one table's commit request, built from its updates.
///
/// The only place that marks an action's `update_kinds` as listing every update of a commit
/// request; see [`CommitFacts`].
pub(crate) fn commit_action(updates: &[TableUpdate]) -> CatalogTableAction {
    let (updated_properties, removed_properties) = parse_table_property_updates(updates);
    CatalogTableAction::Commit {
        updated_properties: Arc::new(updated_properties),
        removed_properties: Arc::new(removed_properties),
        target_refs: Arc::new(refs_from_updates(updates)),
        update_kinds: Arc::new(update_kinds(updates)),
        commit_facts: CommitFacts::of_request(),
    }
}

/// Collect the branch/tag ref names a commit explicitly writes, from its
/// `SetSnapshotRef` / `RemoveSnapshotRef` updates.
///
/// A `RemoveSnapshots` update names no ref. [`apply_commit`] refuses one that would
/// drop a ref the commit does not remove by name, and [`update_kinds`] lets a policy
/// require table-wide authority for it.
fn refs_from_updates(updates: &[TableUpdate]) -> BTreeSet<String> {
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
fn update_kinds(updates: &[TableUpdate]) -> BTreeSet<TableUpdateKind> {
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
pub(crate) mod tests {
    use std::{
        collections::{BTreeSet, HashMap},
        sync::Arc,
    };

    use iceberg::{
        TableRequirement, TableUpdate,
        spec::{
            FormatVersion, MAIN_BRANCH, MetadataLog, NestedField, Operation, PrimitiveType, Schema,
            Snapshot, SnapshotLog, SnapshotReference, SnapshotRetention, SortOrder, Summary,
            TableMetadata, UnboundPartitionSpec,
        },
    };
    use iceberg_ext::{catalog::TableUpdateKind, spec::TableMetadataBuilder};

    use super::{
        AllowedFormatVersions, apply_commit, commit_action, ensure_format_version_upgrades_allowed,
        ensure_schema_content_stable, refs_from_updates, store_parent_minus_one_as_none,
        update_kinds,
    };
    use crate::{
        server::commit_times::{place_snapshot_times, tests::HOUR_MS},
        service::authz::{CatalogTableAction, CommitFacts},
    };

    pub(crate) fn test_metadata_with_properties(
        props: HashMap<String, String>,
    ) -> iceberg::spec::TableMetadata {
        table_metadata(FormatVersion::V2, props)
    }

    fn table_metadata(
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

    fn now_ms() -> i64 {
        chrono::Utc::now().timestamp_millis()
    }

    pub(crate) fn branch_ref(snapshot_id: i64) -> SnapshotReference {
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
            now_ms(),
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
            now_ms(),
        );
        assert!(result.is_err(), "a real relocation was accepted");
    }

    mod path_segment_validation {
        use super::super::check_unambiguous_path_segment;

        #[test]
        fn dot_segments_report_the_offending_encoded_segment() {
            for segment in [
                ".", "..", "%2e", "%2E", "%2e%2e", "%2E%2E", "%2e%2E", ".%2e", "%2e.",
            ] {
                assert_eq!(
                    check_unambiguous_path_segment(segment),
                    Err(segment.to_string()),
                    "{segment}",
                );
            }
        }

        #[test]
        fn separators_report_the_offending_encoded_segment() {
            for segment in ["x/y", r"x\y", "x%2Fy", "x%2fy", "x%5Cy", "x%5cy"] {
                assert_eq!(
                    check_unambiguous_path_segment(segment),
                    Err(segment.to_string()),
                    "{segment}",
                );
            }
        }
    }

    mod file_location_validation {
        use iceberg::spec::{PartitionStatisticsFile, StatisticsFile};
        use lakekeeper_io::Location;

        use super::{
            super::{FileLocationError, check_file_in_table_location},
            HashMap, Operation, Snapshot, Summary, TableUpdate, apply_commit,
            table_with_main_snapshot,
        };
        use crate::service::ErrorModel;

        fn file_updates(path: &str, now: i64) -> [TableUpdate; 3] {
            [
                TableUpdate::AddSnapshot {
                    snapshot: Snapshot::builder()
                        .with_snapshot_id(2)
                        .with_parent_snapshot_id(Some(1))
                        .with_timestamp_ms(now)
                        .with_sequence_number(2)
                        .with_schema_id(0)
                        .with_manifest_list(path.to_string())
                        .with_summary(Summary {
                            operation: Operation::Append,
                            additional_properties: HashMap::new(),
                        })
                        .build(),
                },
                TableUpdate::SetStatistics {
                    statistics: StatisticsFile {
                        snapshot_id: 1,
                        statistics_path: path.to_string(),
                        file_size_in_bytes: 100,
                        file_footer_size_in_bytes: 10,
                        key_metadata: None,
                        blob_metadata: vec![],
                    },
                },
                TableUpdate::SetPartitionStatistics {
                    partition_statistics: PartitionStatisticsFile {
                        snapshot_id: 1,
                        statistics_path: path.to_string(),
                        file_size_in_bytes: 100,
                    },
                },
            ]
        }

        fn file_location_errors(path: &str, expected_type: &str) -> [ErrorModel; 3] {
            let (metadata, now) = table_with_main_snapshot();
            file_updates(path, now + 1000).map(|update| {
                let Err(error) =
                    apply_commit(metadata.clone(), None, &[], vec![update], now + 1000)
                else {
                    panic!("file path {path} must be refused");
                };
                let error = error.error;
                assert_eq!(
                    (error.code, error.r#type.as_str()),
                    (400, expected_type),
                    "file path: {path}",
                );
                error
            })
        }

        fn file_location_error_source(error: &ErrorModel) -> &FileLocationError {
            error
                .source
                .as_deref()
                .and_then(|source| source.downcast_ref::<FileLocationError>())
                .expect("file location errors must retain their typed source")
        }

        fn assert_unsafe_suffix_refused(suffix: &str) {
            let (metadata, _) = table_with_main_snapshot();
            let path = format!("{}/{suffix}", metadata.location());
            file_location_errors(&path, "FileOutsideTableLocation");
        }

        fn assert_file_location_accepted(table_location: &str, path: &str) {
            let (metadata, now) = table_with_main_snapshot();
            let metadata = metadata
                .into_builder(None)
                .set_location(table_location.to_string())
                .build()
                .unwrap()
                .metadata;
            let result = apply_commit(
                metadata,
                None,
                &[],
                Vec::from(file_updates(path, now + 1000)),
                now + 1000,
            )
            .unwrap_or_else(|error| panic!("file path {path} was refused: {error:?}"));

            assert_eq!(
                result.metadata.snapshot_by_id(2).unwrap().manifest_list(),
                path,
            );
            assert_eq!(
                result
                    .metadata
                    .statistics_iter()
                    .map(|file| file.statistics_path.as_str())
                    .collect::<Vec<_>>(),
                vec![path],
            );
            assert_eq!(
                result
                    .metadata
                    .partition_statistics_iter()
                    .map(|file| file.statistics_path.as_str())
                    .collect::<Vec<_>>(),
                vec![path],
            );
        }

        fn assert_safe_suffix_accepted(table_location: &str, suffix: &str) {
            let path = format!("{}/{suffix}", table_location.trim_end_matches('/'));
            assert_file_location_accepted(table_location, &path);
        }

        #[test]
        fn malformed_locations_report_the_parse_error_with_file_context() {
            let path = "not-a-location";
            let expected_source = path.parse::<Location>().unwrap_err();
            for (error, expected_kind) in file_location_errors(path, "FailedToParseFileLocation")
                .into_iter()
                .zip(["manifest list", "statistics file", "statistics file"])
            {
                let source = file_location_error_source(&error);
                let FileLocationError::Parse {
                    kind,
                    path: error_path,
                    source: parse_error,
                } = source
                else {
                    panic!("expected a parse-error source, got {source:?}");
                };
                assert_eq!(*kind, expected_kind);
                assert_eq!(error_path, path);
                assert_eq!(parse_error, &expected_source);
            }
        }

        #[test]
        fn trailing_slash_parents_do_not_hide_the_first_ambiguous_segment() {
            let path = "s3://bucket/table/%2e%2e/other/metadata/file.avro";
            for table_location in ["s3://bucket/table/", "s3://bucket/table///"] {
                let table_location: Location = table_location.parse().unwrap();
                for (update, expected_kind) in file_updates(path, 0).into_iter().zip([
                    "manifest list",
                    "statistics file",
                    "statistics file",
                ]) {
                    let error = check_file_in_table_location(&update, &table_location)
                        .unwrap_err()
                        .error;
                    assert_eq!(
                        (error.code, error.r#type.as_str()),
                        (400, "FileOutsideTableLocation"),
                        "file path: {path}; table location: {table_location}",
                    );
                    let source = file_location_error_source(&error);
                    let FileLocationError::InvalidPathSegment {
                        kind,
                        file,
                        table,
                        segment,
                    } = source
                    else {
                        panic!("expected an invalid-path-segment source, got {source:?}");
                    };
                    assert_eq!(*kind, expected_kind);
                    assert_eq!(file.as_str(), path);
                    assert_eq!(table, &table_location);
                    assert_eq!(segment, "%2e%2e");
                }
            }
        }

        #[test]
        fn locations_not_below_the_table_are_refused() {
            for path in [
                "s3://bucket/table",
                "s3://bucket/table/",
                "s3://bucket/table///",
                "s3a://bucket/table/",
                "s3://bucket/file.avro",
                "s3://bucket/table-other/metadata/file.avro",
                "s3://other-bucket/table/metadata/file.avro",
                "gs://bucket/table/metadata/file.avro",
            ] {
                file_location_errors(path, "FileOutsideTableLocation");
            }
        }

        #[test]
        fn first_ambiguous_segment_is_reported_with_file_and_table_context() {
            let path = "s3://bucket/table/metadata/%2e%2e/x%2Fy/file.avro";
            for (error, expected_kind) in file_location_errors(path, "FileOutsideTableLocation")
                .into_iter()
                .zip(["manifest list", "statistics file", "statistics file"])
            {
                let source = file_location_error_source(&error);
                let FileLocationError::InvalidPathSegment {
                    kind,
                    file,
                    table,
                    segment,
                } = source
                else {
                    panic!("expected an invalid-path-segment source, got {source:?}");
                };
                assert_eq!(*kind, expected_kind);
                assert_eq!(file.as_str(), path);
                assert_eq!(table.as_str(), "s3://bucket/table");
                assert_eq!(segment, "%2e%2e");
                assert_eq!(
                    error.message,
                    format!(
                        "Cannot set {expected_kind} whose file '{path}' \
                         contains an ambiguous path segment: '%2e%2e' below the table location: 's3://bucket/table'"
                    ),
                );
            }
        }

        #[test]
        fn scheme_aliases_are_accepted() {
            for (table_location, path) in [
                ("s3://bucket/table", "s3a://bucket/table/metadata/file.avro"),
                (
                    "s3a://bucket/table",
                    "s3n://bucket/table/metadata/file.avro",
                ),
                ("s3n://bucket/table", "s3://bucket/table/metadata/file.avro"),
                (
                    "abfss://fs@account.dfs.core.windows.net/table",
                    "wasbs://fs@account.dfs.core.windows.net/table/metadata/file.avro",
                ),
            ] {
                assert_file_location_accepted(table_location, path);
            }
        }

        #[test]
        fn manifest_list_with_encoded_parent_segment_is_refused() {
            assert_unsafe_suffix_refused("%2e%2e/other/metadata/file.avro");
        }

        #[test]
        fn encoded_dot_segments_are_refused() {
            for segment in ["%2E%2E", "%2e%2E", ".%2e", "%2e.", "%2e", "%2E"] {
                assert_unsafe_suffix_refused(&format!("{segment}/other/metadata/file.avro"));
            }
        }

        #[test]
        fn encoded_separators_are_refused() {
            for segment in ["x%2Fy", "x%2fy", "x%5Cy", "x%5cy"] {
                assert_unsafe_suffix_refused(&format!("metadata/{segment}/file.avro"));
            }
        }

        #[test]
        fn literal_backslashes_are_refused() {
            for suffix in [r"..\other\metadata\file.avro", r"metadata/file\name.avro"] {
                assert_unsafe_suffix_refused(suffix);
            }
        }

        #[test]
        fn encoded_table_locations_are_accepted() {
            for table_location in [
                "s3://bucket/namespace%2Fname/table%5Cname",
                "s3://bucket/namespace%5cname/table%2fname/",
            ] {
                assert_safe_suffix_accepted(table_location, "metadata/file.avro");
            }
        }

        #[test]
        fn safe_encoded_suffixes_are_accepted() {
            for suffix in [
                "metadata/data%20file.avro",
                "metadata/a%2Eb.avro",
                "metadata/version..avro",
                "metadata/.../file.avro",
                "metadata/file%25name.avro",
                "%2e%2e%2e/metadata/file.avro",
                "%252e/metadata/file.avro",
                "%252e%252e/metadata/file.avro",
                "metadata/x%252Fy/file.avro",
                "metadata/x%255Cy/file.avro",
            ] {
                assert_safe_suffix_accepted("s3://bucket/table", suffix);
            }
        }

        #[test]
        fn table_location_with_trailing_slash_is_refused_as_file_location() {
            assert_unsafe_suffix_refused("");
        }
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

    /// The action of a commit request without updates lists no update kinds, and lists
    /// them as every update of the request.
    #[test]
    fn commit_action_of_a_request_without_updates() {
        assert_eq!(
            commit_action(&[]),
            CatalogTableAction::Commit {
                updated_properties: Arc::default(),
                removed_properties: Arc::default(),
                target_refs: Arc::default(),
                update_kinds: Arc::default(),
                commit_facts: CommitFacts::of_request(),
            }
        );
    }

    #[test]
    fn commit_action_lists_properties_refs_and_kinds() {
        let action = commit_action(&[
            TableUpdate::SetSnapshotRef {
                ref_name: MAIN_BRANCH.to_string(),
                reference: branch_ref(1),
            },
            TableUpdate::SetProperties {
                updates: HashMap::from([("owner".to_string(), "team".to_string())]),
            },
            TableUpdate::RemoveProperties {
                removals: vec!["comment".to_string()],
            },
        ]);
        assert_eq!(
            action,
            CatalogTableAction::Commit {
                updated_properties: Arc::new([("owner".to_string(), "team".to_string())].into()),
                removed_properties: Arc::new(vec!["comment".to_string()]),
                target_refs: Arc::new(BTreeSet::from([MAIN_BRANCH.to_string()])),
                update_kinds: Arc::new(BTreeSet::from([
                    TableUpdateKind::SetSnapshotRef,
                    TableUpdateKind::SetProperties,
                    TableUpdateKind::RemoveProperties,
                ])),
                commit_facts: CommitFacts::of_request(),
            }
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
            now_ms(),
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
            now_ms(),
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
            now_ms(),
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
            now_ms(),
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
            now_ms(),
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
            now_ms(),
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
            now_ms(),
        )
        .unwrap();
        // Builder assigned the new schema id 1; current stays 0.
        assert!(result.metadata.schema_by_id(1).is_some());
        assert_eq!(result.metadata.current_schema_id(), 0);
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
            now_ms(),
        )
        .unwrap()
        .metadata;
        assert!(m1.schema_by_id(1).is_some());
        assert_eq!(m1.current_schema_id(), 0);

        // In ONE commit: remove schema 1 and add a structurally different schema. Because 1 was the
        // highest (non-current) id, the builder recycles id 1 onto the new content. Iceberg schema
        // ids are immutable, so the guard rejects this outright.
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
            now_ms(),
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
            Arc::new(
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
                now_ms(),
            )
            .unwrap()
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
            now_ms(),
        )
        .unwrap()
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
                now_ms(),
            );
            match (result, expected) {
                (Ok(result), Ok(expected_refs)) => {
                    let mut refs: Vec<(&str, i64)> = result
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

    /// Location of the stored metadata file a commit replaces.
    fn previous_file() -> lakekeeper_io::Location {
        "s3://bucket/table/metadata/00000-previous.metadata.json"
            .parse()
            .unwrap()
    }

    pub(crate) fn snapshot_at(
        snapshot_id: i64,
        parent: Option<i64>,
        sequence_number: i64,
        timestamp_ms: i64,
    ) -> Snapshot {
        Snapshot::builder()
            .with_snapshot_id(snapshot_id)
            .with_parent_snapshot_id(parent)
            .with_timestamp_ms(timestamp_ms)
            .with_sequence_number(sequence_number)
            .with_schema_id(0)
            .with_manifest_list(format!(
                "s3://bucket/table/metadata/snap-{snapshot_id}.avro"
            ))
            .with_summary(Summary {
                operation: Operation::Append,
                additional_properties: HashMap::new(),
            })
            .build()
    }

    fn set_property(value: &str) -> TableUpdate {
        TableUpdate::SetProperties {
            updates: HashMap::from([("k".to_string(), value.to_string())]),
        }
    }

    /// Commit to a stored table with the server clock at `now`, with corrected snapshot times;
    /// the error's code and type.
    fn commit_at(
        metadata: TableMetadata,
        updates: Vec<TableUpdate>,
        now: i64,
    ) -> Result<TableMetadata, (u16, String)> {
        let updates = store_parent_minus_one_as_none(updates, &metadata)
            .map_err(|e| (e.error.code, e.error.r#type))?;
        let updates = place_snapshot_times(updates, &metadata, now);
        apply_commit(metadata, Some(&previous_file()), &[], updates, now)
            .map(|result| result.metadata)
            .map_err(|e| (e.error.code, e.error.r#type))
    }

    /// `metadata` as a client parses it.
    fn reparse(metadata: &TableMetadata) -> TableMetadata {
        serde_json::from_value(serde_json::to_value(metadata).unwrap())
            .expect("clients must be able to load the stored metadata")
    }

    /// A table with snapshot 1 on `main`, committed with the server clock at the returned time.
    fn table_with_main_snapshot() -> (TableMetadata, i64) {
        let base = test_metadata_with_properties(HashMap::new());
        let now = base.last_updated_ms() + 1000;
        let metadata = commit_at(
            base,
            vec![
                TableUpdate::AddSnapshot {
                    snapshot: snapshot_at(1, None, 1, now - 5),
                },
                TableUpdate::SetSnapshotRef {
                    ref_name: MAIN_BRANCH.to_string(),
                    reference: branch_ref(1),
                },
            ],
            now,
        )
        .unwrap();
        (metadata, now)
    }

    #[test]
    fn last_updated_ms_is_the_server_clock() {
        let (metadata, now) = table_with_main_snapshot();
        assert_eq!(metadata.last_updated_ms(), now);
        assert_eq!(metadata.snapshot_by_id(1).unwrap().timestamp_ms(), now - 5);
        assert_eq!(
            metadata.history(),
            &[SnapshotLog {
                snapshot_id: 1,
                timestamp_ms: now - 5,
            }]
        );

        let metadata = commit_at(metadata, vec![set_property("v")], now + 10).unwrap();
        assert_eq!(metadata.last_updated_ms(), now + 10);
        assert_eq!(
            metadata.metadata_log().last(),
            Some(&MetadataLog {
                metadata_file: previous_file().to_string(),
                timestamp_ms: now,
            })
        );
    }

    /// Updates that leave the metadata as it is record no change, which is how a commit that
    /// changes nothing is told apart. Setting a property to its current value records one.
    #[test]
    fn updates_that_change_nothing_record_no_change() {
        let (base, now) = table_with_main_snapshot();
        let metadata = commit_at(base, vec![set_property("v")], now + 10).unwrap();
        let changes = |updates: Vec<TableUpdate>| {
            apply_commit(
                metadata.clone(),
                Some(&previous_file()),
                &[TableRequirement::UuidMatch {
                    uuid: metadata.uuid(),
                }],
                updates,
                now + 20,
            )
            .unwrap()
            .changes
        };

        assert_eq!(changes(vec![]), vec![]);
        assert_eq!(
            changes(vec![
                TableUpdate::AssignUuid {
                    uuid: metadata.uuid(),
                },
                TableUpdate::UpgradeFormatVersion {
                    format_version: metadata.format_version(),
                },
                TableUpdate::SetLocation {
                    location: metadata.location().to_string(),
                },
                TableUpdate::SetSnapshotRef {
                    ref_name: MAIN_BRANCH.to_string(),
                    reference: branch_ref(1),
                },
                TableUpdate::RemoveStatistics { snapshot_id: 1 },
                TableUpdate::RemovePartitionStatistics { snapshot_id: 1 },
                TableUpdate::RemoveSnapshots {
                    snapshot_ids: vec![42],
                },
                TableUpdate::RemoveSnapshotRef {
                    ref_name: "absent".to_string(),
                },
            ]),
            vec![]
        );
        assert_eq!(changes(vec![set_property("v")]), vec![set_property("v")]);
    }

    /// A client clock half an hour ahead on a branch or a staged (WAP) snapshot gets the server
    /// time, so every following commit stores metadata that clients load.
    #[test]
    fn fast_client_on_a_branch_or_staged_snapshot_gets_the_server_time() {
        let (base, now) = table_with_main_snapshot();
        let fast = now + 30 * 60_000;
        let branch_b = || TableUpdate::SetSnapshotRef {
            ref_name: "b".to_string(),
            reference: branch_ref(2),
        };

        let on_branch = commit_at(
            base.clone(),
            vec![
                TableUpdate::AddSnapshot {
                    snapshot: snapshot_at(2, Some(1), 2, fast),
                },
                branch_b(),
            ],
            now + 1000,
        )
        .unwrap();
        assert_eq!(on_branch.last_updated_ms(), now + 1000);
        assert_eq!(
            on_branch.snapshot_by_id(2).unwrap().timestamp_ms(),
            now + 1000
        );
        let staged = commit_at(
            base,
            vec![TableUpdate::AddSnapshot {
                snapshot: snapshot_at(2, Some(1), 2, fast),
            }],
            now + 1000,
        )
        .unwrap();
        assert_eq!(staged.last_updated_ms(), now + 1000);
        assert_eq!(staged.snapshot_by_id(2).unwrap().timestamp_ms(), now + 1000);

        let remove_snapshot_2 = || TableUpdate::RemoveSnapshots {
            snapshot_ids: vec![2],
        };
        let remove_branch_b = || TableUpdate::RemoveSnapshotRef {
            ref_name: "b".to_string(),
        };
        let sequences: Vec<(&str, TableMetadata, Vec<Vec<TableUpdate>>)> = vec![
            (
                "branch, then property, then expire",
                on_branch,
                vec![
                    vec![set_property("v")],
                    vec![remove_branch_b(), remove_snapshot_2()],
                ],
            ),
            (
                "staged, then property, then publish",
                staged.clone(),
                vec![
                    vec![set_property("v")],
                    vec![TableUpdate::SetSnapshotRef {
                        ref_name: MAIN_BRANCH.to_string(),
                        reference: branch_ref(2),
                    }],
                ],
            ),
            (
                "staged, then expire, then property",
                staged,
                vec![vec![remove_snapshot_2()], vec![set_property("v")]],
            ),
        ];
        for (case, mut metadata, commits) in sequences {
            let mut clock = now + 1000;
            for updates in commits {
                clock += 1000;
                metadata = commit_at(metadata, updates, clock).unwrap();
                assert_eq!(metadata.last_updated_ms(), clock, "{case}");
                assert_eq!(reparse(&metadata), metadata, "{case}");
            }
            // A client with a correct clock commits next.
            clock += 1000;
            let parent = metadata.current_snapshot_id();
            let next = commit_at(
                metadata.clone(),
                add_main_snapshot(snapshot_at(
                    3,
                    parent,
                    metadata.last_sequence_number() + 1,
                    clock - 5,
                )),
                clock,
            )
            .unwrap();
            assert_eq!(
                next.snapshot_by_id(3).unwrap().timestamp_ms(),
                clock - 5,
                "{case}"
            );
            assert_eq!(next.last_updated_ms(), clock, "{case}");
            assert_eq!(reparse(&next), next, "{case}");
        }
    }

    fn add_main_snapshot(snapshot: Snapshot) -> Vec<TableUpdate> {
        let snapshot_id = snapshot.snapshot_id();
        vec![
            TableUpdate::AddSnapshot { snapshot },
            TableUpdate::SetSnapshotRef {
                ref_name: MAIN_BRANCH.to_string(),
                reference: branch_ref(snapshot_id),
            },
        ]
    }

    /// Iceberg Java replaces a table by removing `main`, adding a snapshot without a parent and
    /// setting `main` to it. The snapshot carries the next sequence number of the table the
    /// client loaded. Here one other commit came first, so it is the table's last sequence
    /// number. The snapshot keeps its client time.
    #[test]
    fn table_replace_keeps_the_client_time() {
        let (base, now) = table_with_main_snapshot();
        let server = now + 5 * 60_000;
        let client = server - 2 * 60_000;
        let metadata = commit_at(
            base,
            vec![
                TableUpdate::RemoveSnapshotRef {
                    ref_name: MAIN_BRANCH.to_string(),
                },
                add_snapshot(snapshot_at(2, None, 1, client)),
                set_branch(MAIN_BRANCH, 2),
            ],
            server,
        )
        .unwrap();
        assert_eq!(metadata.snapshot_by_id(2).unwrap().timestamp_ms(), client);
        assert_eq!(metadata.current_snapshot_id(), Some(2));
        assert_eq!(metadata.last_sequence_number(), 1);
        assert_eq!(
            metadata.history(),
            &[
                SnapshotLog {
                    snapshot_id: 1,
                    timestamp_ms: now - 5,
                },
                SnapshotLog {
                    snapshot_id: 2,
                    timestamp_ms: client,
                },
            ]
        );
        assert_eq!(metadata.last_updated_ms(), server);
    }

    /// A request that adds a snapshot on another branch and moves `main` to an existing snapshot
    /// logs the server clock for `main`, as Iceberg Java 1.11 does. The branch snapshot is
    /// placed on its own: a fast one gets the server clock, a slow one keeps its client time.
    #[test]
    fn main_moved_to_an_existing_snapshot_logs_the_server_clock() {
        let created = test_metadata_with_properties(HashMap::new());
        let server = created.last_updated_ms() + 1000;
        let mut base = created;
        for (tick, snapshot_id) in [(1, 1), (2, 2)] {
            let clock = server + tick * 10 * 60_000;
            base = commit_at(
                base,
                add_main_snapshot(snapshot_at(
                    snapshot_id,
                    (snapshot_id > 1).then_some(snapshot_id - 1),
                    snapshot_id,
                    clock,
                )),
                clock,
            )
            .unwrap();
        }
        let now = server + 3 * 10 * 60_000;
        // The snapshot on `b` is two minutes fast, or five minutes slow.
        for offset in [2 * 60_000, -5 * 60_000] {
            let client = now + offset;
            let stored = client.min(now);
            let metadata = commit_at(
                base.clone(),
                vec![
                    add_snapshot(snapshot_at(3, Some(2), 3, client)),
                    set_branch("b", 3),
                    set_branch(MAIN_BRANCH, 1),
                ],
                now,
            )
            .unwrap();
            assert_eq!(
                metadata.snapshot_by_id(3).unwrap().timestamp_ms(),
                stored,
                "{offset}"
            );
            assert_eq!(metadata.last_updated_ms(), now, "{offset}");
            assert_eq!(
                metadata.history().last(),
                Some(&SnapshotLog {
                    snapshot_id: 1,
                    timestamp_ms: now,
                }),
                "{offset}"
            );
            assert_eq!(reparse(&metadata), metadata, "{offset}");
        }
    }

    /// A table whose times are all two hours ahead of the server clock accepts every kind of
    /// commit from a client with a correct clock: its times continue right after the table's
    /// history. A client that dates its snapshot right after a parent that far ahead is accepted
    /// too.
    #[test]
    fn table_with_all_times_ahead_of_the_server_clock_accepts_commits() {
        let base = test_metadata_with_properties(HashMap::new());
        let now = base.last_updated_ms() + 1000;
        let ahead = now + 2 * HOUR_MS;
        let after_ahead = ahead + 1;

        // Snapshot 1 on `main` and its child 2 on `b`.
        let all_times_ahead = commit_at(
            base,
            vec![
                add_snapshot(snapshot_at(1, None, 1, ahead)),
                set_branch(MAIN_BRANCH, 1),
                add_snapshot(snapshot_at(2, Some(1), 2, ahead)),
                set_branch("b", 2),
            ],
            ahead,
        )
        .unwrap();
        assert_eq!(all_times_ahead.last_updated_ms(), ahead);
        let main_entry = |snapshot_id: i64, timestamp_ms: i64| SnapshotLog {
            snapshot_id,
            timestamp_ms,
        };
        let cases = [
            (
                "property change",
                vec![set_property("v")],
                None,
                main_entry(1, ahead),
            ),
            (
                "main snapshot",
                add_main_snapshot(snapshot_at(3, Some(1), 3, now - 5)),
                Some(after_ahead),
                main_entry(3, after_ahead),
            ),
            (
                "main snapshot dated after its parent",
                add_main_snapshot(snapshot_at(3, Some(1), 3, after_ahead)),
                Some(after_ahead),
                main_entry(3, after_ahead),
            ),
            (
                "branch snapshot",
                vec![
                    add_snapshot(snapshot_at(3, Some(2), 3, now - 5)),
                    set_branch("b", 3),
                ],
                Some(after_ahead),
                main_entry(1, ahead),
            ),
            (
                "staged snapshot",
                vec![add_snapshot(snapshot_at(3, Some(1), 3, now - 5))],
                Some(after_ahead),
                main_entry(1, ahead),
            ),
            (
                "main rollback",
                vec![set_branch(MAIN_BRANCH, 2)],
                None,
                main_entry(2, after_ahead),
            ),
        ];
        for (commit, updates, snapshot_3_ms, last_entry) in cases {
            let metadata = commit_at(all_times_ahead.clone(), updates, now).unwrap();
            assert_eq!(metadata.last_updated_ms(), after_ahead, "{commit}");
            assert_eq!(metadata.history().last(), Some(&last_entry), "{commit}");
            assert_eq!(
                metadata.snapshot_by_id(3).map(|s| s.timestamp_ms()),
                snapshot_3_ms,
                "{commit}"
            );
            assert_eq!(
                metadata.metadata_log().last(),
                Some(&MetadataLog {
                    metadata_file: previous_file().to_string(),
                    timestamp_ms: ahead,
                }),
                "{commit}"
            );

            // The next commit continues after this one.
            let next = commit_at(metadata, vec![set_property("next")], now + 1).unwrap();
            assert_eq!(next.last_updated_ms(), after_ahead + 1, "{commit}");
        }
    }

    /// A snapshot whose time is after the table's history.
    fn snapshot(
        metadata: &TableMetadata,
        snapshot_id: i64,
        parent: Option<i64>,
        sequence_number: i64,
        row_range: Option<(u64, u64)>,
    ) -> Snapshot {
        let builder = Snapshot::builder()
            .with_snapshot_id(snapshot_id)
            .with_parent_snapshot_id(parent)
            .with_timestamp_ms(metadata.last_updated_ms() + 1)
            .with_sequence_number(sequence_number)
            .with_schema_id(0)
            .with_manifest_list(format!(
                "s3://bucket/table/metadata/snap-{snapshot_id}.avro"
            ))
            .with_summary(Summary {
                operation: Operation::Append,
                additional_properties: HashMap::new(),
            });
        match row_range {
            Some((first_row_id, added_rows)) => {
                builder.with_row_range(first_row_id, added_rows).build()
            }
            None => builder.build(),
        }
    }

    fn add_snapshot(snapshot: Snapshot) -> TableUpdate {
        TableUpdate::AddSnapshot { snapshot }
    }

    fn set_branch(ref_name: &str, snapshot_id: i64) -> TableUpdate {
        TableUpdate::SetSnapshotRef {
            ref_name: ref_name.to_string(),
            reference: branch_ref(snapshot_id),
        }
    }

    fn commit(metadata: TableMetadata, updates: Vec<TableUpdate>) -> TableMetadata {
        apply_commit(metadata, None, &[], updates, now_ms())
            .unwrap()
            .metadata
    }

    /// Snapshot 1 on `main` and its child 2 on the branch `audit`; `last-sequence-number` is 2.
    /// On v3, `next-row-id` is 15.
    fn metadata_with_branch_commit(format_version: FormatVersion) -> TableMetadata {
        let mut metadata = test_metadata_with_properties(HashMap::new());
        let v3 = format_version == FormatVersion::V3;
        if v3 {
            metadata = commit(
                metadata,
                vec![TableUpdate::UpgradeFormatVersion { format_version }],
            );
        }
        let first = snapshot(&metadata, 1, None, 1, v3.then_some((0, 10)));
        metadata = commit(
            metadata,
            vec![add_snapshot(first), set_branch(MAIN_BRANCH, 1)],
        );
        let second = snapshot(&metadata, 2, Some(1), 2, v3.then_some((10, 5)));
        commit(metadata, vec![add_snapshot(second), set_branch("audit", 2)])
    }

    fn assert_error(result: super::Result<impl std::fmt::Debug>, code: u16, r#type: &str) {
        let error = result.expect_err("the commit must be refused").error;
        assert_eq!(
            (error.code, error.r#type.as_str()),
            (code, r#type),
            "{error:?}"
        );
    }

    /// A snapshot computed from metadata that another branch's commit has since outdated is a
    /// conflict: the client reloads and its retry commits.
    #[test]
    fn stale_sequence_number_after_a_branch_commit_is_a_conflict() {
        let base = metadata_with_branch_commit(FormatVersion::V2);
        let main_at_1 = [TableRequirement::RefSnapshotIdMatch {
            r#ref: MAIN_BRANCH.to_string(),
            snapshot_id: Some(1),
        }];

        let stored: lakekeeper_io::Location = "s3://bucket/table/metadata/00002.metadata.json"
            .parse()
            .unwrap();

        let stale = snapshot(&base, 3, Some(1), 2, None);
        let result = apply_commit(
            base.clone(),
            Some(&stored),
            &main_at_1,
            vec![add_snapshot(stale), set_branch(MAIN_BRANCH, 3)],
            now_ms(),
        );
        assert_error(result, 409, "CommitFailedException");

        let retried = snapshot(&base, 3, Some(1), 3, None);
        let metadata = apply_commit(
            base,
            Some(&stored),
            &main_at_1,
            vec![add_snapshot(retried), set_branch(MAIN_BRANCH, 3)],
            now_ms(),
        )
        .unwrap()
        .metadata;
        assert_eq!(metadata.current_snapshot_id(), Some(3));
        assert_eq!(metadata.last_sequence_number(), 3);
    }

    /// A staged (WAP) snapshot carries no ref and so no requirement; a stale one is a conflict too.
    #[test]
    fn stale_staged_snapshot_is_a_conflict() {
        let base = metadata_with_branch_commit(FormatVersion::V2);
        let stale = snapshot(&base, 3, Some(1), 2, None);
        assert_error(
            apply_commit(base, None, &[], vec![add_snapshot(stale)], now_ms()),
            409,
            "CommitFailedException",
        );
    }

    #[test]
    fn stale_first_row_id_is_a_conflict() {
        let base = metadata_with_branch_commit(FormatVersion::V3);
        assert_eq!(base.next_row_id(), 15);

        let stale = snapshot(&base, 3, Some(1), 3, Some((10, 5)));
        assert_error(
            apply_commit(
                base.clone(),
                None,
                &[],
                vec![add_snapshot(stale), set_branch(MAIN_BRANCH, 3)],
                now_ms(),
            ),
            409,
            "CommitFailedException",
        );

        let retried = snapshot(&base, 3, Some(1), 3, Some((15, 5)));
        let metadata = commit(
            base,
            vec![add_snapshot(retried), set_branch(MAIN_BRANCH, 3)],
        );
        assert_eq!(metadata.next_row_id(), 20);
    }

    /// A resend of a snapshot that already landed is not a conflict: a retry cannot succeed.
    #[test]
    fn resent_snapshot_is_refused_as_invalid() {
        let base = metadata_with_branch_commit(FormatVersion::V2);
        let resent = snapshot(&base, 2, Some(1), 2, None);
        assert_error(
            apply_commit(base, None, &[], vec![add_snapshot(resent)], now_ms()),
            400,
            "InvalidTableUpdate",
        );
    }

    /// A parentless snapshot below the sequence number of a retained snapshot fails the build,
    /// which stays a conflict: a replace racing another commit heals with a reload
    /// (lakekeeper/lakekeeper#949).
    #[test]
    fn parentless_stale_snapshot_stays_a_conflict() {
        let base = metadata_with_branch_commit(FormatVersion::V2);
        let parentless = snapshot(&base, 3, None, 1, None);
        assert_error(
            apply_commit(
                base,
                None,
                &[],
                vec![add_snapshot(parentless), set_branch(MAIN_BRANCH, 3)],
                now_ms(),
            ),
            409,
            "CommitFailedException",
        );
    }

    /// The base has snapshots 1 -> 2 -> 3 with sequence numbers 1, 2, 3. Lakekeeper refuses a
    /// sequence number below 0 or above the next one (400). The builder refuses a snapshot with a
    /// parent at or below the last sequence number (409), and one without a parent only below the
    /// sequence number of a snapshot the table keeps, so it may repeat the last one.
    #[test]
    fn sequence_numbers_must_continue_the_table() {
        let cases = [
            ("parented, next", Some(3), 4, Ok(4)),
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
            (
                "parented, negative",
                Some(3),
                -1,
                Err((400, "InvalidSnapshotSequenceNumber")),
            ),
            ("parentless, last", None, 3, Ok(3)),
        ];
        let base = metadata_with_tagged_snapshot();
        let now = base.last_updated_ms() + 10_000;
        for (case, parent, sequence_number, expected) in cases {
            let result = commit_at(
                base.clone(),
                vec![add_snapshot(snapshot_at(10, parent, sequence_number, now))],
                now,
            );
            assert_eq!(
                result.map(|metadata| metadata.last_sequence_number()),
                expected.map_err(|(code, r#type)| (code, r#type.to_string())),
                "{case}"
            );
        }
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
            .with_manifest_list("s3://bucket/table/metadata/snap-10.avro")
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
                vec![add_snapshot(snapshot(&base, 10, Some(3), 4, Some((0, 1))))],
            ),
            ("key id", vec![add_snapshot(with_key)]),
        ];
        for (case, updates) in cases {
            assert_eq!(
                commit_at(base.clone(), updates, now).unwrap_err(),
                (400, "UnsupportedByFormatVersion".to_string()),
                "{case}"
            );
        }
    }

    /// The base has snapshots 1 -> 2 -> 3.
    #[test]
    fn parent_must_be_a_snapshot_of_the_table() {
        let base = metadata_with_tagged_snapshot();
        let now = base.last_updated_ms() + 10_000;
        let cases: Vec<(&str, Vec<TableUpdate>)> = vec![
            (
                "unknown parent",
                vec![add_snapshot(snapshot_at(10, Some(99), 4, now))],
            ),
            (
                "own id as parent",
                vec![add_snapshot(snapshot_at(10, Some(10), 4, now))],
            ),
            (
                "parent removed earlier in the request",
                vec![
                    TableUpdate::RemoveSnapshots {
                        snapshot_ids: vec![1],
                    },
                    add_snapshot(snapshot_at(10, Some(1), 4, now)),
                ],
            ),
        ];
        for (case, updates) in cases {
            assert_eq!(
                commit_at(base.clone(), updates, now).unwrap_err(),
                (409, "CommitFailedException".to_string()),
                "{case}"
            );
        }
        // A parent added earlier in the same request is known.
        let metadata = commit_at(
            base,
            vec![
                add_snapshot(snapshot_at(8, Some(3), 4, now)),
                add_snapshot(snapshot_at(7, Some(8), 5, now)),
            ],
            now,
        )
        .unwrap();
        assert_eq!(
            metadata.snapshot_by_id(7).unwrap().parent_snapshot_id(),
            Some(8)
        );
    }

    /// Some clients send the parent -1 with the first snapshot of a table. A second one was written
    /// for the empty table too, so it must not replace the first.
    #[test]
    fn parent_minus_one_is_stored_as_no_parent_and_refused_on_a_table_with_data() {
        for (format_version, sequence_number, row_range, next_row_range) in [
            (FormatVersion::V1, 0, None, None),
            (FormatVersion::V2, 1, None, None),
            (FormatVersion::V3, 1, Some((0, 5)), Some((5, 5))),
        ] {
            let base = table_metadata(format_version, HashMap::new());
            let now = base.last_updated_ms() + 1000;
            let first_snapshot = |id, row_range| {
                add_main_snapshot(snapshot(&base, id, Some(-1), sequence_number, row_range))
            };
            let first = commit_at(base.clone(), first_snapshot(1, row_range), now).unwrap();
            let stored = first.current_snapshot().unwrap();
            assert_eq!(stored.snapshot_id(), 1);
            assert_eq!(stored.parent_snapshot_id(), None);
            assert_eq!(stored.row_range(), row_range);
            assert_eq!(
                commit_at(first, first_snapshot(2, next_row_range), now).unwrap_err(),
                (409, "CommitFailedException".to_string()),
                "{format_version}"
            );
        }
    }

    /// Commit snapshots 1 -> 2 -> 3, each with its sequence number and row range, to a new table
    /// of `format_version`, and set `main` to 3. Returns the last sequence number and the next
    /// row id, or the error's code and type.
    fn commit_chain_of_three(
        format_version: FormatVersion,
        snapshots: [(i64, Option<(u64, u64)>); 3],
    ) -> Result<(i64, u64), (u16, String)> {
        let base = table_metadata(format_version, HashMap::new());
        let now = base.last_updated_ms() + 10_000;
        let mut updates: Vec<TableUpdate> = (1..)
            .zip(snapshots)
            .map(|(id, (sequence_number, row_range))| {
                add_snapshot(snapshot(
                    &base,
                    id,
                    (id > 1).then_some(id - 1),
                    sequence_number,
                    row_range,
                ))
            })
            .collect();
        updates.push(set_branch(MAIN_BRANCH, 3));
        commit_at(base, updates, now)
            .map(|metadata| (metadata.last_sequence_number(), metadata.next_row_id()))
    }

    /// Each snapshot of a request continues the table as the snapshots before it leave it.
    #[test]
    fn snapshots_of_one_request_continue_each_other_on_every_format_version() {
        let refused = |code: u16, r#type: &str| Err((code, r#type.to_string()));
        let v1 = |third: i64| {
            commit_chain_of_three(FormatVersion::V1, [(0, None), (0, None), (third, None)])
        };
        assert_eq!(v1(0), Ok((0, 0)));
        assert_eq!(v1(1), refused(400, "InvalidSnapshotSequenceNumber"));

        let v2 = |third: i64| {
            commit_chain_of_three(FormatVersion::V2, [(1, None), (2, None), (third, None)])
        };
        assert_eq!(v2(3), Ok((3, 0)));
        assert_eq!(v2(4), refused(400, "InvalidSnapshotSequenceNumber"));
        assert_eq!(v2(2), refused(409, "CommitFailedException"));

        let v3 = |third: (i64, u64)| {
            commit_chain_of_three(
                FormatVersion::V3,
                [
                    (1, Some((0, 5))),
                    (2, Some((5, 3))),
                    (third.0, Some((third.1, 2))),
                ],
            )
        };
        assert_eq!(v3((3, 8)), Ok((3, 10)));
        assert_eq!(v3((4, 8)), refused(400, "InvalidSnapshotSequenceNumber"));
        assert_eq!(v3((3, 9)), Ok((3, 11)));
        assert_eq!(v3((3, 7)), refused(409, "CommitFailedException"));
    }

    /// After an upgrade from format version 1 to 3 in the same request, a snapshot continues the
    /// sequence numbers after the last one, 0, and carries a row range that starts at 0 or later.
    #[test]
    fn a_snapshot_after_an_upgrade_from_v1_to_v3_continues_the_table() {
        let base = table_metadata(FormatVersion::V1, HashMap::new());
        let now = base.last_updated_ms() + 10_000;
        let base = commit_at(base, add_main_snapshot(snapshot_at(1, None, 0, now)), now).unwrap();
        let upgrade_and_add = |sequence_number: i64, first_row_id: u64| {
            let mut updates = vec![TableUpdate::UpgradeFormatVersion {
                format_version: FormatVersion::V3,
            }];
            updates.extend(add_main_snapshot(snapshot(
                &base,
                2,
                Some(1),
                sequence_number,
                Some((first_row_id, 7)),
            )));
            commit_at(base.clone(), updates, now + 1)
                .map(|metadata| (metadata.last_sequence_number(), metadata.next_row_id()))
        };
        assert_eq!(upgrade_and_add(1, 0), Ok((1, 7)));
        assert_eq!(
            upgrade_and_add(2, 0),
            Err((400, "InvalidSnapshotSequenceNumber".to_string()))
        );
        assert_eq!(upgrade_and_add(1, 1), Ok((1, 8)));
    }

    #[test]
    fn snapshot_schema_must_be_a_schema_of_the_table() {
        let base = test_metadata_with_properties(HashMap::new());
        let now = base.last_updated_ms() + 10_000;
        let with_schema_1 = Snapshot::builder()
            .with_snapshot_id(1)
            .with_sequence_number(1)
            .with_timestamp_ms(now)
            .with_manifest_list("s3://bucket/table/metadata/snap-1.avro")
            .with_summary(Summary {
                operation: Operation::Append,
                additional_properties: HashMap::new(),
            })
            .with_schema_id(1)
            .build();
        assert_eq!(
            commit_at(base.clone(), add_main_snapshot(with_schema_1.clone()), now).unwrap_err(),
            (409, "CommitFailedException".to_string())
        );

        let schema_1 = Schema::builder()
            .with_schema_id(1)
            .with_fields(vec![
                NestedField::required(1, "id", iceberg::spec::Type::Primitive(PrimitiveType::Int))
                    .into(),
                NestedField::optional(2, "v", iceberg::spec::Type::Primitive(PrimitiveType::Int))
                    .into(),
            ])
            .build()
            .unwrap();
        // A schema added earlier in the same request is known.
        let mut updates = vec![TableUpdate::AddSchema {
            schema: schema_1.clone(),
        }];
        updates.extend(add_main_snapshot(with_schema_1.clone()));
        let metadata = commit_at(base.clone(), updates.clone(), now).unwrap();
        assert_eq!(metadata.snapshot_by_id(1).unwrap().schema_id(), Some(1));

        // A schema removed later in the same request does not count.
        updates.push(TableUpdate::RemoveSchemas {
            schema_ids: vec![1],
        });
        assert_eq!(
            commit_at(base, updates, now).unwrap_err(),
            (409, "CommitFailedException".to_string())
        );
    }
}
