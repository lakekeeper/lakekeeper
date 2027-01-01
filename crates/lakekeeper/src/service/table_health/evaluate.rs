use std::collections::{HashMap, HashSet};

use futures::{StreamExt, TryStreamExt};
use iceberg::spec::{
    DataContentType, ManifestContentType, SnapshotRef, Struct, TableMetadata, TableProperties,
};
use lakekeeper_io::{ErrorKind, LakekeeperStorage, Location};
use lakekeeper_maintenance_rules::{
    compaction::{Grouping, grouping},
    rewrite_manifests::{is_rewritable, is_small, table_target_size_bytes},
    table_properties::table_target_file_size,
    targets::TableHealthTargets,
};
use lakekeeper_manifest::{
    error::{CancelledError, InternalError, ParseErrorKind, ReadError, RetryableErrorKind},
    manifest_decode::{
        ManifestEntryStats, ManifestListEntryFull, visit_manifest_list_full, visit_manifest_stats,
    },
    manifest_reader::{
        LakekeeperIoProvider, ManifestReader, ManifestReaderError, ManifestRef, Read,
        with_storage_retries,
    },
    progress_tracker::ProgressTracker,
};

use super::{
    Evaluation, EvaluationOutcome, FailureReason, Finding, Sizes,
    finding_details::ManifestWithWrongLength,
    findings::{
        CountedTotals, EqualityDeleteFiles, FileSizes, FilesToCompact, FilesToRepartition,
        equality_deletes, files_to_compact, files_to_repartition, inconsistent_snapshot_summary,
        manifest_fragmentation, manifest_length_mismatch, snapshots_past_retention,
        table_properties_not_understood,
    },
};
use crate::server::commit_tables::check_file_below_table_location;

/// Error that ends an evaluation without an outcome.
#[derive(Debug, thiserror::Error)]
pub enum EvaluationAborted {
    /// The progress tracker was cancelled.
    #[error("The evaluation was cancelled")]
    Cancelled,
    /// Reading a file failed after the reader's retries. A later attempt may succeed.
    #[error("Failed to read table metadata: {0}")]
    Read(ReadError),
}

/// Evaluate the current snapshot of a table from its metadata.
///
/// Reads the size of `metadata_location`, the current snapshot's manifest list and its manifests
/// through `reader`. Never lists storage. An encrypted table, an alive file without a size, a
/// file that can't be parsed and a file that doesn't exist end as
/// [`EvaluationOutcome::Failed`]. The findings judge the table by its properties, then by
/// `targets`. Snapshot retention is checked at `now_ms`.
///
/// # Errors
/// [`EvaluationAborted::Cancelled`] once `tracker` is cancelled; [`EvaluationAborted::Read`] for
/// storage errors that remain after the reader's retries.
pub async fn evaluate<P: LakekeeperIoProvider + Clone + 'static>(
    metadata: &TableMetadata,
    metadata_location: &Location,
    reader: &ManifestReader<P>,
    tracker: &ProgressTracker,
    targets: &TableHealthTargets,
    now_ms: i64,
) -> Result<EvaluationOutcome, EvaluationAborted> {
    if is_encrypted(metadata) {
        return Ok(EvaluationOutcome::Failed(FailureReason::Encrypted));
    }
    let manifest_list = metadata.current_snapshot().map(|s| s.manifest_list());
    if let Some(outcome) = outside_table_location(metadata, manifest_list) {
        return Ok(outcome);
    }
    match evaluate_snapshot(metadata, metadata_location, reader, tracker, targets).await {
        Ok(EvaluationOutcome::Evaluated(mut evaluation)) => {
            evaluation
                .findings
                .extend(table_properties_not_understood(metadata.properties()));
            evaluation
                .findings
                .extend(snapshots_past_retention(metadata, targets, now_ms));
            Ok(EvaluationOutcome::Evaluated(evaluation))
        }
        Ok(outcome) => Ok(outcome),
        Err(ManifestReaderError::Cancelled(_)) => Err(EvaluationAborted::Cancelled),
        Err(ManifestReaderError::ReadFailed(ReadError::ParseError(e))) => {
            // The outcome holds only the path: the error can quote the file's content.
            tracing::warn!("Table health can't read a metadata file: {e}");
            let path = e.path;
            Ok(EvaluationOutcome::Failed(match e.kind {
                ParseErrorKind::Invalid => FailureReason::MetadataUnreadable { path },
                ParseErrorKind::TooLarge => FailureReason::MetadataTooLarge { path },
            }))
        }
        // The reader names the file it read as the error's location.
        Err(ManifestReaderError::ReadFailed(ReadError::IOError(e)))
            if e.kind() == ErrorKind::NotFound =>
        {
            match e.location() {
                Some(path) => Ok(EvaluationOutcome::Failed(FailureReason::MetadataMissing {
                    path: path.to_string(),
                })),
                None => Err(EvaluationAborted::Read(e.into())),
            }
        }
        Err(ManifestReaderError::ReadFailed(e)) => Err(EvaluationAborted::Read(e)),
    }
}

/// Whether the table's files are encrypted: `encryption.key-id` is set, or the metadata holds
/// encryption keys.
fn is_encrypted(metadata: &TableMetadata) -> bool {
    metadata
        .properties()
        .get(TableProperties::PROPERTY_ENCRYPTION_KEY_ID)
        .is_some_and(|key_id| !key_id.trim().is_empty())
        || metadata.encryption_keys_iter().len() > 0
}

async fn evaluate_snapshot<P: LakekeeperIoProvider + Clone + 'static>(
    metadata: &TableMetadata,
    metadata_location: &Location,
    reader: &ManifestReader<P>,
    tracker: &ProgressTracker,
    targets: &TableHealthTargets,
) -> Result<EvaluationOutcome, ManifestReaderError> {
    let Some(metadata_file_bytes) =
        file_size(reader.table_operations(), metadata_location, tracker).await?
    else {
        return Ok(EvaluationOutcome::Failed(FailureReason::MissingFileSize {
            path: metadata_location.to_string(),
        }));
    };
    let metadata_file_bytes = to_i64(metadata_file_bytes);

    let Some(snapshot) = metadata.current_snapshot() else {
        return Ok(EvaluationOutcome::Evaluated(without_snapshot(
            metadata_file_bytes,
        )));
    };
    let snapshot_id = snapshot.snapshot_id();

    let list = read_manifest_list(snapshot, reader, tracker).await?;
    let has_delete_manifests = has_delete_manifests(&list.value);
    let (manifests, mut rewritable, listed_by_path) = manifest_refs(list.value, metadata);
    if let Some(outcome) = outside_table_location(metadata, manifests.iter().map(|m| &*m.path)) {
        return Ok(outcome);
    }
    let listed_by_path = std::sync::Arc::new(listed_by_path);
    let manifests_read = u64::try_from(manifests.len()).unwrap_or(u64::MAX);
    let target_manifest_bytes =
        table_target_size_bytes(metadata.properties()).unwrap_or(targets.manifest_size_bytes);
    let file_sizes = FileSizes::of(target_file_bytes(metadata, targets));

    let mut totals = ManifestTotals::default();
    let mut manifest_bytes = 0_u64;
    let mut length_mismatches = Vec::new();
    let mut small_manifests = Vec::new();
    // The manifest, not the file: a data file's path usually holds partition values, which are
    // table data, and health needs only `describe`.
    let mut missing_file_size = None;
    let parse_tracker = tracker.clone();
    let mut reads = std::pin::pin!(reader.visit_manifests(
        manifests,
        tracker.clone(),
        move |bytes, manifest| {
            let listed = listed_by_path.get(&manifest.path).copied();
            manifest_totals(
                bytes,
                manifest,
                listed,
                file_sizes,
                has_delete_manifests,
                &parse_tracker,
            )
        },
    ));
    while let Some(read) = reads.next().await {
        let (manifest, read) = read?;
        manifest_bytes = manifest_bytes.saturating_add(read.actual_length);
        length_mismatches.extend(ManifestWithWrongLength::of(
            &manifest.path,
            manifest.length,
            read.actual_length,
        ));
        if read.value.missing_file_size && missing_file_size.is_none() {
            missing_file_size = Some(manifest.path.clone());
        }
        if rewritable.remove(&manifest.path)
            && is_small(to_i64(read.actual_length), target_manifest_bytes)
        {
            small_manifests.push((manifest.path, read.actual_length));
        }
        totals.merge(read.value);
    }

    if let Some(path) = missing_file_size {
        return Ok(EvaluationOutcome::Failed(FailureReason::MissingFileSize {
            path,
        }));
    }
    let statistics_bytes = match statistics_bytes(metadata, snapshot_id) {
        Ok(bytes) => bytes,
        Err(path) => {
            return Ok(EvaluationOutcome::Failed(FailureReason::MissingFileSize {
                path,
            }));
        }
    };

    let live_metadata_bytes = metadata_file_bytes
        .saturating_add(to_i64(list.actual_length))
        .saturating_add(to_i64(manifest_bytes))
        .saturating_add(statistics_bytes);

    Ok(EvaluationOutcome::Evaluated(Evaluation {
        sizes: Sizes {
            live_data_bytes: totals.data_bytes,
            live_delete_bytes: totals.delete_bytes(),
            live_metadata_bytes,
        },
        findings: snapshot_findings(
            metadata,
            &totals,
            length_mismatches,
            small_manifests,
            target_manifest_bytes,
            file_sizes,
        ),
        snapshot_id: Some(snapshot_id),
        manifests_read,
    }))
}

/// The evaluation of a table without a snapshot: it has only its metadata.json.
fn without_snapshot(metadata_file_bytes: i64) -> Evaluation {
    Evaluation {
        sizes: Sizes {
            live_metadata_bytes: metadata_file_bytes,
            ..Sizes::default()
        },
        findings: Vec::new(),
        snapshot_id: None,
        manifests_read: 0,
    }
}

async fn read_manifest_list<P: LakekeeperIoProvider + Clone + 'static>(
    snapshot: &SnapshotRef,
    reader: &ManifestReader<P>,
    tracker: &ProgressTracker,
) -> Result<Read<Vec<ManifestListEntryFull>>, ManifestReaderError> {
    let parse_tracker = tracker.clone();
    let lists: Vec<_> = reader
        .visit_manifest_lists(
            vec![snapshot.clone()],
            tracker.clone(),
            move |bytes, snapshot| manifest_list_entries(bytes, snapshot, &parse_tracker),
        )
        .try_collect()
        .await?;
    let Some((_, list)) = lists.into_iter().next() else {
        return Err(ReadError::from(InternalError::new(
            format!(
                "The manifest list of snapshot {} was not read",
                snapshot.snapshot_id()
            ),
            RetryableErrorKind::Permanent,
        ))
        .into());
    };
    Ok(list)
}

/// A failed outcome if one of `paths` isn't below the table location. An evaluation reads files
/// with the warehouse's storage credentials, so a file of another table must not be read.
fn outside_table_location<'a>(
    metadata: &TableMetadata,
    paths: impl IntoIterator<Item = &'a str>,
) -> Option<EvaluationOutcome> {
    let table_location = metadata.location().parse::<Location>().ok();
    let path = paths.into_iter().find(|path| {
        table_location.as_ref().is_none_or(|location| {
            check_file_below_table_location("manifest", path, location).is_err()
        })
    })?;
    Some(EvaluationOutcome::Failed(
        FailureReason::MetadataUnreadable {
            path: path.to_string(),
        },
    ))
}

/// The findings of an evaluation of the current snapshot.
fn snapshot_findings(
    metadata: &TableMetadata,
    totals: &ManifestTotals,
    length_mismatches: Vec<ManifestWithWrongLength>,
    small_manifests: Vec<(String, u64)>,
    target_manifest_bytes: u64,
    file_sizes: FileSizes,
) -> Vec<Finding> {
    manifest_length_mismatch(length_mismatches)
        .into_iter()
        .chain(inconsistent_snapshot_summary(metadata, totals.summary))
        .chain(manifest_fragmentation(
            small_manifests,
            target_manifest_bytes,
        ))
        .chain(equality_deletes(&totals.equality_deletes))
        .chain(files_to_repartition(
            &totals.files_to_repartition,
            file_sizes,
        ))
        .chain(files_to_compact(&totals.files_to_compact, file_sizes))
        .collect()
}

/// The table's target data file size: `write.target-file-size-bytes` within the accepted bounds,
/// otherwise that of `targets`.
fn target_file_bytes(metadata: &TableMetadata, targets: &TableHealthTargets) -> u64 {
    table_target_file_size(metadata.properties(), &mut Vec::new())
        .unwrap_or(targets.file_size_bytes)
}

/// What the manifest list says about a manifest, as its entries need it.
#[derive(Debug, Clone, Copy)]
struct ListedManifest {
    spec_id: Option<i32>,
    /// False if the spec is unknown.
    is_unpartitioned: bool,
    /// How compaction groups data files of the spec.
    grouping: Grouping,
    sequence_number: Option<i64>,
}

impl ListedManifest {
    fn of(metadata: &TableMetadata, entry: &ManifestListEntryFull) -> Self {
        let spec_id = entry.partition_spec_id;
        Self {
            spec_id,
            is_unpartitioned: spec_id
                .and_then(|id| metadata.partition_spec_by_id(id))
                .is_some_and(|spec| spec.is_unpartitioned()),
            grouping: grouping(metadata, spec_id),
            sequence_number: entry.sequence_number,
        }
    }
}

/// The [`ManifestTotals`] of `manifest`, see [`ManifestTotals::add`]. Stops once `tracker` is
/// cancelled.
fn manifest_totals(
    bytes: &[u8],
    manifest: &ManifestRef,
    listed: Option<ListedManifest>,
    file_sizes: FileSizes,
    has_delete_manifests: bool,
    tracker: &ProgressTracker,
) -> Result<ManifestTotals, ReadError> {
    let mut totals = ManifestTotals::default();
    visit_manifest_stats(bytes, &manifest.path, |entry| {
        // A small file can hold records that take days to decode.
        tracker.check_cancelled()?;
        totals.add(&entry, listed, file_sizes, has_delete_manifests);
        Ok(())
    })?;
    Ok(totals)
}

/// Sizes of the statistics and partition statistics files of a snapshot, or the path of the first
/// one with a negative size.
fn statistics_bytes(metadata: &TableMetadata, snapshot_id: i64) -> Result<i64, String> {
    let statistics = metadata
        .statistics_for_snapshot(snapshot_id)
        .map(|file| (file.file_size_in_bytes, &file.statistics_path));
    let partition_statistics = metadata
        .partition_statistics_for_snapshot(snapshot_id)
        .map(|file| (file.file_size_in_bytes, &file.statistics_path));
    statistics
        .into_iter()
        .chain(partition_statistics)
        .try_fold(0_i64, |total, (size, path)| {
            if size < 0 {
                Err(path.clone())
            } else {
                Ok(total.saturating_add(size))
            }
        })
}

/// Every entry of a manifest list. Stops once `tracker` is cancelled.
fn manifest_list_entries(
    bytes: &[u8],
    snapshot: &SnapshotRef,
    tracker: &ProgressTracker,
) -> Result<Vec<ManifestListEntryFull>, ReadError> {
    let mut entries = Vec::new();
    visit_manifest_list_full(bytes, snapshot.manifest_list(), |entry| {
        tracker.check_cancelled()?;
        entries.push(entry);
        Ok(())
    })?;
    Ok(entries)
}

fn has_delete_manifests(entries: &[ManifestListEntryFull]) -> bool {
    entries
        .iter()
        .any(|entry| entry.content == ManifestContentType::Deletes)
}

/// The manifests to read, the paths of those a manifest rewrite considers, and what the
/// manifest list says about each manifest by path.
fn manifest_refs(
    entries: Vec<ManifestListEntryFull>,
    metadata: &TableMetadata,
) -> (
    Vec<ManifestRef>,
    HashSet<String>,
    HashMap<String, ListedManifest>,
) {
    let default_spec_id = metadata.default_partition_spec_id();
    let mut rewritable = HashSet::new();
    let mut listed_by_path = HashMap::new();
    let manifests = entries
        .into_iter()
        .map(|entry| {
            let has_live_files = entry.added_files_count.is_none_or(|count| count > 0)
                || entry.existing_files_count.is_none_or(|count| count > 0);
            if entry.partition_spec_id.is_some_and(|spec_id| {
                is_rewritable(entry.content, spec_id, has_live_files, default_spec_id)
            }) {
                rewritable.insert(entry.manifest_path.clone());
            }
            listed_by_path.insert(
                entry.manifest_path.clone(),
                ListedManifest::of(metadata, &entry),
            );
            ManifestRef {
                path: entry.manifest_path,
                length: entry.manifest_length,
            }
        })
        .collect();
    (manifests, rewritable, listed_by_path)
}

/// Size of the file at `location` from its storage metadata, without reading it. `None` if the
/// storage reports no size.
async fn file_size<P: LakekeeperIoProvider>(
    provider: &P,
    location: &Location,
    tracker: &ProgressTracker,
) -> Result<Option<u64>, ManifestReaderError> {
    let path = location.as_str();
    let head = with_storage_retries(
        provider,
        |storage| async move { storage.metadata(path).await },
    );
    tokio::select! {
        biased;
        () = tracker.cancelled() => Err(CancelledError {}.into()),
        info = head => match info {
            Ok(info) => Ok(info.size()),
            Err(lakekeeper_io::ReadError::IOError(e)) => {
                Err(ReadError::from(e.set_location(path)).into())
            }
            Err(e) => Err(ReadError::from(e).into()),
        },
    }
}

fn to_i64(bytes: u64) -> i64 {
    i64::try_from(bytes).unwrap_or(i64::MAX)
}

/// File sizes of the alive entries of one or more manifests.
#[derive(Debug, Default, PartialEq, Eq)]
struct ManifestTotals {
    data_bytes: i64,
    /// Position-delete and equality-delete files.
    delete_file_bytes: i64,
    /// Puffin files that hold deletion vectors, with their sizes. Several vectors share one file,
    /// which counts once.
    deletion_vector_files: HashMap<String, i64>,
    /// Whether an alive entry has no valid file size.
    missing_file_size: bool,
    /// The snapshot summary's totals as the alive entries give them.
    summary: CountedTotals,
    equality_deletes: EqualityDeleteFiles,
    files_to_repartition: FilesToRepartition,
    files_to_compact: FilesToCompact,
}

impl ManifestTotals {
    /// Count `entry`, a candidate for compaction if a data file of a size `file_sizes` selects.
    /// `listed` is the entry's manifest. The sequence number of a data file is noted only if the
    /// snapshot `has_delete_manifests`.
    fn add(
        &mut self,
        entry: &ManifestEntryStats<'_>,
        listed: Option<ListedManifest>,
        file_sizes: FileSizes,
        has_delete_manifests: bool,
    ) {
        if !entry.alive {
            return;
        }
        let Some(size) = entry.file_size_in_bytes.filter(|size| *size >= 0) else {
            self.missing_file_size = true;
            return;
        };
        self.summary.add(entry, size);
        let spec_id = listed.and_then(|manifest| manifest.spec_id);
        let sequence_number =
            entry.data_sequence_number(listed.and_then(|manifest| manifest.sequence_number));
        match entry.content {
            DataContentType::Data => {
                self.data_bytes = self.data_bytes.saturating_add(size);
                if has_delete_manifests {
                    self.equality_deletes
                        .add_data_file(entry.partition, sequence_number, spec_id);
                }
                let Some(manifest) = listed.filter(|_| file_sizes.is_candidate(size)) else {
                    return;
                };
                match (manifest.grouping, entry.partition) {
                    (Grouping::Single, _) => {
                        self.files_to_compact
                            .add(&Struct::empty(), size, file_sizes);
                    }
                    (Grouping::ByPartition, Some(partition)) => {
                        self.files_to_compact.add(partition, size, file_sizes);
                    }
                    // Compaction re-partitions a file of the current spec without a partition
                    // value too.
                    (Grouping::ByPartition, None) | (Grouping::Repartition, _) => {
                        self.files_to_repartition.add(size, spec_id, file_sizes);
                    }
                }
            }
            DataContentType::PositionDeletes if entry.content_offset.is_some() => {
                self.deletion_vector_files
                    .insert(entry.file_path.to_string(), size);
            }
            DataContentType::PositionDeletes => {
                self.delete_file_bytes = self.delete_file_bytes.saturating_add(size);
            }
            DataContentType::EqualityDeletes => {
                self.delete_file_bytes = self.delete_file_bytes.saturating_add(size);
                self.equality_deletes.add(
                    entry,
                    size,
                    sequence_number,
                    spec_id,
                    listed.is_some_and(|manifest| manifest.is_unpartitioned),
                );
            }
        }
    }

    fn merge(&mut self, other: Self) {
        self.data_bytes = self.data_bytes.saturating_add(other.data_bytes);
        self.delete_file_bytes = self
            .delete_file_bytes
            .saturating_add(other.delete_file_bytes);
        self.deletion_vector_files
            .extend(other.deletion_vector_files);
        self.missing_file_size |= other.missing_file_size;
        self.summary.merge(other.summary);
        self.equality_deletes.merge(other.equality_deletes);
        self.files_to_repartition.merge(other.files_to_repartition);
        self.files_to_compact.merge(other.files_to_compact);
    }

    fn delete_bytes(&self) -> i64 {
        self.deletion_vector_files
            .values()
            .fold(self.delete_file_bytes, |sum, size| {
                sum.saturating_add(*size)
            })
    }
}

#[cfg(test)]
mod tests {
    use std::sync::Arc;

    use iceberg::{
        io::FileIO,
        spec::{
            DataFile, DataFileBuilder, DataFileFormat, FormatVersion, Literal, ManifestFile,
            ManifestListWriter, ManifestStatus, ManifestWriterBuilder, NestedField, Operation,
            PartitionSpec, PartitionStatisticsFile, PrimitiveType, Schema, Snapshot, SortOrder,
            StatisticsFile, Struct, Summary, TableMetadataBuilder, Transform, Type,
        },
    };
    use lakekeeper_io::memory::MemoryStorage;
    use serde_json::json;

    use super::*;
    use crate::service::table_health::{
        Finding, FindingDetails, Severity, finding_details::ManifestLengthMismatchEvidence,
    };

    const METADATA_PATH: &str = "memory://t/metadata/v1.metadata.json";
    const LIST_PATH: &str = "memory://t/metadata/snap-1.avro";
    const DATA_MANIFEST_PATH: &str = "memory://t/metadata/data-m0.avro";
    const DELETE_MANIFEST_PATH: &str = "memory://t/metadata/delete-m0.avro";
    const SNAPSHOT_ID: i64 = 1;
    const METADATA_FILE_BYTES: usize = 1234;

    #[derive(Debug, Clone)]
    struct MemoryIo(MemoryStorage);

    impl LakekeeperIoProvider for MemoryIo {
        type LakekeeperIO = MemoryStorage;

        fn lakekeeper_io(&self) -> impl Future<Output = Self::LakekeeperIO> + Send {
            std::future::ready(self.0.clone())
        }
    }

    fn schema() -> Schema {
        Schema::builder()
            .with_fields([Arc::new(NestedField::required(
                1,
                "id",
                Type::Primitive(PrimitiveType::Long),
            ))])
            .build()
            .unwrap()
    }

    fn spec() -> PartitionSpec {
        PartitionSpec::builder(schema())
            .with_spec_id(0)
            .build()
            .unwrap()
    }

    fn file(content: DataContentType, path: &str, size: u64) -> DataFileBuilder {
        let mut builder = DataFileBuilder::default();
        builder
            .content(content)
            .file_format(DataFileFormat::Parquet)
            .file_path(path.to_string())
            .partition(Struct::empty())
            .record_count(10)
            .file_size_in_bytes(size)
            .partition_spec_id(0);
        if content == DataContentType::EqualityDeletes {
            builder.equality_ids(Some(vec![1]));
        }
        builder
    }

    fn deletion_vector(puffin_path: &str, size: u64, offset: i64) -> DataFile {
        file(DataContentType::PositionDeletes, puffin_path, size)
            .file_format(DataFileFormat::Puffin)
            .referenced_data_file(Some(format!("memory://t/data/{offset}.parquet")))
            .content_offset(Some(offset))
            .content_size_in_bytes(Some(40))
            .build()
            .unwrap()
    }

    /// Copies a file iceberg-rust wrote to `file_io` into `storage`. Returns its bytes.
    async fn copy(file_io: &FileIO, storage: &MemoryStorage, path: &str) -> Vec<u8> {
        let bytes = file_io.new_input(path).unwrap().read().await.unwrap();
        storage.write(path, bytes.clone()).await.unwrap();
        bytes.to_vec()
    }

    /// A data manifest with live data of 1000 + 2000 bytes and a deleted entry of 4000 bytes.
    async fn data_manifest(file_io: &FileIO) -> ManifestFile {
        let mut writer = ManifestWriterBuilder::new(
            file_io.new_output(DATA_MANIFEST_PATH).unwrap(),
            Some(SNAPSHOT_ID),
            Arc::new(schema()),
            spec(),
        )
        .build_v2_data();
        let data = |path, size| file(DataContentType::Data, path, size).build().unwrap();
        writer
            .add_file(data("memory://t/data/a.parquet", 1000), 1)
            .unwrap();
        writer
            .add_existing_file(data("memory://t/data/b.parquet", 2000), 1, 1, Some(1))
            .unwrap();
        writer
            .add_delete_file(data("memory://t/data/c.parquet", 4000), 1, Some(1))
            .unwrap();
        writer.write_manifest_file().await.unwrap()
    }

    /// A delete manifest with live deletes of 100 (position) + 200 (equality) + 50 (one Puffin
    /// file with two deletion vectors) + 70 (a Puffin file with one) bytes, and a deleted
    /// position-delete entry of 400 bytes.
    async fn delete_manifest(file_io: &FileIO) -> ManifestFile {
        let mut writer = ManifestWriterBuilder::new(
            file_io.new_output(DELETE_MANIFEST_PATH).unwrap(),
            Some(SNAPSHOT_ID),
            Arc::new(schema()),
            spec(),
        )
        .build_v3_deletes();
        let deletes = |content, path, size| file(content, path, size).build().unwrap();
        writer
            .add_file(
                deletes(
                    DataContentType::PositionDeletes,
                    "memory://t/data/p.parquet",
                    100,
                ),
                1,
            )
            .unwrap();
        writer
            .add_existing_file(
                deletes(
                    DataContentType::EqualityDeletes,
                    "memory://t/data/e.parquet",
                    200,
                ),
                1,
                1,
                Some(1),
            )
            .unwrap();
        writer
            .add_delete_file(
                deletes(
                    DataContentType::PositionDeletes,
                    "memory://t/data/q.parquet",
                    400,
                ),
                1,
                Some(1),
            )
            .unwrap();
        writer
            .add_file(deletion_vector("memory://t/data/a.puffin", 50, 4), 1)
            .unwrap();
        writer
            .add_file(deletion_vector("memory://t/data/a.puffin", 50, 44), 1)
            .unwrap();
        writer
            .add_file(deletion_vector("memory://t/data/b.puffin", 70, 4), 1)
            .unwrap();
        writer.write_manifest_file().await.unwrap()
    }

    async fn manifest_list(file_io: &FileIO, manifests: Vec<ManifestFile>) {
        let output = file_io
            .new_output(LIST_PATH)
            .unwrap()
            .writer()
            .await
            .unwrap();
        let mut list = ManifestListWriter::v2(output, SNAPSHOT_ID, None, 1);
        list.add_manifests(manifests.into_iter()).unwrap();
        list.close().await.unwrap();
    }

    fn metadata(properties: HashMap<String, String>, with_snapshot: bool) -> TableMetadata {
        metadata_with_summary(properties, with_snapshot.then(HashMap::new))
    }

    /// The summary of a first snapshot that records these totals of data files, delete files,
    /// records, file sizes, position deletes and equality deletes.
    fn summary(totals: [i64; 6]) -> HashMap<String, String> {
        [
            "data-files",
            "delete-files",
            "records",
            "files-size",
            "position-deletes",
            "equality-deletes",
        ]
        .into_iter()
        .zip(totals)
        .flat_map(|(key, total)| {
            [
                (format!("total-{key}"), total.to_string()),
                (format!("added-{key}"), total.to_string()),
            ]
        })
        .collect()
    }

    /// Metadata with a current snapshot with `summary`, or without a snapshot.
    fn metadata_with_summary(
        properties: HashMap<String, String>,
        summary: Option<HashMap<String, String>>,
    ) -> TableMetadata {
        let builder = TableMetadataBuilder::new(
            schema(),
            spec(),
            SortOrder::unsorted_order(),
            "memory://t".to_string(),
            FormatVersion::V2,
            properties,
        )
        .unwrap();
        let Some(summary) = summary else {
            return builder.build().unwrap().metadata;
        };
        let snapshot = Snapshot::builder()
            .with_snapshot_id(SNAPSHOT_ID)
            .with_sequence_number(1)
            .with_timestamp_ms(chrono::Utc::now().timestamp_millis())
            .with_schema_id(0)
            .with_manifest_list(LIST_PATH.to_string())
            .with_summary(Summary {
                operation: Operation::Append,
                additional_properties: summary,
            })
            .build();
        builder
            .set_branch_snapshot(snapshot, "main")
            .unwrap()
            .set_statistics(StatisticsFile {
                snapshot_id: SNAPSHOT_ID,
                statistics_path: "memory://t/metadata/stats.puffin".to_string(),
                file_size_in_bytes: 77,
                file_footer_size_in_bytes: 10,
                key_metadata: None,
                blob_metadata: Vec::new(),
            })
            .set_partition_statistics(PartitionStatisticsFile {
                snapshot_id: SNAPSHOT_ID,
                statistics_path: "memory://t/metadata/partition-stats.parquet".to_string(),
                file_size_in_bytes: 33,
            })
            .build()
            .unwrap()
            .metadata
    }

    /// Storage with a metadata.json of [`METADATA_FILE_BYTES`] bytes.
    async fn storage() -> MemoryStorage {
        let storage = MemoryStorage::new_isolated();
        storage
            .write(METADATA_PATH, vec![b'{'; METADATA_FILE_BYTES].into())
            .await
            .unwrap();
        storage
    }

    async fn evaluated(
        metadata: &TableMetadata,
        storage: MemoryStorage,
        tracker: &ProgressTracker,
    ) -> Result<EvaluationOutcome, EvaluationAborted> {
        evaluated_with(metadata, storage, tracker, &TableHealthTargets::default()).await
    }

    async fn evaluated_with(
        metadata: &TableMetadata,
        storage: MemoryStorage,
        tracker: &ProgressTracker,
        targets: &TableHealthTargets,
    ) -> Result<EvaluationOutcome, EvaluationAborted> {
        evaluate(
            metadata,
            &METADATA_PATH.parse().unwrap(),
            &ManifestReader::new(
                MemoryIo(storage),
                lakekeeper_manifest::parse_gate::ParseSlots::new(false),
            ),
            tracker,
            targets,
            chrono::Utc::now().timestamp_millis(),
        )
        .await
    }

    #[tokio::test]
    async fn sums_the_alive_files_and_the_metadata_of_the_current_snapshot() {
        let file_io = FileIO::new_with_memory();
        let storage = storage().await;
        let manifests = vec![
            data_manifest(&file_io).await,
            delete_manifest(&file_io).await,
        ];
        manifest_list(&file_io, manifests).await;
        let manifest_bytes = copy(&file_io, &storage, DATA_MANIFEST_PATH).await.len()
            + copy(&file_io, &storage, DELETE_MANIFEST_PATH).await.len();
        let list_bytes = copy(&file_io, &storage, LIST_PATH).await.len();

        // The deletion vectors count at their 40 bytes of content in `total-files-size`.
        let outcome = evaluated(
            &metadata_with_summary(HashMap::new(), Some(summary([2, 5, 20, 3420, 40, 10]))),
            storage,
            &ProgressTracker::new(),
        )
        .await
        .unwrap();

        let expected_metadata_bytes =
            i64::try_from(METADATA_FILE_BYTES + list_bytes + manifest_bytes).unwrap() + 77 + 33;
        assert_eq!(
            outcome,
            EvaluationOutcome::Evaluated(Evaluation {
                sizes: Sizes {
                    live_data_bytes: 3000,
                    live_delete_bytes: 420,
                    live_metadata_bytes: expected_metadata_bytes,
                },
                findings: vec![],
                snapshot_id: Some(SNAPSHOT_ID),
                manifests_read: 2,
            })
        );
    }

    #[tokio::test]
    async fn a_table_without_a_snapshot_has_only_its_metadata_file() {
        let outcome = evaluated(
            &metadata(HashMap::new(), false),
            storage().await,
            &ProgressTracker::new(),
        )
        .await
        .unwrap();

        assert_eq!(
            outcome,
            EvaluationOutcome::Evaluated(Evaluation {
                sizes: Sizes {
                    live_data_bytes: 0,
                    live_delete_bytes: 0,
                    live_metadata_bytes: i64::try_from(METADATA_FILE_BYTES).unwrap(),
                },
                findings: Vec::new(),
                snapshot_id: None,
                manifests_read: 0,
            })
        );
    }

    /// A manifest of another table is not read, even though the warehouse's storage could read it.
    #[tokio::test]
    async fn a_manifest_outside_the_table_location_is_not_read() {
        const OTHER_MANIFEST_PATH: &str = "memory://other/metadata/data-m0.avro";
        let file_io = FileIO::new_with_memory();
        let storage = storage().await;
        let mut writer = ManifestWriterBuilder::new(
            file_io.new_output(OTHER_MANIFEST_PATH).unwrap(),
            Some(SNAPSHOT_ID),
            Arc::new(schema()),
            spec(),
        )
        .build_v2_data();
        writer
            .add_file(
                file(DataContentType::Data, "memory://other/data/a.parquet", 1000)
                    .build()
                    .unwrap(),
                1,
            )
            .unwrap();
        manifest_list(&file_io, vec![writer.write_manifest_file().await.unwrap()]).await;
        copy(&file_io, &storage, OTHER_MANIFEST_PATH).await;
        copy(&file_io, &storage, LIST_PATH).await;

        let outcome = evaluated(
            &metadata(HashMap::new(), true),
            storage,
            &ProgressTracker::new(),
        )
        .await
        .unwrap();

        assert_eq!(
            outcome,
            EvaluationOutcome::Failed(FailureReason::MetadataUnreadable {
                path: OTHER_MANIFEST_PATH.to_string(),
            })
        );
    }

    #[tokio::test]
    async fn an_encrypted_table_fails_its_evaluation() {
        let properties = HashMap::from([(
            TableProperties::PROPERTY_ENCRYPTION_KEY_ID.to_string(),
            "key-1".to_string(),
        )]);

        // No files are written: an encrypted table is not read.
        let outcome = evaluated(
            &metadata(properties, true),
            MemoryStorage::new_isolated(),
            &ProgressTracker::new(),
        )
        .await
        .unwrap();

        assert_eq!(outcome, EvaluationOutcome::Failed(FailureReason::Encrypted));
    }

    #[tokio::test]
    async fn a_manifest_that_is_no_avro_file_makes_the_table_unreadable() {
        let file_io = FileIO::new_with_memory();
        let storage = storage().await;
        manifest_list(&file_io, vec![data_manifest(&file_io).await]).await;
        copy(&file_io, &storage, LIST_PATH).await;
        storage
            .write(DATA_MANIFEST_PATH, b"not avro".to_vec().into())
            .await
            .unwrap();

        let outcome = evaluated(
            &metadata(HashMap::new(), true),
            storage,
            &ProgressTracker::new(),
        )
        .await
        .unwrap();

        assert_eq!(
            outcome,
            EvaluationOutcome::Failed(FailureReason::MetadataUnreadable {
                path: DATA_MANIFEST_PATH.to_string(),
            })
        );
    }

    /// A manifest with a block past the reader's size limit is told apart from an invalid one.
    #[tokio::test]
    async fn a_manifest_past_a_size_limit_is_too_large() {
        let file_io = FileIO::new_with_memory();
        let storage = storage().await;
        manifest_list(&file_io, vec![data_manifest(&file_io).await]).await;
        copy(&file_io, &storage, LIST_PATH).await;
        // An Avro header with a writer schema of 1 MiB and one byte, more than the reader accepts.
        let mut manifest = b"Obj\x01\x02\x16avro.schema".to_vec();
        // 1048577 as a zigzag varint.
        manifest.extend([0x82, 0x80, 0x80, 0x01]);
        manifest.extend(vec![b' '; 1024 * 1024 + 1]);
        manifest.push(0);
        manifest.extend([0; 16]);
        storage
            .write(DATA_MANIFEST_PATH, manifest.into())
            .await
            .unwrap();

        let outcome = evaluated(
            &metadata(HashMap::new(), true),
            storage,
            &ProgressTracker::new(),
        )
        .await
        .unwrap();

        assert_eq!(
            outcome,
            EvaluationOutcome::Failed(FailureReason::MetadataTooLarge {
                path: DATA_MANIFEST_PATH.to_string(),
            })
        );
    }

    /// metadata.json, the manifest list or a manifest that doesn't exist fails the evaluation, with
    /// the missing file's path.
    #[tokio::test]
    async fn a_missing_metadata_file_fails_the_evaluation() {
        let file_io = FileIO::new_with_memory();
        manifest_list(&file_io, vec![data_manifest(&file_io).await]).await;
        let no_metadata_file = MemoryStorage::new_isolated();
        let no_list = storage().await;
        let no_manifest = storage().await;
        copy(&file_io, &no_manifest, LIST_PATH).await;

        for (storage, path) in [
            (no_metadata_file, METADATA_PATH),
            (no_list, LIST_PATH),
            (no_manifest, DATA_MANIFEST_PATH),
        ] {
            let outcome = evaluated(
                &metadata(HashMap::new(), true),
                storage,
                &ProgressTracker::new(),
            )
            .await
            .unwrap();

            assert_eq!(
                outcome,
                EvaluationOutcome::Failed(FailureReason::MetadataMissing {
                    path: path.to_string(),
                }),
            );
        }
    }

    #[tokio::test]
    async fn a_wrong_manifest_length_is_a_finding_and_the_table_is_still_evaluated() {
        let file_io = FileIO::new_with_memory();
        let storage = storage().await;
        let mut manifest = data_manifest(&file_io).await;
        manifest.manifest_length = 10;
        manifest_list(&file_io, vec![manifest]).await;
        let manifest_bytes = copy(&file_io, &storage, DATA_MANIFEST_PATH).await.len();
        let list_bytes = copy(&file_io, &storage, LIST_PATH).await.len();

        let outcome = evaluated(
            &metadata_with_summary(HashMap::new(), Some(summary([2, 0, 20, 3000, 0, 0]))),
            storage,
            &ProgressTracker::new(),
        )
        .await
        .unwrap();

        let expected_metadata_bytes =
            i64::try_from(METADATA_FILE_BYTES + list_bytes + manifest_bytes).unwrap() + 77 + 33;
        assert_eq!(
            outcome,
            EvaluationOutcome::Evaluated(Evaluation {
                sizes: Sizes {
                    live_data_bytes: 3000,
                    live_delete_bytes: 0,
                    live_metadata_bytes: expected_metadata_bytes,
                },
                findings: vec![Finding {
                    details: FindingDetails::ManifestLengthMismatch {
                        evidence: ManifestLengthMismatchEvidence {
                            count: 1,
                            examples: vec![ManifestWithWrongLength {
                                path: DATA_MANIFEST_PATH.to_string(),
                                recorded: Some(10),
                                actual: u64::try_from(manifest_bytes).unwrap()
                            }]
                        }
                    },
                    severity: Severity::Warning,
                    severity_basis: None
                }],
                snapshot_id: Some(SNAPSHOT_ID),
                manifests_read: 1,
            })
        );
    }

    /// Storage with five data manifests of the current spec with one data file of 1000 bytes each,
    /// and the path and bytes of each manifest.
    async fn five_small_manifests() -> (MemoryStorage, Vec<serde_json::Value>) {
        let file_io = FileIO::new_with_memory();
        let storage = storage().await;
        let mut manifests = Vec::new();
        for i in 0..5 {
            let path = format!("memory://t/metadata/data-m{i}.avro");
            let mut writer = ManifestWriterBuilder::new(
                file_io.new_output(&path).unwrap(),
                Some(SNAPSHOT_ID),
                Arc::new(schema()),
                spec(),
            )
            .build_v2_data();
            writer
                .add_file(
                    file(
                        DataContentType::Data,
                        &format!("memory://t/data/{i}.parquet"),
                        1000,
                    )
                    .build()
                    .unwrap(),
                    1,
                )
                .unwrap();
            manifests.push(writer.write_manifest_file().await.unwrap());
        }
        manifest_list(&file_io, manifests.clone()).await;
        copy(&file_io, &storage, LIST_PATH).await;
        let mut examples = Vec::new();
        for manifest in &manifests {
            let bytes = copy(&file_io, &storage, &manifest.manifest_path)
                .await
                .len();
            examples.push(json!({"path": manifest.manifest_path, "bytes": bytes}));
        }
        (storage, examples)
    }

    /// Five data manifests of the current spec with one data file of 1000 bytes each are small at
    /// the default target, and none is small at a 1000-byte target of the table or the warehouse.
    /// The table's target wins. Their five data files are small either way.
    #[tokio::test]
    async fn small_data_manifests_are_a_fragmentation_finding() {
        let (storage, examples) = five_small_manifests().await;
        let bytes: u64 = examples.iter().map(|e| e["bytes"].as_u64().unwrap()).sum();
        let summary = Some(summary([5, 0, 50, 5000, 0, 0]));
        let target_property = HashMap::from([(
            TableProperties::PROPERTY_COMMIT_MANIFEST_TARGET_SIZE_BYTES.to_string(),
            "1000".to_string(),
        )]);

        let default_target = evaluated(
            &metadata_with_summary(HashMap::new(), summary.clone()),
            storage.clone(),
            &ProgressTracker::new(),
        )
        .await
        .unwrap();
        let table_target = evaluated(
            &metadata_with_summary(target_property.clone(), summary.clone()),
            storage.clone(),
            &ProgressTracker::new(),
        )
        .await
        .unwrap();
        let at_manifest_target = async |properties, manifest_size_bytes| {
            let targets = TableHealthTargets {
                manifest_size_bytes,
                ..TableHealthTargets::default()
            };
            evaluated_with(
                &metadata_with_summary(properties, summary.clone()),
                storage.clone(),
                &ProgressTracker::new(),
                &targets,
            )
            .await
            .unwrap()
        };
        let small_warehouse_target = at_manifest_target(HashMap::new(), 1000).await;
        let large_warehouse_target = at_manifest_target(HashMap::new(), 16 * MIB).await;
        let table_over_warehouse = at_manifest_target(target_property, 16 * MIB).await;

        let findings = |outcome| match outcome {
            EvaluationOutcome::Evaluated(evaluation) => json!(evaluation.findings),
            EvaluationOutcome::Failed(reason) => panic!("evaluation failed: {reason:?}"),
        };
        let small_files = json!({
            "kind": "files-to-compact",
            "severity": "info",
            "severity-basis": {
                "metric": "excess-data-files",
                "value": 4,
                "warning": 1_000,
                "critical": 10_000,
            },
            "evidence": {
                "partitions": 1,
                "count": 5,
                "bytes": 5000,
                "examples": [{"count": 5, "bytes": 5000}],
            },
            "thresholds": {
                "target-file-size-bytes": 512 * 1024 * 1024,
                "min-file-size-bytes": 384 * 1024 * 1024,
                "max-file-size-bytes": 966_367_641,
                "min-files": 5,
            },
        });
        let fragmentation = |target: u64| {
            json!({
                "kind": "manifest-fragmentation",
                "severity": "info",
                "severity-basis": {
                    "metric": "excess-manifests",
                    "value": 4,
                    "warning": 100,
                    "critical": 5_000,
                },
                "evidence": {
                    "count": 5,
                    "bytes": bytes,
                    "manifests-after-rewrite": 1,
                    "examples": examples,
                },
                "thresholds": {
                    "target-manifest-size-bytes": target,
                    "min-manifests": 5,
                },
            })
        };
        assert_eq!(
            findings(default_target),
            json!([fragmentation(8 * MIB), small_files])
        );
        assert_eq!(
            findings(large_warehouse_target),
            json!([fragmentation(16 * MIB), small_files])
        );
        assert_eq!(findings(table_target), json!([small_files]));
        assert_eq!(findings(small_warehouse_target), json!([small_files]));
        assert_eq!(findings(table_over_warehouse), json!([small_files]));
    }

    const MIB: u64 = 1024 * 1024;

    /// A data manifest of spec 0 with live data files of `sizes`, named by their index.
    async fn data_manifest_of_sizes(file_io: &FileIO, sizes: &[u64]) -> ManifestFile {
        let mut writer = ManifestWriterBuilder::new(
            file_io.new_output(DATA_MANIFEST_PATH).unwrap(),
            Some(SNAPSHOT_ID),
            Arc::new(schema()),
            spec(),
        )
        .build_v2_data();
        for (i, size) in sizes.iter().enumerate() {
            writer
                .add_file(
                    file(
                        DataContentType::Data,
                        &format!("memory://t/data/{i}.parquet"),
                        *size,
                    )
                    .build()
                    .unwrap(),
                    1,
                )
                .unwrap();
        }
        writer.write_manifest_file().await.unwrap()
    }

    /// Six files of 120 `MiB`, as compaction writes them at a target of 128 `MiB`, are a finding at
    /// the default target and none at a warehouse target of 128 `MiB`. The table's target wins.
    #[tokio::test]
    async fn the_warehouse_file_size_target_decides_which_files_are_small() {
        let file_io = FileIO::new_with_memory();
        let storage = storage().await;
        let manifest = data_manifest_of_sizes(&file_io, &[120 * MIB; 6]).await;
        manifest_list(&file_io, vec![manifest]).await;
        copy(&file_io, &storage, DATA_MANIFEST_PATH).await;
        copy(&file_io, &storage, LIST_PATH).await;
        let bytes = i64::try_from(720 * MIB).unwrap();
        let findings = async |table_target: Option<u64>, file_size_bytes| {
            let properties = table_target
                .map(|target| {
                    (
                        TableProperties::PROPERTY_WRITE_TARGET_FILE_SIZE_BYTES.to_string(),
                        target.to_string(),
                    )
                })
                .into_iter()
                .collect();
            let targets = TableHealthTargets {
                file_size_bytes,
                ..TableHealthTargets::default()
            };
            let outcome = evaluated_with(
                &metadata_with_summary(properties, Some(summary([6, 0, 60, bytes, 0, 0]))),
                storage.clone(),
                &ProgressTracker::new(),
                &targets,
            )
            .await
            .unwrap();
            match outcome {
                EvaluationOutcome::Evaluated(evaluation) => json!(evaluation.findings),
                EvaluationOutcome::Failed(reason) => panic!("evaluation failed: {reason:?}"),
            }
        };
        let small_at_512_mib = json!([{
            "kind": "files-to-compact",
            "severity": "info",
            "severity-basis": {
                "metric": "excess-data-files",
                "value": 4,
                "warning": 1_000,
                "critical": 10_000,
            },
            "evidence": {
                "partitions": 1,
                "count": 6,
                "bytes": bytes,
                "examples": [{"count": 6, "bytes": bytes}],
            },
            "thresholds": {
                "target-file-size-bytes": 512 * MIB,
                "min-file-size-bytes": 384 * MIB,
                "max-file-size-bytes": 966_367_641,
                "min-files": 5,
            },
        }]);

        assert_eq!(findings(None, 512 * MIB).await, small_at_512_mib);
        assert_eq!(findings(None, 128 * MIB).await, json!([]));
        assert_eq!(findings(Some(512 * MIB), 128 * MIB).await, small_at_512_mib);
        assert_eq!(findings(Some(128 * MIB), 512 * MIB).await, json!([]));
    }

    /// The findings of a table whose current spec 1 partitions by `id`, with data files of
    /// `sizes` under spec 0.
    async fn findings_of_earlier_spec_files(sizes: &[u64]) -> Vec<Finding> {
        let file_io = FileIO::new_with_memory();
        let storage = storage().await;
        manifest_list(
            &file_io,
            vec![data_manifest_of_sizes(&file_io, sizes).await],
        )
        .await;
        copy(&file_io, &storage, DATA_MANIFEST_PATH).await;
        copy(&file_io, &storage, LIST_PATH).await;
        let files = i64::try_from(sizes.len()).unwrap();
        let bytes = i64::try_from(sizes.iter().sum::<u64>()).unwrap();
        let metadata = metadata_with_summary(
            HashMap::new(),
            Some(summary([files, 0, files * 10, bytes, 0, 0])),
        )
        .into_builder(None)
        .add_default_partition_spec(
            PartitionSpec::builder(schema())
                .add_partition_field("id", "id", Transform::Identity)
                .unwrap()
                .build()
                .unwrap()
                .into_unbound(),
        )
        .unwrap()
        .build()
        .unwrap()
        .metadata;

        match evaluated(&metadata, storage, &ProgressTracker::new())
            .await
            .unwrap()
        {
            EvaluationOutcome::Evaluated(evaluation) => evaluation.findings,
            EvaluationOutcome::Failed(reason) => panic!("evaluation failed: {reason:?}"),
        }
    }

    /// Partition 7 of spec 1 has 2 newer equality-delete files and partition 7 of spec 2 has 3. The
    /// one of the unpartitioned spec 0 applies to both. Partition 8 was compacted after its 9 files.
    /// The data file of spec 2 has the target size, so compaction does not select it for its size.
    #[tokio::test]
    async fn equality_deletes_are_counted_by_spec_and_partition() {
        let file_io = FileIO::new_with_memory();
        let storage = storage().await;
        let mut metadata = metadata_with_summary(
            HashMap::new(),
            Some(summary([3, 15, 30, 1700 + 512 * 1024 * 1024, 0, 150])),
        );
        for transform in [Transform::Identity, Transform::Truncate(1)] {
            let spec = PartitionSpec::builder(schema())
                .add_partition_field("id", "id_part", transform)
                .unwrap()
                .build()
                .unwrap()
                .into_unbound();
            metadata = metadata
                .into_builder(None)
                .add_default_partition_spec(spec)
                .unwrap()
                .build()
                .unwrap()
                .metadata;
        }
        let partition = |id| Struct::from_iter([Some(Literal::long(id))]);
        let mut manifests = Vec::new();
        for (content, sequence_number, spec_id, partition, files, size) in [
            (DataContentType::Data, 3, 1, partition(7), 1, 100),
            (DataContentType::Data, 3, 2, partition(7), 1, 512 * MIB),
            (
                DataContentType::EqualityDeletes,
                5,
                0,
                Struct::empty(),
                1,
                100,
            ),
            (DataContentType::EqualityDeletes, 5, 1, partition(7), 2, 100),
            (DataContentType::EqualityDeletes, 5, 2, partition(7), 3, 100),
            (DataContentType::EqualityDeletes, 5, 1, partition(8), 9, 100),
            (DataContentType::Data, 6, 1, partition(8), 1, 100),
        ] {
            let path = format!("memory://t/metadata/m{}.avro", manifests.len());
            let writer = ManifestWriterBuilder::new(
                file_io.new_output(&path).unwrap(),
                Some(SNAPSHOT_ID),
                Arc::new(schema()),
                PartitionSpec::clone(metadata.partition_spec_by_id(spec_id).unwrap()),
            );
            let mut writer = match content {
                DataContentType::Data => writer.build_v2_data(),
                _ => writer.build_v2_deletes(),
            };
            for i in 0..files {
                let file = file(
                    content,
                    &format!("memory://t/data/{}-{i}.parquet", manifests.len()),
                    size,
                )
                .partition(partition.clone())
                .partition_spec_id(spec_id)
                .build()
                .unwrap();
                // Written without a sequence number, so that it inherits that of the manifest.
                writer.add_file(file, -1).unwrap();
            }
            let mut manifest = writer.write_manifest_file().await.unwrap();
            manifest.sequence_number = sequence_number;
            manifests.push(manifest);
            copy(&file_io, &storage, &path).await;
        }
        manifest_list(&file_io, manifests).await;
        copy(&file_io, &storage, LIST_PATH).await;

        let EvaluationOutcome::Evaluated(evaluation) =
            evaluated(&metadata, storage, &ProgressTracker::new())
                .await
                .unwrap()
        else {
            panic!("evaluation failed");
        };

        assert_eq!(
            json!(evaluation.findings),
            json!([{
                "kind": "equality-deletes",
                "severity": "info",
                "severity-basis": {
                    "metric": "max-equality-delete-files-per-data-file",
                    "value": 4,
                    "warning": 100,
                    "critical": 1_000,
                },
                "evidence": {"count": 15, "records": 150, "bytes": 1500},
                "thresholds": {"min-delete-files": 3},
            }])
        );
    }

    /// Two small files are no rewrite group compaction rewrites: not 5 files, not over the target.
    #[tokio::test]
    async fn a_few_small_files_of_an_earlier_spec_are_no_finding() {
        assert_eq!(findings_of_earlier_spec_files(&[1000, 2000]).await, []);
    }

    /// Candidates of 300 `MiB` and 1 `GiB` make a rewrite group over the target. A file of
    /// 400 `MiB` is within the min and max file sizes, and one of 4 `GiB` too large to
    /// re-partition.
    #[tokio::test]
    async fn files_of_an_earlier_spec_over_the_target_are_a_finding() {
        let findings =
            findings_of_earlier_spec_files(&[300 * MIB, 400 * MIB, 1024 * MIB, 4096 * MIB]).await;

        assert_eq!(
            json!(findings),
            json!([{
                "kind": "files-to-repartition",
                "severity": "info",
                "severity-basis": {
                    "metric": "small-data-files",
                    "value": 1,
                    "warning": 1_000,
                    "critical": 10_000,
                },
                "evidence": {
                    "count": 2,
                    "bytes": 1324 * MIB,
                    "spec-ids": [0],
                },
                "thresholds": {
                    "target-file-size-bytes": 512 * MIB,
                    "min-file-size-bytes": 384 * MIB,
                    "max-file-size-bytes": 966_367_641,
                    "min-files": 5,
                    "max-sorted-file-size-bytes": 3 * 1024 * MIB,
                },
            }])
        );
    }

    /// Per partition of `id`: 5 small files make a rewrite group, 4 don't, 2 of 300 `MiB` make one
    /// over the target, and one of 1 `GiB` one over the max file size. 400 `MiB` is no candidate.
    #[tokio::test]
    async fn small_and_large_files_are_counted_by_partition() {
        let file_io = FileIO::new_with_memory();
        let storage = storage().await;
        let spec = PartitionSpec::builder(schema())
            .with_spec_id(1)
            .add_partition_field("id", "id", Transform::Identity)
            .unwrap()
            .build()
            .unwrap();
        let files = [(1, 1000); 5]
            .into_iter()
            .chain([(2, 1000); 4])
            .chain([
                (3, 300 * MIB),
                (3, 300 * MIB),
                (4, 1024 * MIB),
                (5, 400 * MIB),
            ])
            .enumerate();
        let mut writer = ManifestWriterBuilder::new(
            file_io.new_output(DATA_MANIFEST_PATH).unwrap(),
            Some(SNAPSHOT_ID),
            Arc::new(schema()),
            spec.clone(),
        )
        .build_v2_data();
        let mut bytes = 0;
        for (i, (id, size)) in files {
            bytes += size;
            let file = file(
                DataContentType::Data,
                &format!("memory://t/data/{i}.parquet"),
                size,
            )
            .partition(Struct::from_iter([Some(Literal::long(id))]))
            .partition_spec_id(1)
            .build()
            .unwrap();
            writer.add_file(file, 1).unwrap();
        }
        manifest_list(&file_io, vec![writer.write_manifest_file().await.unwrap()]).await;
        copy(&file_io, &storage, DATA_MANIFEST_PATH).await;
        copy(&file_io, &storage, LIST_PATH).await;
        let metadata = metadata_with_summary(
            HashMap::new(),
            Some(summary([13, 0, 130, i64::try_from(bytes).unwrap(), 0, 0])),
        )
        .into_builder(None)
        .add_default_partition_spec(spec.into_unbound())
        .unwrap()
        .build()
        .unwrap()
        .metadata;

        let outcome = evaluated(&metadata, storage, &ProgressTracker::new())
            .await
            .unwrap();

        let EvaluationOutcome::Evaluated(evaluation) = outcome else {
            panic!("evaluation failed: {outcome:?}");
        };
        assert_eq!(
            json!(evaluation.findings),
            json!([{
                "kind": "files-to-compact",
                "severity": "info",
                "severity-basis": {
                    "metric": "excess-data-files",
                    "value": 4,
                    "warning": 1_000,
                    "critical": 10_000,
                },
                "evidence": {
                    "partitions": 3,
                    "count": 8,
                    "bytes": 1624 * MIB + 5000,
                    "examples": [
                        {"count": 1, "bytes": 1024 * MIB},
                        {"count": 2, "bytes": 600 * MIB},
                        {"count": 5, "bytes": 5000},
                    ],
                },
                "thresholds": {
                    "target-file-size-bytes": 512 * MIB,
                    "min-file-size-bytes": 384 * MIB,
                    "max-file-size-bytes": 966_367_641,
                    "min-files": 5,
                },
            }])
        );
    }

    /// A negative statistics file size would break the stored size, so the evaluation fails.
    #[test]
    fn a_negative_statistics_file_size_is_reported() {
        let metadata = metadata(HashMap::new(), true);
        assert_eq!(statistics_bytes(&metadata, SNAPSHOT_ID), Ok(110));

        let metadata = TableMetadataBuilder::new_from_metadata(metadata, None)
            .set_partition_statistics(PartitionStatisticsFile {
                snapshot_id: SNAPSHOT_ID,
                statistics_path: "memory://t/metadata/partition-stats.parquet".to_string(),
                file_size_in_bytes: -1,
            })
            .build()
            .unwrap()
            .metadata;
        assert_eq!(
            statistics_bytes(&metadata, SNAPSHOT_ID),
            Err("memory://t/metadata/partition-stats.parquet".to_string())
        );
    }

    #[tokio::test]
    async fn a_cancelled_tracker_ends_the_evaluation() {
        let tracker = ProgressTracker::new();
        tracker.cancel();

        let result = evaluated(&metadata(HashMap::new(), true), storage().await, &tracker).await;

        assert!(
            matches!(result, Err(EvaluationAborted::Cancelled)),
            "{result:?}"
        );
    }

    /// The time limit cancels the tracker, also while a file is parsed.
    #[tokio::test]
    async fn a_cancelled_tracker_stops_the_parse_of_a_file() {
        let file_io = FileIO::new_with_memory();
        let manifest = data_manifest(&file_io).await;
        manifest_list(&file_io, vec![manifest]).await;
        let read = async |path| file_io.new_input(path).unwrap().read().await.unwrap();
        let list = read(LIST_PATH).await;
        let manifest = read(DATA_MANIFEST_PATH).await;
        let metadata = metadata(HashMap::new(), true);
        let tracker = ProgressTracker::new();
        tracker.cancel();

        let parsed = manifest_list_entries(&list, metadata.current_snapshot().unwrap(), &tracker);
        assert!(matches!(parsed, Err(ReadError::Cancelled(_))), "{parsed:?}");

        let manifest_ref = ManifestRef {
            path: DATA_MANIFEST_PATH.to_string(),
            length: None,
        };
        let parsed = manifest_totals(
            &manifest,
            &manifest_ref,
            None,
            FileSizes::of(128),
            false,
            &tracker,
        );
        assert!(matches!(parsed, Err(ReadError::Cancelled(_))), "{parsed:?}");
    }

    fn entry(
        status: ManifestStatus,
        content: DataContentType,
        path: &str,
        size: Option<i64>,
    ) -> ManifestEntryStats<'_> {
        ManifestEntryStats {
            alive: status != ManifestStatus::Deleted,
            status: Some(status),
            written_sequence_number: None,
            content,
            file_path: path,
            file_size_in_bytes: size,
            record_count: Some(1),
            referenced_data_file: None,
            content_offset: None,
            content_size_in_bytes: None,
            partition: None,
        }
    }

    #[test]
    fn an_alive_entry_without_a_valid_size_is_reported_and_a_deleted_one_is_not() {
        let mut totals = ManifestTotals::default();
        totals.add(
            &entry(
                ManifestStatus::Deleted,
                DataContentType::Data,
                "deleted",
                None,
            ),
            None,
            FileSizes::of(128),
            true,
        );
        assert!(!totals.missing_file_size);

        totals.add(
            &entry(
                ManifestStatus::Added,
                DataContentType::Data,
                "negative",
                Some(-1),
            ),
            None,
            FileSizes::of(128),
            true,
        );
        totals.add(
            &entry(
                ManifestStatus::Existing,
                DataContentType::Data,
                "missing",
                None,
            ),
            None,
            FileSizes::of(128),
            true,
        );

        assert!(totals.missing_file_size);
        assert_eq!(totals.data_bytes, 0);
    }

    #[test]
    fn a_puffin_file_shared_across_manifests_counts_once() {
        let deletion_vector = |offset| ManifestEntryStats {
            content_offset: Some(offset),
            ..entry(
                ManifestStatus::Added,
                DataContentType::PositionDeletes,
                "a.puffin",
                Some(50),
            )
        };
        let mut first = ManifestTotals::default();
        first.add(&deletion_vector(4), None, FileSizes::of(128), true);
        let mut second = ManifestTotals::default();
        second.add(&deletion_vector(44), None, FileSizes::of(128), true);
        second.add(
            &entry(
                ManifestStatus::Added,
                DataContentType::EqualityDeletes,
                "e.parquet",
                Some(200),
            ),
            None,
            FileSizes::of(128),
            true,
        );

        first.merge(second);

        assert_eq!(first.delete_bytes(), 250);
    }
}
