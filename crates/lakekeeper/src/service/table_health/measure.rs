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
    Finding, MeasureOutcome, Measurement, NotMeasurableReason, Sizes,
    findings::{
        EqualityDeleteFiles, FileSizes, FilesToCompact, FilesToRepartition, LengthMismatch,
        ScannedTotals, equality_deletes, files_to_compact, files_to_repartition,
        inconsistent_snapshot_summary, manifest_fragmentation, manifest_length_mismatch,
        snapshots_past_retention, table_properties_not_understood,
    },
};
use crate::server::commit_tables::check_file_below_table_location;

/// Error that ends a measurement without an outcome.
#[derive(Debug, thiserror::Error)]
pub enum MeasureError {
    /// The progress tracker was cancelled.
    #[error("The measurement was cancelled")]
    Cancelled,
    /// Reading a file failed after the reader's retries. A later attempt may succeed.
    #[error("Failed to read table metadata: {0}")]
    Read(ReadError),
}

/// Measure the current snapshot of a table from its metadata.
///
/// Reads the size of `metadata_location`, the current snapshot's manifest list and its manifests
/// through `reader`. Never lists storage. An encrypted table, an alive file without a size, a
/// file that can't be parsed and a file that doesn't exist end as
/// [`MeasureOutcome::NotMeasurable`]. The findings judge the table by its properties, then by
/// `targets`. Snapshot retention is checked at `now_ms`.
///
/// # Errors
/// [`MeasureError::Cancelled`] once `tracker` is cancelled; [`MeasureError::Read`] for storage
/// errors that remain after the reader's retries.
pub async fn measure<P: LakekeeperIoProvider + Clone + 'static>(
    metadata: &TableMetadata,
    metadata_location: &Location,
    reader: &ManifestReader<P>,
    tracker: &ProgressTracker,
    targets: &TableHealthTargets,
    now_ms: i64,
) -> Result<MeasureOutcome, MeasureError> {
    if is_encrypted(metadata) {
        return Ok(MeasureOutcome::NotMeasurable(
            NotMeasurableReason::Encrypted,
        ));
    }
    let manifest_list = metadata.current_snapshot().map(|s| s.manifest_list());
    if let Some(outcome) = outside_table_location(metadata, manifest_list) {
        return Ok(outcome);
    }
    match scan(metadata, metadata_location, reader, tracker, targets).await {
        Ok(MeasureOutcome::Measured(mut measurement)) => {
            measurement
                .findings
                .extend(table_properties_not_understood(metadata.properties()));
            measurement
                .findings
                .extend(snapshots_past_retention(metadata, targets, now_ms));
            Ok(MeasureOutcome::Measured(measurement))
        }
        Ok(outcome) => Ok(outcome),
        Err(ManifestReaderError::Cancelled(_)) => Err(MeasureError::Cancelled),
        Err(ManifestReaderError::ReadFailed(ReadError::ParseError(e))) => {
            // The outcome holds only the path: the error can quote the file's content.
            tracing::warn!("Table health can't read a metadata file: {e}");
            let path = e.path;
            Ok(MeasureOutcome::NotMeasurable(match e.kind {
                ParseErrorKind::Invalid => NotMeasurableReason::MetadataUnreadable { path },
                ParseErrorKind::TooLarge => NotMeasurableReason::MetadataTooLarge { path },
            }))
        }
        // The reader names the file it read as the error's location.
        Err(ManifestReaderError::ReadFailed(ReadError::IOError(e)))
            if e.kind() == ErrorKind::NotFound =>
        {
            match e.location() {
                Some(path) => Ok(MeasureOutcome::NotMeasurable(
                    NotMeasurableReason::MetadataMissing {
                        path: path.to_string(),
                    },
                )),
                None => Err(MeasureError::Read(e.into())),
            }
        }
        Err(ManifestReaderError::ReadFailed(e)) => Err(MeasureError::Read(e)),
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

async fn scan<P: LakekeeperIoProvider + Clone + 'static>(
    metadata: &TableMetadata,
    metadata_location: &Location,
    reader: &ManifestReader<P>,
    tracker: &ProgressTracker,
    targets: &TableHealthTargets,
) -> Result<MeasureOutcome, ManifestReaderError> {
    let Some(metadata_file_bytes) =
        file_size(reader.table_operations(), metadata_location, tracker).await?
    else {
        return Ok(MeasureOutcome::NotMeasurable(
            NotMeasurableReason::MissingFileSize {
                path: metadata_location.to_string(),
            },
        ));
    };
    let metadata_file_bytes = to_i64(metadata_file_bytes);

    let Some(snapshot) = metadata.current_snapshot() else {
        return Ok(MeasureOutcome::Measured(Measurement {
            sizes: Sizes {
                live_metadata_bytes: metadata_file_bytes,
                ..Sizes::default()
            },
            findings: Vec::new(),
            snapshot_id: None,
            manifests_read: 0,
        }));
    };
    let snapshot_id = snapshot.snapshot_id();

    let list = read_manifest_list(snapshot, reader, tracker).await?;
    let (manifests, mut rewritable, groupings) = manifest_refs(list.value, metadata);
    if let Some(outcome) = outside_table_location(metadata, manifests.iter().map(|m| &*m.path)) {
        return Ok(outcome);
    }
    let groupings = std::sync::Arc::new(groupings);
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
    let mut reads = std::pin::pin!(reader.visit_manifests(
        manifests,
        tracker.clone(),
        move |bytes, manifest| manifest_totals(bytes, manifest, &groupings, file_sizes),
    ));
    while let Some(read) = reads.next().await {
        let (manifest, read) = read?;
        manifest_bytes = manifest_bytes.saturating_add(read.actual_length);
        length_mismatches.extend(LengthMismatch::of(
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
        return Ok(MeasureOutcome::NotMeasurable(
            NotMeasurableReason::MissingFileSize { path },
        ));
    }
    let statistics_bytes = match statistics_bytes(metadata, snapshot_id) {
        Ok(bytes) => bytes,
        Err(path) => {
            return Ok(MeasureOutcome::NotMeasurable(
                NotMeasurableReason::MissingFileSize { path },
            ));
        }
    };

    let live_metadata_bytes = metadata_file_bytes
        .saturating_add(to_i64(list.actual_length))
        .saturating_add(to_i64(manifest_bytes))
        .saturating_add(statistics_bytes);

    Ok(MeasureOutcome::Measured(Measurement {
        sizes: Sizes {
            live_data_bytes: totals.data_bytes,
            live_delete_bytes: totals.delete_bytes(),
            live_metadata_bytes,
        },
        findings: scan_findings(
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

async fn read_manifest_list<P: LakekeeperIoProvider + Clone + 'static>(
    snapshot: &SnapshotRef,
    reader: &ManifestReader<P>,
    tracker: &ProgressTracker,
) -> Result<Read<Vec<ManifestListEntryFull>>, ManifestReaderError> {
    let lists: Vec<_> = reader
        .visit_manifest_lists(
            vec![snapshot.clone()],
            tracker.clone(),
            manifest_list_entries,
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

/// Not measurable if one of `paths` isn't below the table location. The scan reads files with the
/// warehouse's storage credentials, so a file of another table must not be read.
fn outside_table_location<'a>(
    metadata: &TableMetadata,
    paths: impl IntoIterator<Item = &'a str>,
) -> Option<MeasureOutcome> {
    let table_location = metadata.location().parse::<Location>().ok();
    let path = paths.into_iter().find(|path| {
        table_location.as_ref().is_none_or(|location| {
            check_file_below_table_location("manifest", path, location).is_err()
        })
    })?;
    Some(MeasureOutcome::NotMeasurable(
        NotMeasurableReason::MetadataUnreadable {
            path: path.to_string(),
        },
    ))
}

/// The findings of a scan of the current snapshot.
fn scan_findings(
    metadata: &TableMetadata,
    totals: &ManifestTotals,
    length_mismatches: Vec<LengthMismatch>,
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
        .chain(equality_deletes(metadata, &totals.equality_deletes))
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

/// The data manifests with the [`Grouping`] of their files and their spec ids.
type Groupings = HashMap<String, (Grouping, Option<i32>)>;

/// The [`ManifestTotals`] of `manifest`, with the candidates for compaction at `file_sizes`.
/// `groupings` maps the data manifests to the [`Grouping`] of their files and their spec ids.
fn manifest_totals(
    bytes: &[u8],
    manifest: &ManifestRef,
    groupings: &Groupings,
    file_sizes: FileSizes,
) -> Result<ManifestTotals, ReadError> {
    let grouping = groupings.get(&manifest.path).copied();
    let mut totals = ManifestTotals::default();
    visit_manifest_stats(bytes, &manifest.path, |entry| {
        totals.add(&entry, file_sizes, grouping);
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

/// Every entry of a manifest list. A parse function for [`ManifestReader::visit_manifest_lists`].
fn manifest_list_entries(
    bytes: &[u8],
    snapshot: &SnapshotRef,
) -> Result<Vec<ManifestListEntryFull>, ReadError> {
    let mut entries = Vec::new();
    visit_manifest_list_full(bytes, snapshot.manifest_list(), |entry| {
        entries.push(entry);
        Ok(())
    })?;
    Ok(entries)
}

/// The manifests to read, the paths of those a manifest rewrite considers, and the data manifests
/// with the [`Grouping`] of their files and their spec ids.
fn manifest_refs(
    entries: Vec<ManifestListEntryFull>,
    metadata: &TableMetadata,
) -> (Vec<ManifestRef>, HashSet<String>, Groupings) {
    let default_spec_id = metadata.default_partition_spec_id();
    let mut rewritable = HashSet::new();
    let mut groupings = HashMap::new();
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
            if entry.content == ManifestContentType::Data {
                groupings.insert(
                    entry.manifest_path.clone(),
                    (
                        grouping(metadata, entry.partition_spec_id),
                        entry.partition_spec_id,
                    ),
                );
            }
            ManifestRef {
                path: entry.manifest_path,
                length: entry.manifest_length,
            }
        })
        .collect();
    (manifests, rewritable, groupings)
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
    summary: ScannedTotals,
    equality_deletes: EqualityDeleteFiles,
    files_to_repartition: FilesToRepartition,
    files_to_compact: FilesToCompact,
}

impl ManifestTotals {
    /// Count `entry`, a candidate for compaction if a data file of a size `file_sizes` selects.
    /// `grouping` is the [`Grouping`] of the data files of the entry's manifest and its spec id.
    fn add(
        &mut self,
        entry: &ManifestEntryStats<'_>,
        file_sizes: FileSizes,
        grouping: Option<(Grouping, Option<i32>)>,
    ) {
        if !entry.alive {
            return;
        }
        let Some(size) = entry.file_size_in_bytes.filter(|size| *size >= 0) else {
            self.missing_file_size = true;
            return;
        };
        self.summary.add(entry, size);
        match entry.content {
            DataContentType::Data => {
                self.data_bytes = self.data_bytes.saturating_add(size);
                let Some((grouping, spec_id)) = grouping.filter(|_| file_sizes.is_candidate(size))
                else {
                    return;
                };
                match (grouping, entry.partition) {
                    (Grouping::Single, _) => self.files_to_compact.add(&Struct::empty(), size),
                    (Grouping::ByPartition, Some(partition)) => {
                        self.files_to_compact.add(partition, size);
                    }
                    // Compaction re-partitions a file of the current spec without a partition
                    // value too.
                    (Grouping::ByPartition, None) | (Grouping::Repartition, _) => {
                        self.files_to_repartition.add(size, spec_id);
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
                self.equality_deletes.add(entry, size);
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

    use super::*;
    use crate::service::table_health::{Finding, FindingKind, Severity};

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

    async fn measured(
        metadata: &TableMetadata,
        storage: MemoryStorage,
        tracker: &ProgressTracker,
    ) -> Result<MeasureOutcome, MeasureError> {
        measured_at(metadata, storage, tracker, &TableHealthTargets::default()).await
    }

    async fn measured_at(
        metadata: &TableMetadata,
        storage: MemoryStorage,
        tracker: &ProgressTracker,
        targets: &TableHealthTargets,
    ) -> Result<MeasureOutcome, MeasureError> {
        measure(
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
        let outcome = measured(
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
            MeasureOutcome::Measured(Measurement {
                sizes: Sizes {
                    live_data_bytes: 3000,
                    live_delete_bytes: 420,
                    live_metadata_bytes: expected_metadata_bytes,
                },
                findings: vec![Finding {
                    kind: FindingKind::EqualityDeletes,
                    severity: Severity::Info,
                    evidence: serde_json::json!({
                        "count": 1,
                        "records": 10,
                        "bytes": 200,
                        "delete-commits": 1,
                    }),
                    thresholds: serde_json::json!({"delete-file-threshold": 3}),
                }],
                snapshot_id: Some(SNAPSHOT_ID),
                manifests_read: 2,
            })
        );
    }

    #[tokio::test]
    async fn a_table_without_a_snapshot_has_only_its_metadata_file() {
        let outcome = measured(
            &metadata(HashMap::new(), false),
            storage().await,
            &ProgressTracker::new(),
        )
        .await
        .unwrap();

        assert_eq!(
            outcome,
            MeasureOutcome::Measured(Measurement {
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

        let outcome = measured(
            &metadata(HashMap::new(), true),
            storage,
            &ProgressTracker::new(),
        )
        .await
        .unwrap();

        assert_eq!(
            outcome,
            MeasureOutcome::NotMeasurable(NotMeasurableReason::MetadataUnreadable {
                path: OTHER_MANIFEST_PATH.to_string(),
            })
        );
    }

    #[tokio::test]
    async fn an_encrypted_table_is_not_measured() {
        let properties = HashMap::from([(
            TableProperties::PROPERTY_ENCRYPTION_KEY_ID.to_string(),
            "key-1".to_string(),
        )]);

        // No files are written: an encrypted table is not read.
        let outcome = measured(
            &metadata(properties, true),
            MemoryStorage::new_isolated(),
            &ProgressTracker::new(),
        )
        .await
        .unwrap();

        assert_eq!(
            outcome,
            MeasureOutcome::NotMeasurable(NotMeasurableReason::Encrypted)
        );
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

        let outcome = measured(
            &metadata(HashMap::new(), true),
            storage,
            &ProgressTracker::new(),
        )
        .await
        .unwrap();

        assert_eq!(
            outcome,
            MeasureOutcome::NotMeasurable(NotMeasurableReason::MetadataUnreadable {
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

        let outcome = measured(
            &metadata(HashMap::new(), true),
            storage,
            &ProgressTracker::new(),
        )
        .await
        .unwrap();

        assert_eq!(
            outcome,
            MeasureOutcome::NotMeasurable(NotMeasurableReason::MetadataTooLarge {
                path: DATA_MANIFEST_PATH.to_string(),
            })
        );
    }

    /// metadata.json, the manifest list or a manifest that doesn't exist makes the table not
    /// measurable, with the missing file's path.
    #[tokio::test]
    async fn a_missing_metadata_file_makes_the_table_not_measurable() {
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
            let outcome = measured(
                &metadata(HashMap::new(), true),
                storage,
                &ProgressTracker::new(),
            )
            .await
            .unwrap();

            assert_eq!(
                outcome,
                MeasureOutcome::NotMeasurable(NotMeasurableReason::MetadataMissing {
                    path: path.to_string(),
                }),
            );
        }
    }

    #[tokio::test]
    async fn a_wrong_manifest_length_is_a_finding_and_the_table_is_still_measured() {
        let file_io = FileIO::new_with_memory();
        let storage = storage().await;
        let mut manifest = data_manifest(&file_io).await;
        manifest.manifest_length = 10;
        manifest_list(&file_io, vec![manifest]).await;
        let manifest_bytes = copy(&file_io, &storage, DATA_MANIFEST_PATH).await.len();
        let list_bytes = copy(&file_io, &storage, LIST_PATH).await.len();

        let outcome = measured(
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
            MeasureOutcome::Measured(Measurement {
                sizes: Sizes {
                    live_data_bytes: 3000,
                    live_delete_bytes: 0,
                    live_metadata_bytes: expected_metadata_bytes,
                },
                findings: vec![Finding {
                    kind: FindingKind::ManifestLengthMismatch,
                    severity: Severity::Warning,
                    evidence: serde_json::json!({
                        "count": 1,
                        "examples": [{
                            "path": DATA_MANIFEST_PATH,
                            "recorded": 10,
                            "actual": manifest_bytes,
                        }],
                    }),
                    thresholds: serde_json::json!({}),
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
            examples.push(serde_json::json!({"path": manifest.manifest_path, "bytes": bytes}));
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

        let default_target = measured(
            &metadata_with_summary(HashMap::new(), summary.clone()),
            storage.clone(),
            &ProgressTracker::new(),
        )
        .await
        .unwrap();
        let table_target = measured(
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
            measured_at(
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
            MeasureOutcome::Measured(measurement) => measurement.findings,
            MeasureOutcome::NotMeasurable(reason) => panic!("not measurable: {reason:?}"),
        };
        let small_files = Finding {
            kind: FindingKind::FilesToCompact,
            severity: Severity::Info,
            evidence: serde_json::json!({
                "groups": 1,
                "files": 5,
                "bytes": 5000,
                "examples": [{"files": 5, "bytes": 5000}],
            }),
            thresholds: serde_json::json!({
                "target-file-size-bytes": 512 * 1024 * 1024,
                "min-file-size-bytes": 384 * 1024 * 1024,
                "max-file-size-bytes": 966_367_641,
                "min-files": 5,
            }),
        };
        let fragmentation = |target: u64| Finding {
            kind: FindingKind::ManifestFragmentation,
            severity: Severity::Info,
            evidence: serde_json::json!({
                "count": 5,
                "bytes": bytes,
                "manifests-after-rewrite": 1,
                "examples": examples,
            }),
            thresholds: serde_json::json!({
                "target-manifest-size-bytes": target,
                "min-manifests": 5,
            }),
        };
        assert_eq!(
            findings(default_target),
            vec![fragmentation(8 * MIB), small_files.clone()]
        );
        assert_eq!(
            findings(large_warehouse_target),
            vec![fragmentation(16 * MIB), small_files.clone()]
        );
        assert_eq!(findings(table_target), vec![small_files.clone()]);
        assert_eq!(findings(small_warehouse_target), vec![small_files.clone()]);
        assert_eq!(findings(table_over_warehouse), vec![small_files]);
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
            let outcome = measured_at(
                &metadata_with_summary(properties, Some(summary([6, 0, 60, bytes, 0, 0]))),
                storage.clone(),
                &ProgressTracker::new(),
                &targets,
            )
            .await
            .unwrap();
            match outcome {
                MeasureOutcome::Measured(measurement) => measurement.findings,
                MeasureOutcome::NotMeasurable(reason) => panic!("not measurable: {reason:?}"),
            }
        };
        let small_at_512_mib = vec![Finding {
            kind: FindingKind::FilesToCompact,
            severity: Severity::Info,
            evidence: serde_json::json!({
                "groups": 1,
                "files": 6,
                "bytes": bytes,
                "examples": [{"files": 6, "bytes": bytes}],
            }),
            thresholds: serde_json::json!({
                "target-file-size-bytes": 512 * MIB,
                "min-file-size-bytes": 384 * MIB,
                "max-file-size-bytes": 966_367_641,
                "min-files": 5,
            }),
        }];

        assert_eq!(findings(None, 512 * MIB).await, small_at_512_mib);
        assert_eq!(findings(None, 128 * MIB).await, []);
        assert_eq!(findings(Some(512 * MIB), 128 * MIB).await, small_at_512_mib);
        assert_eq!(findings(Some(128 * MIB), 512 * MIB).await, []);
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

        match measured(&metadata, storage, &ProgressTracker::new())
            .await
            .unwrap()
        {
            MeasureOutcome::Measured(measurement) => measurement.findings,
            MeasureOutcome::NotMeasurable(reason) => panic!("not measurable: {reason:?}"),
        }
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
            findings,
            vec![Finding {
                kind: FindingKind::FilesToRepartition,
                severity: Severity::Info,
                evidence: serde_json::json!({
                    "count": 2,
                    "bytes": 1324 * MIB,
                    "spec-ids": [0],
                }),
                thresholds: serde_json::json!({
                    "target-file-size-bytes": 512 * MIB,
                    "min-file-size-bytes": 384 * MIB,
                    "max-file-size-bytes": 966_367_641,
                    "min-files": 5,
                    "max-sorted-file-size-bytes": 3 * 1024 * MIB,
                }),
            }]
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

        let outcome = measured(&metadata, storage, &ProgressTracker::new())
            .await
            .unwrap();

        let MeasureOutcome::Measured(measurement) = outcome else {
            panic!("not measured: {outcome:?}");
        };
        assert_eq!(
            measurement.findings,
            vec![Finding {
                kind: FindingKind::FilesToCompact,
                severity: Severity::Info,
                evidence: serde_json::json!({
                    "groups": 3,
                    "files": 8,
                    "bytes": 1624 * MIB + 5000,
                    "examples": [
                        {"files": 1, "bytes": 1024 * MIB},
                        {"files": 2, "bytes": 600 * MIB},
                        {"files": 5, "bytes": 5000},
                    ],
                }),
                thresholds: serde_json::json!({
                    "target-file-size-bytes": 512 * MIB,
                    "min-file-size-bytes": 384 * MIB,
                    "max-file-size-bytes": 966_367_641,
                    "min-files": 5,
                }),
            }]
        );
    }

    /// A negative statistics file size would break the stored size, so the table is not measurable.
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
    async fn a_cancelled_tracker_ends_the_measurement() {
        let tracker = ProgressTracker::new();
        tracker.cancel();

        let result = measured(&metadata(HashMap::new(), true), storage().await, &tracker).await;

        assert!(matches!(result, Err(MeasureError::Cancelled)), "{result:?}");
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
            FileSizes::of(128),
            None,
        );
        assert!(!totals.missing_file_size);

        totals.add(
            &entry(
                ManifestStatus::Added,
                DataContentType::Data,
                "negative",
                Some(-1),
            ),
            FileSizes::of(128),
            None,
        );
        totals.add(
            &entry(
                ManifestStatus::Existing,
                DataContentType::Data,
                "missing",
                None,
            ),
            FileSizes::of(128),
            None,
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
        first.add(&deletion_vector(4), FileSizes::of(128), None);
        let mut second = ManifestTotals::default();
        second.add(&deletion_vector(44), FileSizes::of(128), None);
        second.add(
            &entry(
                ManifestStatus::Added,
                DataContentType::EqualityDeletes,
                "e.parquet",
                Some(200),
            ),
            FileSizes::of(128),
            None,
        );

        first.merge(second);

        assert_eq!(first.delete_bytes(), 250);
    }
}
