//! Readers of manifest lists and manifests.
//!
//! They decode one record at a time and keep only what their callers need: file paths, or sizes
//! and counts. A visit holds one Avro block and one record. They read what writers get wrong
//! elsewhere: a field is found by its Iceberg field id, else by its name in the spec, in any
//! order; unknown fields are skipped; fields the callers can do without may be missing or of
//! another integer type. Only a missing path fails, as the file it names would look unreferenced.
//!
//! The rewriters in [`crate::manifest_rewrite`] find and check the fields of manifest lists and
//! manifests in the same way, so they accept and refuse the same files.

use apache_avro::{Decimal, types::Value};
use iceberg::spec::{
    DataContentType, Literal, ManifestContentType, ManifestStatus, PrimitiveLiteral, Struct,
};
use tokio_util::sync::CancellationToken;

use crate::{
    avro_file::AvroFile,
    error::{CancelledError, ParseErrors, ReadError, Refusal},
    manifest_layout::{EntryLayout, ListEntry, ListLayout, integer},
};

#[cfg(test)]
pub(crate) mod tests;

/// The most memory the entries of a manifest list may take, as callers of the readers hold all of
/// them: enough for a million manifests with paths of 150 bytes. The rewriter holds one entry at a
/// time and has the limit to accept the same files.
pub(crate) const MAX_LIST_ENTRIES_BYTES: usize = 320 * 1024 * 1024;

/// The fields of a manifest list entry needed to list a table's files.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ManifestListEntry {
    pub manifest_path: String,
    /// The size its writer recorded, which some writers get wrong; `None` if missing.
    pub manifest_length: Option<i64>,
    /// `None` if missing.
    pub partition_spec_id: Option<i32>,
}

/// A manifest list entry with its counts. Every field but the path is `None` if missing.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ManifestListEntryFull {
    pub manifest_path: String,
    /// The size its writer recorded, which some writers get wrong.
    pub manifest_length: Option<i64>,
    pub partition_spec_id: Option<i32>,
    /// Data when the entry does not say, as in format version 1.
    pub content: ManifestContentType,
    pub sequence_number: Option<i64>,
    pub added_snapshot_id: Option<i64>,
    pub added_files_count: Option<i64>,
    pub existing_files_count: Option<i64>,
    pub deleted_files_count: Option<i64>,
    pub added_rows_count: Option<i64>,
    pub existing_rows_count: Option<i64>,
    pub deleted_rows_count: Option<i64>,
}

impl From<ManifestListEntryFull> for ManifestListEntry {
    fn from(entry: ManifestListEntryFull) -> Self {
        Self {
            manifest_path: entry.manifest_path,
            manifest_length: entry.manifest_length,
            partition_spec_id: entry.partition_spec_id,
        }
    }
}

/// The fields of a manifest entry needed to list a table's files.
#[derive(Debug, Clone, Copy)]
pub struct ManifestEntryPaths<'a> {
    /// `false` only for an entry whose status says the file was deleted.
    pub alive: bool,
    /// Data when the entry does not say.
    pub content: DataContentType,
    pub file_path: &'a str,
    /// Set for position deletes and deletion vectors that name their data file.
    pub referenced_data_file: Option<&'a str>,
}

/// A manifest entry with the sizes and counts of its file. Every optional field is `None` if
/// missing.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct ManifestEntryStats<'a> {
    /// `false` only for an entry whose status says the file was deleted.
    pub alive: bool,
    /// `None` if missing or not a status the spec defines.
    pub status: Option<ManifestStatus>,
    /// The data sequence number in the entry. `None` also if the entry inherits it, see
    /// [`Self::data_sequence_number`].
    pub written_sequence_number: Option<i64>,
    /// Data when the entry does not say.
    pub content: DataContentType,
    pub file_path: &'a str,
    pub file_size_in_bytes: Option<i64>,
    pub record_count: Option<i64>,
    /// Set for position deletes and deletion vectors that name their data file.
    pub referenced_data_file: Option<&'a str>,
    /// Where a deletion vector starts in its Puffin file.
    pub content_offset: Option<i64>,
    /// The size of a deletion vector in its Puffin file.
    pub content_size_in_bytes: Option<i64>,
    /// The file's partition value, `None` if missing or not a record of values a partition
    /// transform produces. An `int` is read as `long` and a `float` as `double`, so that a value
    /// equals the same one written after its column was promoted.
    pub partition: Option<&'a Struct>,
}

impl ManifestEntryStats<'_> {
    /// The data sequence number of the file. An entry without one inherits
    /// `manifest_sequence_number`, that of its manifest in the manifest list, if the entry is added
    /// or the manifest is from format version 1, whose sequence number is 0 or missing. `None` if
    /// the entry has none and must not inherit.
    #[must_use]
    pub fn data_sequence_number(&self, manifest_sequence_number: Option<i64>) -> Option<i64> {
        let inherited = manifest_sequence_number.unwrap_or(0);
        self.written_sequence_number.or_else(|| {
            (inherited == 0 || self.status == Some(ManifestStatus::Added)).then_some(inherited)
        })
    }
}

impl<'a> From<ManifestEntryStats<'a>> for ManifestEntryPaths<'a> {
    fn from(entry: ManifestEntryStats<'a>) -> Self {
        Self {
            alive: entry.alive,
            content: entry.content,
            file_path: entry.file_path,
            referenced_data_file: entry.referenced_data_file,
        }
    }
}

/// Decodes the manifest list in `bytes` and passes each entry to `visit`.
///
/// # Errors
/// Returns a [`ParseError`](crate::error::ParseError) if the file is no Avro file, an entry has no
/// manifest path or the entries take more than 335,544,320 bytes, [`ReadError::Cancelled`] once
/// `cancellation_token` is cancelled, or the first error of `visit`.
pub fn visit_manifest_list(
    bytes: &[u8],
    path: &str,
    cancellation_token: &CancellationToken,
    mut visit: impl FnMut(ManifestListEntry) -> Result<(), ReadError>,
) -> Result<(), ReadError> {
    visit_manifest_list_full(bytes, path, cancellation_token, |entry| visit(entry.into()))
}

/// [`visit_manifest_list`] with the content, sequence number, snapshot and counts of each entry.
///
/// # Errors
/// Returns a [`ParseError`](crate::error::ParseError) if the file is no Avro file, an entry has no
/// manifest path or the entries take more than 335,544,320 bytes, [`ReadError::Cancelled`] once
/// `cancellation_token` is cancelled, or the first error of `visit`.
pub fn visit_manifest_list_full(
    bytes: &[u8],
    path: &str,
    cancellation_token: &CancellationToken,
    mut visit: impl FnMut(ManifestListEntryFull) -> Result<(), ReadError>,
) -> Result<(), ReadError> {
    let errors = ParseErrors::manifest_list(path);
    let file = AvroFile::read(bytes).map_err(|e| errors.of(e))?;
    let layout = ListLayout::of(&file.schema).map_err(|e| errors.of(e))?;
    let mut entries_bytes = 0;
    for_each_record(&file, &errors, cancellation_token, |mut record| {
        let entry = layout.entry(&mut record).map_err(|e| errors.of(e))?;
        add_list_entry_bytes(&mut entries_bytes, &entry).map_err(|e| errors.of(e))?;
        visit(entry.into())
    })
}

/// Decodes the manifest in `bytes` and passes each entry to `visit`.
///
/// A file whose schema defines an Avro named type more than once, as older iceberg-rust releases
/// wrote, or names a field in a way Avro does not allow, as Java writes partition fields with
/// non-ASCII names, is read with the names in its schema repaired.
///
/// # Errors
/// Returns a [`ParseError`](crate::error::ParseError) if the file is no Avro file or an entry has
/// no data file path, [`ReadError::Cancelled`] once `cancellation_token` is cancelled, or the first
/// error of `visit`.
pub fn visit_manifest(
    bytes: &[u8],
    path: &str,
    cancellation_token: &CancellationToken,
    mut visit: impl FnMut(ManifestEntryPaths<'_>) -> Result<(), ReadError>,
) -> Result<(), ReadError> {
    visit_manifest_stats(bytes, path, cancellation_token, |entry| visit(entry.into()))
}

/// [`visit_manifest`] with the status, sequence number, size, record count, deletion-vector range
/// and partition value of each entry's file. A missing size or count is `None`, not an error.
///
/// # Errors
/// Returns a [`ParseError`](crate::error::ParseError) if the file is no Avro file or an entry has
/// no data file path, [`ReadError::Cancelled`] once `cancellation_token` is cancelled, or the first
/// error of `visit`.
pub fn visit_manifest_stats(
    bytes: &[u8],
    path: &str,
    cancellation_token: &CancellationToken,
    mut visit: impl FnMut(ManifestEntryStats<'_>) -> Result<(), ReadError>,
) -> Result<(), ReadError> {
    let errors = ParseErrors::manifest(path);
    let file = AvroFile::read(bytes).map_err(|e| errors.of(e))?;
    let layout = EntryLayout::of(&file.schema).map_err(|e| errors.of(e))?;
    for_each_record(&file, &errors, cancellation_token, |mut record| {
        let entry = layout.entry(&mut record).map_err(|e| errors.of(e))?;
        let partition = entry
            .partition
            .and_then(|value| partition(std::mem::replace(value, Value::Null)));
        visit(ManifestEntryStats {
            // A missing or unknown status keeps the file alive.
            alive: entry.status != Some(ManifestStatus::Deleted),
            status: entry.status,
            written_sequence_number: entry.sequence_number.as_deref().and_then(integer),
            content: entry.content.unwrap_or(DataContentType::Data),
            file_path: entry.file_path,
            file_size_in_bytes: entry.file_size_in_bytes.as_deref().and_then(integer),
            record_count: entry.record_count.as_deref().and_then(integer),
            referenced_data_file: match entry.referenced_data_file {
                Some(Value::String(path)) => Some(path.as_str()),
                _ => None,
            },
            content_offset: entry.content_offset.as_deref().and_then(integer),
            content_size_in_bytes: entry.content_size_in_bytes.as_deref().and_then(integer),
            partition: partition.as_ref(),
        })
    })
}

/// Adds the memory `entry` takes as a [`ManifestListEntryFull`] to `total`, that of the entries
/// before it. Fails past [`MAX_LIST_ENTRIES_BYTES`].
pub(crate) fn add_list_entry_bytes(
    total: &mut usize,
    entry: &ListEntry<'_>,
) -> Result<(), Refusal> {
    *total += size_of::<ManifestListEntryFull>() + entry.manifest_path.len();
    if *total > MAX_LIST_ENTRIES_BYTES {
        return Err(Refusal::too_large(format!(
            "the entries of the manifest list take more than {MAX_LIST_ENTRIES_BYTES} bytes of memory"
        )));
    }
    Ok(())
}

/// Decodes each record of `file` and passes it to `visit`. A block of no records is skipped.
/// Fails as [`AvroFile::blocks`] and [`Block::records`](crate::avro_file::Block::records) do, and
/// once `cancellation_token` is cancelled.
fn for_each_record(
    file: &AvroFile<'_>,
    errors: &ParseErrors<'_>,
    cancellation_token: &CancellationToken,
    mut visit: impl FnMut(Value) -> Result<(), ReadError>,
) -> Result<(), ReadError> {
    let reader = file.reader().map_err(|e| errors.of(e))?;
    for block in file.blocks() {
        let block = block.map_err(|e| errors.of(e))?;
        for record in block.records(&reader) {
            // A small file can hold records that take days to decode.
            if cancellation_token.is_cancelled() {
                return Err(CancelledError {}.into());
            }
            visit(record.map_err(|e| errors.of(e))?)?;
        }
    }
    Ok(())
}

impl From<ListEntry<'_>> for ManifestListEntryFull {
    fn from(entry: ListEntry<'_>) -> Self {
        let integer_at = |value: Option<&mut Value>| value.as_deref().and_then(integer);
        Self {
            manifest_path: std::mem::take(entry.manifest_path),
            manifest_length: integer_at(entry.manifest_length),
            partition_spec_id: integer_at(entry.partition_spec_id)
                .and_then(|id| i32::try_from(id).ok()),
            content: match integer_at(entry.content) {
                Some(1) => ManifestContentType::Deletes,
                _ => ManifestContentType::Data,
            },
            sequence_number: integer_at(entry.sequence_number),
            added_snapshot_id: integer_at(entry.added_snapshot_id),
            added_files_count: integer_at(entry.added_files_count),
            existing_files_count: integer_at(entry.existing_files_count),
            deleted_files_count: integer_at(entry.deleted_files_count),
            added_rows_count: integer_at(entry.added_rows_count),
            existing_rows_count: integer_at(entry.existing_rows_count),
            deleted_rows_count: integer_at(entry.deleted_rows_count),
        }
    }
}

/// The partition value in `value`, see [`ManifestEntryStats::partition`].
fn partition(value: Value) -> Option<Struct> {
    let Value::Record(fields) = value else {
        return None;
    };
    fields
        .into_iter()
        .map(|(_, value)| partition_field(value))
        .collect::<Result<Vec<_>, _>>()
        .ok()
        .map(Struct::from_iter)
}

/// One field of a partition value, `None` for null. A value no partition transform produces is
/// the error.
fn partition_field(value: Value) -> Result<Option<Literal>, Value> {
    let literal = match value {
        Value::Null => return Ok(None),
        Value::Union(_, inner) => return partition_field(*inner),
        Value::Boolean(v) => PrimitiveLiteral::Boolean(v),
        Value::Int(v) | Value::Date(v) => PrimitiveLiteral::Long(v.into()),
        Value::Long(v)
        | Value::TimeMicros(v)
        | Value::TimestampMicros(v)
        | Value::TimestampNanos(v)
        | Value::LocalTimestampMicros(v)
        | Value::LocalTimestampNanos(v) => PrimitiveLiteral::Long(v),
        Value::Float(v) => PrimitiveLiteral::Double(f64::from(v).into()),
        Value::Double(v) => PrimitiveLiteral::Double(v.into()),
        Value::String(v) => PrimitiveLiteral::String(v),
        Value::Bytes(v) | Value::Fixed(_, v) => PrimitiveLiteral::Binary(v),
        Value::Uuid(v) => PrimitiveLiteral::UInt128(v.as_u128()),
        Value::Decimal(v) => match unscaled(&v) {
            Some(unscaled) => PrimitiveLiteral::Int128(unscaled),
            None => return Err(Value::Decimal(v)),
        },
        value => return Err(value),
    };
    Ok(Some(Literal::Primitive(literal)))
}

/// The unscaled value of a decimal of at most 16 bytes.
fn unscaled(decimal: &Decimal) -> Option<i128> {
    let bytes = Vec::<u8>::try_from(decimal).ok()?;
    let sign = if bytes.first().is_some_and(|byte| byte & 0x80 != 0) {
        0xFF
    } else {
        0
    };
    let mut be_bytes = [sign; 16];
    be_bytes
        .get_mut(16_usize.checked_sub(bytes.len())?..)?
        .copy_from_slice(&bytes);
    Some(i128::from_be_bytes(be_bytes))
}
