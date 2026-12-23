//! Readers of manifest lists and manifests.
//!
//! They decode one record at a time and keep only what their callers need: file paths, or sizes
//! and counts. A visit holds one Avro block and one record. They read what writers get wrong
//! elsewhere: a field is found by its Iceberg field id, else by its name in the spec, in any
//! order; unknown fields are skipped; fields the callers can do without may be missing or of
//! another integer type. Only a missing path fails, as the file it names would look unreferenced.

use std::{borrow::Cow, collections::HashSet, io::Read, str::FromStr};

use apache_avro::{
    Codec, Decimal, Reader, Schema,
    error::Details,
    reader::datum::GenericDatumReader,
    schema::{RecordField, UnionSchema},
    types::Value,
};
use iceberg::spec::{
    DataContentType, Literal, Manifest, ManifestContentType, ManifestStatus, PrimitiveLiteral,
    Struct,
};
use serde_json::Value as Json;

use crate::error::{ParseError, ReadError};

#[cfg(test)]
mod tests;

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
    /// The file's partition value as iceberg-rust reads it, `None` if missing or not a record of
    /// values a partition transform produces.
    pub partition: Option<&'a Struct>,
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

/// A field a reader looks for: its name and field id in the Iceberg spec.
#[derive(Debug, Clone, Copy)]
struct SpecField {
    name: &'static str,
    id: i64,
}

const MANIFEST_PATH: SpecField = SpecField {
    name: "manifest_path",
    id: 500,
};
const MANIFEST_LENGTH: SpecField = SpecField {
    name: "manifest_length",
    id: 501,
};
const PARTITION_SPEC_ID: SpecField = SpecField {
    name: "partition_spec_id",
    id: 502,
};
const CONTENT_OF_MANIFEST: SpecField = SpecField {
    name: "content",
    id: 517,
};
const SEQUENCE_NUMBER: SpecField = SpecField {
    name: "sequence_number",
    id: 515,
};
const ADDED_SNAPSHOT_ID: SpecField = SpecField {
    name: "added_snapshot_id",
    id: 503,
};
// Format version 1 names the file counts `added_data_files_count` and so on.
const ADDED_FILES_COUNT: SpecField = SpecField {
    name: "added_files_count",
    id: 504,
};
const ADDED_FILES_COUNT_V1: &str = "added_data_files_count";
const EXISTING_FILES_COUNT: SpecField = SpecField {
    name: "existing_files_count",
    id: 505,
};
const EXISTING_FILES_COUNT_V1: &str = "existing_data_files_count";
const DELETED_FILES_COUNT: SpecField = SpecField {
    name: "deleted_files_count",
    id: 506,
};
const DELETED_FILES_COUNT_V1: &str = "deleted_data_files_count";
const ADDED_ROWS_COUNT: SpecField = SpecField {
    name: "added_rows_count",
    id: 512,
};
const EXISTING_ROWS_COUNT: SpecField = SpecField {
    name: "existing_rows_count",
    id: 513,
};
const DELETED_ROWS_COUNT: SpecField = SpecField {
    name: "deleted_rows_count",
    id: 514,
};
const STATUS: SpecField = SpecField {
    name: "status",
    id: 0,
};
const DATA_FILE: SpecField = SpecField {
    name: "data_file",
    id: 2,
};
const CONTENT: SpecField = SpecField {
    name: "content",
    id: 134,
};
const FILE_PATH: SpecField = SpecField {
    name: "file_path",
    id: 100,
};
const PARTITION: SpecField = SpecField {
    name: "partition",
    id: 102,
};
const REFERENCED_DATA_FILE: SpecField = SpecField {
    name: "referenced_data_file",
    id: 143,
};
const RECORD_COUNT: SpecField = SpecField {
    name: "record_count",
    id: 103,
};
const FILE_SIZE_IN_BYTES: SpecField = SpecField {
    name: "file_size_in_bytes",
    id: 104,
};
const CONTENT_OFFSET: SpecField = SpecField {
    name: "content_offset",
    id: 144,
};
const CONTENT_SIZE_IN_BYTES: SpecField = SpecField {
    name: "content_size_in_bytes",
    id: 145,
};

/// Decodes the manifest list in `bytes` and passes each entry to `visit`.
///
/// # Errors
/// Returns a [`ParseError`] if the file is no Avro file or an entry has no manifest path, or the
/// first error of `visit`.
pub fn visit_manifest_list(
    bytes: &[u8],
    path: &str,
    mut visit: impl FnMut(ManifestListEntry) -> Result<(), ReadError>,
) -> Result<(), ReadError> {
    visit_manifest_list_full(bytes, path, |entry| visit(entry.into()))
}

/// [`visit_manifest_list`] with the content, sequence number, snapshot and counts of each entry.
///
/// # Errors
/// Returns a [`ParseError`] if the file is no Avro file or an entry has no manifest path, or the
/// first error of `visit`.
pub fn visit_manifest_list_full(
    bytes: &[u8],
    path: &str,
    mut visit: impl FnMut(ManifestListEntryFull) -> Result<(), ReadError>,
) -> Result<(), ReadError> {
    let parse_error = parse_error("Manifest List", path);
    let file = AvroFile::read(bytes).map_err(&parse_error)?;
    let reader = Reader::new(bytes).map_err(|e| parse_error(e.to_string()))?;
    let layout = ListLayout::of(reader.writer_schema()).map_err(&parse_error)?;
    file.for_each_record(reader.writer_schema(), &parse_error, |record| {
        let entry = layout.entry(record).map_err(&parse_error)?;
        visit(entry)
    })
}

/// Decodes the manifest in `bytes` and passes each entry to `visit`.
///
/// A file whose schema defines an Avro named type more than once, as older iceberg-rust releases
/// wrote, or names a field in a way Avro does not allow, as Java writes partition fields with
/// non-ASCII names, is read with iceberg-rust's parser, which holds the whole manifest.
///
/// # Errors
/// Returns a [`ParseError`] if the file is no Avro file or an entry has no data file path, or the
/// first error of `visit`.
pub fn visit_manifest(
    bytes: &[u8],
    path: &str,
    mut visit: impl FnMut(ManifestEntryPaths<'_>) -> Result<(), ReadError>,
) -> Result<(), ReadError> {
    visit_manifest_stats(bytes, path, |entry| visit(entry.into()))
}

/// [`visit_manifest`] with the status, size, record count, deletion-vector range and partition
/// value of each entry's file. A missing size or count is `None`, not an error.
///
/// # Errors
/// Returns a [`ParseError`] if the file is no Avro file or an entry has no data file path, or the
/// first error of `visit`.
pub fn visit_manifest_stats(
    bytes: &[u8],
    path: &str,
    mut visit: impl FnMut(ManifestEntryStats<'_>) -> Result<(), ReadError>,
) -> Result<(), ReadError> {
    let parse_error = parse_error("Manifest (Avro)", path);
    let file = AvroFile::read(bytes).map_err(&parse_error)?;
    let reader = match Reader::new(bytes) {
        Ok(reader) => reader,
        Err(e)
            if matches!(
                e.details(),
                Details::AmbiguousSchemaDefinition(_) | Details::FieldName(_)
            ) =>
        {
            return visit_parsed_manifest(bytes, path, &file, visit);
        }
        Err(e) => return Err(parse_error(e.to_string()).into()),
    };
    let layout = EntryLayout::of(reader.writer_schema()).map_err(&parse_error)?;
    file.for_each_record(reader.writer_schema(), &parse_error, |record| {
        let entry = layout.entry(record).map_err(&parse_error)?;
        visit(ManifestEntryStats {
            alive: entry.status != Some(ManifestStatus::Deleted),
            status: entry.status,
            content: entry.content,
            file_path: &entry.file_path,
            file_size_in_bytes: entry.file_size_in_bytes,
            record_count: entry.record_count,
            referenced_data_file: entry.referenced_data_file.as_deref(),
            content_offset: entry.content_offset,
            content_size_in_bytes: entry.content_size_in_bytes,
            partition: entry.partition.as_ref(),
        })
    })
}

/// [`visit_manifest_stats`] through iceberg-rust's parser.
fn visit_parsed_manifest(
    bytes: &[u8],
    path: &str,
    file: &AvroFile<'_>,
    mut visit: impl FnMut(ManifestEntryStats<'_>) -> Result<(), ReadError>,
) -> Result<(), ReadError> {
    let parse_error = parse_error("Manifest (Avro)", path);
    // iceberg-rust's reader holds each block whole, ends without an error at an empty block, and
    // drops what a block holds after its records.
    let schema = file.schema_to_check_blocks().map_err(&parse_error)?;
    let mut records = 0usize;
    file.for_each_record(&schema, &parse_error, |_| {
        records += 1;
        Ok(())
    })?;
    let (_metadata, entries) =
        Manifest::try_from_avro_bytes(bytes, Some(path)).map_err(|e| parse_error(e.to_string()))?;
    if entries.len() != records {
        return Err(parse_error(format!(
            "the parser read {} of the {records} entries the blocks of the file hold",
            entries.len()
        ))
        .into());
    }
    for entry in &entries {
        let data_file = entry.data_file();
        let referenced_data_file = data_file.referenced_data_file();
        visit(ManifestEntryStats {
            alive: entry.status() != ManifestStatus::Deleted,
            status: Some(entry.status()),
            content: data_file.content_type(),
            file_path: data_file.file_path(),
            file_size_in_bytes: i64::try_from(data_file.file_size_in_bytes()).ok(),
            record_count: i64::try_from(data_file.record_count()).ok(),
            referenced_data_file: referenced_data_file.as_deref(),
            content_offset: data_file.content_offset(),
            content_size_in_bytes: data_file.content_size_in_bytes(),
            partition: Some(data_file.partition()),
        })?;
    }
    Ok(())
}

/// The most bytes a compressed block of a file may decompress to. Writers end blocks far below
/// this; a block past it is unreadable, so that a small file can't make the reader hold gigabytes.
const MAX_BLOCK_BYTES: usize = 32 * 1024 * 1024;
/// The most bytes of a file's writer schema. A manifest's schema holds the entry fields and the
/// partition fields; a larger one is unreadable, as parsing a schema takes many times its size.
const MAX_SCHEMA_BYTES: usize = 1024 * 1024;

const CUT_SHORT: &str = "a block of the file is cut short or does not end with its sync marker";
const HEADER_CUT_SHORT: &str = "the header of the file is cut short";

/// An Avro object container file: the writer schema and codec of its header, and its blocks.
struct AvroFile<'a> {
    /// The JSON of the writer schema, empty if the header has none.
    schema: Vec<u8>,
    codec: Codec,
    marker: &'a [u8; 16],
    blocks: &'a [u8],
}

impl<'a> AvroFile<'a> {
    /// Reads the header of the Avro file in `bytes`: the magic, a map of metadata and the sync
    /// marker. Fails if it is cut short, names an unknown codec, or its writer schema is larger
    /// than [`MAX_SCHEMA_BYTES`].
    fn read(bytes: &'a [u8]) -> Result<Self, String> {
        const MAGIC: &[u8] = b"Obj\x01";
        let mut rest = bytes
            .strip_prefix(MAGIC)
            .ok_or("the file is not an Avro object container file")?;
        let metadata_schema = Schema::map(Schema::Bytes).build();
        let metadata = GenericDatumReader::builder(&metadata_schema)
            .build()
            .map_err(|e| e.to_string())?
            .read_value(&mut rest)
            .map_err(|_| HEADER_CUT_SHORT)?;
        let Value::Map(mut metadata) = metadata else {
            return Err(HEADER_CUT_SHORT.to_string());
        };
        let mut bytes_of = |key| match metadata.remove(key) {
            Some(Value::Bytes(value)) => Some(value),
            _ => None,
        };
        let schema = bytes_of("avro.schema").unwrap_or_default();
        if schema.len() > MAX_SCHEMA_BYTES {
            return Err(format!(
                "the writer schema of the file is {} bytes, more than {MAX_SCHEMA_BYTES}",
                schema.len()
            ));
        }
        let codec = match bytes_of("avro.codec") {
            None => Codec::Null,
            Some(name) => std::str::from_utf8(&name)
                .ok()
                .and_then(|name| Codec::from_str(name).ok())
                .ok_or_else(|| format!("unknown codec {}", String::from_utf8_lossy(&name)))?,
        };
        let (marker, blocks) = rest.split_first_chunk::<16>().ok_or(HEADER_CUT_SHORT)?;
        Ok(Self {
            schema,
            codec,
            marker,
            blocks,
        })
    }

    /// Each block of the file: its record count and its bytes, still compressed. Fails unless the
    /// file is whole blocks up to its end, each a record count, a byte size, that many bytes and
    /// the sync marker of the header.
    fn blocks(&self) -> impl Iterator<Item = Result<(usize, &'a [u8]), String>> {
        let long = GenericDatumReader::builder(&Schema::Long).build();
        let marker = self.marker;
        let mut rest = self.blocks;
        std::iter::from_fn(move || {
            if rest.is_empty() {
                return None;
            }
            let block = (|| {
                let long = long.as_ref().map_err(|_| CUT_SHORT)?;
                let (Ok(Value::Long(count)), Ok(Value::Long(size))) =
                    (long.read_value(&mut rest), long.read_value(&mut rest))
                else {
                    return Err(CUT_SHORT.to_string());
                };
                let count = usize::try_from(count).map_err(|_| CUT_SHORT)?;
                let size = usize::try_from(size).map_err(|_| CUT_SHORT)?;
                let block = rest.get(..size).ok_or(CUT_SHORT)?;
                rest = rest[size..].strip_prefix(marker).ok_or(CUT_SHORT)?;
                Ok((count, block))
            })();
            if block.is_err() {
                rest = &[];
            }
            Some(block)
        })
    }

    /// A schema that reads the same bytes per record as the writer schema, for one apache-avro
    /// refuses because it repeats a named type or has field names Avro does not allow. The names
    /// of its fields are not the writer's.
    fn schema_to_check_blocks(&self) -> Result<Schema, String> {
        let mut schema = serde_json::from_slice(&self.schema).map_err(|e| e.to_string())?;
        normalize_names(&mut schema, "", &mut HashSet::new());
        Schema::parse(&schema).map_err(|e| e.to_string())
    }

    /// Decodes each record with `schema` and passes it to `visit`. A block of no records is
    /// skipped. Fails as [`Self::blocks`] does, or if a block decompresses past
    /// [`MAX_BLOCK_BYTES`], or its records are not exactly its bytes: a count that is too low
    /// would drop entries without an error.
    fn for_each_record(
        &self,
        schema: &Schema,
        parse_error: &impl Fn(String) -> ParseError,
        mut visit: impl FnMut(Value) -> Result<(), ReadError>,
    ) -> Result<(), ReadError> {
        let reader = GenericDatumReader::builder(schema)
            .build()
            .map_err(|e| parse_error(e.to_string()))?;
        for block in self.blocks() {
            let (count, block) = block.map_err(parse_error)?;
            let block = decompress(self.codec, block).map_err(parse_error)?;
            // Every record of a manifest or manifest list takes at least one byte.
            if count > block.len() {
                return Err(parse_error(format!(
                    "a block says it holds {count} records in {} bytes",
                    block.len()
                ))
                .into());
            }
            let mut rest = &block[..];
            for _ in 0..count {
                let record = reader
                    .read_value(&mut rest)
                    .map_err(|e| parse_error(e.to_string()))?;
                visit(record)?;
            }
            if !rest.is_empty() {
                return Err(parse_error(format!(
                    "a block holds {} bytes after its {count} records",
                    rest.len()
                ))
                .into());
            }
        }
        Ok(())
    }
}

/// Names the fields of each record in `schema` by their position, and replaces each definition of
/// a named type in `defined` with a reference to it. iceberg-rust's parser refuses a file whose
/// definitions of one type differ. `namespace` is the one that encloses `schema`.
fn normalize_names(schema: &mut Json, namespace: &str, defined: &mut HashSet<String>) {
    let object = match schema {
        Json::Array(branches) => {
            for branch in branches {
                normalize_names(branch, namespace, defined);
            }
            return;
        }
        Json::Object(object) => object,
        _ => return,
    };
    let text = |key| object.get(key).and_then(Json::as_str);
    let full_name = match (text("type"), text("name")) {
        (Some("record" | "enum" | "fixed"), Some(name)) => {
            let namespace = text("namespace").unwrap_or(namespace);
            Some(if name.contains('.') || namespace.is_empty() {
                name.to_string()
            } else {
                format!("{namespace}.{name}")
            })
        }
        _ => None,
    };
    if let Some(full_name) = &full_name
        && !defined.insert(full_name.clone())
    {
        *schema = Json::String(full_name.clone());
        return;
    }
    let namespace = full_name.as_deref().map_or(namespace, |name| {
        name.rsplit_once('.').map_or("", |(namespace, _)| namespace)
    });
    if let Some(Json::Array(fields)) = object.get_mut("fields") {
        for (i, field) in fields.iter_mut().enumerate() {
            let Json::Object(field) = field else { continue };
            field.insert("name".to_string(), Json::String(format!("f{i}")));
            // Both can hold names of fields. Neither changes how a record is read.
            field.remove("aliases");
            field.remove("default");
            if let Some(field_type) = field.get_mut("type") {
                normalize_names(field_type, namespace, defined);
            }
        }
    }
    for key in ["type", "items", "values"] {
        if let Some(child) = object.get_mut(key) {
            normalize_names(child, namespace, defined);
        }
    }
}

/// The bytes of `block`, decompressed with `codec`, at most [`MAX_BLOCK_BYTES`].
fn decompress(codec: Codec, block: &[u8]) -> Result<Cow<'_, [u8]>, String> {
    let decompressed = match codec {
        Codec::Null => return Ok(Cow::Borrowed(block)),
        // The codec iceberg writers use by default, read here to stop at the limit.
        Codec::Deflate(_) => {
            let mut decompressed = Vec::new();
            flate2::read::DeflateDecoder::new(block)
                .take(MAX_BLOCK_BYTES as u64 + 1)
                .read_to_end(&mut decompressed)
                .map_err(|e| format!("a deflate block is invalid: {e}"))?;
            decompressed
        }
        // apache-avro decompresses these up to its own limit (512 MiB by default) before the
        // check below.
        _ => {
            let mut decompressed = block.to_vec();
            codec
                .decompress(&mut decompressed)
                .map_err(|e| e.to_string())?;
            decompressed
        }
    };
    if decompressed.len() > MAX_BLOCK_BYTES {
        return Err(format!(
            "a block decompresses to more than {MAX_BLOCK_BYTES} bytes"
        ));
    }
    Ok(Cow::Owned(decompressed))
}

fn parse_error(target_type: &str, path: &str) -> impl Fn(String) -> ParseError {
    move |reason| ParseError {
        target_type: target_type.to_string(),
        reason,
        path: path.to_string(),
    }
}

/// Where the fields of a manifest list entry sit in the writer's records.
#[derive(Debug)]
struct ListLayout {
    manifest_path: usize,
    manifest_length: Option<usize>,
    partition_spec_id: Option<usize>,
    content: Option<usize>,
    sequence_number: Option<usize>,
    added_snapshot_id: Option<usize>,
    added_files_count: Option<usize>,
    existing_files_count: Option<usize>,
    deleted_files_count: Option<usize>,
    added_rows_count: Option<usize>,
    existing_rows_count: Option<usize>,
    deleted_rows_count: Option<usize>,
}

impl ListLayout {
    fn of(schema: &Schema) -> Result<Self, String> {
        let fields = record_fields(schema).ok_or("a manifest list entry is not a record")?;
        let fields = Fields::new(
            fields,
            &[
                MANIFEST_PATH,
                MANIFEST_LENGTH,
                PARTITION_SPEC_ID,
                CONTENT_OF_MANIFEST,
                SEQUENCE_NUMBER,
                ADDED_SNAPSHOT_ID,
                ADDED_FILES_COUNT,
                EXISTING_FILES_COUNT,
                DELETED_FILES_COUNT,
                ADDED_ROWS_COUNT,
                EXISTING_ROWS_COUNT,
                DELETED_ROWS_COUNT,
            ],
        );
        Ok(Self {
            manifest_path: fields
                .position(MANIFEST_PATH)
                .ok_or("missing field `manifest_path`")?,
            manifest_length: fields.position(MANIFEST_LENGTH),
            partition_spec_id: fields.position(PARTITION_SPEC_ID),
            content: fields.position(CONTENT_OF_MANIFEST),
            sequence_number: fields.position(SEQUENCE_NUMBER),
            added_snapshot_id: fields.position(ADDED_SNAPSHOT_ID),
            added_files_count: fields
                .position(ADDED_FILES_COUNT)
                .or_else(|| fields.position_of_name(ADDED_FILES_COUNT_V1)),
            existing_files_count: fields
                .position(EXISTING_FILES_COUNT)
                .or_else(|| fields.position_of_name(EXISTING_FILES_COUNT_V1)),
            deleted_files_count: fields
                .position(DELETED_FILES_COUNT)
                .or_else(|| fields.position_of_name(DELETED_FILES_COUNT_V1)),
            added_rows_count: fields.position(ADDED_ROWS_COUNT),
            existing_rows_count: fields.position(EXISTING_ROWS_COUNT),
            deleted_rows_count: fields.position(DELETED_ROWS_COUNT),
        })
    }

    fn entry(&self, record: Value) -> Result<ManifestListEntryFull, String> {
        let Value::Record(mut fields) = record else {
            return Err("a manifest list entry is not a record".to_string());
        };
        let manifest_path = match take(&mut fields, Some(self.manifest_path)) {
            Some(Value::String(path)) => path,
            other => return Err(format!("field `manifest_path` is not a string: {other:?}")),
        };
        let mut integer_at = |position| take(&mut fields, position).as_ref().and_then(integer);
        Ok(ManifestListEntryFull {
            manifest_path,
            manifest_length: integer_at(self.manifest_length),
            partition_spec_id: integer_at(self.partition_spec_id)
                .and_then(|id| i32::try_from(id).ok()),
            content: match integer_at(self.content) {
                Some(1) => ManifestContentType::Deletes,
                _ => ManifestContentType::Data,
            },
            sequence_number: integer_at(self.sequence_number),
            added_snapshot_id: integer_at(self.added_snapshot_id),
            added_files_count: integer_at(self.added_files_count),
            existing_files_count: integer_at(self.existing_files_count),
            deleted_files_count: integer_at(self.deleted_files_count),
            added_rows_count: integer_at(self.added_rows_count),
            existing_rows_count: integer_at(self.existing_rows_count),
            deleted_rows_count: integer_at(self.deleted_rows_count),
        })
    }
}

/// Where the fields of a manifest entry and of its data file sit in the writer's records.
#[derive(Debug)]
struct EntryLayout {
    status: Option<usize>,
    data_file: usize,
    content: Option<usize>,
    file_path: usize,
    referenced_data_file: Option<usize>,
    record_count: Option<usize>,
    file_size_in_bytes: Option<usize>,
    content_offset: Option<usize>,
    content_size_in_bytes: Option<usize>,
    partition: Option<usize>,
}

/// A manifest entry as [`EntryLayout::entry`] reads it.
#[derive(Debug)]
struct Entry {
    status: Option<ManifestStatus>,
    content: DataContentType,
    file_path: String,
    referenced_data_file: Option<String>,
    record_count: Option<i64>,
    file_size_in_bytes: Option<i64>,
    content_offset: Option<i64>,
    content_size_in_bytes: Option<i64>,
    partition: Option<Struct>,
}

impl EntryLayout {
    fn of(schema: &Schema) -> Result<Self, String> {
        let fields = record_fields(schema).ok_or("a manifest entry is not a record")?;
        let fields = Fields::new(fields, &[STATUS, DATA_FILE]);
        let data_file = fields
            .position(DATA_FILE)
            .ok_or("missing field `data_file`")?;
        let data_file_fields = record_fields(&fields.fields[data_file].schema)
            .ok_or("field `data_file` is not a record")?;
        let data_file_fields = Fields::new(
            data_file_fields,
            &[
                CONTENT,
                FILE_PATH,
                REFERENCED_DATA_FILE,
                RECORD_COUNT,
                FILE_SIZE_IN_BYTES,
                CONTENT_OFFSET,
                CONTENT_SIZE_IN_BYTES,
                PARTITION,
            ],
        );
        Ok(Self {
            status: fields.position(STATUS),
            data_file,
            content: data_file_fields.position(CONTENT),
            file_path: data_file_fields
                .position(FILE_PATH)
                .ok_or("missing field `data_file.file_path`")?,
            referenced_data_file: data_file_fields.position(REFERENCED_DATA_FILE),
            record_count: data_file_fields.position(RECORD_COUNT),
            file_size_in_bytes: data_file_fields.position(FILE_SIZE_IN_BYTES),
            content_offset: data_file_fields.position(CONTENT_OFFSET),
            content_size_in_bytes: data_file_fields.position(CONTENT_SIZE_IN_BYTES),
            partition: data_file_fields.position(PARTITION),
        })
    }

    fn entry(&self, record: Value) -> Result<Entry, String> {
        let Value::Record(mut fields) = record else {
            return Err("a manifest entry is not a record".to_string());
        };
        // A missing or unknown status keeps the file alive.
        let status = match take(&mut fields, self.status).as_ref().and_then(integer) {
            Some(0) => Some(ManifestStatus::Existing),
            Some(1) => Some(ManifestStatus::Added),
            Some(2) => Some(ManifestStatus::Deleted),
            _ => None,
        };
        let Some(Value::Record(mut data_file)) = take(&mut fields, Some(self.data_file)) else {
            return Err("field `data_file` is not a record".to_string());
        };
        let content = match take(&mut data_file, self.content)
            .as_ref()
            .and_then(integer)
        {
            Some(1) => DataContentType::PositionDeletes,
            Some(2) => DataContentType::EqualityDeletes,
            _ => DataContentType::Data,
        };
        let file_path = match take(&mut data_file, Some(self.file_path)) {
            Some(Value::String(path)) => path,
            other => {
                return Err(format!(
                    "field `data_file.file_path` is not a string: {other:?}"
                ));
            }
        };
        let referenced_data_file = match take(&mut data_file, self.referenced_data_file) {
            Some(Value::String(path)) => Some(path),
            _ => None,
        };
        let partition = take(&mut data_file, self.partition).and_then(partition);
        let mut integer_at = |position| take(&mut data_file, position).as_ref().and_then(integer);
        Ok(Entry {
            status,
            content,
            file_path,
            referenced_data_file,
            record_count: integer_at(self.record_count),
            file_size_in_bytes: integer_at(self.file_size_in_bytes),
            content_offset: integer_at(self.content_offset),
            content_size_in_bytes: integer_at(self.content_size_in_bytes),
            partition,
        })
    }
}

/// The fields of a record schema, also behind a union with null.
fn record_fields(schema: &Schema) -> Option<&[RecordField]> {
    match schema {
        Schema::Record(record) => Some(&record.fields),
        Schema::Union(union) => union_record_fields(union),
        _ => None,
    }
}

fn union_record_fields(union: &UnionSchema) -> Option<&[RecordField]> {
    union.variants().iter().find_map(|variant| match variant {
        Schema::Record(record) => Some(record.fields.as_slice()),
        _ => None,
    })
}

/// The fields of a writer's record, with the positions that the field ids of the spec fields a
/// layout reads claim.
struct Fields<'a> {
    fields: &'a [RecordField],
    claimed: Vec<usize>,
}

impl<'a> Fields<'a> {
    fn new(fields: &'a [RecordField], read: &[SpecField]) -> Self {
        let claimed = read
            .iter()
            .filter_map(|&field| by_id(fields, field))
            .collect();
        Self { fields, claimed }
    }

    /// The position of `field`: the field of its field id, which the spec makes authoritative,
    /// else the field of its name.
    fn position(&self, field: SpecField) -> Option<usize> {
        by_id(self.fields, field).or_else(|| self.position_of_name(field.name))
    }

    /// The position of the field named `name`, also for names an older format version used,
    /// unless a field id claims it.
    fn position_of_name(&self, name: &str) -> Option<usize> {
        self.fields
            .iter()
            .position(|f| f.name == name)
            .filter(|i| !self.claimed.contains(i))
    }
}

fn by_id(fields: &[RecordField], field: SpecField) -> Option<usize> {
    fields.iter().position(|f| field_id(f) == Some(field.id))
}

fn field_id(field: &RecordField) -> Option<i64> {
    let id = field.custom_attributes.get("field-id")?;
    id.as_i64().or_else(|| id.as_str()?.parse().ok())
}

/// Takes the value at `position` out of a record's fields, unwrapped from its union.
fn take(fields: &mut [(String, Value)], position: Option<usize>) -> Option<Value> {
    let (_, value) = fields.get_mut(position?)?;
    match std::mem::replace(value, Value::Null) {
        Value::Union(_, inner) => Some(*inner),
        value => Some(value),
    }
}

fn integer(value: &Value) -> Option<i64> {
    match value {
        Value::Int(v) => Some((*v).into()),
        Value::Long(v) => Some(*v),
        _ => None,
    }
}

/// A partition value as iceberg-rust reads it from `value`; `None` unless a record of values a
/// partition transform produces.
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
        Value::Int(v) | Value::Date(v) => PrimitiveLiteral::Int(v),
        Value::Long(v)
        | Value::TimeMicros(v)
        | Value::TimestampMicros(v)
        | Value::TimestampNanos(v)
        | Value::LocalTimestampMicros(v)
        | Value::LocalTimestampNanos(v) => PrimitiveLiteral::Long(v),
        Value::Float(v) => PrimitiveLiteral::Float(v.into()),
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
