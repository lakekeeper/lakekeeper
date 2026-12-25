//! The rewriters, checked with the readers, iceberg-rust and apache-avro on the readers' fixtures.

use std::{
    collections::HashMap,
    io::{Read, Write},
};

use apache_avro::{Codec, Decimal, DeflateSettings, Reader, Schema as AvroSchema, Uuid, Writer};
use iceberg::{
    io::FileIO,
    metadata_columns::{RESERVED_FIELD_ID_DELETE_FILE_PATH, RESERVED_FIELD_ID_DELETE_FILE_POS},
    spec::{
        DataFileBuilder, DataFileFormat, Datum, FormatVersion, Manifest, ManifestWriterBuilder,
        Struct,
    },
};

use super::*;
use crate::{
    avro_file::{AvroFile, MAX_BLOCK_BYTES, MAX_SCHEMA_BYTES},
    error::{ParseErrorKind, ReadError},
    manifest_decode::{
        ManifestListEntryFull,
        tests::{
            LIST_PATH, LIST_SCHEMA, MANIFEST_PATH, PATH_FIELD, Partitioning, avro_file, codecs,
            define_named_types_repeatedly, deflate_bomb, entry, entry_schema, full_list_entries,
            list_cut_short_inside_a_union_index, list_entries, list_record, listed, manifest,
            manifest_ending_in_an_optional_string, manifest_kinds, manifest_list,
            manifest_with_refused_schema, manifests_cut_short_in_an_optional_string, parsed_stats,
            partition_spec, raw_avro_file, record, reencoded, rename_fields, sized, stats,
            table_schema, visited, with_blocks, with_schema,
        },
    },
};

const DELETES_PATH: &str = "memory://t/data/deletes.avro";
const PATH_COLUMN: i32 = RESERVED_FIELD_ID_DELETE_FILE_PATH;
const POS_COLUMN: i32 = RESERVED_FIELD_ID_DELETE_FILE_POS;

/// `path` where a copy of the table puts it.
fn moved(path: &str) -> String {
    path.replacen("://", "://copy/", 1)
}

/// Changes `path` to where a copy of the table puts it.
fn move_path(path: &mut String) {
    *path = moved(path);
}

fn data_path(j: i32) -> String {
    format!("s3://b/wh/t/data/{j:05}-data.parquet")
}

/// The parse error of a file a reader refuses.
fn refusal(result: Result<impl std::fmt::Debug, ReadError>) -> ParseError {
    match result {
        Err(ReadError::ParseError(e)) => e,
        other => panic!("expected a parse error, got {other:?}"),
    }
}

fn parts(e: &ParseError) -> (ParseErrorKind, &str, &str, &str) {
    (e.kind, &e.target_type, &e.reason, &e.path)
}

/// The records of each block of an Avro file.
fn blocks(bytes: &[u8]) -> Vec<Vec<Value>> {
    let file = AvroFile::read(bytes).unwrap();
    let reader = file.reader().unwrap();
    file.blocks()
        .map(|block| {
            block
                .unwrap()
                .records(&reader)
                .map(Result::unwrap)
                .collect()
        })
        .collect()
}

/// The records of an Avro file as apache-avro reads it.
fn avro_records(bytes: &[u8]) -> Vec<Value> {
    Reader::new(bytes).unwrap().map(Result::unwrap).collect()
}

/// The value at `path` in `record`, a field name for each record on the way, unwrapped from its
/// union; `None` if a field is missing.
fn field_at<'v>(record: &'v mut Value, path: &[&str]) -> Option<&'v mut Value> {
    let unwrapped = |value: &'v mut Value| match value {
        Value::Union(_, inner) => &mut **inner,
        value => value,
    };
    let mut value = record;
    for name in path {
        let Value::Record(fields) = unwrapped(value) else {
            return None;
        };
        value = fields
            .iter_mut()
            .find(|(field, _)| field == name)
            .map(|(_, value)| value)?;
    }
    Some(unwrapped(value))
}

fn string_at<'v>(record: &'v mut Value, path: &[&str]) -> &'v mut String {
    match field_at(record, path) {
        Some(Value::String(string)) => string,
        other => panic!("{path:?} is not a string: {other:?}"),
    }
}

fn long_at<'v>(record: &'v mut Value, path: &[&str]) -> &'v mut i64 {
    match field_at(record, path) {
        Some(Value::Long(long)) => long,
        other => panic!("{path:?} is not a long: {other:?}"),
    }
}

/// Sets the bound of the column `column_id` in the bounds at `path` in `record` to `bound`, or
/// removes it for `None`. The bounds are an array of records whose fields `key` and `value` hold
/// a column id and its bound.
fn set_bound(
    record: &mut Value,
    path: &[&str],
    (key, value): (&str, &str),
    column_id: i32,
    bound: Option<Vec<u8>>,
) {
    let Some(Value::Array(entries)) = field_at(record, path) else {
        panic!("{path:?} is not an array");
    };
    let index = entries.iter_mut().position(
        |entry| matches!(field_at(entry, &[key]), Some(Value::Int(id)) if *id == column_id),
    );
    match (index, bound) {
        (Some(index), Some(bound)) => {
            *field_at(&mut entries[index], &[value]).unwrap() = Value::Bytes(bound);
        }
        (Some(index), None) => {
            entries.remove(index);
        }
        (None, None) => {}
        (None, Some(_)) => panic!("{path:?} holds no bound of column {column_id}"),
    }
}

/// `bytes`, a file of the deflate codec, with each block compressed again at flate2's default
/// level.
fn deflated_at_the_default_level(bytes: &[u8]) -> Vec<u8> {
    with_blocks(bytes, |blocks| {
        for (_, block) in blocks {
            let mut data = Vec::new();
            flate2::read::DeflateDecoder::new(&block[..])
                .read_to_end(&mut data)
                .unwrap();
            let mut encoder =
                flate2::write::DeflateEncoder::new(Vec::new(), flate2::Compression::default());
            encoder.write_all(&data).unwrap();
            *block = encoder.finish().unwrap();
        }
    })
}

fn unchanged_list(bytes: &[u8]) -> Result<Vec<u8>, ParseError> {
    rewrite_manifest_list(bytes, LIST_PATH, |_| Ok(()))
}

fn unchanged_manifest(bytes: &[u8]) -> Result<Vec<u8>, ParseError> {
    rewrite_manifest(bytes, MANIFEST_PATH, |_| Ok(()))
}

fn unchanged_deletes(bytes: &[u8]) -> Result<Vec<u8>, ParseError> {
    rewrite_avro_position_delete_file(bytes, DELETES_PATH, |_| Ok(()))
}

/// A manifest of 9 position delete files with bounds on both of their columns. The `file_path`
/// bounds of the first of every three files name one data file, of the second a range of two,
/// and the third has none.
async fn bounds_manifest(file_io: &FileIO, version: FormatVersion) -> Vec<u8> {
    let schema = table_schema();
    let path = format!("memory://t/metadata/{version}-bounds-m0.avro");
    let builder = ManifestWriterBuilder::new(
        file_io.new_output(&path).unwrap(),
        Some(7),
        schema.clone(),
        partition_spec(&schema, Partitioning::Unpartitioned),
    );
    let mut writer = match version {
        FormatVersion::V2 => builder.build_v2_deletes(),
        _ => builder.build_v3_deletes(),
    };
    for j in 0..9 {
        let mut lower = HashMap::from([(POS_COLUMN, Datum::long(0))]);
        let mut upper = HashMap::from([(POS_COLUMN, Datum::long(j))]);
        if j % 3 < 2 {
            lower.insert(PATH_COLUMN, Datum::string(data_path(j)));
            upper.insert(PATH_COLUMN, Datum::string(data_path(j + j % 3)));
        }
        let data_file = DataFileBuilder::default()
            .content(DataContentType::PositionDeletes)
            .file_format(DataFileFormat::Parquet)
            .file_path(format!("s3://b/wh/t/data/{j:05}-deletes.parquet"))
            .partition(Struct::empty())
            .record_count(10)
            .file_size_in_bytes(1000)
            .partition_spec_id(0)
            .lower_bounds(lower)
            .upper_bounds(upper)
            .build()
            .unwrap();
        writer.add_file(data_file, 5).unwrap();
    }
    writer.write_manifest_file().await.unwrap();
    file_io
        .new_input(&path)
        .unwrap()
        .read()
        .await
        .unwrap()
        .to_vec()
}

const DELETE_SCHEMA: &str = r#"{"type": "record", "name": "delete", "fields": [
    {"name": "file_path", "type": "string", "field-id": 2147483546},
    {"name": "pos", "type": "long", "field-id": 2147483545}
]}"#;

/// The 300 deletes of an Avro position delete file, in three data files, with the path in the
/// field `path_field`.
fn deletes(path_field: &str, path: impl Fn(String) -> String) -> Vec<Value> {
    (0..300)
        .map(|i| {
            record(&[
                (path_field, path(data_path(i / 100)).into()),
                ("pos", Value::Long(i.into())),
            ])
        })
        .collect()
}

/// An Avro position delete file of [`deletes`] with `schema`, in blocks of about 1024 bytes.
fn delete_file(schema: &str, path_field: &str, codec: Codec) -> Vec<u8> {
    let schema = AvroSchema::parse_str(schema).unwrap();
    let mut writer = Writer::builder()
        .schema(&schema)
        .writer(Vec::new())
        .codec(codec)
        .block_size(1024)
        .build()
        .unwrap();
    for delete in deletes(path_field, |path| path) {
        writer.append_value(delete).unwrap();
    }
    writer.into_inner().unwrap()
}

#[tokio::test]
async fn rewrites_the_paths_and_sizes_in_the_manifest_lists_of_every_format_version() {
    let file_io = FileIO::new_with_memory();
    for version in [FormatVersion::V1, FormatVersion::V2, FormatVersion::V3] {
        let list = manifest_list(&file_io, version).await;
        for codec in codecs() {
            let bytes = reencoded(&list, codec);
            let mut seen = Vec::new();
            let rewritten = rewrite_manifest_list::<ParseError>(&bytes, LIST_PATH, |entry| {
                seen.push((entry.manifest_path().to_string(), entry.manifest_length()));
                move_path(entry.manifest_path_mut());
                entry.set_manifest_length(entry.manifest_length().unwrap() + 100)
            })
            .unwrap();

            let label = format!("{version} {codec:?}");
            assert_eq!(
                seen,
                vec![
                    ("memory://t/metadata/m0.avro".to_string(), Some(4096)),
                    ("memory://t/metadata/m1.avro".to_string(), Some(512)),
                ],
                "{label}"
            );
            let expected: Vec<_> = full_list_entries(&bytes)
                .unwrap()
                .into_iter()
                .map(|entry| ManifestListEntryFull {
                    manifest_path: moved(&entry.manifest_path),
                    manifest_length: entry.manifest_length.map(|length| length + 100),
                    ..entry
                })
                .collect();
            assert_eq!(full_list_entries(&rewritten).unwrap(), expected, "{label}");
            assert_eq!(
                list_entries(&rewritten).unwrap(),
                vec![
                    listed("memory://copy/t/metadata/m0.avro", Some(4196), Some(0)),
                    listed("memory://copy/t/metadata/m1.avro", Some(612), Some(3)),
                ],
                "{label}"
            );
            let expected: Vec<_> = avro_records(&bytes)
                .into_iter()
                .map(|mut record| {
                    move_path(string_at(&mut record, &["manifest_path"]));
                    *long_at(&mut record, &["manifest_length"]) += 100;
                    record
                })
                .collect();
            assert_eq!(avro_records(&rewritten), expected, "{label}");
        }
    }
}

#[tokio::test]
async fn rewrites_the_paths_and_sizes_in_every_kind_of_manifest() {
    let file_io = FileIO::new_with_memory();
    let mut checked = 0;
    for (version, content) in manifest_kinds() {
        for partitioning in [Partitioning::Unpartitioned, Partitioning::Mixed] {
            let original = manifest(&file_io, version, content, partitioning, 12).await;
            for codec in codecs() {
                let label = format!("{version} {content:?} {partitioning:?} {codec:?}");
                let bytes = reencoded(&original, codec);
                let mut seen = Vec::new();
                let rewritten = rewrite_manifest::<ParseError>(&bytes, MANIFEST_PATH, |entry| {
                    seen.push((
                        entry.status(),
                        entry.content(),
                        entry.file_path().to_string(),
                        entry.referenced_data_file()?.map(str::to_string),
                        entry.file_size_in_bytes(),
                    ));
                    move_path(entry.file_path_mut());
                    if let Some(referenced) = entry.referenced_data_file_mut()? {
                        move_path(referenced);
                    }
                    entry.set_file_size_in_bytes(entry.file_size_in_bytes().unwrap() + 1)
                })
                .unwrap();

                let read = stats(&bytes).unwrap();
                assert_eq!(read.len(), 12, "{label}");
                assert_eq!(
                    seen,
                    read.iter()
                        .map(|(_, row)| (row.0, Some(row.1), row.2.clone(), row.5.clone(), row.3))
                        .collect::<Vec<_>>(),
                    "{label}"
                );
                let expected: Vec<_> = read
                    .into_iter()
                    .map(|(alive, mut row)| {
                        row.2 = moved(&row.2);
                        row.3 = row.3.map(|size| size + 1);
                        row.5 = row.5.as_deref().map(moved);
                        (alive, row)
                    })
                    .collect();
                assert_eq!(stats(&rewritten).unwrap(), expected, "{label}");
                let lengths = |bytes| blocks(bytes).iter().map(Vec::len).collect::<Vec<_>>();
                assert_eq!(lengths(&rewritten), lengths(&bytes), "{label}");
                let expected: Vec<_> = avro_records(&bytes)
                    .into_iter()
                    .map(|mut record| {
                        move_path(string_at(&mut record, &["data_file", "file_path"]));
                        if let Some(Value::String(referenced)) =
                            field_at(&mut record, &["data_file", "referenced_data_file"])
                        {
                            move_path(referenced);
                        }
                        *long_at(&mut record, &["data_file", "file_size_in_bytes"]) += 1;
                        record
                    })
                    .collect();
                assert_eq!(avro_records(&rewritten), expected, "{label}");
                checked += 1;
            }
        }
    }
    assert_eq!(checked, 7 * 2 * 4);
}

/// The getters read the bounds as iceberg-rust writes them, and what the edits write reads back
/// in iceberg-rust.
#[tokio::test]
async fn rewrites_the_path_bounds_of_position_delete_files() {
    let file_io = FileIO::new_with_memory();
    let data = |j: i32| Some(data_path(j).into_bytes());
    for version in [FormatVersion::V2, FormatVersion::V3] {
        let original = bounds_manifest(&file_io, version).await;
        for codec in codecs() {
            let label = format!("{version} {codec:?}");
            let bytes = reencoded(&original, codec);
            let mut seen = Vec::new();
            let rewritten = rewrite_manifest::<ParseError>(&bytes, MANIFEST_PATH, |entry| {
                let lower = entry.lower_bound(PATH_COLUMN)?.map(<[u8]>::to_vec);
                let upper = entry.upper_bound(PATH_COLUMN)?.map(<[u8]>::to_vec);
                seen.push((lower.clone(), upper.clone()));
                match (lower, upper) {
                    (Some(lower), Some(upper)) if lower == upper => {
                        let path = moved(std::str::from_utf8(&lower).unwrap()).into_bytes();
                        *entry.lower_bound_mut(PATH_COLUMN)?.unwrap() = path.clone();
                        *entry.upper_bound_mut(PATH_COLUMN)?.unwrap() = path;
                    }
                    (lower, upper) => {
                        assert_eq!(entry.remove_lower_bound(PATH_COLUMN)?, lower);
                        assert_eq!(entry.remove_upper_bound(PATH_COLUMN)?, upper);
                    }
                }
                Ok(())
            })
            .unwrap();

            let expected_seen: Vec<_> = (0..9)
                .map(|j| match j % 3 {
                    0 => (data(j), data(j)),
                    1 => (data(j), data(j + 1)),
                    _ => (None, None),
                })
                .collect();
            assert_eq!(seen, expected_seen, "{label}");
            let (_, entries) = Manifest::try_from_avro_bytes(&rewritten, None).unwrap();
            let bounds: Vec<_> = entries
                .iter()
                .map(|entry| {
                    let data_file = entry.data_file();
                    (
                        data_file.lower_bounds().clone(),
                        data_file.upper_bounds().clone(),
                    )
                })
                .collect();
            let expected: Vec<_> = (0..9)
                .map(|j| {
                    let mut lower = HashMap::from([(POS_COLUMN, Datum::long(0))]);
                    let mut upper = HashMap::from([(POS_COLUMN, Datum::long(j))]);
                    if j % 3 == 0 {
                        lower.insert(PATH_COLUMN, Datum::string(moved(&data_path(j))));
                        upper.insert(PATH_COLUMN, Datum::string(moved(&data_path(j))));
                    }
                    (lower, upper)
                })
                .collect();
            assert_eq!(bounds, expected, "{label}");
            let expected: Vec<_> = avro_records(&bytes)
                .into_iter()
                .zip(0..)
                .map(|(mut record, j)| {
                    let bound = (j % 3 == 0).then(|| moved(&data_path(j)).into_bytes());
                    for bounds in ["lower_bounds", "upper_bounds"] {
                        let path = ["data_file", bounds];
                        set_bound(
                            &mut record,
                            &path,
                            ("key", "value"),
                            PATH_COLUMN,
                            bound.clone(),
                        );
                    }
                    record
                })
                .collect();
            assert_eq!(avro_records(&rewritten), expected, "{label}");
        }
    }
}

/// The fields that the writer of a manifest renamed, each with its new name. Their field ids stay.
const RENAMES: [(&str, &str); 10] = [
    ("status", "entry_status"),
    ("data_file", "file"),
    ("content", "kind"),
    ("file_path", "path"),
    ("referenced_data_file", "deletes_of"),
    ("file_size_in_bytes", "size"),
    ("lower_bounds", "lows"),
    ("upper_bounds", "highs"),
    ("key", "column"),
    ("value", "bound"),
];

/// `bytes` with the fields of [`RENAMES`] renamed.
fn with_renamed_fields(bytes: &[u8]) -> Vec<u8> {
    with_schema(bytes, |schema| rename_fields(schema, &RENAMES))
}

/// `bytes` of [`with_renamed_fields`] with the field names of the spec again.
fn with_spec_names(bytes: &[u8]) -> Vec<u8> {
    let renames: Vec<_> = RENAMES.iter().map(|&(from, to)| (to, from)).collect();
    with_schema(bytes, |schema| rename_fields(schema, &renames))
}

#[tokio::test]
async fn rewrites_manifest_fields_its_writer_renamed_by_their_field_ids() {
    let original = manifest(
        &FileIO::new_with_memory(),
        FormatVersion::V3,
        DataContentType::PositionDeletes,
        Partitioning::Mixed,
        12,
    )
    .await;
    let bytes = with_renamed_fields(&original);
    let rewritten = rewrite_manifest::<ParseError>(&bytes, MANIFEST_PATH, |entry| {
        move_path(entry.file_path_mut());
        if let Some(referenced) = entry.referenced_data_file_mut()? {
            move_path(referenced);
        }
        entry.set_file_size_in_bytes(7)
    })
    .unwrap();

    let expected: Vec<_> = parsed_stats(&original)
        .into_iter()
        .map(|(alive, mut row)| {
            row.2 = moved(&row.2);
            row.3 = Some(7);
            row.5 = row.5.as_deref().map(moved);
            (alive, row)
        })
        .collect();
    assert_eq!(parsed_stats(&with_spec_names(&rewritten)), expected);
    let expected: Vec<_> = avro_records(&bytes)
        .into_iter()
        .map(|mut record| {
            move_path(string_at(&mut record, &["file", "path"]));
            if let Some(Value::String(referenced)) = field_at(&mut record, &["file", "deletes_of"])
            {
                move_path(referenced);
            }
            *long_at(&mut record, &["file", "size"]) = 7;
            record
        })
        .collect();
    assert_eq!(avro_records(&rewritten), expected);
}

#[tokio::test]
async fn rewrites_manifest_bounds_its_writer_renamed_by_their_field_ids() {
    let original = bounds_manifest(&FileIO::new_with_memory(), FormatVersion::V3).await;
    let bytes = with_renamed_fields(&original);
    let rewritten = rewrite_manifest::<ParseError>(&bytes, MANIFEST_PATH, |entry| {
        if let Some(bound) = entry.lower_bound_mut(PATH_COLUMN)? {
            *bound = moved(std::str::from_utf8(bound).unwrap()).into_bytes();
        }
        entry.remove_upper_bound(POS_COLUMN)?;
        Ok(())
    })
    .unwrap();

    let (_, entries) = Manifest::try_from_avro_bytes(&with_spec_names(&rewritten), None).unwrap();
    let bounds: Vec<_> = entries
        .iter()
        .map(|entry| {
            let data_file = entry.data_file();
            (
                data_file.lower_bounds().clone(),
                data_file.upper_bounds().clone(),
            )
        })
        .collect();
    let expected: Vec<_> = (0..9)
        .map(|j| {
            let mut lower = HashMap::from([(POS_COLUMN, Datum::long(0))]);
            let mut upper = HashMap::new();
            if j % 3 < 2 {
                lower.insert(PATH_COLUMN, Datum::string(moved(&data_path(j))));
                upper.insert(PATH_COLUMN, Datum::string(data_path(j + j % 3)));
            }
            (lower, upper)
        })
        .collect();
    assert_eq!(bounds, expected);
    let expected: Vec<_> = avro_records(&bytes)
        .into_iter()
        .zip(0..)
        .map(|(mut record, j)| {
            let entry = ("column", "bound");
            if j % 3 < 2 {
                let bound = Some(moved(&data_path(j)).into_bytes());
                set_bound(&mut record, &["file", "lows"], entry, PATH_COLUMN, bound);
            }
            set_bound(&mut record, &["file", "highs"], entry, POS_COLUMN, None);
            record
        })
        .collect();
    assert_eq!(avro_records(&rewritten), expected);
}

/// The header is copied as the file holds it, so the schema stays as its writer wrote it.
#[tokio::test]
async fn rewrites_manifests_whose_schema_apache_avro_refuses() {
    let original = manifest(
        &FileIO::new_with_memory(),
        FormatVersion::V2,
        DataContentType::Data,
        Partitioning::Mixed,
        9,
    )
    .await;
    let invalid_names = with_schema(&original, |schema| {
        rename_fields(schema, &[("c1_day", "c1.day"), ("c5", "größe")]);
    });
    let expected: Vec<_> = stats(&original)
        .unwrap()
        .into_iter()
        .map(|(alive, mut row)| {
            row.2 = moved(&row.2);
            (alive, row)
        })
        .collect();
    for (bytes, refused) in [
        (
            with_schema(&original, define_named_types_repeatedly),
            "Two named schema defined for same fullname: decimal_10_2.",
        ),
        (invalid_names, "Invalid field name c1.day"),
    ] {
        let Err(error) = Reader::new(bytes.as_slice()) else {
            panic!("apache-avro reads the file");
        };
        assert_eq!(error.to_string(), refused);
        let rewritten = rewrite_manifest::<ParseError>(&bytes, MANIFEST_PATH, |entry| {
            move_path(entry.file_path_mut());
            Ok(())
        })
        .unwrap();

        assert_eq!(
            AvroFile::read(&rewritten).unwrap().header,
            AvroFile::read(&bytes).unwrap().header
        );
        assert_eq!(stats(&rewritten).unwrap(), expected);
        let expected: Vec<_> = blocks(&bytes)
            .concat()
            .into_iter()
            .map(|mut record| {
                move_path(string_at(&mut record, &["data_file", "file_path"]));
                record
            })
            .collect();
        assert_eq!(blocks(&rewritten).concat(), expected);
    }
}

/// The `file_path` field of a delete is found by its field id, else by its name.
#[test]
fn rewrites_the_paths_of_avro_position_delete_files() {
    let without_field_id = DELETE_SCHEMA.replace(r#", "field-id": 2147483546"#, "");
    let renamed = DELETE_SCHEMA.replace(r#""name": "file_path""#, r#""name": "path""#);
    for (schema, path_field) in [
        (DELETE_SCHEMA, "file_path"),
        (without_field_id.as_str(), "file_path"),
        (renamed.as_str(), "path"),
    ] {
        for codec in codecs() {
            let label = format!("{path_field} {codec:?}");
            let bytes = delete_file(schema, path_field, codec);
            let mut seen = Vec::new();
            let rewritten =
                rewrite_avro_position_delete_file::<ParseError>(&bytes, DELETES_PATH, |delete| {
                    seen.push(delete.file_path().to_string());
                    move_path(delete.file_path_mut());
                    Ok(())
                })
                .unwrap();

            assert_eq!(
                seen,
                (0..300).map(|i| data_path(i / 100)).collect::<Vec<_>>(),
                "{label}"
            );
            assert_eq!(
                avro_records(&rewritten),
                deletes(path_field, |path| moved(&path)),
                "{label}"
            );
            let lengths = |bytes| blocks(bytes).iter().map(Vec::len).collect::<Vec<_>>();
            assert_eq!(lengths(&rewritten), lengths(&bytes), "{label}");
            assert_eq!(lengths(&bytes).len(), 11, "{label}");
        }
    }
}

/// A file rewritten without changes keeps its bytes if its blocks are compressed as the
/// rewriters compress them and its records hold no Avro map of more than one entry: apache-avro
/// reads a map into a hash map and can write its entries in another order.
#[tokio::test]
async fn a_rewrite_without_changes_keeps_the_bytes() {
    let file_io = FileIO::new_with_memory();
    let list = manifest_list(&file_io, FormatVersion::V3).await;
    let manifest = manifest(
        &file_io,
        FormatVersion::V2,
        DataContentType::PositionDeletes,
        Partitioning::Mixed,
        200,
    )
    .await;
    let bounds = bounds_manifest(&file_io, FormatVersion::V3).await;
    for codec in codecs() {
        let as_rewritten = |bytes: Vec<u8>| match codec {
            Codec::Deflate(_) => deflated_at_the_default_level(&bytes),
            _ => bytes,
        };
        let list = as_rewritten(reencoded(&list, codec));
        assert_eq!(unchanged_list(&list).unwrap(), list, "{codec:?}");
        let manifest = as_rewritten(reencoded(&manifest, codec));
        assert_eq!(blocks(&manifest).len(), 6, "{codec:?}");
        for manifest in [
            with_schema(&manifest, define_named_types_repeatedly),
            manifest,
            as_rewritten(reencoded(&bounds, codec)),
        ] {
            assert_eq!(
                unchanged_manifest(&manifest).unwrap(),
                manifest,
                "{codec:?}"
            );
        }
        let deletes = as_rewritten(delete_file(DELETE_SCHEMA, "file_path", codec));
        assert_eq!(unchanged_deletes(&deletes).unwrap(), deletes, "{codec:?}");
    }
}

/// iceberg-rust writes deflate at apache-avro's default setting, the highest level. The rewrite
/// compresses each block again at flate2's default level, so the bytes change but the records do
/// not.
#[tokio::test]
async fn a_rewrite_without_changes_keeps_the_records_of_a_file_deflated_at_another_level() {
    let manifest = manifest(
        &FileIO::new_with_memory(),
        FormatVersion::V2,
        DataContentType::PositionDeletes,
        Partitioning::Mixed,
        200,
    )
    .await;
    assert_eq!(
        AvroFile::read(&manifest).unwrap().codec,
        Codec::Deflate(DeflateSettings::default())
    );
    let expected = deflated_at_the_default_level(&manifest);
    assert_ne!(expected, manifest);

    let rewritten = unchanged_manifest(&manifest).unwrap();

    assert_eq!(rewritten, expected);
    assert_eq!(blocks(&rewritten), blocks(&manifest));
}

#[test]
fn keeps_every_block_including_an_empty_one() {
    let bytes = raw_avro_file(
        LIST_SCHEMA,
        "null",
        &[
            (1, list_record(0)),
            (0, Vec::new()),
            (2, [list_record(1), list_record(2)].concat()),
        ],
    );
    assert_eq!(unchanged_list(&bytes).unwrap(), bytes);

    let rewritten = rewrite_manifest_list::<ParseError>(&bytes, LIST_PATH, |entry| {
        move_path(entry.manifest_path_mut());
        Ok(())
    })
    .unwrap();

    let entry = |i| record(&[("manifest_path", format!("s3://copy/b/m{i}.avro").into())]);
    assert_eq!(
        blocks(&rewritten),
        vec![vec![entry(0)], vec![], vec![entry(1), entry(2)]]
    );
}

/// A block whose last record is cut short is refused as the readers refuse it, so that no field
/// of it is written as null.
#[test]
fn refuses_a_block_whose_last_record_is_cut_short() {
    let whole = manifest_ending_in_an_optional_string();
    assert_eq!(unchanged_manifest(&whole).unwrap(), whole);

    for bytes in manifests_cut_short_in_an_optional_string() {
        assert_eq!(
            parts(&unchanged_manifest(&bytes).unwrap_err()),
            (
                ParseErrorKind::Invalid,
                "Manifest (Avro)",
                "a block holds fewer bytes than its records need",
                MANIFEST_PATH
            )
        );
    }
}

#[tokio::test]
async fn refuses_a_block_cut_short_inside_a_union_index() {
    assert_eq!(
        parts(&unchanged_list(&list_cut_short_inside_a_union_index().await).unwrap_err()),
        (
            ParseErrorKind::Invalid,
            "Manifest List",
            "a block holds fewer bytes than its records need",
            LIST_PATH
        )
    );
}

#[test]
fn refuses_a_block_that_holds_fewer_records_than_its_count() {
    let bytes = raw_avro_file(LIST_SCHEMA, "null", &[(3, list_record(0))]);
    let mut paths = Vec::new();

    let error = rewrite_manifest_list(&bytes, LIST_PATH, |entry| {
        paths.push(entry.manifest_path().to_string());
        Ok(())
    })
    .unwrap_err();

    assert_eq!(
        parts(&error),
        (
            ParseErrorKind::Invalid,
            "Manifest List",
            "a block holds fewer bytes than its records need",
            LIST_PATH
        )
    );
    assert_eq!(paths, ["s3://b/m0.avro"]);
}

/// Files that the readers refuse for their header or blocks. Where a file has a schema, its
/// records are one string, the field `field`.
fn refused_files(field: &str) -> Vec<Vec<u8>> {
    let schema = |doc: &str| {
        format!(r#"{{"type": "record", "name": "r", "doc": "{doc}", "fields": [{field}]}}"#)
    };
    let file = |codec, blocks: &[(i64, Vec<u8>)]| raw_avro_file(&schema(""), codec, blocks);
    let whole = file("null", &[(1, list_record(0))]);
    vec![
        b"".to_vec(),
        b"not an avro file".to_vec(),
        b"Obj\x01".to_vec(),
        whole[..whole.len() - 1].to_vec(),
        file("lz4", &[(1, list_record(0))]),
        file("null", &[(1, [list_record(0), list_record(1)].concat())]),
        file("null", &[(1 << 40, list_record(0))]),
        file("deflate", &[(1, deflate_bomb())]),
        raw_avro_file(
            &schema(&"x".repeat(MAX_SCHEMA_BYTES)),
            "null",
            &[(1, list_record(0))],
        ),
    ]
}

/// The rewriters refuse the files the readers refuse, with the same errors. Position delete files
/// follow the same rules for the header and the blocks.
#[tokio::test]
async fn refuses_the_files_the_readers_refuse() {
    // Of the same length, so that the reasons that name the size of the schema match.
    let lists = refused_files(r#"{"name": "manifest_path", "type": "string"}"#);
    let deletes = refused_files(r#"{"name": "file_path",     "type": "string"}"#);
    let mut kinds = Vec::new();
    for (list, deletes) in lists.iter().zip(&deletes) {
        let read = refusal(list_entries(list));
        assert_eq!(parts(&unchanged_list(list).unwrap_err()), parts(&read));
        assert_eq!(
            parts(&unchanged_deletes(deletes).unwrap_err()),
            (
                read.kind,
                "Position Delete File (Avro)",
                &*read.reason,
                DELETES_PATH
            )
        );
        kinds.push(read.kind);
    }
    let (invalid, too_large) = (ParseErrorKind::Invalid, ParseErrorKind::TooLarge);
    assert_eq!(kinds, [[invalid; 7].as_slice(), &[too_large; 2]].concat());

    let lists = [
        avro_file(
            r#"{"type": "record", "name": "manifest_file", "fields": [
                {"name": "manifest_length", "type": "long", "field-id": 501}
            ]}"#,
            &[&[("manifest_length", Value::Long(1))]],
        ),
        avro_file(
            r#"{"type": "record", "name": "manifest_file", "fields": [
                {"name": "manifest_path", "type": ["null", "string"], "field-id": 500}
            ]}"#,
            &[&[("manifest_path", Value::Union(0, Box::new(Value::Null)))]],
        ),
        avro_file(r#""string""#, &[]),
    ];
    for bytes in &lists {
        let list = refusal(list_entries(bytes));
        assert_eq!(parts(&unchanged_list(bytes).unwrap_err()), parts(&list));
    }

    let nullable_path = r#"{"name": "file_path", "type": ["null", "string"], "field-id": 100}"#;
    let manifests = [
        manifest_list(&FileIO::new_with_memory(), FormatVersion::V2).await,
        avro_file(
            &entry_schema("", r#"{"name": "record_count", "type": "long"}"#, "RECORD"),
            &[],
        ),
        avro_file(
            &entry_schema("", PATH_FIELD, r#"["null", RECORD]"#),
            &[&entry(None, Value::Union(0, Box::new(Value::Null)))],
        ),
        avro_file(
            &entry_schema("", nullable_path, "RECORD"),
            &[&entry(
                None,
                record(&[("file_path", Value::Union(0, Box::new(Value::Null)))]),
            )],
        ),
        raw_avro_file(
            &entry_schema("", PATH_FIELD, "RECORD"),
            "deflate",
            &[(1, deflate_bomb())],
        ),
        with_blocks(&manifest_with_refused_schema(Codec::Null).await, |blocks| {
            let (_, block) = &mut blocks[0];
            block.extend(block.clone());
        }),
    ];
    for bytes in &manifests {
        let manifest = refusal(visited(bytes));
        assert_eq!(
            parts(&unchanged_manifest(bytes).unwrap_err()),
            parts(&manifest)
        );
    }

    let delete_schema = |field: &str| {
        format!(
            r#"{{"type": "record", "name": "delete", "fields": [{field},
                {{"name": "pos", "type": "long", "field-id": 2147483545}}]}}"#
        )
    };
    let missing = avro_file(&delete_schema(r#"{"name": "path", "type": "string"}"#), &[]);
    let null = avro_file(
        &delete_schema(r#"{"name": "file_path", "type": ["null", "string"]}"#),
        &[&[
            ("file_path", Value::Union(0, Box::new(Value::Null))),
            ("pos", Value::Long(0)),
        ]],
    );
    let delete_error = |reason| (invalid, "Position Delete File (Avro)", reason, DELETES_PATH);
    assert_eq!(
        parts(&unchanged_deletes(&missing).unwrap_err()),
        delete_error("missing field `file_path`")
    );
    assert_eq!(
        parts(&unchanged_deletes(&null).unwrap_err()),
        delete_error("field `file_path` is not a string: Some(Null)")
    );
}

#[test]
fn a_missing_or_null_content_is_data_and_an_undefined_one_is_none() {
    let without_content = avro_file(
        &entry_schema("", PATH_FIELD, "RECORD"),
        &[&entry(
            None,
            record(&[("file_path", "s3://b/a.parquet".into())]),
        )],
    );
    let content_field = r#"{"name": "content", "type": ["null", "int"], "field-id": 134}"#;
    let entries: Vec<_> = [None, Some(0), Some(1), Some(2), Some(9)]
        .into_iter()
        .map(|content| {
            let content = content.map_or(Value::Union(0, Box::new(Value::Null)), |content| {
                some(Value::Int(content))
            });
            entry(
                None,
                record(&[
                    ("file_path", "s3://b/a.parquet".into()),
                    ("content", content),
                ]),
            )
        })
        .collect();
    let with_content = avro_file(
        &entry_schema("", &format!("{PATH_FIELD}, {content_field}"), "RECORD"),
        &entries.iter().map(Vec::as_slice).collect::<Vec<_>>(),
    );

    let contents = |bytes: &[u8]| {
        let mut contents = Vec::new();
        rewrite_manifest::<ParseError>(bytes, MANIFEST_PATH, |entry| {
            contents.push(entry.content());
            Ok(())
        })
        .unwrap();
        contents
    };
    assert_eq!(contents(&without_content), [Some(DataContentType::Data)]);
    assert_eq!(
        contents(&with_content),
        [
            Some(DataContentType::Data),
            Some(DataContentType::Data),
            Some(DataContentType::PositionDeletes),
            Some(DataContentType::EqualityDeletes),
            None,
        ]
    );
}

#[test]
fn a_value_the_entry_does_not_hold_or_cannot_hold_is_not_set() {
    let list = raw_avro_file(LIST_SCHEMA, "null", &[(1, list_record(0))]);
    let error = rewrite_manifest_list(&list, LIST_PATH, |entry| {
        assert_eq!(entry.manifest_length(), None);
        entry.set_manifest_length(1)
    })
    .unwrap_err();
    assert_eq!(
        parts(&error),
        (
            ParseErrorKind::Invalid,
            "Manifest List",
            "field `manifest_length` holds no integer to change",
            LIST_PATH
        )
    );

    let list = avro_file(
        r#"{"type": "record", "name": "manifest_file", "fields": [
            {"name": "manifest_path", "type": "string", "field-id": 500},
            {"name": "manifest_length", "type": "int", "field-id": 501}
        ]}"#,
        &[&[
            ("manifest_path", "s3://b/m0.avro".into()),
            ("manifest_length", Value::Int(7)),
        ]],
    );
    let error = rewrite_manifest_list(&list, LIST_PATH, |entry| entry.set_manifest_length(1 << 31))
        .unwrap_err();
    assert_eq!(
        parts(&error),
        (
            ParseErrorKind::Invalid,
            "Manifest List",
            "field `manifest_length` is an int, which cannot hold 2147483648",
            LIST_PATH
        )
    );
    let resized = rewrite_manifest_list::<ParseError>(&list, LIST_PATH, |entry| {
        assert_eq!(entry.manifest_length(), Some(7));
        entry.set_manifest_length(i32::MAX.into())
    })
    .unwrap();
    assert_eq!(
        blocks(&resized),
        vec![vec![record(&[
            ("manifest_path", "s3://b/m0.avro".into()),
            ("manifest_length", Value::Int(i32::MAX)),
        ])]]
    );

    let size_field = r#"{"name": "file_size_in_bytes", "type": "int", "field-id": 104}"#;
    let bytes = avro_file(
        &entry_schema("", &format!("{PATH_FIELD}, {size_field}"), "RECORD"),
        &[&entry(
            None,
            record(&[
                ("file_path", "s3://b/0.parquet".into()),
                ("file_size_in_bytes", Value::Int(7)),
            ]),
        )],
    );
    let rewritten = |edit: Edit| rewrite_manifest(&bytes, MANIFEST_PATH, edit);

    let error = rewritten(|entry| entry.set_file_size_in_bytes(1 << 31)).unwrap_err();
    assert_eq!(
        parts(&error),
        (
            ParseErrorKind::Invalid,
            "Manifest (Avro)",
            "field `data_file.file_size_in_bytes` is an int, which cannot hold 2147483648",
            MANIFEST_PATH
        )
    );
    let resized = rewritten(|entry| {
        assert_eq!(entry.file_size_in_bytes(), Some(7));
        assert_eq!(entry.referenced_data_file_mut()?, None);
        assert_eq!(entry.lower_bound_mut(1)?, None);
        assert_eq!(entry.upper_bound_mut(1)?, None);
        assert_eq!(entry.remove_lower_bound(1)?, None);
        assert_eq!(entry.remove_upper_bound(1)?, None);
        entry.set_file_size_in_bytes(i32::MAX.into())
    })
    .unwrap();
    let data_file = record(&[
        ("file_path", "s3://b/0.parquet".into()),
        ("file_size_in_bytes", Value::Int(i32::MAX)),
    ]);
    assert_eq!(
        blocks(&resized),
        vec![vec![record(&entry(None, data_file))]]
    );
}

type Edit = fn(&mut ManifestEntryMut<'_>) -> Result<(), ParseError>;

/// The bound accessors fail on bounds in another form than Iceberg's, so that no bound keeps a
/// path that an edit could not see. A rewrite keeps such bounds as the file holds them, also after
/// an accessor failed, and the readers still read the file.
#[test]
fn bound_accessors_fail_on_bounds_in_another_form_and_a_rewrite_keeps_them() {
    let bounds = r#"
        {"name": "lower_bounds", "type": {"type": "map", "values": "bytes"}, "field-id": 125},
        {"name": "upper_bounds", "type": {"type": "array", "items": {
            "type": "record", "name": "k129_v130", "fields": [
                {"name": "key", "type": "int", "field-id": 129},
                {"name": "value", "type": ["null", "bytes"], "field-id": 130}
            ]
        }}, "field-id": 128}"#;
    let path_bound = |value| record(&[("key", Value::Int(PATH_COLUMN)), ("value", value)]);
    let bytes = avro_file(
        &entry_schema("", &format!("{PATH_FIELD}, {bounds}"), "RECORD"),
        &[&entry(
            None,
            record(&[
                ("file_path", "s3://b/0.parquet".into()),
                (
                    "lower_bounds",
                    Value::Map(HashMap::from([(
                        PATH_COLUMN.to_string(),
                        Value::Bytes(data_path(0).into_bytes()),
                    )])),
                ),
                (
                    "upper_bounds",
                    Value::Array(vec![path_bound(Value::Union(0, Box::new(Value::Null)))]),
                ),
            ]),
        )],
    );
    assert_eq!(
        visited(&bytes).unwrap(),
        vec![(
            true,
            DataContentType::Data,
            "s3://b/0.parquet".to_string(),
            None
        )]
    );
    assert_eq!(unchanged_manifest(&bytes).unwrap(), bytes);

    let refused = |edit: Edit| rewrite_manifest(&bytes, MANIFEST_PATH, edit).unwrap_err();
    let error = |reason| {
        (
            ParseErrorKind::Invalid,
            "Manifest (Avro)",
            reason,
            MANIFEST_PATH,
        )
    };
    let unknown =
        "field `data_file.lower_bounds` is not an array of records with a key and a value";
    let not_bytes =
        "field `data_file.upper_bounds` holds a bound of column 2147483546 that is not bytes";
    for (refused, reason) in [
        (
            refused(|entry| entry.lower_bound(PATH_COLUMN).map(drop)),
            unknown,
        ),
        (
            refused(|entry| entry.lower_bound_mut(PATH_COLUMN).map(drop)),
            unknown,
        ),
        (
            refused(|entry| entry.remove_lower_bound(PATH_COLUMN).map(drop)),
            unknown,
        ),
        (
            refused(|entry| entry.upper_bound(PATH_COLUMN).map(drop)),
            not_bytes,
        ),
        (
            refused(|entry| entry.upper_bound_mut(PATH_COLUMN).map(drop)),
            not_bytes,
        ),
        (
            refused(|entry| entry.remove_upper_bound(PATH_COLUMN).map(drop)),
            not_bytes,
        ),
    ] {
        assert_eq!(parts(&refused), error(reason));
    }

    let kept = rewrite_manifest::<ParseError>(&bytes, MANIFEST_PATH, |entry| {
        let refused = entry.remove_upper_bound(PATH_COLUMN).unwrap_err();
        assert_eq!(parts(&refused), error(not_bytes));
        assert_eq!(entry.upper_bound(POS_COLUMN).unwrap(), None);
        Ok(())
    })
    .unwrap();
    assert_eq!(kept, bytes);
}

/// The bound accessors fail on a map of bounds that holds two bounds of the column, as a reader
/// may read the one that an edit did not change, or an entry that is not a record with an integer
/// key, also after the bound of the column. The readers still read the file and a rewrite without
/// changes keeps it.
#[test]
fn bound_accessors_fail_on_two_bounds_of_the_column_or_an_entry_without_an_integer_key() {
    let items = |key_type: &str| {
        format!(
            r#"{{"type": "record", "name": "k126_v127", "fields": [
                {{"name": "key", "type": {key_type}, "field-id": 126}},
                {{"name": "value", "type": "bytes", "field-id": 127}}
            ]}}"#
        )
    };
    let bound = |key: Value, path: &str| {
        record(&[
            ("key", key),
            ("value", Value::Bytes(path.as_bytes().to_vec())),
        ])
    };
    let path_bound = |j| bound(Value::Int(PATH_COLUMN), &data_path(j));
    let null = || Value::Union(0, Box::new(Value::Null));
    let cases = [
        (
            items(r#""int""#),
            vec![path_bound(0), path_bound(1)],
            "holds more than one bound of column 2147483546",
        ),
        (
            items(r#"["null", "int"]"#),
            vec![
                bound(some(Value::Int(PATH_COLUMN)), &data_path(0)),
                bound(null(), &data_path(1)),
            ],
            "holds a key that is not an integer: Some(Null)",
        ),
        (
            format!(r#"["null", {}]"#, items(r#""int""#)),
            vec![some(path_bound(0)), null()],
            "holds an entry that is not a record: Union(0, Null)",
        ),
    ];

    for (items, bounds, reason) in cases {
        let lower_bounds = format!(
            r#"{{"name": "lower_bounds", "type": {{"type": "array", "items": {items}}},
                "field-id": 125}}"#
        );
        let bytes = avro_file(
            &entry_schema("", &format!("{PATH_FIELD}, {lower_bounds}"), "RECORD"),
            &[&entry(
                None,
                record(&[
                    ("file_path", "s3://b/0.parquet".into()),
                    ("lower_bounds", Value::Array(bounds)),
                ]),
            )],
        );
        assert_eq!(
            visited(&bytes).unwrap(),
            vec![(
                true,
                DataContentType::Data,
                "s3://b/0.parquet".to_string(),
                None
            )],
            "{reason}"
        );
        assert_eq!(unchanged_manifest(&bytes).unwrap(), bytes, "{reason}");
        let reason = format!("field `data_file.lower_bounds` {reason}");
        let edits: [Edit; 3] = [
            |entry| entry.lower_bound(PATH_COLUMN).map(drop),
            |entry| entry.lower_bound_mut(PATH_COLUMN).map(drop),
            |entry| entry.remove_lower_bound(PATH_COLUMN).map(drop),
        ];
        for edit in edits {
            let error = rewrite_manifest(&bytes, MANIFEST_PATH, edit).unwrap_err();
            assert_eq!(
                parts(&error),
                (
                    ParseErrorKind::Invalid,
                    "Manifest (Avro)",
                    reason.as_str(),
                    MANIFEST_PATH
                )
            );
        }
    }
}

/// A field named `file_path` with the field id of the lower bounds is the path of the entry's
/// file, and the entry holds no lower bounds.
#[test]
fn a_field_named_file_path_with_the_id_of_the_lower_bounds_is_the_path() {
    let path_field = r#"{"name": "file_path", "type": "string", "field-id": 125}"#;
    let bytes = avro_file(
        &entry_schema("", path_field, "RECORD"),
        &[&entry(
            None,
            record(&[("file_path", "s3://b/0.parquet".into())]),
        )],
    );

    assert_eq!(
        visited(&bytes).unwrap(),
        vec![(
            true,
            DataContentType::Data,
            "s3://b/0.parquet".to_string(),
            None
        )]
    );
    let rewritten = rewrite_manifest::<ParseError>(&bytes, MANIFEST_PATH, |entry| {
        assert_eq!(entry.file_path(), "s3://b/0.parquet");
        assert_eq!(entry.lower_bound(PATH_COLUMN)?, None);
        move_path(entry.file_path_mut());
        Ok(())
    })
    .unwrap();
    let data_file = record(&[("file_path", "s3://copy/b/0.parquet".into())]);
    assert_eq!(
        blocks(&rewritten),
        vec![vec![record(&entry(None, data_file))]]
    );
}

/// A null map of bounds holds no bound, and a rewrite keeps it.
#[test]
fn a_null_map_of_bounds_holds_no_bound() {
    let bounds = r#"
        {"name": "lower_bounds", "type": ["null", {"type": "array", "items": {
            "type": "record", "name": "k126_v127", "fields": [
                {"name": "key", "type": "int", "field-id": 126},
                {"name": "value", "type": "bytes", "field-id": 127}
            ]
        }}], "field-id": 125},
        {"name": "upper_bounds", "type": ["null", {"type": "array", "items": {
            "type": "record", "name": "k129_v130", "fields": [
                {"name": "key", "type": "int", "field-id": 129},
                {"name": "value", "type": "bytes", "field-id": 130}
            ]
        }}], "field-id": 128}"#;
    let null = || Value::Union(0, Box::new(Value::Null));
    let bytes = avro_file(
        &entry_schema("", &format!("{PATH_FIELD}, {bounds}"), "RECORD"),
        &[&entry(
            None,
            record(&[
                ("file_path", "s3://b/0.parquet".into()),
                ("lower_bounds", null()),
                ("upper_bounds", null()),
            ]),
        )],
    );

    assert_eq!(
        visited(&bytes).unwrap(),
        vec![(
            true,
            DataContentType::Data,
            "s3://b/0.parquet".to_string(),
            None
        )]
    );
    let rewritten = rewrite_manifest::<ParseError>(&bytes, MANIFEST_PATH, |entry| {
        assert_eq!(entry.lower_bound(PATH_COLUMN)?, None);
        assert_eq!(entry.upper_bound(PATH_COLUMN)?, None);
        assert_eq!(entry.lower_bound_mut(PATH_COLUMN)?, None);
        assert_eq!(entry.upper_bound_mut(PATH_COLUMN)?, None);
        assert_eq!(entry.remove_lower_bound(PATH_COLUMN)?, None);
        assert_eq!(entry.remove_upper_bound(PATH_COLUMN)?, None);
        Ok(())
    })
    .unwrap();
    assert_eq!(rewritten, bytes);
}

/// The accessors of the referenced data file fail on a value that is neither null nor a string,
/// as a reader that promotes Avro bytes to string reads it as the path. The readers of this crate
/// read such an entry without a referenced data file, and a rewrite without changes keeps the
/// file.
#[test]
fn referenced_data_file_accessors_fail_on_a_value_that_is_not_a_string() {
    let referenced =
        r#"{"name": "referenced_data_file", "type": ["null", "bytes"], "field-id": 143}"#;
    let bytes = avro_file(
        &entry_schema("", &format!("{PATH_FIELD}, {referenced}"), "RECORD"),
        &[&entry(
            None,
            record(&[
                ("file_path", "s3://b/0.parquet".into()),
                (
                    "referenced_data_file",
                    some(Value::Bytes(b"s3://b/d".to_vec())),
                ),
            ]),
        )],
    );

    assert_eq!(
        visited(&bytes).unwrap(),
        vec![(
            true,
            DataContentType::Data,
            "s3://b/0.parquet".to_string(),
            None
        )]
    );
    assert_eq!(unchanged_manifest(&bytes).unwrap(), bytes);
    let edits: [Edit; 2] = [
        |entry| entry.referenced_data_file().map(drop),
        |entry| entry.referenced_data_file_mut().map(drop),
    ];
    for edit in edits {
        let error = rewrite_manifest(&bytes, MANIFEST_PATH, edit).unwrap_err();
        assert_eq!(
            parts(&error),
            (
                ParseErrorKind::Invalid,
                "Manifest (Avro)",
                "field `data_file.referenced_data_file` is not a string: \
                 Bytes([115, 51, 58, 47, 47, 98, 47, 100])",
                MANIFEST_PATH
            )
        );
    }
}

#[derive(Debug, PartialEq)]
enum EditError {
    Parse(String),
    Stop(usize),
}

impl From<ParseError> for EditError {
    fn from(error: ParseError) -> Self {
        Self::Parse(error.reason)
    }
}

#[tokio::test]
async fn the_error_of_an_edit_ends_the_rewrite() {
    let bytes = manifest_list(&FileIO::new_with_memory(), FormatVersion::V2).await;
    let mut edits = 0;
    let result = rewrite_manifest_list(&bytes, LIST_PATH, |_| {
        edits += 1;
        Err(EditError::Stop(edits))
    });

    assert_eq!(result, Err(EditError::Stop(1)));
    assert_eq!(edits, 1);
    assert_eq!(
        rewrite_manifest_list(b"", LIST_PATH, |_| Ok(())),
        Err(EditError::Parse(
            "the file is not an Avro object container file".to_string()
        ))
    );
}

/// A rewritten block is refused where a reader would refuse it: past the limit if it is
/// compressed. A block of the null codec is read at any size.
#[test]
fn a_rewritten_block_past_the_limit_is_too_large() {
    // Records of 4,096 bytes each fill a block to the limit: a path of 4,094 bytes after its
    // length.
    let record = sized(&[b'a'; 4094]);
    let records = MAX_BLOCK_BYTES / record.len();
    assert_eq!(records * record.len(), MAX_BLOCK_BYTES);
    let block = record.repeat(records);
    let count = records.try_into().unwrap();
    // The file of `block`, compressed with `codec`, rewritten with its first path one byte longer.
    let longer = |codec: &str, block: Vec<u8>| {
        let bytes = raw_avro_file(LIST_SCHEMA, codec, &[(count, block)]);
        assert_eq!(unchanged_list(&bytes).unwrap(), bytes);
        let mut first = true;
        rewrite_manifest_list::<ParseError>(&bytes, LIST_PATH, |entry| {
            if std::mem::take(&mut first) {
                entry.manifest_path_mut().push('a');
            }
            Ok(())
        })
    };

    let error = longer("zstandard", zstd::encode_all(&block[..], 0).unwrap()).unwrap_err();
    let reason = format!(
        "a rewritten block decompresses to {} bytes, more than {MAX_BLOCK_BYTES}",
        MAX_BLOCK_BYTES + 1
    );
    assert_eq!(
        parts(&error),
        (
            ParseErrorKind::TooLarge,
            "Manifest List",
            reason.as_str(),
            LIST_PATH
        )
    );

    let entries = list_entries(&longer("null", block).unwrap()).unwrap();
    assert_eq!(entries.len(), records);
    assert_eq!(entries[0].manifest_path, format!("{}a", "a".repeat(4094)));
}

/// The fields of a data file as Java writes them for a table partitioned by a uuid, a timestamp
/// in nanoseconds, a time, a date, and a decimal and its truncation. The uuid is a fixed of 16
/// bytes, and the decimal type is defined once and then referenced by its name.
const JAVA_DATA_FILE_FIELDS: &str = r#"
    {"name": "content", "type": "int", "field-id": 134},
    {"name": "file_path", "type": "string", "field-id": 100},
    {"name": "file_format", "type": "string", "field-id": 101},
    {"name": "partition", "type": {"type": "record", "name": "r102", "fields": [
        {"name": "id", "type": ["null", {
            "type": "fixed", "name": "uuid_fixed", "size": 16, "logicalType": "uuid"
        }], "field-id": 1000},
        {"name": "ts", "type": ["null", {
            "type": "long", "logicalType": "timestamp-nanos", "adjust-to-utc": false
        }], "field-id": 1001},
        {"name": "t", "type": ["null", {"type": "long", "logicalType": "time-micros"}],
            "field-id": 1002},
        {"name": "d", "type": ["null", {"type": "int", "logicalType": "date"}], "field-id": 1003},
        {"name": "amount", "type": ["null", {
            "type": "fixed", "name": "decimal_10_2", "size": 5, "logicalType": "decimal",
            "precision": 10, "scale": 2
        }], "field-id": 1004},
        {"name": "amount_trunc", "type": ["null", "decimal_10_2"], "field-id": 1005}
    ]}, "field-id": 102},
    {"name": "record_count", "type": "long", "field-id": 103},
    {"name": "file_size_in_bytes", "type": "long", "field-id": 104}"#;

fn some(value: Value) -> Value {
    Value::Union(1, Box::new(value))
}

/// The bytes of the uuid in the partition of entry `j` of [`java_manifest`].
fn uuid_bytes(j: u8) -> [u8; 16] {
    std::array::from_fn(|i| u8::try_from(i).unwrap() * 16 + j)
}

/// A manifest of three entries with [`JAVA_DATA_FILE_FIELDS`].
fn java_manifest() -> Vec<u8> {
    let entries: Vec<_> = (0..3_u8)
        .map(|j| {
            let partition = record(&[
                ("id", some(Value::Fixed(16, uuid_bytes(j).to_vec()))),
                (
                    "ts",
                    some(Value::TimestampNanos(
                        1_790_000_000_000_000_000 + i64::from(j),
                    )),
                ),
                ("t", some(Value::TimeMicros(3_600_000_000 + i64::from(j)))),
                ("d", some(Value::Date(20_000 + i32::from(j)))),
                (
                    "amount",
                    some(Value::Decimal(Decimal::from(vec![0, 0, 0, 48, 57 + j]))),
                ),
                (
                    "amount_trunc",
                    some(Value::Decimal(Decimal::from(vec![0, 0, 0, 48, 50]))),
                ),
            ]);
            entry(
                None,
                record(&[
                    ("content", Value::Int(0)),
                    ("file_path", data_path(j.into()).into()),
                    ("file_format", "PARQUET".into()),
                    ("partition", partition),
                    ("record_count", Value::Long(100)),
                    ("file_size_in_bytes", Value::Long(1000)),
                ]),
            )
        })
        .collect();
    let entries: Vec<_> = entries.iter().map(Vec::as_slice).collect();
    avro_file(&entry_schema("", JAVA_DATA_FILE_FIELDS, "RECORD"), &entries)
}

#[test]
fn rewrites_a_manifest_with_the_partition_types_java_writes() {
    let original = java_manifest();
    let mut first = avro_records(&original).swap_remove(0);
    assert_eq!(
        field_at(&mut first, &["data_file", "partition"]).cloned(),
        Some(record(&[
            ("id", some(Value::Uuid(Uuid::from_bytes(uuid_bytes(0))))),
            ("ts", some(Value::TimestampNanos(1_790_000_000_000_000_000))),
            ("t", some(Value::TimeMicros(3_600_000_000))),
            ("d", some(Value::Date(20_000))),
            (
                "amount",
                some(Value::Decimal(Decimal::from(vec![0, 0, 0, 48, 57])))
            ),
            (
                "amount_trunc",
                some(Value::Decimal(Decimal::from(vec![0, 0, 0, 48, 50])))
            ),
        ]))
    );
    assert_eq!(unchanged_manifest(&original).unwrap(), original);

    for codec in codecs() {
        let bytes = reencoded(&original, codec);
        let rewritten = rewrite_manifest::<ParseError>(&bytes, MANIFEST_PATH, |entry| {
            move_path(entry.file_path_mut());
            Ok(())
        })
        .unwrap();

        let expected: Vec<_> = stats(&bytes)
            .unwrap()
            .into_iter()
            .map(|(alive, mut row)| {
                row.2 = moved(&row.2);
                (alive, row)
            })
            .collect();
        assert_eq!(stats(&rewritten).unwrap(), expected, "{codec:?}");
        let expected: Vec<_> = avro_records(&bytes)
            .into_iter()
            .map(|mut record| {
                move_path(string_at(&mut record, &["data_file", "file_path"]));
                record
            })
            .collect();
        assert_eq!(avro_records(&rewritten), expected, "{codec:?}");
        assert_eq!(
            avro_records(&unchanged_manifest(&bytes).unwrap()),
            avro_records(&bytes),
            "{codec:?}"
        );
    }
}
