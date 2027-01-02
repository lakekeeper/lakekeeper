//! The rewriters, checked with the readers and apache-avro on the readers' fixtures.

use std::{
    collections::HashMap,
    io::{Read, Write},
};

use apache_avro::{Codec, Decimal, Reader, Schema as AvroSchema, Writer};
use iceberg::{
    io::FileIO,
    metadata_columns::{RESERVED_FIELD_ID_DELETE_FILE_PATH, RESERVED_FIELD_ID_DELETE_FILE_POS},
    spec::{DataFileBuilder, DataFileFormat, Datum, FormatVersion, ManifestWriterBuilder, Struct},
};

use super::*;
use crate::{
    avro_file::{MAX_BLOCK_BYTES, MAX_SCHEMA_BYTES},
    error::{ParseErrorKind, ReadError},
    manifest_decode::tests::{
        LIST_PATH, LIST_SCHEMA, MANIFEST_PATH, PATH_FIELD, Partitioning, avro_file, codecs,
        define_named_types_repeatedly, deflate_bomb, entry, entry_schema,
        list_cut_short_inside_a_union_index, list_entries, list_of, list_record, manifest,
        manifest_kinds, manifest_list, manifest_with_refused_schema,
        manifests_cut_short_in_an_optional_string, partition_spec, raw_avro_file, record,
        reencoded, rename_fields, sized, stats, table_schema, visited, with_blocks, with_schema,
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
/// bounds of the first of every three files name one data file, which is also its referenced data
/// file. Those of the second name a range of two data files, and the third file has none.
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
            .referenced_data_file((j % 3 == 0).then(|| data_path(j)))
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
                entry.set_manifest_length(
                    u64::try_from(entry.manifest_length().unwrap()).unwrap() + 100,
                )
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
                    entry.set_file_size_in_bytes(
                        u64::try_from(entry.file_size_in_bytes().unwrap()).unwrap() + 1,
                    )
                })
                .unwrap();

                let read: Vec<_> = stats(&bytes)
                    .unwrap()
                    .into_iter()
                    .map(|(_, row)| (row.0, Some(row.1), row.2, row.5, row.3))
                    .collect();
                assert_eq!(seen, read, "{label}");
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
            }
        }
    }
}

/// The bound getters read the bounds as iceberg-rust writes them.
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

#[tokio::test]
async fn rewrites_manifest_fields_its_writer_renamed_by_their_field_ids() {
    let renames = [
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
    let original = bounds_manifest(&FileIO::new_with_memory(), FormatVersion::V3).await;
    let bytes = with_schema(&original, |schema| rename_fields(schema, &renames));
    let rewritten = rewrite_manifest::<ParseError>(&bytes, MANIFEST_PATH, |entry| {
        move_path(entry.file_path_mut());
        if let Some(referenced) = entry.referenced_data_file_mut()? {
            move_path(referenced);
        }
        entry.set_file_size_in_bytes(7)?;
        if let Some(bound) = entry.lower_bound_mut(PATH_COLUMN)? {
            *bound = moved(std::str::from_utf8(bound).unwrap()).into_bytes();
        }
        entry.remove_upper_bound(POS_COLUMN)?;
        Ok(())
    })
    .unwrap();

    let expected: Vec<_> = avro_records(&bytes)
        .into_iter()
        .zip(0..)
        .map(|(mut record, j)| {
            move_path(string_at(&mut record, &["file", "path"]));
            if j % 3 == 0 {
                move_path(string_at(&mut record, &["file", "deletes_of"]));
            }
            *long_at(&mut record, &["file", "size"]) = 7;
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
        }
    }
}

/// A file rewritten without changes keeps its bytes if its blocks are compressed as the
/// rewriters compress them and its records hold no Avro map of more than one entry: apache-avro
/// reads a map into a hash map and can write its entries in another order. Every block is kept,
/// also one of no records, and the header is copied as the file holds it, also where apache-avro
/// refuses its schema.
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
    let java = java_manifest();
    for codec in codecs() {
        let as_rewritten = |bytes: Vec<u8>| match codec {
            Codec::Deflate(_) => deflated_at_the_default_level(&bytes),
            _ => bytes,
        };
        let list = as_rewritten(reencoded(&list, codec));
        assert_eq!(unchanged_list(&list).unwrap(), list, "{codec:?}");
        let manifest = as_rewritten(reencoded(&manifest, codec));
        let refused = [
            (
                with_schema(&manifest, define_named_types_repeatedly),
                "Two named schema defined for same fullname: decimal_10_2.",
            ),
            (
                with_schema(&manifest, |schema| {
                    rename_fields(schema, &[("c1_day", "c1.day"), ("c5", "größe")]);
                }),
                "Invalid field name c1.day",
            ),
        ];
        for (bytes, reason) in &refused {
            let Err(error) = Reader::new(bytes.as_slice()) else {
                panic!("apache-avro reads the schema");
            };
            assert_eq!(error.to_string(), *reason, "{codec:?}");
        }
        let [(named_twice, _), (invalid_names, _)] = refused;
        for manifest in [
            named_twice,
            invalid_names,
            manifest,
            as_rewritten(reencoded(&bounds, codec)),
            as_rewritten(reencoded(&java, codec)),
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

    let with_an_empty_block = raw_avro_file(
        LIST_SCHEMA,
        "null",
        &[
            (1, list_record(0)),
            (0, Vec::new()),
            (2, [list_record(1), list_record(2)].concat()),
        ],
    );
    assert_eq!(
        unchanged_list(&with_an_empty_block).unwrap(),
        with_an_empty_block
    );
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
        file("null", &[(3, list_record(0))]),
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
    assert_eq!(kinds, [[invalid; 8].as_slice(), &[too_large; 2]].concat());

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
        list_cut_short_inside_a_union_index().await,
    ];
    for bytes in &lists {
        let list = refusal(list_entries(bytes));
        assert_eq!(parts(&unchanged_list(bytes).unwrap_err()), parts(&list));
    }

    let nullable_path = r#"{"name": "file_path", "type": ["null", "string"], "field-id": 100}"#;
    let [cut_before_a_path, cut_inside_a_path] = manifests_cut_short_in_an_optional_string();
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
        cut_before_a_path,
        cut_inside_a_path,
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
fn a_list_whose_entries_take_too_much_memory_is_too_large() {
    let bytes = list_of(1, 1_823_611, 0);
    assert_eq!(
        parts(&unchanged_list(&bytes).unwrap_err()),
        (
            ParseErrorKind::TooLarge,
            "Manifest List",
            "the entries of the manifest list take more than 335544320 bytes of memory",
            LIST_PATH
        )
    );
}

#[test]
fn a_null_content_is_data_and_an_undefined_one_is_none() {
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
    let bytes = avro_file(
        &entry_schema("", &format!("{PATH_FIELD}, {content_field}"), "RECORD"),
        &entries.iter().map(Vec::as_slice).collect::<Vec<_>>(),
    );

    let mut contents = Vec::new();
    rewrite_manifest::<ParseError>(&bytes, MANIFEST_PATH, |entry| {
        contents.push(entry.content());
        Ok(())
    })
    .unwrap();

    assert_eq!(
        contents,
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
    let error = |target_type, reason, path| (ParseErrorKind::Invalid, target_type, reason, path);
    let list = raw_avro_file(LIST_SCHEMA, "null", &[(1, list_record(0))]);
    let missing = rewrite_manifest_list(&list, LIST_PATH, |entry| {
        assert_eq!(entry.manifest_length(), None);
        entry.set_manifest_length(1)
    });
    assert_eq!(
        parts(&missing.unwrap_err()),
        error(
            "Manifest List",
            "field `manifest_length` holds no integer to change",
            LIST_PATH
        )
    );

    let list_with_length = |length_type: &str, length: Value| {
        let schema = format!(
            r#"{{"type": "record", "name": "manifest_file", "fields": [
                {{"name": "manifest_path", "type": "string", "field-id": 500}},
                {{"name": "manifest_length", "type": "{length_type}", "field-id": 501}}
            ]}}"#
        );
        avro_file(
            &schema,
            &[&[
                ("manifest_path", "s3://b/m0.avro".into()),
                ("manifest_length", length),
            ]],
        )
    };
    let list = list_with_length("int", Value::Int(7));
    let too_large =
        rewrite_manifest_list(&list, LIST_PATH, |entry| entry.set_manifest_length(1 << 31));
    assert_eq!(
        parts(&too_large.unwrap_err()),
        error(
            "Manifest List",
            "field `manifest_length` is an int, which cannot hold 2147483648",
            LIST_PATH
        )
    );
    let resized = rewrite_manifest_list::<ParseError>(&list, LIST_PATH, |entry| {
        assert_eq!(entry.manifest_length(), Some(7));
        entry.set_manifest_length(i32::MAX.unsigned_abs().into())
    })
    .unwrap();
    assert_eq!(
        avro_records(&resized),
        [record(&[
            ("manifest_path", "s3://b/m0.avro".into()),
            ("manifest_length", Value::Int(i32::MAX)),
        ])]
    );

    let too_large = rewrite_manifest_list(
        &list_with_length("long", Value::Long(7)),
        LIST_PATH,
        |entry| entry.set_manifest_length(1 << 63),
    );
    assert_eq!(
        parts(&too_large.unwrap_err()),
        error(
            "Manifest List",
            "field `manifest_length` is a long, which cannot hold 9223372036854775808",
            LIST_PATH
        )
    );

    let size_field = r#"{"name": "file_size_in_bytes", "type": "int", "field-id": 104}"#;
    let manifest = avro_file(
        &entry_schema("", &format!("{PATH_FIELD}, {size_field}"), "RECORD"),
        &[&entry(
            None,
            record(&[
                ("file_path", "s3://b/0.parquet".into()),
                ("file_size_in_bytes", Value::Int(7)),
            ]),
        )],
    );
    let too_large = rewrite_manifest(&manifest, MANIFEST_PATH, |entry| {
        assert_eq!(entry.file_size_in_bytes(), Some(7));
        entry.set_file_size_in_bytes(1 << 31)
    });
    assert_eq!(
        parts(&too_large.unwrap_err()),
        error(
            "Manifest (Avro)",
            "field `data_file.file_size_in_bytes` is an int, which cannot hold 2147483648",
            MANIFEST_PATH
        )
    );
}

type BoundAccessor = fn(&mut ManifestEntryMut<'_>, i32) -> Result<(), ParseError>;

const LOWER_BOUND_ACCESSORS: [BoundAccessor; 3] = [
    |entry, column| entry.lower_bound(column).map(drop),
    |entry, column| entry.lower_bound_mut(column).map(drop),
    |entry, column| entry.remove_lower_bound(column).map(drop),
];

const UPPER_BOUND_ACCESSORS: [BoundAccessor; 3] = [
    |entry, column| entry.upper_bound(column).map(drop),
    |entry, column| entry.upper_bound_mut(column).map(drop),
    |entry, column| entry.remove_upper_bound(column).map(drop),
];

/// A manifest of one data file that holds `bounds` in a field named `field`, with the field id
/// `field_id` and the Avro type `schema`.
fn manifest_with_bounds(field: &str, field_id: i32, schema: &str, bounds: Value) -> Vec<u8> {
    let bounds_field =
        format!(r#"{{"name": "{field}", "type": {schema}, "field-id": {field_id}}}"#);
    avro_file(
        &entry_schema("", &format!("{PATH_FIELD}, {bounds_field}"), "RECORD"),
        &[&entry(
            None,
            record(&[("file_path", "s3://b/0.parquet".into()), (field, bounds)]),
        )],
    )
}

/// The bound accessors fail on a map of bounds they cannot read, so that no bound keeps a path
/// that an edit could not see: a map in another form than Iceberg's, a bound that is not bytes,
/// two bounds of one column, as a reader may read the one that an edit did not change, or an
/// entry that is not a record with an integer key. A bound that is not bytes and two bounds of
/// one column fail only the accessors of that column. A rewrite keeps the bounds as the file
/// holds them, also after an accessor failed.
#[test]
fn bound_accessors_fail_on_bounds_they_cannot_read() {
    let key_value = |key: &str, value: &str| {
        format!(
            r#"{{"type": "record", "name": "key_value", "fields": [
                {{"name": "key", "type": {key}}}, {{"name": "value", "type": {value}}}
            ]}}"#
        )
    };
    let array = |items: &str| format!(r#"{{"type": "array", "items": {items}}}"#);
    let int_bytes = key_value(r#""int""#, r#""bytes""#);
    let bound = |key, value| record(&[("key", key), ("value", value)]);
    let path_column = || Value::Int(PATH_COLUMN);
    let path = |j| Value::Bytes(data_path(j).into_bytes());
    let null = || Value::Union(0, Box::new(Value::Null));
    // The field of a map of bounds, its Avro type and its value, the reason the accessors fail
    // with, and whether they fail for every column.
    let cases = [
        (
            "lower_bounds",
            r#"{"type": "map", "values": "bytes"}"#.to_string(),
            Value::Map(HashMap::from([(PATH_COLUMN.to_string(), path(0))])),
            "is not an array of records with a key and a value",
            true,
        ),
        (
            "upper_bounds",
            array(&key_value(r#""int""#, r#"["null", "bytes"]"#)),
            Value::Array(vec![bound(path_column(), null())]),
            "holds a bound of column 2147483546 that is not bytes",
            false,
        ),
        (
            "lower_bounds",
            array(&int_bytes),
            Value::Array(vec![
                bound(path_column(), path(0)),
                bound(path_column(), path(1)),
            ]),
            "holds more than one bound of column 2147483546",
            false,
        ),
        (
            "lower_bounds",
            array(&key_value(r#"["null", "int"]"#, r#""bytes""#)),
            Value::Array(vec![
                bound(some(path_column()), path(0)),
                bound(null(), path(1)),
            ]),
            "holds a key that is not an integer: Some(Null)",
            true,
        ),
        (
            "lower_bounds",
            array(&format!(r#"["null", {int_bytes}]"#)),
            Value::Array(vec![some(bound(path_column(), path(0))), null()]),
            "holds an entry that is not a record: Null",
            true,
        ),
    ];

    for (field, schema, bounds, reason, every_column) in cases {
        let (field_id, accessors) = match field {
            "lower_bounds" => (125, LOWER_BOUND_ACCESSORS),
            _ => (128, UPPER_BOUND_ACCESSORS),
        };
        let bytes = manifest_with_bounds(field, field_id, &schema, bounds);
        let reason = format!("field `data_file.{field}` {reason}");
        let error = || {
            (
                ParseErrorKind::Invalid,
                "Manifest (Avro)",
                reason.as_str(),
                MANIFEST_PATH,
            )
        };
        for accessor in accessors {
            let mut errors = Vec::new();
            let rewritten = rewrite_manifest::<ParseError>(&bytes, MANIFEST_PATH, |entry| {
                errors.push(accessor(entry, PATH_COLUMN).err());
                errors.push(accessor(entry, POS_COLUMN).err());
                Ok(())
            })
            .unwrap();

            assert_eq!(rewritten, bytes, "{reason}");
            let errors: Vec<_> = errors.iter().map(|e| e.as_ref().map(parts)).collect();
            assert_eq!(
                errors,
                [Some(error()), every_column.then(error)],
                "{reason}"
            );
        }
    }
}

/// A name does not find a field that the field id of a bound claims. A field named `file_path`
/// with the field id of the lower bounds is not the path, so the readers and the rewriter refuse
/// the manifest, and a field named `lower_bounds` with the field id of the upper bounds holds the
/// upper bounds.
#[test]
fn a_name_does_not_find_a_field_the_field_id_of_a_bound_claims() {
    let path_field = r#"{"name": "file_path", "type": "string", "field-id": 125}"#;
    let bytes = avro_file(
        &entry_schema("", path_field, "RECORD"),
        &[&entry(
            None,
            record(&[("file_path", "s3://b/0.parquet".into())]),
        )],
    );
    assert_eq!(
        parts(&unchanged_manifest(&bytes).unwrap_err()),
        (
            ParseErrorKind::Invalid,
            "Manifest (Avro)",
            "missing field `data_file.file_path`",
            MANIFEST_PATH,
        )
    );

    let upper_bounds = r#"{"type": "array", "items": {
        "type": "record", "name": "k129_v130", "fields": [
            {"name": "key", "type": "int", "field-id": 129},
            {"name": "value", "type": "bytes", "field-id": 130}
        ]
    }}"#;
    let bound = record(&[
        ("key", Value::Int(PATH_COLUMN)),
        ("value", Value::Bytes(b"s3://b/0.parquet".to_vec())),
    ]);
    let bytes = manifest_with_bounds("lower_bounds", 128, upper_bounds, Value::Array(vec![bound]));
    let rewritten = rewrite_manifest::<ParseError>(&bytes, MANIFEST_PATH, |entry| {
        assert_eq!(entry.lower_bound(PATH_COLUMN)?, None);
        assert_eq!(
            entry.remove_upper_bound(PATH_COLUMN)?,
            Some(b"s3://b/0.parquet".to_vec())
        );
        Ok(())
    })
    .unwrap();
    let data_file = record(&[
        ("file_path", "s3://b/0.parquet".into()),
        ("lower_bounds", Value::Array(Vec::new())),
    ]);
    assert_eq!(avro_records(&rewritten), [record(&entry(None, data_file))]);
}

/// A null map of bounds holds no bound, nor does a missing one, and a rewrite keeps them.
#[test]
fn a_null_map_of_bounds_holds_no_bound() {
    let bounds = r#"["null", {"type": "array", "items": {
        "type": "record", "name": "k126_v127", "fields": [
            {"name": "key", "type": "int", "field-id": 126},
            {"name": "value", "type": "bytes", "field-id": 127}
        ]
    }}]"#;
    let null = Value::Union(0, Box::new(Value::Null));
    let bytes = manifest_with_bounds("lower_bounds", 125, bounds, null);
    let rewritten = rewrite_manifest::<ParseError>(&bytes, MANIFEST_PATH, |entry| {
        assert_eq!(entry.lower_bound(PATH_COLUMN)?, None);
        assert_eq!(entry.lower_bound_mut(PATH_COLUMN)?, None);
        assert_eq!(entry.remove_lower_bound(PATH_COLUMN)?, None);
        assert_eq!(entry.upper_bound(PATH_COLUMN)?, None);
        assert_eq!(entry.upper_bound_mut(PATH_COLUMN)?, None);
        assert_eq!(entry.remove_upper_bound(PATH_COLUMN)?, None);
        Ok(())
    })
    .unwrap();

    assert_eq!(rewritten, bytes);
}

/// The accessors of the referenced data file fail on a value that is neither null nor a string,
/// as a reader that promotes Avro bytes to string reads it as the path. The readers of this crate
/// read such an entry without a referenced data file, and a rewrite keeps it.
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

    let mut errors = Vec::new();
    let rewritten = rewrite_manifest::<ParseError>(&bytes, MANIFEST_PATH, |entry| {
        errors.push(entry.referenced_data_file().map(drop).unwrap_err());
        errors.push(entry.referenced_data_file_mut().map(drop).unwrap_err());
        Ok(())
    })
    .unwrap();

    assert_eq!(rewritten, bytes);
    let error = (
        ParseErrorKind::Invalid,
        "Manifest (Avro)",
        "field `data_file.referenced_data_file` is not a string: Bytes",
        MANIFEST_PATH,
    );
    assert_eq!(errors.iter().map(parts).collect::<Vec<_>>(), [error, error]);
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
    // The edit fails from entry `first` on.
    for first in [1, 2] {
        let mut edits = 0;
        let result = rewrite_manifest_list(&bytes, LIST_PATH, |_| {
            edits += 1;
            if edits < first {
                Ok(())
            } else {
                Err(EditError::Stop(edits))
            }
        });

        assert_eq!(result, Err(EditError::Stop(first)));
        assert_eq!(edits, first);
    }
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
                    some(Value::Decimal(Decimal::new([0, 0, 0, 48, 57 + j]).unwrap())),
                ),
                (
                    "amount_trunc",
                    some(Value::Decimal(Decimal::new([0, 0, 0, 48, 50]).unwrap())),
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
