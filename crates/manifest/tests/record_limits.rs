//! What a record may take to decode, in memory and in levels of values inside each other.
//!
//! The memory limit holds for the whole process once apache-avro is used. Nothing in this binary
//! uses apache-avro but the reader under test, so the tests also show that it sets the limit before
//! its first use of it.

use lakekeeper_manifest::{
    error::{ParseErrorKind, ReadError},
    manifest_decode::visit_manifest_list,
};
use tokio_util::sync::CancellationToken;

const PATH: &str = "memory://t/metadata/f.avro";
const MEMORY: &str = "a record takes more than 134217728 bytes of memory";
const DEPTH: &str = "a record holds more than 32 levels of values inside each other";

/// `value` as an Avro long.
fn long(value: u64) -> Vec<u8> {
    let mut zigzag = value << 1;
    let mut bytes = Vec::new();
    while zigzag >= 0x80 {
        bytes.push(u8::try_from(zigzag & 0x7f).unwrap() | 0x80);
        zigzag >>= 7;
    }
    bytes.push(u8::try_from(zigzag).unwrap());
    bytes
}

/// `bytes` as Avro bytes or string: their length, then them.
fn sized(bytes: &[u8]) -> Vec<u8> {
    [long(bytes.len().try_into().unwrap()), bytes.to_vec()].concat()
}

/// An Avro file of one uncompressed record: an optional field of `value_type` with the bytes
/// `value`, then the path of a manifest.
fn file_with(value_type: &str, value: &[u8]) -> Vec<u8> {
    let schema = format!(
        r#"{{"type": "record", "name": "entry", "fields": [
            {{"name": "extra", "type": ["null", {value_type}], "default": null}},
            {{"name": "manifest_path", "type": "string", "field-id": 500}}
        ]}}"#
    );
    let record = [&[2], value, &sized(b"s3://b/m0.avro")].concat();
    let marker = [0x80; 16];
    [
        b"Obj\x01".to_vec(),
        long(1),
        sized(b"avro.schema"),
        sized(schema.as_bytes()),
        long(0),
        marker.to_vec(),
        long(1),
        sized(&record),
        marker.to_vec(),
    ]
    .concat()
}

/// Checks that the file with the field is refused as too large, for `reason`.
fn assert_too_large(value_type: &str, value: &[u8], reason: &str) {
    match visit_manifest_list(
        &file_with(value_type, value),
        PATH,
        &CancellationToken::new(),
        |_| Ok(()),
    ) {
        Err(ReadError::ParseError(e)) => assert_eq!(
            (e.kind, e.reason.as_str()),
            (ParseErrorKind::TooLarge, reason)
        ),
        other => panic!("expected a parse error, got {other:?}"),
    }
}

#[test]
fn a_type_that_holds_itself_is_not_followed_past_the_limit() {
    let node = r#"{"type": "record", "name": "node", "fields": [
        {"name": "next", "type": ["null", "node"]}
    ]}"#;
    assert_too_large(node, &[2; 1_000_000], DEPTH);
}

#[test]
fn a_fixed_of_an_exbibyte_is_refused() {
    let fixed = format!(
        r#"{{"type": "fixed", "name": "huge", "size": {}}}"#,
        1_u64 << 60
    );
    assert_too_large(&fixed, &[], MEMORY);
}

/// A null takes no byte of the file and 56 bytes of memory: these take 504 MB.
#[test]
fn an_array_past_the_memory_limit_is_refused() {
    let nulls = [long(9_000_000), long(0)].concat();
    assert_too_large(r#"{"type": "array", "items": "null"}"#, &nulls, MEMORY);
}

/// Each array takes 112 MB, less than the limit.
#[test]
fn arrays_past_the_memory_limit_together_are_refused() {
    let fields: Vec<_> = (0..20)
        .map(|i| format!(r#"{{"name": "a{i}", "type": {{"type": "array", "items": "null"}}}}"#))
        .collect();
    let arrays = format!(
        r#"{{"type": "record", "name": "arrays", "fields": [{}]}}"#,
        fields.join(",")
    );
    let nulls = [long(2_000_000), long(0)].concat();
    assert_too_large(&arrays, &nulls.repeat(20), MEMORY);
}
