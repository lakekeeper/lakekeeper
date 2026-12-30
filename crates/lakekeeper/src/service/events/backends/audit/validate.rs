//! Validation of emitted records against an emitter's committed schema.
//!
//! Available under `test-utils`, so the unit tests, the integration tests and the tests of
//! other emitting crates share one implementation.

use serde_json::{Value, json};

/// Keys the log subscriber adds, which `AUDIT_FORMAT` does not cover.
pub const ENVELOPE_KEYS: &[&str] = &[
    "timestamp",
    "level",
    "message",
    "target",
    "span",
    "spans",
    "filename",
    "line_number",
];

/// Strip the subscriber-owned envelope, leaving only the fields `AUDIT_FORMAT` makes promises
/// about, in the order they were emitted.
///
/// `retain` keeps the order: with `serde_json`'s `preserve_order` feature (which this
/// workspace enables) `remove` is a *swap*-remove and would shuffle the surviving fields.
#[must_use]
pub fn contract_fields(mut record: Value) -> Value {
    if let Some(object) = record.as_object_mut() {
        object.retain(|key, _| !ENVELOPE_KEYS.contains(&key.as_str()));
    }
    record
}

/// Validate `value` against the definition `def` of `schema`, naming every violation.
///
/// # Panics
///
/// If the definition does not exist, or the value violates it.
pub fn assert_valid_part(schema: &Value, def: &str, value: &Value, whence: &str) {
    assert!(
        schema["$defs"].get(def).is_some(),
        "{whence}: the schema has no definition `{def}`"
    );
    let against = json!({
        "$schema": schema["$schema"],
        "$ref": format!("#/$defs/{def}"),
        "$defs": schema["$defs"],
    });
    let validator = jsonschema::validator_for(&against).unwrap_or_else(|e| {
        panic!("{whence}: schema definition `{def}` is not a valid schema: {e}")
    });
    let errors: Vec<String> = validator
        .iter_errors(value)
        .map(|e| format!("{} at {}", e, e.instance_path()))
        .collect();
    assert!(
        errors.is_empty(),
        "{whence}: `{def}` violated:\n  - {}\n\nvalue:\n{}",
        errors.join("\n  - "),
        serde_json::to_string_pretty(value).unwrap_or_default()
    );
}

/// Whether `value` satisfies the definition `def` of `schema`.
#[must_use]
pub fn is_valid_part(schema: &Value, def: &str, value: &Value) -> bool {
    let against = json!({
        "$schema": schema["$schema"],
        "$ref": format!("#/$defs/{def}"),
        "$defs": schema["$defs"],
    });
    jsonschema::validator_for(&against).is_ok_and(|v| v.is_valid(value))
}

/// Validate every nested object of one record against the schema, by its position in the
/// record: `actor`, the action and entity objects in either arity, every `authorizations[]`
/// entry, and `error`.
///
/// # Panics
///
/// On the first violation, naming the record and the definition.
pub fn assert_record_parts_valid(schema: &Value, record: &Value, whence: &str) {
    if let Some(actor) = record.get("actor") {
        assert_valid_part(schema, "ActorRecord", actor, &format!("{whence}: actor"));
    }
    for (singular, plural, def) in [
        ("action", "actions", "ActionRecord"),
        ("entity", "entities", "EntityRecord"),
    ] {
        if let Some(one) = record.get(singular) {
            assert_valid_part(schema, def, one, &format!("{whence}: {singular}"));
        }
        if let Some(many) = record.get(plural).and_then(Value::as_array) {
            for (i, one) in many.iter().enumerate() {
                assert_valid_part(schema, def, one, &format!("{whence}: {plural}[{i}]"));
            }
        }
    }
    if let Some(entries) = record.get("authorizations").and_then(Value::as_array) {
        for (i, entry) in entries.iter().enumerate() {
            assert_valid_part(
                schema,
                "DecisionRecord",
                entry,
                &format!("{whence}: authorizations[{i}]"),
            );
        }
    }
    if let Some(error) = record.get("error") {
        assert_valid_part(schema, "ErrorRecord", error, &format!("{whence}: error"));
    }
}

/// Validate an operation record's `context` against the contexts `schema` declares, when the
/// record names `schema`'s emitter in `emitters`.
///
/// A context is declared by the emitter that produced the record, not by whoever owns the
/// shape. So a product checks its own records against Lakekeeper's schema for the shape, and
/// against its own schema here for the context.
///
/// # Panics
///
/// If the record names this emitter and its `context` matches none of the declared contexts.
pub fn assert_context_valid(schema: &Value, record: &Value, whence: &str) {
    // Checked only when `emitters` names this schema's emitter: another emitter's context is
    // unknown to this schema. A record with no `emitters` is already refused by
    // `assert_valid_record`, where the field is required.
    let ours = schema["x-audit-emitter"]["name"].as_str();
    let contributed = ours.is_some_and(|ours| record["emitters"].get(ours).is_some());
    if contributed
        && record["record_type"] == "operation"
        && let Some(context) = record.get("context")
    {
        let contexts: Vec<&String> = schema["$defs"]
            .as_object()
            .map(|d| {
                d.iter()
                    .filter(|(_, v)| v["x-audit-kind"].as_str() == Some("context"))
                    .map(|(k, _)| k)
                    .collect()
            })
            .unwrap_or_default();
        assert!(
            contexts
                .iter()
                .any(|def| is_valid_part(schema, def, context)),
            "{whence}: the operation record's `context` matches none of the declared contexts \
             {contexts:?}:\n{}",
            serde_json::to_string_pretty(context).unwrap_or_default()
        );
    }
}

/// The `time` a compared record carries in place of its own.
pub const PINNED_TIME: &str = "2026-01-01T00:00:00.000000Z";

/// The `event_id` a compared record carries in place of its own: the UUIDv7 time prefix of
/// [`PINNED_TIME`], so a compared record describes one the server can produce.
pub const PINNED_EVENT_ID: &str = "019b76da-a800-7000-8000-000000000000";

/// The `split.id` a compared part of a record carries in place of its own, built as
/// [`PINNED_EVENT_ID`] is.
pub const PINNED_SPLIT_ID: &str = "019b76da-a800-7000-8000-000000000001";

/// Check a captured record's `event_id` and put [`PINNED_EVENT_ID`] in its place, and
/// [`PINNED_SPLIT_ID`] in that of the `split.id` of a part. Run it
/// before [`pin_time`]: the id's time part is checked against the record's own `time`.
///
/// # Panics
///
/// If the record has no `event_id`, one that is not a UUIDv7, or one whose time part is not
/// the record's `time` to the millisecond.
pub fn pin_event_id(record: &mut Value, whence: &str) {
    let event_id = record.get("event_id").and_then(Value::as_str);
    let uuid = event_id
        .and_then(|id| uuid::Uuid::parse_str(id).ok())
        .filter(|uuid| uuid.get_version() == Some(uuid::Version::SortRand))
        .unwrap_or_else(|| panic!("{whence}: `event_id` is {event_id:?}, not a UUIDv7"));
    let time = record
        .get("time")
        .and_then(Value::as_str)
        .and_then(|time| chrono::DateTime::parse_from_rfc3339(time).ok())
        .unwrap_or_else(|| panic!("{whence}: `time` is {:?}, not RFC 3339", record.get("time")));
    let (seconds, nanos) = uuid
        .get_timestamp()
        .expect("a UUIDv7 carries a timestamp")
        .to_unix();
    let id_millis = i64::try_from(seconds).expect("a UUIDv7 time fits an i64") * 1000
        + i64::from(nanos / 1_000_000);
    assert_eq!(
        id_millis,
        time.timestamp_millis(),
        "{whence}: `event_id` {uuid} names another millisecond than `time` {time}"
    );
    record["event_id"] = PINNED_EVENT_ID.into();
    if let Some(split_id) = record.pointer_mut("/split/id") {
        *split_id = PINNED_SPLIT_ID.into();
    }
}

/// Check a captured record's `time` and put [`PINNED_TIME`] in its place, so a record can be
/// compared with a committed one. The clock has no test seam, so the comparison pins what can
/// be pinned: that the field is there, and that it is RFC 3339 in UTC.
///
/// # Panics
///
/// If the record has no `time`, or one that is not RFC 3339 in UTC.
pub fn pin_time(record: &mut Value, whence: &str) {
    let time = record.get("time").and_then(Value::as_str);
    assert!(
        time.is_some_and(|time| {
            time.ends_with('Z') && chrono::DateTime::parse_from_rfc3339(time).is_ok()
        }),
        "{whence}: `time` is {time:?}, not RFC 3339 in UTC"
    );
    record["time"] = PINNED_TIME.into();
}

/// The definition of the shape `record_type` names, or `None` when the schema declares none:
/// the one whose `record_type` property is pinned to that value.
#[must_use]
pub fn shape_of<'a>(schema: &'a Value, record_type: &str) -> Option<(&'a str, &'a Value)> {
    schema["$defs"].as_object()?.iter().find_map(|(name, def)| {
        (def["properties"]["record_type"]["const"] == record_type).then_some((name.as_str(), def))
    })
}

/// Validate a whole record, as a log line carries it, against the schema's root.
///
/// The root is the definition of any audit record: it holds the two stamps and routes on
/// `record_type` to the shape that describes the rest. The keys the log subscriber adds are
/// no shape's, and no shape forbids them, so the line is checked as it is.
///
/// # Panics
///
/// If the record names no shape, names one the schema does not declare, or violates it.
pub fn assert_valid_record(schema: &Value, record: &Value, whence: &str) {
    let record_type = record["record_type"].as_str().unwrap_or_else(|| {
        panic!("{whence}: no `record_type`, so nothing says which shape to check it against")
    });
    assert!(
        shape_of(schema, record_type).is_some(),
        "{whence}: `record_type` is `{record_type}`, which no shape in the schema names"
    );
    assert_valid_part(
        schema,
        super::schema::AUDIT_RECORD,
        record,
        &format!("{whence}: {record_type}"),
    );
    assert_record_parts_valid(schema, record, whence);
    assert_context_valid(schema, record, whence);
}
