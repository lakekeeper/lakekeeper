//! Where the fields of manifest lists, manifests and Avro position delete files sit in the
//! writer's records, and views of the fields of one record.
//!
//! The readers and the rewriters of manifest lists and manifests find and check fields with the
//! same layouts, so they accept and refuse the same files. A field is found by its Iceberg field
//! id, else by its name in the spec. A view borrows each field from the record on its own,
//! unwrapped from its union, so that the fields of one record can be read and changed together.

use apache_avro::{
    Schema,
    schema::{RecordField, UnionSchema},
    types::{Value, ValueKind},
};
use iceberg::{
    metadata_columns::{RESERVED_COL_NAME_DELETE_FILE_PATH, RESERVED_FIELD_ID_DELETE_FILE_PATH},
    spec::{DataContentType, ManifestStatus},
};

/// A field a layout looks for: its name and field id in the Iceberg spec.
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
const ENTRY_SEQUENCE_NUMBER: SpecField = SpecField {
    name: "sequence_number",
    id: 3,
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
const LOWER_BOUNDS: SpecField = SpecField {
    name: "lower_bounds",
    id: 125,
};
const LOWER_BOUND_KEY: SpecField = SpecField {
    name: "key",
    id: 126,
};
const LOWER_BOUND_VALUE: SpecField = SpecField {
    name: "value",
    id: 127,
};
const UPPER_BOUNDS: SpecField = SpecField {
    name: "upper_bounds",
    id: 128,
};
const UPPER_BOUND_KEY: SpecField = SpecField {
    name: "key",
    id: 129,
};
const UPPER_BOUND_VALUE: SpecField = SpecField {
    name: "value",
    id: 130,
};

/// The column of a position delete file that names the data file of a deleted row.
const DELETE_FILE_PATH: SpecField = SpecField {
    name: RESERVED_COL_NAME_DELETE_FILE_PATH,
    id: RESERVED_FIELD_ID_DELETE_FILE_PATH as i64,
};

/// Where the fields of a manifest list entry sit in the writer's records.
#[derive(Debug)]
pub(crate) struct ListLayout {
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

/// A manifest list entry as [`ListLayout::entry`] checks it. Each field is borrowed from the
/// record on its own and unwrapped from its union; `None` if missing.
#[derive(Debug)]
pub(crate) struct ListEntry<'r> {
    pub(crate) manifest_path: &'r mut String,
    pub(crate) manifest_length: Option<&'r mut Value>,
    pub(crate) partition_spec_id: Option<&'r mut Value>,
    pub(crate) content: Option<&'r mut Value>,
    pub(crate) sequence_number: Option<&'r mut Value>,
    pub(crate) added_snapshot_id: Option<&'r mut Value>,
    pub(crate) added_files_count: Option<&'r mut Value>,
    pub(crate) existing_files_count: Option<&'r mut Value>,
    pub(crate) deleted_files_count: Option<&'r mut Value>,
    pub(crate) added_rows_count: Option<&'r mut Value>,
    pub(crate) existing_rows_count: Option<&'r mut Value>,
    pub(crate) deleted_rows_count: Option<&'r mut Value>,
}

impl ListLayout {
    pub(crate) fn of(schema: &Schema) -> Result<Self, String> {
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

    /// The fields of the manifest list entry `record`. Fails unless it is a record whose manifest
    /// path is a string.
    pub(crate) fn entry<'r>(&self, record: &'r mut Value) -> Result<ListEntry<'r>, String> {
        let Value::Record(fields) = record else {
            return Err("a manifest list entry is not a record".to_string());
        };
        let [
            manifest_path,
            manifest_length,
            partition_spec_id,
            content,
            sequence_number,
            added_snapshot_id,
            added_files_count,
            existing_files_count,
            deleted_files_count,
            added_rows_count,
            existing_rows_count,
            deleted_rows_count,
        ] = values_mut(
            fields,
            [
                Some(self.manifest_path),
                self.manifest_length,
                self.partition_spec_id,
                self.content,
                self.sequence_number,
                self.added_snapshot_id,
                self.added_files_count,
                self.existing_files_count,
                self.deleted_files_count,
                self.added_rows_count,
                self.existing_rows_count,
                self.deleted_rows_count,
            ],
        );
        let manifest_path = match manifest_path {
            Some(Value::String(path)) => path,
            other => {
                return Err(format!(
                    "field `manifest_path` is not a string: {:?}",
                    other.as_deref().map(ValueKind::from)
                ));
            }
        };
        Ok(ListEntry {
            manifest_path,
            manifest_length,
            partition_spec_id,
            content,
            sequence_number,
            added_snapshot_id,
            added_files_count,
            existing_files_count,
            deleted_files_count,
            added_rows_count,
            existing_rows_count,
            deleted_rows_count,
        })
    }
}

/// Where the fields of a manifest entry and of its data file sit in the writer's records.
#[derive(Debug)]
pub(crate) struct EntryLayout {
    status: Option<usize>,
    sequence_number: Option<usize>,
    data_file: usize,
    content: Option<usize>,
    file_path: usize,
    referenced_data_file: Option<usize>,
    record_count: Option<usize>,
    file_size_in_bytes: Option<usize>,
    content_offset: Option<usize>,
    content_size_in_bytes: Option<usize>,
    partition: Option<usize>,
    lower_bounds: Option<BoundsLayout>,
    upper_bounds: Option<BoundsLayout>,
}

/// A manifest entry as [`EntryLayout::entry`] checks it. Its status and the content of its data
/// file are parsed, and the bounds are [`Bounds`]. Each other field is borrowed from the record on
/// its own and unwrapped from its union; `None` if missing.
#[derive(Debug)]
pub(crate) struct Entry<'r> {
    /// `None` if missing or not a status the spec defines.
    pub(crate) status: Option<ManifestStatus>,
    pub(crate) sequence_number: Option<&'r mut Value>,
    /// Data when the entry does not say; `None` if not a content the spec defines.
    pub(crate) content: Option<DataContentType>,
    pub(crate) file_path: &'r mut String,
    pub(crate) referenced_data_file: Option<&'r mut Value>,
    pub(crate) record_count: Option<&'r mut Value>,
    pub(crate) file_size_in_bytes: Option<&'r mut Value>,
    pub(crate) content_offset: Option<&'r mut Value>,
    pub(crate) content_size_in_bytes: Option<&'r mut Value>,
    pub(crate) partition: Option<&'r mut Value>,
    pub(crate) lower_bounds: Bounds<'r>,
    pub(crate) upper_bounds: Bounds<'r>,
}

impl EntryLayout {
    pub(crate) fn of(schema: &Schema) -> Result<Self, String> {
        let fields = record_fields(schema).ok_or("a manifest entry is not a record")?;
        let fields = Fields::new(fields, &[STATUS, ENTRY_SEQUENCE_NUMBER, DATA_FILE]);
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
                LOWER_BOUNDS,
                UPPER_BOUNDS,
            ],
        );
        Ok(Self {
            status: fields.position(STATUS),
            sequence_number: fields.position(ENTRY_SEQUENCE_NUMBER),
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
            lower_bounds: BoundsLayout::of(
                &data_file_fields,
                LOWER_BOUNDS,
                LOWER_BOUND_KEY,
                LOWER_BOUND_VALUE,
            ),
            upper_bounds: BoundsLayout::of(
                &data_file_fields,
                UPPER_BOUNDS,
                UPPER_BOUND_KEY,
                UPPER_BOUND_VALUE,
            ),
        })
    }

    /// The fields of the manifest entry `record`. Fails unless it and its data file are records
    /// and the data file path is a string.
    pub(crate) fn entry<'r>(&self, record: &'r mut Value) -> Result<Entry<'r>, String> {
        let Value::Record(fields) = record else {
            return Err("a manifest entry is not a record".to_string());
        };
        let [status, sequence_number, data_file] = values_mut(
            fields,
            [self.status, self.sequence_number, Some(self.data_file)],
        );
        let status = entry_status(status.as_deref());
        let Some(Value::Record(data_file)) = data_file else {
            return Err("field `data_file` is not a record".to_string());
        };
        let [
            content,
            file_path,
            referenced_data_file,
            record_count,
            file_size_in_bytes,
            content_offset,
            content_size_in_bytes,
            partition,
            lower_bounds,
            upper_bounds,
        ] = values_mut(
            data_file,
            [
                self.content,
                Some(self.file_path),
                self.referenced_data_file,
                self.record_count,
                self.file_size_in_bytes,
                self.content_offset,
                self.content_size_in_bytes,
                self.partition,
                self.lower_bounds.map(|bounds| bounds.position),
                self.upper_bounds.map(|bounds| bounds.position),
            ],
        );
        let file_path = match file_path {
            Some(Value::String(path)) => path,
            other => {
                return Err(format!(
                    "field `data_file.file_path` is not a string: {:?}",
                    other.as_deref().map(ValueKind::from)
                ));
            }
        };
        Ok(Entry {
            status,
            sequence_number,
            content: content_type(content.as_deref()),
            file_path,
            referenced_data_file,
            record_count,
            file_size_in_bytes,
            content_offset,
            content_size_in_bytes,
            partition,
            lower_bounds: Bounds::of(lower_bounds, self.lower_bounds),
            upper_bounds: Bounds::of(upper_bounds, self.upper_bounds),
        })
    }
}

/// Where a data file holds a map of bounds.
#[derive(Debug, Clone, Copy)]
struct BoundsLayout {
    position: usize,
    /// Where an entry of the map holds its key and its value; `None` unless the map is an array
    /// of records with both, the form Iceberg writes a map with integer keys in.
    entry: Option<(usize, usize)>,
}

impl BoundsLayout {
    /// The layout of the map `bounds` among the fields of a data file; `None` if it is missing.
    fn of(
        fields: &Fields<'_>,
        bounds: SpecField,
        key: SpecField,
        value: SpecField,
    ) -> Option<Self> {
        let position = fields.position(bounds)?;
        let entry = array_items(&fields.fields[position].schema)
            .and_then(record_fields)
            .and_then(|entry_fields| {
                let entry_fields = Fields::new(entry_fields, &[key, value]);
                Some((entry_fields.position(key)?, entry_fields.position(value)?))
            });
        Some(Self { position, entry })
    }
}

/// A map of bounds of a data file, from column id to bound.
#[derive(Debug)]
pub(crate) enum Bounds<'r> {
    /// The data file holds no map.
    Missing,
    /// The entries of the map, and where each holds its key and its value.
    Entries {
        entries: &'r mut Vec<Value>,
        key: usize,
        value: usize,
    },
    /// A map that is not an array of records with a key and a value.
    Unknown,
}

impl<'r> Bounds<'r> {
    fn of(map: Option<&'r mut Value>, layout: Option<BoundsLayout>) -> Self {
        match (map, layout.and_then(|layout| layout.entry)) {
            (None | Some(Value::Null), _) => Self::Missing,
            (Some(Value::Array(entries)), Some((key, value))) => Self::Entries {
                entries,
                key,
                value,
            },
            _ => Self::Unknown,
        }
    }

    /// The bound of the column `column_id`; `None` if the map holds none. Fails if the map is in
    /// an unknown form, an entry of it is not a record with an integer key, or the map holds more
    /// than one bound of the column or one that is not bytes.
    pub(crate) fn get(&self, column_id: i32) -> Result<Option<&[u8]>, String> {
        let (Self::Entries { entries, value, .. }, Some(index)) = (self, self.index(column_id)?)
        else {
            return Ok(None);
        };
        match entries
            .get(index)
            .and_then(|entry| record_value(entry, *value))
        {
            Some(Value::Bytes(bound)) => Ok(Some(bound)),
            _ => Err(not_bytes(column_id)),
        }
    }

    /// The bound of the column `column_id`, to change it; `None` if the map holds none. Fails as
    /// [`Self::get`] does.
    pub(crate) fn get_mut(&mut self, column_id: i32) -> Result<Option<&mut Vec<u8>>, String> {
        let index = self.index(column_id)?;
        let (Self::Entries { entries, value, .. }, Some(index)) = (self, index) else {
            return Ok(None);
        };
        match entries
            .get_mut(index)
            .and_then(|entry| record_value_mut(entry, *value))
        {
            Some(Value::Bytes(bound)) => Ok(Some(bound)),
            _ => Err(not_bytes(column_id)),
        }
    }

    /// Removes the entry of the column `column_id` and returns its bound; `None` if the map holds
    /// none. Fails as [`Self::get`] does, and then keeps the entry.
    pub(crate) fn remove(&mut self, column_id: i32) -> Result<Option<Vec<u8>>, String> {
        let index = self.index(column_id)?;
        let (Self::Entries { entries, value, .. }, Some(index)) = (self, index) else {
            return Ok(None);
        };
        match record_value_mut(&mut entries.remove(index), *value) {
            Some(Value::Bytes(bound)) => Ok(Some(std::mem::take(bound))),
            _ => Err(not_bytes(column_id)),
        }
    }

    /// The index of the entry of the column `column_id`; `None` if the map holds none. Fails as
    /// [`Self::get`] does.
    fn index(&self, column_id: i32) -> Result<Option<usize>, String> {
        let (entries, key, value) = match self {
            Self::Missing => return Ok(None),
            Self::Unknown => {
                return Err("is not an array of records with a key and a value".into());
            }
            Self::Entries {
                entries,
                key,
                value,
            } => (entries, *key, *value),
        };
        // Of two bounds of one column, a reader may read the one that an edit did not change.
        let mut found = None;
        for (index, entry) in entries.iter().enumerate() {
            let Value::Record(_) = unwrapped(entry) else {
                let kind = ValueKind::from(unwrapped(entry));
                return Err(format!("holds an entry that is not a record: {kind:?}"));
            };
            let Some(entry_key) = record_value(entry, key).and_then(integer) else {
                let kind = record_value(entry, key).map(ValueKind::from);
                return Err(format!("holds a key that is not an integer: {kind:?}"));
            };
            if entry_key == i64::from(column_id) {
                if found.replace(index).is_some() {
                    return Err(format!("holds more than one bound of column {column_id}"));
                }
                if !matches!(record_value(entry, value), Some(Value::Bytes(_))) {
                    return Err(not_bytes(column_id));
                }
            }
        }
        Ok(found)
    }
}

fn not_bytes(column_id: i32) -> String {
    format!("holds a bound of column {column_id} that is not bytes")
}

/// Where the path of a position delete sits in the writer's records.
#[derive(Debug)]
pub(crate) struct DeleteLayout {
    file_path: usize,
}

impl DeleteLayout {
    pub(crate) fn of(schema: &Schema) -> Result<Self, String> {
        let fields = record_fields(schema).ok_or("a position delete is not a record")?;
        let file_path = Fields::new(fields, &[DELETE_FILE_PATH])
            .position(DELETE_FILE_PATH)
            .ok_or("missing field `file_path`")?;
        Ok(Self { file_path })
    }

    /// The path of the data file in the position delete `record`. Fails unless the delete is a
    /// record whose path is a string.
    pub(crate) fn file_path<'r>(&self, record: &'r mut Value) -> Result<&'r mut String, String> {
        let Value::Record(fields) = record else {
            return Err("a position delete is not a record".to_string());
        };
        match values_mut(fields, [Some(self.file_path)]) {
            [Some(Value::String(path))] => Ok(path),
            [other] => Err(format!(
                "field `file_path` is not a string: {:?}",
                other.as_deref().map(ValueKind::from)
            )),
        }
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

/// The schema of the items of an array schema, also behind a union with null.
fn array_items(schema: &Schema) -> Option<&Schema> {
    match schema {
        Schema::Array(array) => Some(&array.items),
        Schema::Union(union) => union.variants().iter().find_map(|variant| match variant {
            Schema::Array(array) => Some(array.items.as_ref()),
            _ => None,
        }),
        _ => None,
    }
}

/// The fields of a writer's record. `claimed` holds the positions whose field id belongs to one of
/// the spec fields passed to [`Fields::new`]; a lookup by name skips them. Pass every spec field a
/// layout looks up, so that a name never finds the field of another one's id.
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

/// The values at `positions` among the fields of a record, unwrapped from their unions. Each is
/// borrowed on its own, so that the fields of one record can be changed together.
fn values_mut<const N: usize>(
    fields: &mut [(String, Value)],
    positions: [Option<usize>; N],
) -> [Option<&mut Value>; N] {
    let mut values = [const { None }; N];
    for (position, (_, value)) in fields.iter_mut().enumerate() {
        if let Some(slot) = positions.iter().position(|&p| p == Some(position)) {
            values[slot] = Some(unwrapped_mut(value));
        }
    }
    values
}

/// `value`, unwrapped from its union.
fn unwrapped(value: &Value) -> &Value {
    match value {
        Value::Union(_, inner) => inner,
        value => value,
    }
}

fn unwrapped_mut(value: &mut Value) -> &mut Value {
    match value {
        Value::Union(_, inner) => inner,
        value => value,
    }
}

/// The value at `position` in `record`, unwrapped from its union; `None` unless it is a record.
fn record_value(record: &Value, position: usize) -> Option<&Value> {
    match unwrapped(record) {
        Value::Record(fields) => fields.get(position).map(|(_, value)| unwrapped(value)),
        _ => None,
    }
}

fn record_value_mut(record: &mut Value, position: usize) -> Option<&mut Value> {
    match unwrapped_mut(record) {
        Value::Record(fields) => fields
            .get_mut(position)
            .map(|(_, value)| unwrapped_mut(value)),
        _ => None,
    }
}

/// The status of a manifest entry; `None` if it is missing or not a status the spec defines.
fn entry_status(status: Option<&Value>) -> Option<ManifestStatus> {
    let status = i32::try_from(integer(status?)?).ok()?;
    ManifestStatus::try_from(status).ok()
}

/// The content of a data file: data if it is missing or null, as the spec's default; `None` if it
/// is not a content the spec defines.
fn content_type(content: Option<&Value>) -> Option<DataContentType> {
    match content {
        None | Some(Value::Null) => Some(DataContentType::Data),
        Some(content) => {
            let content = i32::try_from(integer(content)?).ok()?;
            DataContentType::try_from(content).ok()
        }
    }
}

/// The value of an Avro `int` or `long`; `None` for any other value.
pub(crate) fn integer(value: &Value) -> Option<i64> {
    match value {
        Value::Int(v) => Some((*v).into()),
        Value::Long(v) => Some(*v),
        _ => None,
    }
}
