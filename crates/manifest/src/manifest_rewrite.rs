//! Rewriters that change values in manifest lists, manifests and Avro position delete files and
//! keep their entries.
//!
//! Every function reads the Avro container of the file with the checks and limits of the readers
//! in [`crate::manifest_decode`]. The rewriters of manifest lists and manifests also find and check
//! fields as those readers do, so they accept and refuse the same files. A function passes each
//! entry to an edit, which reads and changes values through a typed handle, and returns the new
//! file. The header is copied as the file holds it. Each block is written again with the records it
//! held, encoded with the file's schema. A block that a reader would refuse as too large fails the
//! rewrite.
//!
//! Blocks are compressed again with the file's codec; deflate uses level 6. A block can get other
//! bytes even if no value changes: the header records no compression level, and the entries of an
//! Avro map can be written in another order.

use apache_avro::{
    Schema,
    types::{Value, ValueKind},
    writer::datum::GenericDatumWriter,
};
use iceberg::spec::{DataContentType, ManifestStatus};

use crate::{
    avro_file::AvroFile,
    error::{ParseError, ParseErrors},
    manifest_decode::add_list_entry_bytes,
    manifest_layout::{DeleteLayout, Entry, EntryLayout, ListEntry, ListLayout, integer},
};

#[cfg(test)]
mod tests;

/// Rewrites the manifest list in `bytes` with `edit` applied to each entry, and returns the new
/// file. `path` names the file in errors.
///
/// # Errors
/// Returns a [`ParseError`], converted into `E`, if
/// [`visit_manifest_list`](crate::manifest_decode::visit_manifest_list) refuses the file or a
/// block of the new file is too large, or the first error of `edit`. The methods of
/// [`ManifestListEntryMut`] that can fail return a [`ParseError`] that names the file and the
/// field, which an edit can return with `?`.
pub fn rewrite_manifest_list<E: From<ParseError>>(
    bytes: &[u8],
    path: &str,
    mut edit: impl FnMut(&mut ManifestListEntryMut<'_>) -> Result<(), E>,
) -> Result<Vec<u8>, E> {
    let errors = ParseErrors::manifest_list(path);
    let mut entries_bytes = 0;
    rewrite(bytes, &errors, ListLayout::of, |layout, record| {
        let entry = layout.entry(record).map_err(|e| errors.of(e))?;
        add_list_entry_bytes(&mut entries_bytes, &entry).map_err(|e| errors.of(e))?;
        edit(&mut ManifestListEntryMut {
            entry,
            errors: &errors,
        })
    })
}

/// Rewrites the manifest in `bytes` with `edit` applied to each entry, and returns the new file.
/// `path` names the file in errors.
///
/// # Errors
/// Returns a [`ParseError`], converted into `E`, if
/// [`visit_manifest`](crate::manifest_decode::visit_manifest) refuses the file or a block of the
/// new file is too large, or the first error of `edit`. The methods of [`ManifestEntryMut`] that
/// can fail return a [`ParseError`] that names the file and the field, which an edit can return
/// with `?`.
pub fn rewrite_manifest<E: From<ParseError>>(
    bytes: &[u8],
    path: &str,
    mut edit: impl FnMut(&mut ManifestEntryMut<'_>) -> Result<(), E>,
) -> Result<Vec<u8>, E> {
    let errors = ParseErrors::manifest(path);
    rewrite(bytes, &errors, EntryLayout::of, |layout, record| {
        let entry = layout.entry(record).map_err(|e| errors.of(e))?;
        edit(&mut ManifestEntryMut {
            entry,
            errors: &errors,
        })
    })
}

/// Rewrites the Avro position delete file in `bytes` with `edit` applied to each delete, and
/// returns the new file. `path` names the file in errors. The `file_path` field of a delete is
/// found by its field id, else by its name.
///
/// The deletes keep their order. The spec requires them sorted by file path, then position, so an
/// edit that changes the order of two paths, or gives two paths the same new path, returns a file
/// that does not follow the spec.
///
/// # Errors
/// Returns a [`ParseError`], converted into `E`, if the Avro container of the file fails the
/// checks of the readers in [`crate::manifest_decode`], a delete has no `file_path` string or a
/// block of the new file is too large, or the first error of `edit`.
pub fn rewrite_avro_position_delete_file<E: From<ParseError>>(
    bytes: &[u8],
    path: &str,
    mut edit: impl FnMut(&mut PositionDeleteMut<'_>) -> Result<(), E>,
) -> Result<Vec<u8>, E> {
    let errors = ParseErrors::position_delete_file(path);
    rewrite(bytes, &errors, DeleteLayout::of, |layout, record| {
        let file_path = layout.file_path(record).map_err(|e| errors.of(e))?;
        edit(&mut PositionDeleteMut { file_path })
    })
}

/// Writes the Avro file in `bytes` again with `edit` applied to each record, once `layout` has
/// found the fields in the file's schema.
fn rewrite<L, E: From<ParseError>>(
    bytes: &[u8],
    errors: &ParseErrors<'_>,
    layout: impl FnOnce(&Schema) -> Result<L, String>,
    mut edit: impl FnMut(&L, &mut Value) -> Result<(), E>,
) -> Result<Vec<u8>, E> {
    let file = AvroFile::read(bytes).map_err(|e| errors.of(e))?;
    let layout = layout(&file.schema).map_err(|e| errors.of(e))?;
    let reader = file.reader().map_err(|e| errors.of(e))?;
    let writer = GenericDatumWriter::builder(&file.schema)
        .build()
        .map_err(|e| errors.of(e.to_string()))?;
    let mut output = buffer_for(bytes.len());
    output.extend_from_slice(file.header);
    for block in file.blocks() {
        let block = block.map_err(|e| errors.of(e))?;
        let mut data = buffer_for(block.data.len());
        for record in block.records(&reader) {
            let mut record = record.map_err(|e| errors.of(e))?;
            edit(&layout, &mut record)?;
            writer
                .write_value_ref(&mut data, &record)
                .map_err(|e| errors.of(e.to_string()))?;
        }
        file.write_block(&mut output, block.count, data)
            .map_err(|e| errors.of(e))?;
    }
    Ok(output)
}

/// A buffer for the rewrite of `len` bytes, with room for edits that make values longer: a full
/// buffer doubles when it grows.
fn buffer_for(len: usize) -> Vec<u8> {
    Vec::with_capacity(len + len / 8)
}

/// An entry of a manifest list, to read and change in [`rewrite_manifest_list`].
#[derive(Debug)]
pub struct ManifestListEntryMut<'a> {
    entry: ListEntry<'a>,
    errors: &'a ParseErrors<'a>,
}

impl ManifestListEntryMut<'_> {
    /// The path of the manifest.
    #[must_use]
    pub fn manifest_path(&self) -> &str {
        self.entry.manifest_path
    }

    /// The path of the manifest, to change it.
    pub fn manifest_path_mut(&mut self) -> &mut String {
        self.entry.manifest_path
    }

    /// The size of the manifest as its writer recorded it, which some writers get wrong; `None`
    /// if missing.
    #[must_use]
    pub fn manifest_length(&self) -> Option<i64> {
        self.entry.manifest_length.as_deref().and_then(integer)
    }

    /// Changes the size of the manifest, keeping the Avro type the entry holds it in.
    ///
    /// # Errors
    /// Returns a [`ParseError`] if the entry has no size (then [`Self::manifest_length`] returns
    /// `None`), or `length` does not fit in the Avro `int` or `long` the entry holds it in.
    pub fn set_manifest_length(&mut self, length: u64) -> Result<(), ParseError> {
        set_integer(self.entry.manifest_length.as_deref_mut(), length)
            .map_err(|reason| self.errors.of(format!("field `manifest_length` {reason}")))
    }
}

/// An entry of a manifest, to read and change in [`rewrite_manifest`].
#[derive(Debug)]
pub struct ManifestEntryMut<'a> {
    entry: Entry<'a>,
    errors: &'a ParseErrors<'a>,
}

impl ManifestEntryMut<'_> {
    /// The status of the entry; `None` if missing or not a status the spec defines.
    #[must_use]
    pub fn status(&self) -> Option<ManifestStatus> {
        self.entry.status
    }

    /// The content of the entry's file, data if the entry does not say; `None` if not a content
    /// the spec defines.
    #[must_use]
    pub fn content(&self) -> Option<DataContentType> {
        self.entry.content
    }

    /// The path of the entry's file.
    #[must_use]
    pub fn file_path(&self) -> &str {
        self.entry.file_path
    }

    /// The path of the entry's file, to change it.
    pub fn file_path_mut(&mut self) -> &mut String {
        self.entry.file_path
    }

    /// The data file that a position delete file or deletion vector applies to; `None` if
    /// missing or null.
    ///
    /// # Errors
    /// Returns a [`ParseError`] if the entry holds a value that is neither null nor a string.
    pub fn referenced_data_file(&self) -> Result<Option<&str>, ParseError> {
        match self.entry.referenced_data_file.as_deref() {
            None | Some(Value::Null) => Ok(None),
            Some(Value::String(path)) => Ok(Some(path)),
            Some(other) => Err(not_a_string(self.errors, other)),
        }
    }

    /// The data file that a position delete file or deletion vector applies to, to change it;
    /// `None` if missing or null.
    ///
    /// # Errors
    /// Returns a [`ParseError`] as [`Self::referenced_data_file`] does.
    pub fn referenced_data_file_mut(&mut self) -> Result<Option<&mut String>, ParseError> {
        match self.entry.referenced_data_file.as_deref_mut() {
            None | Some(Value::Null) => Ok(None),
            Some(Value::String(path)) => Ok(Some(path)),
            Some(other) => Err(not_a_string(self.errors, other)),
        }
    }

    /// The size of the entry's file; `None` if missing.
    #[must_use]
    pub fn file_size_in_bytes(&self) -> Option<i64> {
        self.entry.file_size_in_bytes.as_deref().and_then(integer)
    }

    /// Changes the size of the entry's file, keeping the Avro type the entry holds it in.
    ///
    /// # Errors
    /// Returns a [`ParseError`] if the entry has no size (then [`Self::file_size_in_bytes`]
    /// returns `None`), or `size` does not fit in the Avro `int` or `long` the entry holds it in.
    pub fn set_file_size_in_bytes(&mut self, size: u64) -> Result<(), ParseError> {
        set_integer(self.entry.file_size_in_bytes.as_deref_mut(), size).map_err(|reason| {
            self.errors
                .of(format!("field `data_file.file_size_in_bytes` {reason}"))
        })
    }

    /// The lower bound of the column `column_id`, as the bytes of Iceberg's single-value
    /// serialization; `None` if the entry holds none. For a position delete file, the bounds of
    /// the `file_path` column, field id 2147483546, hold the range of the paths of the data files
    /// its deletes apply to.
    ///
    /// # Errors
    /// Returns a [`ParseError`] if the entry holds its lower bounds in another form than an array
    /// of records with an integer key and a value, holds more than one bound of the column, or the
    /// bound is not bytes.
    pub fn lower_bound(&self, column_id: i32) -> Result<Option<&[u8]>, ParseError> {
        self.entry
            .lower_bounds
            .get(column_id)
            .map_err(|reason| bounds_error(self.errors, LOWER, &reason))
    }

    /// The upper bound of the column `column_id`, as [`Self::lower_bound`] reads it.
    ///
    /// # Errors
    /// Returns a [`ParseError`] as [`Self::lower_bound`] does.
    pub fn upper_bound(&self, column_id: i32) -> Result<Option<&[u8]>, ParseError> {
        self.entry
            .upper_bounds
            .get(column_id)
            .map_err(|reason| bounds_error(self.errors, UPPER, &reason))
    }

    /// The lower bound of the column `column_id`, to change it; `None` if the entry holds none.
    ///
    /// # Errors
    /// Returns a [`ParseError`] as [`Self::lower_bound`] does.
    pub fn lower_bound_mut(&mut self, column_id: i32) -> Result<Option<&mut Vec<u8>>, ParseError> {
        self.entry
            .lower_bounds
            .get_mut(column_id)
            .map_err(|reason| bounds_error(self.errors, LOWER, &reason))
    }

    /// The upper bound of the column `column_id`, to change it; `None` if the entry holds none.
    ///
    /// # Errors
    /// Returns a [`ParseError`] as [`Self::upper_bound`] does.
    pub fn upper_bound_mut(&mut self, column_id: i32) -> Result<Option<&mut Vec<u8>>, ParseError> {
        self.entry
            .upper_bounds
            .get_mut(column_id)
            .map_err(|reason| bounds_error(self.errors, UPPER, &reason))
    }

    /// Removes the lower bound of the column `column_id` and returns it; `None` if the entry
    /// holds none.
    ///
    /// # Errors
    /// Returns a [`ParseError`] as [`Self::lower_bound`] does, and then keeps the bound.
    pub fn remove_lower_bound(&mut self, column_id: i32) -> Result<Option<Vec<u8>>, ParseError> {
        self.entry
            .lower_bounds
            .remove(column_id)
            .map_err(|reason| bounds_error(self.errors, LOWER, &reason))
    }

    /// Removes the upper bound of the column `column_id` and returns it; `None` if the entry
    /// holds none.
    ///
    /// # Errors
    /// Returns a [`ParseError`] as [`Self::upper_bound`] does, and then keeps the bound.
    pub fn remove_upper_bound(&mut self, column_id: i32) -> Result<Option<Vec<u8>>, ParseError> {
        self.entry
            .upper_bounds
            .remove(column_id)
            .map_err(|reason| bounds_error(self.errors, UPPER, &reason))
    }
}

const LOWER: &str = "lower_bounds";
const UPPER: &str = "upper_bounds";

fn bounds_error(errors: &ParseErrors<'_>, field: &str, reason: &str) -> ParseError {
    errors.of(format!("field `data_file.{field}` {reason}"))
}

fn not_a_string(errors: &ParseErrors<'_>, referenced_data_file: &Value) -> ParseError {
    errors.of(format!(
        "field `data_file.referenced_data_file` is not a string: {:?}",
        ValueKind::from(referenced_data_file)
    ))
}

/// Sets `integer` to `value`, keeping its Avro type.
fn set_integer(integer: Option<&mut Value>, value: u64) -> Result<(), String> {
    let missing = || "holds no integer to change".to_string();
    match integer.ok_or_else(missing)? {
        Value::Long(long) => {
            *long = i64::try_from(value)
                .map_err(|_| format!("is a long, which cannot hold {value}"))?;
        }
        Value::Int(int) => {
            *int = i32::try_from(value)
                .map_err(|_| format!("is an int, which cannot hold {value}"))?;
        }
        _ => return Err(missing()),
    }
    Ok(())
}

/// A delete of an Avro position delete file, to read and change in
/// [`rewrite_avro_position_delete_file`].
#[derive(Debug)]
pub struct PositionDeleteMut<'a> {
    file_path: &'a mut String,
}

impl PositionDeleteMut<'_> {
    /// The path of the data file that holds the deleted row.
    #[must_use]
    pub fn file_path(&self) -> &str {
        self.file_path
    }

    /// The path of the data file that holds the deleted row, to change it.
    pub fn file_path_mut(&mut self) -> &mut String {
        self.file_path
    }
}
