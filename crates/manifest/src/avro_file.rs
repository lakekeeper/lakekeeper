//! Avro object container files, which hold manifest lists, manifests and Avro position delete
//! files: a header with the writer schema, the codec and a sync marker, then blocks of records.
//! The readers and the rewriters read them with the same checks and limits; the rewriters also
//! write blocks.

use std::{
    borrow::Cow,
    io::{Read, Write},
    str::FromStr,
    sync::Once,
};

use apache_avro::{
    Codec, Schema, reader::datum::GenericDatumReader, types::Value, util::max_allocation_bytes,
    writer::datum::GenericDatumWriter,
};
use iceberg::avro::parse_writer_schema;

use crate::error::Refusal;

/// The most bytes a compressed block of a file may decompress to. Some writers put a whole manifest
/// list into one block, so this leaves room for a list of several hundred thousand manifests. A
/// block past it is unreadable, so that one file can't make the reader hold gigabytes.
pub(crate) const MAX_BLOCK_BYTES: usize = 128 * 1024 * 1024;
/// The most bytes of a file's writer schema. A manifest's schema holds the entry fields and the
/// partition fields; a larger one is unreadable, as parsing a schema takes many times its size.
pub(crate) const MAX_SCHEMA_BYTES: usize = 1024 * 1024;

const CUT_SHORT: &str = "a block of the file is cut short or does not end with its sync marker";
const HEADER_CUT_SHORT: &str = "the header of the file is cut short";

/// Limits the memory apache-avro takes to decode a record, for the whole process, to 134,217,728
/// bytes, as for a block. A record past the limit is refused. One within it can take about three
/// times as much, as apache-avro does not count everything. iceberg-rust's own reader of manifests
/// is held to the limit for each block and each string or bytes value, not for a whole record.
///
/// The readers and rewriters of this crate call it. apache-avro keeps the first limit it is given
/// and sets its own when it is used without, so call this at the start of a program that also uses
/// apache-avro in another way, such as through iceberg-rust.
pub fn limit_avro_memory() {
    static LIMIT: Once = Once::new();
    LIMIT.call_once(|| {
        let bytes = max_allocation_bytes(MAX_BLOCK_BYTES);
        if bytes != MAX_BLOCK_BYTES {
            tracing::error!(
                "apache-avro was used before its limit was set: it decodes records of up to \
                 {bytes} bytes"
            );
        }
    });
}

/// An Avro object container file: its header with the writer schema and codec, and its blocks.
pub(crate) struct AvroFile<'a> {
    /// The header as the file holds it, from the magic to the sync marker.
    pub(crate) header: &'a [u8],
    pub(crate) schema: Schema,
    pub(crate) codec: Codec,
    pub(crate) marker: &'a [u8; 16],
    blocks: &'a [u8],
}

impl<'a> AvroFile<'a> {
    /// Reads the header of the Avro file in `bytes`: the magic, a map of metadata and the sync
    /// marker. Fails if it is cut short, names an unknown codec, or its writer schema is invalid or
    /// larger than [`MAX_SCHEMA_BYTES`]. A schema that repeats a named type, as older iceberg-rust
    /// releases wrote, or has field names Avro does not allow is read with its names repaired.
    pub(crate) fn read(bytes: &'a [u8]) -> Result<Self, Refusal> {
        const MAGIC: &[u8] = b"Obj\x01";
        limit_avro_memory();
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
            return Err(HEADER_CUT_SHORT.into());
        };
        let mut bytes_of = |key| match metadata.remove(key) {
            Some(Value::Bytes(value)) => Some(value),
            _ => None,
        };
        let schema = bytes_of("avro.schema").unwrap_or_default();
        if schema.len() > MAX_SCHEMA_BYTES {
            return Err(Refusal::too_large(format!(
                "the writer schema of the file is {} bytes, more than {MAX_SCHEMA_BYTES}",
                schema.len()
            )));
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
            header: &bytes[..bytes.len() - blocks.len()],
            schema: parse_writer_schema(&schema).map_err(|e| e.to_string())?,
            codec,
            marker,
            blocks,
        })
    }

    /// A reader of the file's records.
    pub(crate) fn reader(&self) -> Result<GenericDatumReader<'_>, Refusal> {
        GenericDatumReader::builder(&self.schema)
            .build()
            .map_err(|e| e.to_string().into())
    }

    /// Each block of the file, decompressed. Fails as [`Self::framed_blocks`] does, if a block
    /// decompresses past [`MAX_BLOCK_BYTES`], or if it says it holds more records than it has
    /// bytes.
    pub(crate) fn blocks(&self) -> impl Iterator<Item = Result<Block<'a>, Refusal>> {
        self.framed_blocks().map(|block| {
            let (count, block) = block?;
            let data = decompress(self.codec, block)?;
            // Every record of a manifest list, a manifest or a position delete file takes at least
            // one byte.
            if count > data.len() {
                return Err(format!(
                    "a block says it holds {count} records in {} bytes",
                    data.len()
                )
                .into());
            }
            Ok(Block { count, data })
        })
    }

    /// Each block of the file: its record count and its bytes, still compressed. Fails unless the
    /// file is whole blocks up to its end, each a record count, a byte size, that many bytes and
    /// the sync marker of the header.
    pub(crate) fn framed_blocks(&self) -> impl Iterator<Item = Result<(usize, &'a [u8]), String>> {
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

    /// Appends to `output` a block of `count` records, encoded in `data`: compressed with the
    /// file's codec and framed as [`Self::framed_blocks`] reads it. Fails if a reader would refuse
    /// the block as too large.
    pub(crate) fn write_block(
        &self,
        output: &mut Vec<u8>,
        count: usize,
        data: Vec<u8>,
    ) -> Result<(), Refusal> {
        if is_too_large(self.codec, data.len()) {
            return Err(Refusal::too_large(format!(
                "a rewritten block decompresses to {} bytes, more than {MAX_BLOCK_BYTES}",
                data.len()
            )));
        }
        let data = compress(self.codec, data)?;
        let long = GenericDatumWriter::builder(&Schema::Long)
            .build()
            .map_err(|e| e.to_string())?;
        for value in [count, data.len()] {
            let value = i64::try_from(value).map_err(|e| e.to_string())?;
            long.write_value(output, Value::Long(value))
                .map_err(|e| e.to_string())?;
        }
        output.extend(data);
        output.extend(self.marker);
        Ok(())
    }
}

/// A block of an Avro object container file, decompressed.
pub(crate) struct Block<'a> {
    /// The number of records the block says it holds.
    pub(crate) count: usize,
    pub(crate) data: Cow<'a, [u8]>,
}

impl Block<'_> {
    /// The block's records, decoded one at a time with `reader`, a reader of the file's schema.
    /// Fails if a record cannot be decoded, the block holds fewer bytes than its records need, or
    /// bytes follow the last one: a count that is too low would drop records without an error.
    /// Ends after the first error.
    pub(crate) fn records(
        &self,
        reader: &GenericDatumReader<'_>,
    ) -> impl Iterator<Item = Result<Value, Refusal>> {
        let count = self.count;
        let mut rest = &*self.data;
        let mut left = count;
        let mut failed = false;
        std::iter::from_fn(move || {
            if failed {
                return None;
            }
            let record = if left > 0 {
                left -= 1;
                reader
                    .read_value(&mut rest)
                    .map_err(|e| Refusal::of_record(&e))
            } else if rest.is_empty() {
                return None;
            } else {
                Err(format!(
                    "a block holds {} bytes after its {count} records",
                    rest.len()
                )
                .into())
            };
            failed = record.is_err();
            Some(record)
        })
    }
}

/// The bytes of `block`, decompressed with `codec`, at most [`MAX_BLOCK_BYTES`]. Deflate and
/// zstandard stop at the limit; a snappy block says its size up front.
fn decompress(codec: Codec, block: &[u8]) -> Result<Cow<'_, [u8]>, Refusal> {
    let decompressed = match codec {
        Codec::Null => return Ok(Cow::Borrowed(block)),
        Codec::Deflate(_) => read_to_limit(flate2::read::DeflateDecoder::new(block))
            .map_err(|e| format!("a deflate block is invalid: {e}"))?,
        Codec::Zstandard(_) => zstd::Decoder::with_buffer(block)
            .and_then(read_to_limit)
            .map_err(|e| format!("a zstandard block is invalid: {e}"))?,
        Codec::Snappy => {
            if snap::raw::decompress_len(block).is_ok_and(|len| is_too_large(codec, len)) {
                return Err(block_too_large());
            }
            let mut decompressed = block.to_vec();
            codec
                .decompress(&mut decompressed)
                .map_err(|e| e.to_string())?;
            decompressed
        }
    };
    if is_too_large(codec, decompressed.len()) {
        return Err(block_too_large());
    }
    Ok(Cow::Owned(decompressed))
}

/// `data` compressed with `codec`, deflate at flate2's default level 6, as apache-avro's default
/// deflate setting is its slowest level.
fn compress(codec: Codec, mut data: Vec<u8>) -> Result<Vec<u8>, Refusal> {
    match codec {
        Codec::Deflate(_) => {
            let mut encoder =
                flate2::write::DeflateEncoder::new(Vec::new(), flate2::Compression::default());
            encoder
                .write_all(&data)
                .and_then(|()| encoder.finish())
                .map_err(|e| format!("a deflate block cannot be compressed: {e}").into())
        }
        codec => {
            codec.compress(&mut data).map_err(|e| e.to_string())?;
            Ok(data)
        }
    }
}

/// Whether a reader refuses a block that `codec` compressed and that decompresses to `len`
/// bytes. A block of the null codec is read as the file holds it, at any size.
fn is_too_large(codec: Codec, len: usize) -> bool {
    codec != Codec::Null && len > MAX_BLOCK_BYTES
}

/// The bytes of `reader`, up to one past [`MAX_BLOCK_BYTES`].
fn read_to_limit(reader: impl Read) -> std::io::Result<Vec<u8>> {
    let mut bytes = Vec::new();
    reader
        .take(MAX_BLOCK_BYTES as u64 + 1)
        .read_to_end(&mut bytes)?;
    Ok(bytes)
}

fn block_too_large() -> Refusal {
    Refusal::too_large(format!(
        "a block decompresses to more than {MAX_BLOCK_BYTES} bytes"
    ))
}
