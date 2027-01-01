//! Reading and rewriting Iceberg manifests from inside Lakekeeper: lenient manifest decoding, a
//! manifest reader with retries and a memory budget, the CPU-bound parse gate, progress tracking,
//! and rewriters that change values in manifest lists, manifests and Avro position delete files.
#![warn(
    missing_debug_implementations,
    rust_2018_idioms,
    unreachable_pub,
    clippy::pedantic
)]
#![allow(clippy::module_name_repetitions)]
#![forbid(unsafe_code)]

mod avro_file;
pub mod error;
pub mod manifest_decode;
mod manifest_layout;
pub mod manifest_reader;
pub mod manifest_rewrite;
pub mod parse_gate;
pub mod progress_tracker;
pub mod task;

pub use avro_file::limit_avro_decoding;
