//! The rules by which maintenance decides what to rewrite. Table health reports what they find;
//! Lakekeeper Plus maintenance acts on it. Pure: no I/O, no clock.
#![warn(
    missing_debug_implementations,
    rust_2018_idioms,
    unreachable_pub,
    clippy::pedantic
)]
#![allow(clippy::module_name_repetitions)]
#![forbid(unsafe_code)]

pub mod compaction;
pub mod consts;
pub mod expire_snapshots;
pub mod rewrite_manifests;
mod snapshot;
pub mod table_properties;
pub mod targets;

pub use consts::*;
