//! Maintenance limits that table health findings and Plus maintenance share.

/// Default target output file size: 512 `MiB`.
pub const DEFAULT_TARGET_FILE_SIZE_BYTES: u64 = 512 * 1024 * 1024;
/// Smallest accepted `target-file-size-bytes`: 32 `MiB`.
pub const MIN_TARGET_FILE_SIZE_BYTES: u64 = 32 * 1024 * 1024;
/// Largest accepted `target-file-size-bytes`: 2 `GiB`.
pub const MAX_TARGET_FILE_SIZE_BYTES: u64 = 2 * 1024 * 1024 * 1024;
/// Largest data file compaction rewrites when it sorts the file's rows, as it always does for a
/// file it re-partitions: 3 `GiB`. A larger one is skipped.
pub const MAX_SORTED_SINGLE_FILE_BYTES: u64 = 3 * 1024 * 1024 * 1024;
/// Fewest files a rewrite group needs (Java's `min-input-files`).
pub const DEFAULT_MIN_INPUT_FILES: u32 = 5;
/// Rewrite a file referenced by at least this many delete files, whatever its size, and
/// schedule after this many writer snapshots that added delete files since the last rewrite:
/// a data file collects about one delete file per such snapshot.
pub const DELETE_FILE_THRESHOLD: u32 = 3;
