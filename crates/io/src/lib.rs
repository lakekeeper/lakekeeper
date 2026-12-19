#![warn(
    missing_debug_implementations,
    rust_2018_idioms,
    unreachable_pub,
    clippy::pedantic
)]
#![allow(clippy::module_name_repetitions, clippy::large_enum_variant)]
#![forbid(unsafe_code)]

mod error;

use std::{future::Future, sync::Arc, time::Duration};

use bytes::Bytes;
use chrono::{DateTime, Utc};
pub use error::{
    DeleteBatchError, DeleteError, ErrorKind, IOError, InitializeClientError, InternalError,
    InvalidLocationError, ReadError, RetryableError, RetryableErrorKind, WriteError,
};
use futures::{TryStreamExt as _, stream::BoxStream};
pub use location::{ADLS_CUSTOM_SCHEMES, Location, LocationParseError, S3_CUSTOM_SCHEMES};
// Re-exported so consumers can drive `object_store_bridge::ObjectStoreBridge`
// through the `ObjectStore` trait without pinning their own `object_store` version.
#[cfg(feature = "object-store")]
pub use object_store;
pub use tokio;
pub use tryhard;
use tryhard::{RetryPolicy, backoff_strategies::BackoffStrategy};

#[cfg(feature = "storage-adls")]
pub mod adls;
#[cfg(any(
    feature = "storage-s3",
    feature = "storage-adls",
    feature = "storage-gcs"
))]
mod delete_limit;
#[cfg(feature = "storage-gcs")]
pub mod gcs;
#[cfg(feature = "storage-hf")]
pub mod hf;
mod location;
#[cfg(feature = "storage-in-memory")]
pub mod memory;

#[cfg(feature = "object-store")]
pub mod object_store_bridge;
#[cfg(feature = "storage-s3")]
pub mod s3;

#[cfg(any(
    feature = "storage-adls",
    feature = "storage-gcs",
    feature = "storage-in-memory",
    feature = "storage-s3"
))]
pub mod iceberg_bridge;

/// Bounds how long a single connect attempt to a storage backend may hang.
///
/// Without an explicit value, a stalled TCP connect runs to the OS default (tens
/// of seconds, `os error 110`) and consumes the whole retry budget in one
/// attempt. In-region connects complete well under a second, so a connect still
/// pending after this long is almost always dropped by a firewall; keeping it
/// short lets retries and callers' deadlines surface that quickly.
#[cfg(any(
    feature = "storage-s3",
    feature = "storage-adls",
    feature = "storage-gcs"
))]
pub const CONNECT_TIMEOUT: Duration = Duration::from_secs(5);

#[cfg(any(feature = "storage-s3", feature = "storage-gcs"))]
/// Fallible usize→i32 conversion with additional context for diagnostics.
pub(crate) fn safe_usize_to_i32(value: usize, context: impl Into<String>) -> Result<i32, IOError> {
    i32::try_from(value).map_err(|_| {
        IOError::new(
            ErrorKind::ConditionNotMatch,
            format!("value {value} does not fit into i32"),
            context.into(),
        )
    })
}

#[cfg(feature = "storage-adls")]
/// Fallible usize→i64 conversion with contextual diagnostics.
pub(crate) fn safe_usize_to_i64(value: usize, context: impl Into<String>) -> Result<i64, IOError> {
    i64::try_from(value).map_err(|_| {
        IOError::new(
            ErrorKind::ConditionNotMatch, // consider a more specific kind if available
            format!("value {value} does not fit into i64"),
            context.into(),
        )
    })
}

#[cfg(any(
    feature = "storage-adls",
    feature = "storage-gcs",
    feature = "storage-s3"
))]
/// Validate a remote-reported file size (i64), rejecting negative sizes and sizes
/// that do not fit into `usize` on the current platform. The `location` is used
/// for error diagnostics.
pub(crate) fn validate_file_size(size: i64, location: impl Into<String>) -> Result<usize, IOError> {
    if size < 0 {
        return Err(IOError::new(
            ErrorKind::ConditionNotMatch,
            "File size cannot be negative".to_string(),
            location.into(),
        ));
    }

    match usize::try_from(size) {
        Ok(size) => Ok(size),
        Err(_) => Err(IOError::new(
            ErrorKind::ConditionNotMatch,
            format!("File size too large for this platform: {size}"),
            location.into(),
        )),
    }
}

#[cfg(any(feature = "storage-adls", feature = "storage-s3"))]
/// Iterator over `(chunk_index, byte_range)` pairs that partition `[0, total)`
/// into windows of at most `chunk_size`. The last range may be shorter when
/// `total` is not a multiple of `chunk_size`. Returns an empty iterator when
/// `total == 0`.
///
/// Pair with `Bytes::slice(range)` for zero-copy chunking of a one-shot
/// write input. S3 multipart uploads and ADLS appends share this chunk-iteration
/// shape.
pub(crate) fn chunk_ranges(
    total: usize,
    chunk_size: usize,
) -> impl Iterator<Item = (usize, std::ops::Range<usize>)> {
    let total_chunks = total.div_ceil(chunk_size);
    (0..total_chunks).map(move |i| {
        let start = i * chunk_size;
        let end = (start + chunk_size).min(total);
        (i, start..end)
    })
}

#[cfg(any(
    feature = "storage-adls",
    feature = "storage-gcs",
    feature = "storage-s3"
))]
/// Converts a backend-reported file size from `i64` to `u64` for use in
/// [`FileInfo::size`]. Negative sizes are unexpected — they indicate a
/// protocol or parser bug in the backend SDK — so we emit a warning and
/// return `None` rather than propagating an error. This keeps a malformed
/// entry from failing an entire list page or a single `metadata` call.
pub(crate) fn size_to_u64(raw: i64, location: &str) -> Option<u64> {
    u64::try_from(raw)
        .inspect_err(|e| {
            tracing::warn!(
                size = raw,
                location,
                error = %e,
                "Storage backend reported invalid object size; \
                 size will be omitted from FileInfo"
            );
        })
        .ok()
}

#[derive(Debug, Copy, Clone, PartialEq, Eq, Hash, strum_macros::Display)]
pub enum OperationType {
    Delete,
    DeleteBatch,
    Read,
    Write,
    List,
}

/// Outcome of [`LakekeeperStorage::remove_empty_directory`].
#[derive(Debug, Copy, Clone, PartialEq, Eq, strum_macros::Display)]
pub enum RemoveEmptyDirectoryOutcome {
    /// The directory was empty and has been removed.
    Removed,
    /// The directory has entries and was left in place.
    NotEmpty,
    /// No directory exists at the path: it is absent, a file, or was replaced concurrently.
    NotFound,
    /// The backend does not implement directory removal.
    Unsupported,
}

#[derive(Debug, Clone, derive_more::From)]
pub enum StorageBackend {
    #[cfg(feature = "storage-s3")]
    S3(crate::s3::S3Storage),
    #[cfg(feature = "storage-in-memory")]
    Memory(crate::memory::MemoryStorage),
    #[cfg(feature = "storage-adls")]
    Adls(crate::adls::AdlsStorage),
    #[cfg(feature = "storage-gcs")]
    Gcs(crate::gcs::GcsStorage),
    #[cfg(feature = "storage-hf")]
    Hf(crate::hf::HfStorage),
}

#[derive(Debug, Clone, Eq, PartialEq)]
pub struct RetryConfig<B, E>
where
    for<'a> B: BackoffStrategy<'a, E>,
    for<'a> <B as BackoffStrategy<'a, E>>::Output: Into<RetryPolicy>,
    B: Send,
{
    retries: u32,
    backoff_strategy: B,
    max_delay: Option<Duration>,
    phantom: std::marker::PhantomData<E>,
}

impl<B, E> RetryConfig<B, E>
where
    for<'a> B: BackoffStrategy<'a, E>,
    for<'a> <B as BackoffStrategy<'a, E>>::Output: Into<RetryPolicy>,
    B: Send + Clone,
{
    pub fn new(retries: u32, backoff_strategy: B) -> Self {
        Self {
            retries,
            backoff_strategy,
            max_delay: None,
            phantom: std::marker::PhantomData,
        }
    }

    #[must_use]
    pub fn with_max_delay(mut self, max_delay: Duration) -> Self {
        self.max_delay = Some(max_delay);
        self
    }

    pub fn retries(&self) -> u32 {
        self.retries
    }

    pub fn backoff_strategy(&self) -> B {
        self.backoff_strategy.clone()
    }

    pub fn max_delay(&self) -> Option<Duration> {
        self.max_delay
    }
}

#[derive(Debug, Clone)]
pub struct FileInfo {
    last_modified: Option<DateTime<Utc>>,
    location: Location,
    size: Option<u64>,
    e_tag: Option<String>,
    version: Option<String>,
}

impl FileInfo {
    #[must_use]
    pub fn new(
        last_modified: Option<DateTime<Utc>>,
        location: Location,
        size: Option<u64>,
    ) -> Self {
        Self {
            last_modified,
            location,
            size,
            e_tag: None,
            version: None,
        }
    }

    /// Attach the backend's entity tag (`ETag`) for this object.
    #[must_use]
    pub fn with_e_tag(mut self, e_tag: Option<String>) -> Self {
        self.e_tag = e_tag;
        self
    }

    /// Attach the version of this object the backend reported.
    #[must_use]
    pub fn with_version(mut self, version: Option<String>) -> Self {
        self.version = version;
        self
    }

    #[must_use]
    pub fn last_modified(&self) -> Option<DateTime<Utc>> {
        self.last_modified
    }

    #[must_use]
    pub fn location(&self) -> &Location {
        &self.location
    }

    /// Object size in bytes. `None` if the storage backend did not surface
    /// a size for this entry (e.g. backends that omit the field, or
    /// directory-style entries without a content length).
    #[must_use]
    pub fn size(&self) -> Option<u64> {
        self.size
    }

    /// The object's entity tag (`ETag`), if the backend surfaced one. An opaque
    /// identity: it is not a content hash for multipart uploads or encrypted objects,
    /// and on GCS it also changes when only the object's metadata changes.
    #[must_use]
    pub fn e_tag(&self) -> Option<&str> {
        self.e_tag.as_deref()
    }

    /// The version of the object: the S3 version id or the GCS generation. `None` where
    /// the backend reported none, and for S3's `"null"` version, which the next write to
    /// the key replaces; [`LakekeeperStorage::list_versions`] lists that version as
    /// `"null"`. S3 listings carry no version, so entries from [`LakekeeperStorage::list`]
    /// have none there. A GCS generation stays readable after the next write to the key
    /// only in a bucket with object versioning.
    #[must_use]
    pub fn version(&self) -> Option<&str> {
        self.version.as_deref()
    }
}

/// What a backend reported about the object a write created.
#[derive(Debug, Clone, Default, PartialEq, Eq, typed_builder::TypedBuilder)]
#[non_exhaustive]
pub struct WriteOutcome {
    /// The object's entity tag, as [`FileInfo::e_tag`].
    #[builder(default)]
    pub e_tag: Option<String>,
    /// The version the write created, as [`FileInfo::version`]: `None` on an unversioned
    /// or versioning-suspended S3 bucket. On GCS it is set without object versioning too,
    /// but the next write to the key replaces that generation.
    #[builder(default)]
    pub version: Option<String>,
}

/// Tags of one object version, by key.
pub type ObjectTags = std::collections::BTreeMap<String, String>;

/// Most tags one object version can carry.
pub const MAX_OBJECT_TAGS: usize = 10;
/// Longest tag key, in characters.
pub const MAX_TAG_KEY_CHARS: usize = 128;
/// Longest tag value, in characters.
pub const MAX_TAG_VALUE_CHARS: usize = 256;

/// Check `tags` against the limits S3 applies to the tags of one object version: at most
/// [`MAX_OBJECT_TAGS`] tags, non-empty keys of at most [`MAX_TAG_KEY_CHARS`] characters,
/// values of at most [`MAX_TAG_VALUE_CHARS`] characters, and no key in the reserved
/// `aws:` namespace. The characters S3 allows differ between providers and are left to
/// the provider.
///
/// # Errors
/// [`ErrorKind::ConditionNotMatch`] naming the first violation.
pub fn validate_tags(tags: &ObjectTags, location: &str) -> Result<(), IOError> {
    let invalid = |reason: String| {
        Err(IOError::new(
            ErrorKind::ConditionNotMatch,
            reason,
            location.to_string(),
        ))
    };
    if tags.len() > MAX_OBJECT_TAGS {
        return invalid(format!(
            "An object version carries at most {MAX_OBJECT_TAGS} tags, got {}",
            tags.len()
        ));
    }
    for (key, value) in tags {
        let key_chars = key.chars().count();
        if key_chars == 0 || key_chars > MAX_TAG_KEY_CHARS {
            return invalid(format!(
                "Tag key `{key}` must have 1 to {MAX_TAG_KEY_CHARS} characters"
            ));
        }
        if key.starts_with("aws:") {
            return invalid(format!(
                "Tag key `{key}` is in the reserved `aws:` namespace"
            ));
        }
        if value.chars().count() > MAX_TAG_VALUE_CHARS {
            return invalid(format!(
                "The value of tag `{key}` has more than {MAX_TAG_VALUE_CHARS} characters"
            ));
        }
    }
    Ok(())
}

/// One entry of [`LakekeeperStorage::list_versions`].
#[derive(Debug, Clone, PartialEq, Eq)]
#[non_exhaustive]
pub enum ObjectVersionEntry {
    Version(ObjectVersion),
    DeleteMarker(DeleteMarker),
}

impl ObjectVersionEntry {
    #[must_use]
    pub fn location(&self) -> &Location {
        match self {
            Self::Version(v) => &v.location,
            Self::DeleteMarker(m) => &m.location,
        }
    }

    #[must_use]
    pub fn version(&self) -> &str {
        match self {
            Self::Version(v) => &v.version,
            Self::DeleteMarker(m) => &m.version,
        }
    }

    #[must_use]
    pub fn is_latest(&self) -> bool {
        match self {
            Self::Version(v) => v.is_latest,
            Self::DeleteMarker(m) => m.is_latest,
        }
    }
}

/// A stored version of an object.
#[derive(Debug, Clone, PartialEq, Eq, typed_builder::TypedBuilder)]
#[non_exhaustive]
pub struct ObjectVersion {
    pub location: Location,
    /// The S3 version id or the GCS generation. S3 lists an object written while
    /// versioning was off or suspended as `"null"`: that version can be read, but the
    /// next such write to the key replaces it.
    pub version: String,
    #[builder(default)]
    pub e_tag: Option<String>,
    #[builder(default)]
    pub size: Option<u64>,
    #[builder(default)]
    pub last_modified: Option<DateTime<Utc>>,
    /// Whether this is the current version of its key.
    pub is_latest: bool,
}

/// A delete marker: the version a delete on a versioned S3 bucket creates.
#[derive(Debug, Clone, PartialEq, Eq, typed_builder::TypedBuilder)]
#[non_exhaustive]
pub struct DeleteMarker {
    pub location: Location,
    pub version: String,
    #[builder(default)]
    pub last_modified: Option<DateTime<Utc>>,
    /// Whether the marker is the current version of its key, so the key reads as absent.
    pub is_latest: bool,
}

/// A deleted GCS generation the bucket's soft-delete policy still keeps.
#[derive(Debug, Clone, PartialEq, Eq, typed_builder::TypedBuilder)]
#[non_exhaustive]
pub struct SoftDeletedVersion {
    pub location: Location,
    /// The GCS generation.
    pub version: String,
    #[builder(default)]
    pub e_tag: Option<String>,
    #[builder(default)]
    pub size: Option<u64>,
    #[builder(default)]
    pub last_modified: Option<DateTime<Utc>>,
    /// When the generation was deleted.
    #[builder(default)]
    pub soft_delete_time: Option<DateTime<Utc>>,
    /// When the generation is deleted permanently; it can be restored until then.
    #[builder(default)]
    pub hard_delete_time: Option<DateTime<Utc>>,
    /// Tells apart soft-deleted objects of an HNS bucket that share a name and a
    /// generation. GCS sets it only on HNS buckets.
    #[builder(default)]
    pub restore_token: Option<String>,
}

/// The error a backend returns for an operation it does not implement.
pub(crate) fn unsupported(operation: &str, path: &str) -> IOError {
    IOError::new(
        ErrorKind::Unsupported,
        format!("{operation} is not supported by this storage backend"),
        path.to_string(),
    )
}

/// The result of [`LakekeeperStorage::read`]: the object's bytes plus the
/// [`FileInfo`] the backend surfaced while fetching them.
///
/// A read already yields the object metadata (S3 and ADLS take it from the
/// response of the GET that returns the first bytes, or from the `HEAD` they
/// send when that response does not give the object size, as for an empty
/// object; GCS takes it from the `head` the download is pinned to, and the
/// in-memory backend holds it directly), so
/// returning it here lets callers get the bytes and the metadata
/// (`last_modified`, `size`, `e_tag`) in one call — a separate
/// [`LakekeeperStorage::metadata`] request is not needed.
#[derive(Debug, Clone)]
pub struct ObjectRead {
    /// The object's bytes.
    pub bytes: Bytes,
    /// Metadata surfaced while reading the object.
    pub info: FileInfo,
}

/// Streaming file writer.
///
/// Always call `close().await` for deterministic finalization and cleanup.
///
/// Implementations may provide `Drop`, but this should be considered
/// a best-effort cancel/abort of upload, not `close` (finalization) of upload.
/// Note that `Drop` may fail in a shutdown race situation with Tokio Runtime.
#[cfg(any(
    feature = "storage-adls",
    feature = "storage-gcs",
    feature = "storage-hf",
    feature = "storage-in-memory",
    feature = "storage-s3"
))]
#[async_trait::async_trait]
pub trait LakekeeperFileWrite: std::fmt::Debug + Send + Sync + 'static {
    /// Append bytes to the file. Implementations may buffer locally and
    /// only contact the backend once an internal threshold is reached.
    async fn write(&mut self, bytes: Bytes) -> Result<(), WriteError>;

    /// Finalise the file and return what the backend reported about it.
    /// Calling `close` on an already-closed writer returns an error.
    async fn close(&mut self) -> Result<WriteOutcome, WriteError>;
}

#[async_trait::async_trait]
pub trait LakekeeperStorage
where
    Self: std::fmt::Debug + Send + Sync + 'static,
{
    /// Deletes file.
    ///
    /// # Arguments
    ///
    /// * path: It should be *absolute* path starting with scheme string
    async fn delete(&self, path: &str) -> Result<(), DeleteError>;

    /// Deletes files in batch.
    ///
    /// # Arguments
    ///
    /// * paths: Absolute paths to delete, each starting with a scheme string.
    ///
    /// # Returns
    /// * A future that resolves to a result containing either:
    ///   - `Ok(())` if all deletions were successful.
    ///   - `Err(DeleteBatchError)` if any deletion failed.
    async fn delete_batch(&self, paths: &[String]) -> Result<(), DeleteBatchError>;

    /// Write the provided data to the specified path and return what the backend
    /// reported about the object it created.
    async fn write(&self, path: &str, bytes: Bytes) -> Result<WriteOutcome, WriteError>;

    /// Return a `LakekeeperFileWrite` that can be used to `write` a file chunk by chunk until
    /// it is `closed`.
    ///
    /// `LakekeeperFileWrite` needs an inner state that depends on the backend, so it is
    /// feature-gated for those backends that provide an implementation.
    #[cfg(any(
        feature = "storage-adls",
        feature = "storage-gcs",
        feature = "storage-hf",
        feature = "storage-in-memory",
        feature = "storage-s3"
    ))]
    async fn writer(&self, path: &str) -> Result<Box<dyn crate::LakekeeperFileWrite>, WriteError>;

    /// Read a file from the specified path, possibly in chunks.
    ///
    /// Returns the bytes together with the [`FileInfo`] the backend surfaced
    /// while reading, so callers avoid a separate [`LakekeeperStorage::metadata`]
    /// round-trip when they need both.
    ///
    /// # Arguments
    /// path: It should be an absolute path starting with scheme string.
    async fn read(&self, path: &str) -> Result<ObjectRead, ReadError>;

    /// Read a file from the specified path with a single request.
    ///
    /// # Arguments
    /// path: It should be an absolute path starting with scheme string.
    async fn read_single(&self, path: &str) -> Result<Bytes, ReadError>;

    /// Read a contiguous byte range from the specified path.
    ///
    /// # Arguments
    /// path: It should be an absolute path starting with scheme string.
    /// range: Half-open `[start, end)` interval over the file's bytes.
    async fn read_range(&self, path: &str, range: std::ops::Range<u64>)
    -> Result<Bytes, ReadError>;

    /// Retrieve metadata about a file at the given path.
    ///
    /// Returns a [`FileInfo`] populated with the fields the backend exposes
    /// (e.g. `size`, `last_modified`).
    ///
    /// # Arguments
    /// path: It should be an absolute path starting with scheme string.
    async fn metadata(&self, path: &str) -> Result<FileInfo, ReadError>;

    /// Check whether a file exists at the given path.
    ///
    /// Default implementation calls [`LakekeeperStorage::metadata`] and maps
    /// `ErrorKind::NotFound` to `Ok(false)`. Backends with a cheaper
    /// existence check should override this method.
    async fn exists(&self, path: &str) -> Result<bool, ReadError> {
        match self.metadata(path).await {
            Ok(_) => Ok(true),
            Err(ReadError::IOError(e)) if e.kind() == ErrorKind::NotFound => Ok(false),
            Err(e) => Err(e),
        }
    }

    /// List files for this prefix.
    /// If the provided location does not end with a slash, the slash will be added automatically.
    /// Retries are handled internally.
    async fn list(
        &self,
        path: &str,
        page_size: Option<usize>,
    ) -> Result<BoxStream<'_, Result<Vec<FileInfo>, IOError>>, InvalidLocationError>;

    /// `true` if nothing is stored under this prefix. A trailing slash is added like in
    /// [`Self::list`].
    ///
    /// Counts every listed entry, also names that are not a valid [`Location`] and that
    /// [`Self::list`] therefore leaves out. Backends whose `list` leaves entries out override this.
    async fn is_directory_empty(&self, path: &str) -> Result<bool, ReadError> {
        Ok(pages_are_empty(self.list(path, Some(1)).await?).await?)
    }

    /// Remove a directory and all of its contents under the given prefix.
    ///
    /// Default implementation collects all objcts under given prefix before deletion
    /// to avoid `list` to miss objects if a backend is using remote pagination.
    /// `list`ed objects are removed with `.delete_batch`.
    ///
    /// If a storage backend has an actual recursive delete function, this method
    /// should be implemented on the concrete storage backends' implementation.
    async fn remove_all(&self, path: &str) -> Result<(), DeleteError> {
        let locations = self
            .list(path, None)
            .await
            .map_err(|e| {
                DeleteError::InvalidLocation(
                    e.with_context("Remove all operation failed when listing files"),
                )
            })?
            .try_fold(Vec::new(), async |mut out, file_infos| {
                out.extend(file_infos.iter().map(|fi| fi.location().to_string()));
                Ok(out)
            })
            .await
            .map_err(|e| {
                DeleteError::IOError(
                    e.with_context("Remove all operation failed when listing files"),
                )
            })?;
        self.delete_batch(&locations).await.map_err(|e| match e {
            DeleteBatchError::InvalidLocation(invalid_location) => DeleteError::InvalidLocation(
                invalid_location.with_context("Remove all operation failed when deleting files"),
            ),
            DeleteBatchError::IOError(ioerror) => DeleteError::IOError(
                ioerror.with_context("Remove all operation failed when deleting files"),
            ),
        })
    }

    /// Remove the directory at the absolute `path` (trailing slash optional) if it is empty.
    ///
    /// The emptiness check and the removal are one atomic operation on the backend. The default
    /// returns [`RemoveEmptyDirectoryOutcome::Unsupported`] without touching storage; backends
    /// with native empty-directory deletion override it.
    async fn remove_empty_directory(
        &self,
        _path: &str,
    ) -> Result<RemoveEmptyDirectoryOutcome, DeleteError> {
        Ok(RemoveEmptyDirectoryOutcome::Unsupported)
    }

    /// Read one version of the file at `path`, as [`LakekeeperStorage::read`] does for the
    /// current one. `version` is a version as the backend reports it, for example in
    /// [`WriteOutcome::version`].
    ///
    /// A version the key does not have, or a delete marker, fails with
    /// [`ErrorKind::NotFound`]; a value the backend cannot take as a version id fails with
    /// [`ErrorKind::ConditionNotMatch`], as does a response for a version other than the
    /// requested one.
    ///
    /// The default fails with [`ErrorKind::Unsupported`].
    async fn read_version(&self, path: &str, _version: &str) -> Result<ObjectRead, ReadError> {
        Err(unsupported("Reading an object version", path).into())
    }

    /// Retrieve metadata about one version of the file at `path`, as
    /// [`LakekeeperStorage::metadata`] does for the current one. Errors as for
    /// [`LakekeeperStorage::read_version`].
    ///
    /// The default fails with [`ErrorKind::Unsupported`].
    async fn metadata_version(&self, path: &str, _version: &str) -> Result<FileInfo, ReadError> {
        Err(unsupported("Reading object version metadata", path).into())
    }

    /// Read a byte range of one version of the file at `path`, as
    /// [`LakekeeperStorage::read_range`] does for the current one. Errors as for
    /// [`LakekeeperStorage::read_version`].
    ///
    /// The default fails with [`ErrorKind::Unsupported`].
    async fn read_range_version(
        &self,
        path: &str,
        _version: &str,
        _range: std::ops::Range<u64>,
    ) -> Result<Bytes, ReadError> {
        Err(unsupported("Reading an object version", path).into())
    }

    /// Read a byte range of the object at `path` that `info` describes, for example
    /// metadata from [`LakekeeperStorage::metadata`] or an entry of
    /// [`LakekeeperStorage::list`].
    ///
    /// On S3 and ADLS the read is pinned to the `ETag` of `info` and not to a version: it
    /// fails with [`ErrorKind::ConditionNotMatch`] if the object's `ETag` changed since, which
    /// on ADLS a write of only the path's metadata or properties also does. On S3 this needs
    /// no permission to read object versions. Without an `ETag` in `info`, both read as
    /// [`LakekeeperStorage::read_range`] does.
    ///
    /// On GCS the read is pinned to the generation `info` names: it fails with
    /// [`ErrorKind::ConditionNotMatch`] once an overwrite replaced that generation. A bucket
    /// with object versioning keeps the replaced generation, and the read returns its bytes.
    ///
    /// The default reads the version `info` names, or the current object, unpinned, if it
    /// names none. The in-memory backend uses the default, and its listings name no version.
    async fn read_range_of(
        &self,
        path: &str,
        info: &FileInfo,
        range: std::ops::Range<u64>,
    ) -> Result<Bytes, ReadError> {
        match info.version() {
            Some(version) => self.read_range_version(path, version, range).await,
            None => self.read_range(path, range).await,
        }
    }

    /// List every version and delete marker of every object under this prefix, in pages.
    ///
    /// Entries are ordered by key, and newest first within a key;
    /// [`ObjectVersionEntry::is_latest`] marks the current version. On S3, a version and a
    /// delete marker with the same modification time keep no defined order. A key that
    /// [`Location`] cannot represent fails the listing. A trailing slash is added to
    /// `path` as for [`LakekeeperStorage::list`]. Retries are handled internally.
    ///
    /// `page_size` is a hint: GCS keeps all generations of a key on one page, so a page
    /// can hold more entries.
    ///
    /// The default fails with [`ErrorKind::Unsupported`].
    async fn list_versions(
        &self,
        path: &str,
        _page_size: Option<usize>,
    ) -> Result<BoxStream<'_, Result<Vec<ObjectVersionEntry>, IOError>>, ReadError> {
        Err(unsupported("Listing object versions", path).into())
    }

    /// List the soft-deleted generations of every object under this prefix, in pages.
    /// [`LakekeeperStorage::list_versions`] does not include them.
    ///
    /// Entries are ordered by key. A key that [`Location`] cannot represent fails the
    /// listing. A trailing slash is added to `path` as for [`LakekeeperStorage::list`].
    /// Retries are handled internally.
    ///
    /// The default fails with [`ErrorKind::Unsupported`].
    async fn list_soft_deleted(
        &self,
        path: &str,
        _page_size: Option<usize>,
    ) -> Result<BoxStream<'_, Result<Vec<SoftDeletedVersion>, IOError>>, ReadError> {
        Err(unsupported("Listing soft-deleted objects", path).into())
    }

    /// The tags of the object at `path`: of the version `version`, or of the current
    /// object if `version` is `None`. Errors as for [`LakekeeperStorage::read_version`].
    ///
    /// The default fails with [`ErrorKind::Unsupported`].
    async fn get_tags(&self, path: &str, _version: Option<&str>) -> Result<ObjectTags, ReadError> {
        Err(unsupported("Object tagging", path).into())
    }

    /// Replace the tags of the object at `path`, of the version `version` or of the current
    /// object, with `tags`. A tag set outside the limits [`validate_tags`] checks fails with
    /// [`ErrorKind::ConditionNotMatch`].
    ///
    /// The default fails with [`ErrorKind::Unsupported`].
    async fn put_tags(
        &self,
        path: &str,
        _version: Option<&str>,
        _tags: &ObjectTags,
    ) -> Result<(), WriteError> {
        Err(unsupported("Object tagging", path).into())
    }

    /// Remove all tags of the object at `path`, of the version `version` or of the current
    /// object.
    ///
    /// The default fails with [`ErrorKind::Unsupported`].
    async fn remove_tags(&self, path: &str, _version: Option<&str>) -> Result<(), WriteError> {
        Err(unsupported("Object tagging", path).into())
    }
}

#[async_trait::async_trait]
impl LakekeeperStorage for StorageBackend {
    async fn delete(&self, path: &str) -> Result<(), DeleteError> {
        match self {
            #[cfg(feature = "storage-s3")]
            StorageBackend::S3(s3_storage) => s3_storage.delete(path).await,
            #[cfg(feature = "storage-in-memory")]
            StorageBackend::Memory(memory_storage) => memory_storage.delete(path).await,
            #[cfg(feature = "storage-adls")]
            StorageBackend::Adls(adls_storage) => adls_storage.delete(path).await,
            #[cfg(feature = "storage-gcs")]
            StorageBackend::Gcs(gcs_storage) => gcs_storage.delete(path).await,
            #[cfg(feature = "storage-hf")]
            StorageBackend::Hf(hf_storage) => hf_storage.delete(path).await,
        }
    }

    async fn delete_batch(&self, paths: &[String]) -> Result<(), DeleteBatchError> {
        match self {
            #[cfg(feature = "storage-s3")]
            StorageBackend::S3(s3_storage) => s3_storage.delete_batch(paths).await,
            #[cfg(feature = "storage-in-memory")]
            StorageBackend::Memory(memory_storage) => memory_storage.delete_batch(paths).await,
            #[cfg(feature = "storage-adls")]
            StorageBackend::Adls(adls_storage) => adls_storage.delete_batch(paths).await,
            #[cfg(feature = "storage-gcs")]
            StorageBackend::Gcs(gcs_storage) => gcs_storage.delete_batch(paths).await,
            #[cfg(feature = "storage-hf")]
            StorageBackend::Hf(hf_storage) => hf_storage.delete_batch(paths).await,
        }
    }

    async fn write(&self, path: &str, bytes: Bytes) -> Result<WriteOutcome, WriteError> {
        match self {
            #[cfg(feature = "storage-s3")]
            StorageBackend::S3(s3_storage) => s3_storage.write(path, bytes).await,
            #[cfg(feature = "storage-in-memory")]
            StorageBackend::Memory(memory_storage) => memory_storage.write(path, bytes).await,
            #[cfg(feature = "storage-adls")]
            StorageBackend::Adls(adls_storage) => adls_storage.write(path, bytes).await,
            #[cfg(feature = "storage-gcs")]
            StorageBackend::Gcs(gcs_storage) => gcs_storage.write(path, bytes).await,
            #[cfg(feature = "storage-hf")]
            StorageBackend::Hf(hf_storage) => hf_storage.write(path, bytes).await,
        }
    }

    #[cfg(any(
        feature = "storage-adls",
        feature = "storage-gcs",
        feature = "storage-hf",
        feature = "storage-in-memory",
        feature = "storage-s3"
    ))]
    async fn writer(&self, path: &str) -> Result<Box<dyn crate::LakekeeperFileWrite>, WriteError> {
        match self {
            #[cfg(feature = "storage-s3")]
            StorageBackend::S3(s3_storage) => s3_storage.writer(path).await,
            #[cfg(feature = "storage-in-memory")]
            StorageBackend::Memory(memory_storage) => memory_storage.writer(path).await,
            #[cfg(feature = "storage-adls")]
            StorageBackend::Adls(adls_storage) => adls_storage.writer(path).await,
            #[cfg(feature = "storage-gcs")]
            StorageBackend::Gcs(gcs_storage) => gcs_storage.writer(path).await,
            #[cfg(feature = "storage-hf")]
            StorageBackend::Hf(hf_storage) => hf_storage.writer(path).await,
        }
    }

    async fn read(&self, path: &str) -> Result<ObjectRead, ReadError> {
        match self {
            #[cfg(feature = "storage-s3")]
            StorageBackend::S3(s3_storage) => s3_storage.read(path).await,
            #[cfg(feature = "storage-in-memory")]
            StorageBackend::Memory(memory_storage) => memory_storage.read(path).await,
            #[cfg(feature = "storage-adls")]
            StorageBackend::Adls(adls_storage) => adls_storage.read(path).await,
            #[cfg(feature = "storage-gcs")]
            StorageBackend::Gcs(gcs_storage) => gcs_storage.read(path).await,
            #[cfg(feature = "storage-hf")]
            StorageBackend::Hf(hf_storage) => hf_storage.read(path).await,
        }
    }

    async fn read_single(&self, path: &str) -> Result<Bytes, ReadError> {
        match self {
            #[cfg(feature = "storage-s3")]
            StorageBackend::S3(s3_storage) => s3_storage.read_single(path).await,
            #[cfg(feature = "storage-in-memory")]
            StorageBackend::Memory(memory_storage) => memory_storage.read_single(path).await,
            #[cfg(feature = "storage-adls")]
            StorageBackend::Adls(adls_storage) => adls_storage.read_single(path).await,
            #[cfg(feature = "storage-gcs")]
            StorageBackend::Gcs(gcs_storage) => gcs_storage.read_single(path).await,
            #[cfg(feature = "storage-hf")]
            StorageBackend::Hf(hf_storage) => hf_storage.read_single(path).await,
        }
    }

    async fn read_range(
        &self,
        path: &str,
        range: std::ops::Range<u64>,
    ) -> Result<Bytes, ReadError> {
        match self {
            #[cfg(feature = "storage-s3")]
            StorageBackend::S3(s3_storage) => s3_storage.read_range(path, range).await,
            #[cfg(feature = "storage-in-memory")]
            StorageBackend::Memory(memory_storage) => memory_storage.read_range(path, range).await,
            #[cfg(feature = "storage-adls")]
            StorageBackend::Adls(adls_storage) => adls_storage.read_range(path, range).await,
            #[cfg(feature = "storage-gcs")]
            StorageBackend::Gcs(gcs_storage) => gcs_storage.read_range(path, range).await,
            #[cfg(feature = "storage-hf")]
            StorageBackend::Hf(hf_storage) => hf_storage.read_range(path, range).await,
        }
    }

    async fn metadata(&self, path: &str) -> Result<FileInfo, ReadError> {
        match self {
            #[cfg(feature = "storage-s3")]
            StorageBackend::S3(s3_storage) => s3_storage.metadata(path).await,
            #[cfg(feature = "storage-in-memory")]
            StorageBackend::Memory(memory_storage) => memory_storage.metadata(path).await,
            #[cfg(feature = "storage-adls")]
            StorageBackend::Adls(adls_storage) => adls_storage.metadata(path).await,
            #[cfg(feature = "storage-gcs")]
            StorageBackend::Gcs(gcs_storage) => gcs_storage.metadata(path).await,
            #[cfg(feature = "storage-hf")]
            StorageBackend::Hf(hf_storage) => hf_storage.metadata(path).await,
        }
    }

    async fn list(
        &self,
        path: &str,
        page_size: Option<usize>,
    ) -> Result<BoxStream<'_, Result<Vec<FileInfo>, IOError>>, InvalidLocationError> {
        match self {
            #[cfg(feature = "storage-s3")]
            StorageBackend::S3(s3_storage) => s3_storage.list(path, page_size).await,
            #[cfg(feature = "storage-in-memory")]
            StorageBackend::Memory(memory_storage) => memory_storage.list(path, page_size).await,
            #[cfg(feature = "storage-adls")]
            StorageBackend::Adls(adls_storage) => adls_storage.list(path, page_size).await,
            #[cfg(feature = "storage-gcs")]
            StorageBackend::Gcs(gcs_storage) => gcs_storage.list(path, page_size).await,
            #[cfg(feature = "storage-hf")]
            StorageBackend::Hf(hf_storage) => hf_storage.list(path, page_size).await,
        }
    }

    async fn is_directory_empty(&self, path: &str) -> Result<bool, ReadError> {
        match self {
            #[cfg(feature = "storage-s3")]
            StorageBackend::S3(s3_storage) => s3_storage.is_directory_empty(path).await,
            #[cfg(feature = "storage-in-memory")]
            StorageBackend::Memory(memory_storage) => memory_storage.is_directory_empty(path).await,
            #[cfg(feature = "storage-adls")]
            StorageBackend::Adls(adls_storage) => adls_storage.is_directory_empty(path).await,
            #[cfg(feature = "storage-gcs")]
            StorageBackend::Gcs(gcs_storage) => gcs_storage.is_directory_empty(path).await,
            #[cfg(feature = "storage-hf")]
            StorageBackend::Hf(hf_storage) => hf_storage.is_directory_empty(path).await,
        }
    }

    async fn remove_all(&self, path: &str) -> Result<(), DeleteError> {
        match self {
            #[cfg(feature = "storage-s3")]
            StorageBackend::S3(s3_storage) => s3_storage.remove_all(path).await,
            #[cfg(feature = "storage-in-memory")]
            StorageBackend::Memory(memory_storage) => memory_storage.remove_all(path).await,
            #[cfg(feature = "storage-adls")]
            StorageBackend::Adls(adls_storage) => adls_storage.remove_all(path).await,
            #[cfg(feature = "storage-gcs")]
            StorageBackend::Gcs(gcs_storage) => gcs_storage.remove_all(path).await,
            #[cfg(feature = "storage-hf")]
            StorageBackend::Hf(hf_storage) => hf_storage.remove_all(path).await,
        }
    }

    async fn remove_empty_directory(
        &self,
        path: &str,
    ) -> Result<RemoveEmptyDirectoryOutcome, DeleteError> {
        match self {
            #[cfg(feature = "storage-s3")]
            StorageBackend::S3(s3_storage) => s3_storage.remove_empty_directory(path).await,
            #[cfg(feature = "storage-in-memory")]
            StorageBackend::Memory(memory_storage) => {
                memory_storage.remove_empty_directory(path).await
            }
            #[cfg(feature = "storage-adls")]
            StorageBackend::Adls(adls_storage) => adls_storage.remove_empty_directory(path).await,
            #[cfg(feature = "storage-gcs")]
            StorageBackend::Gcs(gcs_storage) => gcs_storage.remove_empty_directory(path).await,
            #[cfg(feature = "storage-hf")]
            StorageBackend::Hf(hf_storage) => hf_storage.remove_empty_directory(path).await,
        }
    }

    async fn read_version(&self, path: &str, version: &str) -> Result<ObjectRead, ReadError> {
        match self {
            #[cfg(feature = "storage-s3")]
            StorageBackend::S3(s3_storage) => s3_storage.read_version(path, version).await,
            #[cfg(feature = "storage-in-memory")]
            StorageBackend::Memory(memory_storage) => {
                memory_storage.read_version(path, version).await
            }
            #[cfg(feature = "storage-adls")]
            StorageBackend::Adls(adls_storage) => adls_storage.read_version(path, version).await,
            #[cfg(feature = "storage-gcs")]
            StorageBackend::Gcs(gcs_storage) => gcs_storage.read_version(path, version).await,
            #[cfg(feature = "storage-hf")]
            StorageBackend::Hf(hf_storage) => hf_storage.read_version(path, version).await,
        }
    }

    async fn metadata_version(&self, path: &str, version: &str) -> Result<FileInfo, ReadError> {
        match self {
            #[cfg(feature = "storage-s3")]
            StorageBackend::S3(s3_storage) => s3_storage.metadata_version(path, version).await,
            #[cfg(feature = "storage-in-memory")]
            StorageBackend::Memory(memory_storage) => {
                memory_storage.metadata_version(path, version).await
            }
            #[cfg(feature = "storage-adls")]
            StorageBackend::Adls(adls_storage) => {
                adls_storage.metadata_version(path, version).await
            }
            #[cfg(feature = "storage-gcs")]
            StorageBackend::Gcs(gcs_storage) => gcs_storage.metadata_version(path, version).await,
            #[cfg(feature = "storage-hf")]
            StorageBackend::Hf(hf_storage) => hf_storage.metadata_version(path, version).await,
        }
    }

    async fn read_range_version(
        &self,
        path: &str,
        version: &str,
        range: std::ops::Range<u64>,
    ) -> Result<Bytes, ReadError> {
        match self {
            #[cfg(feature = "storage-s3")]
            StorageBackend::S3(s3_storage) => {
                s3_storage.read_range_version(path, version, range).await
            }
            #[cfg(feature = "storage-in-memory")]
            StorageBackend::Memory(memory_storage) => {
                memory_storage
                    .read_range_version(path, version, range)
                    .await
            }
            #[cfg(feature = "storage-adls")]
            StorageBackend::Adls(adls_storage) => {
                adls_storage.read_range_version(path, version, range).await
            }
            #[cfg(feature = "storage-gcs")]
            StorageBackend::Gcs(gcs_storage) => {
                gcs_storage.read_range_version(path, version, range).await
            }
            #[cfg(feature = "storage-hf")]
            StorageBackend::Hf(hf_storage) => {
                hf_storage.read_range_version(path, version, range).await
            }
        }
    }

    async fn read_range_of(
        &self,
        path: &str,
        info: &FileInfo,
        range: std::ops::Range<u64>,
    ) -> Result<Bytes, ReadError> {
        match self {
            #[cfg(feature = "storage-s3")]
            StorageBackend::S3(s3_storage) => s3_storage.read_range_of(path, info, range).await,
            #[cfg(feature = "storage-in-memory")]
            StorageBackend::Memory(memory_storage) => {
                memory_storage.read_range_of(path, info, range).await
            }
            #[cfg(feature = "storage-adls")]
            StorageBackend::Adls(adls_storage) => {
                adls_storage.read_range_of(path, info, range).await
            }
            #[cfg(feature = "storage-gcs")]
            StorageBackend::Gcs(gcs_storage) => gcs_storage.read_range_of(path, info, range).await,
            #[cfg(feature = "storage-hf")]
            StorageBackend::Hf(hf_storage) => hf_storage.read_range_of(path, info, range).await,
        }
    }

    async fn list_versions(
        &self,
        path: &str,
        page_size: Option<usize>,
    ) -> Result<BoxStream<'_, Result<Vec<ObjectVersionEntry>, IOError>>, ReadError> {
        match self {
            #[cfg(feature = "storage-s3")]
            StorageBackend::S3(s3_storage) => s3_storage.list_versions(path, page_size).await,
            #[cfg(feature = "storage-in-memory")]
            StorageBackend::Memory(memory_storage) => {
                memory_storage.list_versions(path, page_size).await
            }
            #[cfg(feature = "storage-adls")]
            StorageBackend::Adls(adls_storage) => adls_storage.list_versions(path, page_size).await,
            #[cfg(feature = "storage-gcs")]
            StorageBackend::Gcs(gcs_storage) => gcs_storage.list_versions(path, page_size).await,
            #[cfg(feature = "storage-hf")]
            StorageBackend::Hf(hf_storage) => hf_storage.list_versions(path, page_size).await,
        }
    }

    async fn list_soft_deleted(
        &self,
        path: &str,
        page_size: Option<usize>,
    ) -> Result<BoxStream<'_, Result<Vec<SoftDeletedVersion>, IOError>>, ReadError> {
        match self {
            #[cfg(feature = "storage-s3")]
            StorageBackend::S3(s3_storage) => s3_storage.list_soft_deleted(path, page_size).await,
            #[cfg(feature = "storage-in-memory")]
            StorageBackend::Memory(memory_storage) => {
                memory_storage.list_soft_deleted(path, page_size).await
            }
            #[cfg(feature = "storage-adls")]
            StorageBackend::Adls(adls_storage) => {
                adls_storage.list_soft_deleted(path, page_size).await
            }
            #[cfg(feature = "storage-gcs")]
            StorageBackend::Gcs(gcs_storage) => {
                gcs_storage.list_soft_deleted(path, page_size).await
            }
            #[cfg(feature = "storage-hf")]
            StorageBackend::Hf(hf_storage) => hf_storage.list_soft_deleted(path, page_size).await,
        }
    }

    async fn get_tags(&self, path: &str, version: Option<&str>) -> Result<ObjectTags, ReadError> {
        match self {
            #[cfg(feature = "storage-s3")]
            StorageBackend::S3(s3_storage) => s3_storage.get_tags(path, version).await,
            #[cfg(feature = "storage-in-memory")]
            StorageBackend::Memory(memory_storage) => memory_storage.get_tags(path, version).await,
            #[cfg(feature = "storage-adls")]
            StorageBackend::Adls(adls_storage) => adls_storage.get_tags(path, version).await,
            #[cfg(feature = "storage-gcs")]
            StorageBackend::Gcs(gcs_storage) => gcs_storage.get_tags(path, version).await,
            #[cfg(feature = "storage-hf")]
            StorageBackend::Hf(hf_storage) => hf_storage.get_tags(path, version).await,
        }
    }

    async fn put_tags(
        &self,
        path: &str,
        version: Option<&str>,
        tags: &ObjectTags,
    ) -> Result<(), WriteError> {
        match self {
            #[cfg(feature = "storage-s3")]
            StorageBackend::S3(s3_storage) => s3_storage.put_tags(path, version, tags).await,
            #[cfg(feature = "storage-in-memory")]
            StorageBackend::Memory(memory_storage) => {
                memory_storage.put_tags(path, version, tags).await
            }
            #[cfg(feature = "storage-adls")]
            StorageBackend::Adls(adls_storage) => adls_storage.put_tags(path, version, tags).await,
            #[cfg(feature = "storage-gcs")]
            StorageBackend::Gcs(gcs_storage) => gcs_storage.put_tags(path, version, tags).await,
            #[cfg(feature = "storage-hf")]
            StorageBackend::Hf(hf_storage) => hf_storage.put_tags(path, version, tags).await,
        }
    }

    async fn remove_tags(&self, path: &str, version: Option<&str>) -> Result<(), WriteError> {
        match self {
            #[cfg(feature = "storage-s3")]
            StorageBackend::S3(s3_storage) => s3_storage.remove_tags(path, version).await,
            #[cfg(feature = "storage-in-memory")]
            StorageBackend::Memory(memory_storage) => {
                memory_storage.remove_tags(path, version).await
            }
            #[cfg(feature = "storage-adls")]
            StorageBackend::Adls(adls_storage) => adls_storage.remove_tags(path, version).await,
            #[cfg(feature = "storage-gcs")]
            StorageBackend::Gcs(gcs_storage) => gcs_storage.remove_tags(path, version).await,
            #[cfg(feature = "storage-hf")]
            StorageBackend::Hf(hf_storage) => hf_storage.remove_tags(path, version).await,
        }
    }
}

// Delegating `LakekeeperStorage` impls for smart pointers.
//
// Each invocation row supplies the full `impl … for TYPE [where …]` header
// as a token tree, so generics and where-clauses stay flexible. Method
// bodies use `&**self` to dispatch through the inner type:
//   * `Arc<T>` / `Box<T>` with `T: LakekeeperStorage` → `&T`.
//   * `Arc<dyn LakekeeperStorage>` / `Box<dyn LakekeeperStorage>` →
//     `&dyn LakekeeperStorage`, dispatching through the vtable. Trait
//     objects don't implement their own trait, so these explicit impls are
//     required in addition to the blanket ones.
//
// Method bodies are inlined inside the macro rather than passed in as `tt`
// parameters: `#[async_trait::async_trait]` generates hygienic
// `'async_trait` lifetimes from the token spans of the `async fn`
// signatures, and tokens originating inside a nested macro invocation
// violate those lifetime bounds (E0195); `&**self` likewise resolves with
// call-site hygiene when threaded through a `tt` (E0425).
//
// Adding a new method on `LakekeeperStorage` therefore requires updating
// only this one place.
macro_rules! impl_lakekeeper_storage_delegating {
    ( $( ( $($impl_header:tt)* ) ; )+ ) => {
        $(
            #[async_trait::async_trait]
            $($impl_header)* {
                async fn delete(&self, path: &str) -> Result<(), DeleteError> {
                    (**self).delete(path).await
                }

                async fn delete_batch(
                    &self,
                    paths: &[String],
                ) -> Result<(), DeleteBatchError> {
                    (**self).delete_batch(paths).await
                }

                async fn write(
                    &self,
                    path: &str,
                    bytes: Bytes,
                ) -> Result<WriteOutcome, WriteError> {
                    (**self).write(path, bytes).await
                }

                #[cfg(any(
                    feature = "storage-adls",
                    feature = "storage-gcs",
                    feature = "storage-hf",
                    feature = "storage-in-memory",
                    feature = "storage-s3"
                ))]
                async fn writer(
                    &self,
                    path: &str,
                ) -> Result<Box<dyn $crate::LakekeeperFileWrite>, WriteError> {
                    (**self).writer(path).await
                }

                async fn read(&self, path: &str) -> Result<ObjectRead, ReadError> {
                    (**self).read(path).await
                }

                async fn read_single(&self, path: &str) -> Result<Bytes, ReadError> {
                    (**self).read_single(path).await
                }

                async fn read_range(
                    &self,
                    path: &str,
                    range: std::ops::Range<u64>,
                ) -> Result<Bytes, ReadError> {
                    (**self).read_range(path, range).await
                }

                async fn metadata(&self, path: &str) -> Result<FileInfo, ReadError> {
                    (**self).metadata(path).await
                }

                async fn list(
                    &self,
                    path: &str,
                    page_size: Option<usize>,
                ) -> Result<
                    BoxStream<'_, Result<Vec<FileInfo>, IOError>>,
                    InvalidLocationError,
                > {
                    (**self).list(path, page_size).await
                }

                async fn is_directory_empty(&self, path: &str) -> Result<bool, ReadError> {
                    (**self).is_directory_empty(path).await
                }

                async fn remove_all(&self, path: &str) -> Result<(), DeleteError> {
                    (**self).remove_all(path).await
                }

                async fn remove_empty_directory(
                    &self,
                    path: &str,
                ) -> Result<RemoveEmptyDirectoryOutcome, DeleteError> {
                    (**self).remove_empty_directory(path).await
                }

                async fn read_version(
                    &self,
                    path: &str,
                    version: &str,
                ) -> Result<ObjectRead, ReadError> {
                    (**self).read_version(path, version).await
                }

                async fn metadata_version(
                    &self,
                    path: &str,
                    version: &str,
                ) -> Result<FileInfo, ReadError> {
                    (**self).metadata_version(path, version).await
                }

                async fn read_range_version(
                    &self,
                    path: &str,
                    version: &str,
                    range: std::ops::Range<u64>,
                ) -> Result<Bytes, ReadError> {
                    (**self).read_range_version(path, version, range).await
                }

                async fn read_range_of(
                    &self,
                    path: &str,
                    info: &FileInfo,
                    range: std::ops::Range<u64>,
                ) -> Result<Bytes, ReadError> {
                    (**self).read_range_of(path, info, range).await
                }

                async fn list_versions(
                    &self,
                    path: &str,
                    page_size: Option<usize>,
                ) -> Result<
                    BoxStream<'_, Result<Vec<ObjectVersionEntry>, IOError>>,
                    ReadError,
                > {
                    (**self).list_versions(path, page_size).await
                }

                async fn list_soft_deleted(
                    &self,
                    path: &str,
                    page_size: Option<usize>,
                ) -> Result<
                    BoxStream<'_, Result<Vec<SoftDeletedVersion>, IOError>>,
                    ReadError,
                > {
                    (**self).list_soft_deleted(path, page_size).await
                }

                async fn get_tags(
                    &self,
                    path: &str,
                    version: Option<&str>,
                ) -> Result<ObjectTags, ReadError> {
                    (**self).get_tags(path, version).await
                }

                async fn put_tags(
                    &self,
                    path: &str,
                    version: Option<&str>,
                    tags: &ObjectTags,
                ) -> Result<(), WriteError> {
                    (**self).put_tags(path, version, tags).await
                }

                async fn remove_tags(
                    &self,
                    path: &str,
                    version: Option<&str>,
                ) -> Result<(), WriteError> {
                    (**self).remove_tags(path, version).await
                }
            }
        )+
    };
}

impl_lakekeeper_storage_delegating! {
    (impl<T> LakekeeperStorage for Arc<T> where T: LakekeeperStorage) ;
    (impl<T> LakekeeperStorage for Box<T> where T: LakekeeperStorage) ;
    (impl LakekeeperStorage for Arc<dyn LakekeeperStorage>) ;
    (impl LakekeeperStorage for Box<dyn LakekeeperStorage>) ;
}

/// Helper function to calculate the ranges for reading the object in chunks.
/// Returns start and end (inclusive) indices for each chunk.
#[cfg(any(
    feature = "storage-s3",
    feature = "storage-gcs",
    feature = "storage-adls"
))]
pub(crate) fn calculate_ranges(total_size: usize, chunksize: usize) -> Vec<(usize, usize)> {
    (0..total_size)
        .step_by(chunksize)
        .map(|start| {
            let end = std::cmp::min(start + chunksize - 1, total_size - 1);
            (start, end)
        })
        .collect()
}

/// Helper function to assemble downloaded chunks into a final buffer.
/// Takes a stream of results containing `(chunk_index, chunk_data)` pairs and writes them
/// into `combined_data` after its first `offset` bytes, in chunks of `chunk_size` that
/// together hold `total_size` bytes. A chunk that does not hold exactly the bytes of its
/// range fails the read. The buffer is zero-filled only up to the chunks that arrived, so
/// memory the allocator granted for a bogus size stays untouched when the download fails.
#[cfg(any(
    feature = "storage-s3",
    feature = "storage-gcs",
    feature = "storage-adls"
))]
pub(crate) async fn assemble_chunks<S>(
    mut chunk_stream: S,
    mut combined_data: Vec<u8>,
    offset: usize,
    total_size: usize,
    chunk_size: usize,
    error_context: &str,
) -> Result<Vec<u8>, ReadError>
where
    S: futures::StreamExt<Item = Result<(usize, bytes::Bytes), ReadError>> + Unpin,
{
    while let Some(result) = chunk_stream.next().await {
        let (chunk_index, chunk_data) = result?;

        // Calculate the position of this chunk within the chunked bytes
        let position = chunk_index * chunk_size;
        let expected = chunk_size.min(total_size.saturating_sub(position));
        if chunk_data.len() != expected {
            return Err(ReadError::IOError(IOError::new(
                ErrorKind::Unexpected,
                format!(
                    "Chunk {chunk_index} of a parallel download has {} bytes, expected {expected}",
                    chunk_data.len()
                ),
                error_context.to_string(),
            )));
        }
        let start_offset = offset + position;
        let end_offset = start_offset + expected;
        if combined_data.len() < end_offset {
            combined_data.resize(end_offset, 0);
        }

        // Write directly to the pre-allocated buffer
        combined_data[start_offset..end_offset].copy_from_slice(&chunk_data);
    }

    Ok(combined_data)
}

/// Download `range_size` bytes in parallel chunks of `chunk_size`, after the
/// `prefix_len` bytes that `prefix` yields.
///
/// `fetch_chunk` receives the inclusive start and end of a chunk relative to
/// the bytes after the prefix, and the chunk's index. The prefix is awaited
/// while the chunks download, and every piece is written into one buffer of
/// `prefix_len + range_size` bytes.
#[cfg(any(
    feature = "storage-s3",
    feature = "storage-gcs",
    feature = "storage-adls"
))]
pub(crate) async fn parallel_chunked_read<P, F, Fut>(
    prefix: P,
    prefix_len: usize,
    range_size: usize,
    chunk_size: usize,
    parallelism: usize,
    error_context: &str,
    fetch_chunk: F,
) -> Result<bytes::Bytes, ReadError>
where
    P: Future<Output = Result<bytes::Bytes, ReadError>>,
    F: Fn(usize, usize, usize) -> Fut + Send + Sync + Clone + 'static,
    Fut: Future<Output = Result<(usize, bytes::Bytes), ReadError>> + Send + 'static,
{
    use futures::StreamExt as _;

    let total_size = prefix_len.checked_add(range_size).ok_or_else(|| {
        ReadError::IOError(IOError::new(
            ErrorKind::Unexpected,
            format!("Object of {prefix_len} + {range_size} bytes too large for this platform"),
            error_context.to_string(),
        ))
    })?;
    // Fallible, so a bogus size fails the read and cannot abort the process.
    let mut combined_data = Vec::new();
    combined_data.try_reserve_exact(total_size).map_err(|e| {
        ReadError::IOError(IOError::new(
            ErrorKind::Unexpected,
            format!("Cannot reserve {total_size} bytes for a parallel download: {e}"),
            error_context.to_string(),
        ))
    })?;

    let chunks = calculate_ranges(range_size, chunk_size);
    let download_futures =
        chunks
            .into_iter()
            .enumerate()
            .map(move |(chunk_index, (start, end))| {
                let fetch_chunk = fetch_chunk.clone();
                async move { fetch_chunk(start, end, chunk_index).await }
            });

    let context = error_context.to_string();
    let download_stream =
        execute_with_parallelism(download_futures, parallelism).map(move |result| {
            result
                .map_err(|join_err| {
                    ReadError::IOError(IOError::new(
                        ErrorKind::Unexpected,
                        format!("Task join error during parallel download: {join_err}"),
                        context.clone(),
                    ))
                })
                .and_then(|inner| inner)
        });
    tokio::pin!(download_stream);
    let prefix = async {
        let prefix = prefix.await?;
        if prefix.len() != prefix_len {
            return Err(ReadError::IOError(IOError::new(
                ErrorKind::Unexpected,
                format!(
                    "Received {} bytes for the first {prefix_len} bytes of the object",
                    prefix.len()
                ),
                error_context.to_string(),
            )));
        }
        Ok(prefix)
    };
    let (prefix, mut combined_data) = futures::try_join!(
        prefix,
        assemble_chunks(
            download_stream,
            combined_data,
            prefix_len,
            range_size,
            chunk_size,
            error_context,
        )
    )?;
    if combined_data.len() < prefix_len {
        combined_data.resize(prefix_len, 0);
    }
    combined_data[..prefix_len].copy_from_slice(&prefix);
    Ok(bytes::Bytes::from(combined_data))
}

/// Read an object of `total_size` bytes whose first `window_size` bytes are
/// served by `window`.
///
/// An object that fits the window is the window. For a larger object, the
/// bytes after the window are read with `fetch_chunk` (see
/// [`parallel_chunked_read`]) while the window body is still arriving.
#[cfg(any(feature = "storage-s3", feature = "storage-adls"))]
pub(crate) async fn read_from_window<P, F, Fut>(
    window: P,
    window_size: usize,
    total_size: u64,
    chunk_size: usize,
    parallelism: usize,
    location: &str,
    fetch_chunk: F,
) -> Result<bytes::Bytes, ReadError>
where
    P: Future<Output = Result<bytes::Bytes, ReadError>>,
    F: Fn(usize, usize, usize) -> Fut + Send + Sync + Clone + 'static,
    Fut: Future<Output = Result<(usize, bytes::Bytes), ReadError>> + Send + 'static,
{
    if total_size <= window_size as u64 {
        let bytes = window.await?;
        if bytes.len() as u64 != total_size {
            return Err(ReadError::IOError(IOError::new(
                ErrorKind::Unexpected,
                format!(
                    "Received {} bytes for an object of {total_size} bytes",
                    bytes.len()
                ),
                location.to_string(),
            )));
        }
        return Ok(bytes);
    }
    let total = usize::try_from(total_size).map_err(|_| {
        ReadError::IOError(IOError::new(
            ErrorKind::ConditionNotMatch,
            format!("Object size {total_size} too large for this platform"),
            location.to_string(),
        ))
    })?;
    let rest_size = total - window_size;
    parallel_chunked_read(
        window,
        window_size,
        rest_size,
        chunk_size,
        parallelism,
        location,
        fetch_chunk,
    )
    .await
}

/// Pages of a listing, each with the entries of one response.
pub(crate) type ListPages<'a, T> = BoxStream<'a, Result<Vec<T>, IOError>>;

/// `true` if every page of a listing is empty. Stops at the first entry.
pub(crate) async fn pages_are_empty<T>(mut pages: ListPages<'_, T>) -> Result<bool, IOError> {
    while let Some(page) = pages.try_next().await? {
        if !page.is_empty() {
            return Ok(false);
        }
    }
    Ok(true)
}

#[cfg(any(
    feature = "storage-gcs",
    feature = "storage-adls",
    feature = "storage-hf"
))]
pub(crate) fn delete_not_found_is_ok(result: Result<(), IOError>) -> Result<(), IOError> {
    match result {
        Ok(()) => Ok(()),
        Err(e) if e.kind() == ErrorKind::NotFound => Ok(()),
        Err(e) => Err(e),
    }
}

/// Executes futures in parallel with a specified parallelism limit using `JoinSet`.
///
/// # Arguments
/// * `futures` - An iterator of futures to execute
/// * `parallelism` - Maximum number of futures to execute concurrently
///
/// # Returns
/// A stream of results from futures as they complete, or ends with a `JoinError`
pub fn execute_with_parallelism<I, F, T>(
    futures: I,
    parallelism: usize,
) -> impl futures::Stream<Item = Result<T, tokio::task::JoinError>>
where
    I: IntoIterator<Item = F>,
    F: Future<Output = T> + Send + 'static,
    T: Send + 'static,
{
    async_stream::stream! {
        let mut join_set = tokio::task::JoinSet::new();
        let mut futures_iter = futures.into_iter();

        // Initial spawn up to parallelism limit
        for _ in 0..parallelism {
            if let Some(future) = futures_iter.next() {
                join_set.spawn(future);
            } else {
                break;
            }
        }

        // Process completed futures and spawn new ones
        while let Some(result) = join_set.join_next().await {
            match result {
                Ok(value) => {
                    yield Ok(value);

                    // Spawn the next future if available
                    if let Some(future) = futures_iter.next() {
                        join_set.spawn(future);
                    }
                }
                Err(join_error) => {
                    // Abort all remaining futures
                    join_set.abort_all();
                    yield Err(join_error);
                    return;
                }
            }
        }
    }
}

#[cfg(test)]
mod tests {
    use futures::StreamExt as _;

    use super::*;

    #[test]
    fn test_calculate_ranges() {
        let result = calculate_ranges(10, 4);
        assert_eq!(result, vec![(0, 3), (4, 7), (8, 9)]);

        let result = calculate_ranges(3, 4);
        assert_eq!(result, vec![(0, 2)]);

        // Edge cases
        let result = calculate_ranges(0, 4);
        assert_eq!(result, vec![]);

        let result = calculate_ranges(1, 4);
        assert_eq!(result, vec![(0, 0)]);

        // Exact chunk size boundary
        let result = calculate_ranges(8, 4);
        assert_eq!(result, vec![(0, 3), (4, 7)]);

        // Single byte file
        let result = calculate_ranges(1, 1000);
        assert_eq!(result, vec![(0, 0)]);

        // File size exactly equal to chunk size
        let result = calculate_ranges(10, 10);
        assert_eq!(result, vec![(0, 10 - 1)]);

        // Very small chunk size
        let result = calculate_ranges(5, 1);
        assert_eq!(result, vec![(0, 0), (1, 1), (2, 2), (3, 3), (4, 4)]);
    }

    #[tokio::test]
    async fn test_assemble_chunks_out_of_order() {
        // Chunks arrive in completion order.
        let chunks = futures::stream::iter([
            Ok((2, bytes::Bytes::from_static(b"ij"))),
            Ok((0, bytes::Bytes::from_static(b"abcd"))),
            Ok((1, bytes::Bytes::from_static(b"efgh"))),
        ]);
        let assembled =
            assemble_chunks(chunks, Vec::with_capacity(10), 0, 10, 4, "s3://bucket/key")
                .await
                .unwrap();
        assert_eq!(&assembled[..], b"abcdefghij");
    }

    #[tokio::test]
    async fn test_assemble_chunks_fails_a_chunk_of_the_wrong_length() {
        // Chunk 1 is short; the last chunk is longer than its range.
        for (index, chunk) in [(1, &b"ef"[..]), (2, &b"ijk"[..])] {
            let chunks = futures::stream::iter([
                Ok((0, bytes::Bytes::from_static(b"abcd"))),
                Ok((index, bytes::Bytes::from_static(chunk))),
            ]);
            let error =
                assemble_chunks(chunks, Vec::with_capacity(10), 0, 10, 4, "s3://bucket/key")
                    .await
                    .unwrap_err();
            let ReadError::IOError(error) = error else {
                panic!("{error:?}");
            };
            assert_eq!(error.kind(), ErrorKind::Unexpected);
        }
    }

    #[tokio::test]
    async fn test_execute_with_parallelism() {
        use std::{
            sync::{
                Arc,
                atomic::{AtomicUsize, Ordering},
            },
            time::Duration,
        };

        // Test basic functionality
        let futures = (0..5).map(|i| async move { i * 2 });
        let results_stream = execute_with_parallelism(futures, 2);
        tokio::pin!(results_stream);

        let mut results = Vec::new();
        while let Some(result) = results_stream.next().await {
            results.push(result);
        }

        // All futures should complete successfully
        assert_eq!(results.len(), 5);
        let mut values: Vec<i32> = results.into_iter().map(|r| r.unwrap()).collect();
        values.sort_unstable(); // Results may not be in order
        assert_eq!(values, vec![0, 2, 4, 6, 8]);

        // Test parallelism limit
        let counter = Arc::new(AtomicUsize::new(0));
        let max_concurrent = Arc::new(AtomicUsize::new(0));

        let futures = (0..10).map(|_| {
            let counter = counter.clone();
            let max_concurrent = max_concurrent.clone();
            async move {
                let current = counter.fetch_add(1, Ordering::SeqCst) + 1;
                let mut max = max_concurrent.load(Ordering::SeqCst);
                while max < current
                    && max_concurrent
                        .compare_exchange_weak(max, current, Ordering::SeqCst, Ordering::SeqCst)
                        .is_err()
                {
                    max = max_concurrent.load(Ordering::SeqCst);
                }

                tokio::time::sleep(Duration::from_millis(10)).await;
                counter.fetch_sub(1, Ordering::SeqCst);
                42
            }
        });

        let results_stream = execute_with_parallelism(futures, 3);
        tokio::pin!(results_stream);

        let mut results = Vec::new();
        while let Some(result) = results_stream.next().await {
            results.push(result);
        }

        assert_eq!(results.len(), 10);
        assert!(results.iter().all(|r| r.as_ref().unwrap() == &42));

        // Verify parallelism was respected (allow some tolerance for timing)
        let max_observed = max_concurrent.load(Ordering::SeqCst);
        assert!(
            max_observed <= 3,
            "Expected max concurrency <= 3, got {max_observed}",
        );
    }
}
