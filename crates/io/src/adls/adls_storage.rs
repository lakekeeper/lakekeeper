use std::{
    collections::HashMap,
    num::NonZeroU32,
    str::FromStr,
    sync::atomic::{AtomicU64, Ordering},
    time::Duration,
};

use azure_core::{
    Etag,
    headers::{ETAG, HeaderName},
    request_options::IfMatchCondition,
};
use azure_storage::{CloudLocation, clients::ServiceType};
use azure_storage_datalake::{
    clients::PathClient as _,
    prelude::{
        DataLakeClient, DirectoryClient, FileClient, FileSystemClient, GetFileResponse,
        HeadPathResponse, Path,
    },
};
use bytes::{Bytes, BytesMut};
use chrono::DateTime;
use futures::{StreamExt as _, TryStreamExt as _, future::BoxFuture};

use crate::{
    DeleteBatchError, DeleteError, ErrorKind, FileInfo, IOError, InvalidLocationError,
    LakekeeperFileWrite, LakekeeperStorage, ListPages, Location, ObjectRead, ReadError,
    RemoveEmptyDirectoryOutcome, WriteError, WriteOutcome,
    adls::{AdlsLocation, adls_error::parse_error},
    delete_limit::{DeleteEndpoint, DeleteLimit},
    delete_not_found_is_ok, execute_with_parallelism, pages_are_empty, safe_usize_to_i64,
    validate_file_size,
};

#[derive(Debug, Clone)]
pub struct AdlsStorage {
    data_lake_client: DataLakeClient,
    cloud_location: CloudLocation,
}

const MAX_BYTES_PER_REQUEST: usize = 7 * 1024 * 1024;
const DEFAULT_BYTES_PER_REQUEST: usize = 4 * 1024 * 1024;
const READ_PARALLELISM: usize = 10;
/// Upper bound on best-effort cleanup work spawned from `Drop`. The delete
/// future is dropped on elapse; we still log the timeout so a partial file
/// left behind is observable.
const DROP_CANCEL_DURATION: Duration = Duration::from_secs(10);
/// Host suffix of `OneLake` locations.
const ONELAKE_ENDPOINT_SUFFIX: &str = ".fabric.microsoft.com";

impl AdlsStorage {
    /// Returns a [`FileSystemClient`] for the Azure Storage account.
    ///
    /// # Errors
    /// - If the specified account in the location does not match the location's account name.
    pub fn get_filesystem_client(
        &self,
        location: &AdlsLocation,
    ) -> Result<FileSystemClient, InvalidLocationError> {
        if self.cloud_location.account() != location.account_name() {
            return Err(InvalidLocationError::new(
                location.to_string(),
                format!(
                    "Location account name `{}` does not match storage account `{}`",
                    location.account_name(),
                    self.cloud_location.account()
                ),
            ));
        }

        // Get the container client for the filesystem
        let container_client = self
            .data_lake_client
            .file_system_client(location.filesystem());
        Ok(container_client)
    }

    /// Returns a [`FileClient`] for the Azure Storage account.
    ///
    /// # Errors
    /// - If the filesystem client cannot be retrieved or initialized.
    pub fn get_file_client(
        &self,
        location: &AdlsLocation,
    ) -> Result<FileClient, InvalidLocationError> {
        let filesystem_client = self.get_filesystem_client(location)?;
        Ok(filesystem_client.into_file_client(location.blob_name()))
    }

    /// Returns a [`DirectoryClient`] for the Azure Storage account.
    ///
    /// # Errors
    /// - If the filesystem client cannot be retrieved or initialized.
    pub fn get_directory_client(
        &self,
        location: &AdlsLocation,
    ) -> Result<DirectoryClient, InvalidLocationError> {
        let filesystem_client = self.get_filesystem_client(location)?;
        Ok(filesystem_client.into_directory_client(location.blob_name()))
    }
}

impl AdlsStorage {
    #[must_use]
    pub fn new(client: DataLakeClient, cloud_location: CloudLocation) -> Self {
        Self {
            data_lake_client: client,
            cloud_location,
        }
    }

    #[must_use]
    pub fn client(&self) -> &DataLakeClient {
        &self.data_lake_client
    }

    /// Pages of every path under `path`, recursively, also of names that are not a valid
    /// [`Location`]. Directories below `path` are listed too.
    fn list_paths(
        &self,
        path: &str,
        page_size: Option<usize>,
    ) -> Result<(Location, ListPages<'_, Path>), InvalidLocationError> {
        let path = format!("{}/", path.trim_end_matches('/'));
        let adls_location = AdlsLocation::try_from_str(&path, true)
            .map_err(|e| e.with_context("List Operation failed"))?;
        let base_location = adls_location.location().clone();

        let client = self.get_filesystem_client(&adls_location)?;

        let mut list_op = client
            .list_paths()
            .directory(adls_location.path().to_string());

        // Set maximum results per page if requested.
        // By default, ADLS returns 5000 items per page.
        if let Some(size) = page_size {
            // Convert to NonZeroU32, ensuring it's at least 1
            if let Some(max_results) = NonZeroU32::new(u32::try_from(size).unwrap_or(u32::MAX)) {
                list_op = list_op.max_results(max_results);
            }
        }

        let list_stream = list_op.into_stream();

        let stream = list_stream.map(move |result| {
            let result = result.map_err(|e| {
                parse_error(e, path.as_str()).with_context("Failed to list ADLS path")
            });
            if let Err(err) = &result
                && err.kind() == ErrorKind::NotFound
            {
                return Ok(vec![]); // Return empty list if path does not exist
            }
            result.map(|page| page.paths)
        });

        Ok((base_location, stream.boxed()))
    }

    /// Read a byte range of the file at `path`. With `e_tag`, every request sends
    /// `If-Match`, so a file changed since fails with [`ErrorKind::ConditionNotMatch`].
    /// Without one, the chunks of a large range are pinned to the `ETag` of a `HEAD`.
    async fn read_file_range(
        &self,
        path: &str,
        e_tag: Option<&str>,
        range: std::ops::Range<u64>,
    ) -> Result<Bytes, ReadError> {
        let adls_location = AdlsLocation::try_from_str(path, true)?;
        require_key(&adls_location)?;
        if range.end < range.start {
            return Err(ReadError::IOError(IOError::new(
                ErrorKind::ConditionNotMatch,
                format!(
                    "Invalid range: start ({}) > end ({})",
                    range.start, range.end
                ),
                path.to_string(),
            )));
        }
        if range.is_empty() {
            return Ok(Bytes::new());
        }

        let range_size_u64 = range.end - range.start;
        let range_size = usize::try_from(range_size_u64).map_err(|_| {
            ReadError::IOError(IOError::new(
                ErrorKind::ConditionNotMatch,
                format!("Range size {range_size_u64} too large for this platform"),
                path.to_string(),
            ))
        })?;

        let client = self.get_file_client(&adls_location)?;

        if range_size <= MAX_BYTES_PER_REQUEST {
            return fetch_range(&client, range, e_tag, &adls_location)
                .await
                .map(|gfr| gfr.data);
        }

        let e_tag = match e_tag {
            Some(e_tag) => e_tag.to_string(),
            None => head(&client, &adls_location).await?.etag,
        };
        parallel_chunked_read(&client, &adls_location, range.start, range_size, e_tag).await
    }
}

#[async_trait::async_trait]
impl LakekeeperStorage for AdlsStorage {
    async fn delete(&self, path: &str) -> Result<(), DeleteError> {
        let adls_location = AdlsLocation::try_from_str(path, true)?;

        // Get the container/filesystem name and the blob path (key)
        require_key(&adls_location)?;
        // Get container client from service client
        let client = self.get_file_client(&adls_location)?;

        let mut delete_response = client.delete().into_stream();
        while let Some(result) = delete_response.next().await {
            let result = result.map_err(|e| parse_error(e, path)).map(|_| ());
            let result = delete_not_found_is_ok(result);
            if let Err(e) = result {
                return Err(e.into());
            }
        }

        // Check if deletion was successful
        Ok(())
    }

    async fn delete_batch(&self, paths: &[String]) -> Result<(), DeleteBatchError> {
        // Group paths by account and filesystem
        let grouped_paths = group_paths_by_container(paths)?;

        let endpoint = self
            .cloud_location
            .url(ServiceType::DataLake)
            .map_err(|e| parse_error(e, self.cloud_location.account()))?;
        // Create futures for parallel deletion
        let mut delete_futures = Vec::new();

        // Create delete operations for each path
        for ((_account, filesystem), paths) in grouped_paths {
            if paths.is_empty() {
                continue; // Skip empty groups
            }
            let filesystem_client = self.get_filesystem_client(&paths[0])?;
            // Azure throttles per account; OneLake serves all workspaces from one endpoint.
            let limit = DeleteLimit::of(&DeleteEndpoint::Adls {
                endpoint: endpoint.as_str(),
                workspace: paths[0]
                    .endpoint_suffix()
                    .ends_with(ONELAKE_ENDPOINT_SUFFIX)
                    .then_some(filesystem.as_str()),
            });

            for path in paths {
                let file_client = filesystem_client.get_file_client(path.blob_name());
                let mut deletion_stream = file_client.delete().into_stream();

                let limit = limit.clone();
                let future = async move {
                    let last_err = limit
                        .run(async {
                            let mut last_err = None;
                            while let Some(result) = deletion_stream.next().await {
                                let result = result
                                    .map_err(|e| parse_error(e, path.location().as_str()))
                                    .map(|_| ());
                                let result = delete_not_found_is_ok(result);
                                if let Err(e) = result {
                                    last_err = Some(e);
                                }
                            }
                            last_err
                        })
                        .await;

                    if let Some(e) = last_err {
                        Ok::<(AdlsLocation, Option<IOError>), DeleteBatchError>((path, Some(e)))
                    } else {
                        Ok((path, None))
                    }
                };

                delete_futures.push(future);
            }
        }

        let completed_batches = AtomicU64::new(0);
        let total_batches = delete_futures.len();

        let delete_stream = execute_with_parallelism(delete_futures, 16).map(|result| {
            result
                .map_err(|join_err| {
                    DeleteBatchError::IOError(IOError::new(
                        ErrorKind::Unexpected,
                        format!("Task join error during batch delete: {join_err}"),
                        "batch_operation".to_string(),
                    ))
                })
                .and_then(|inner_result| inner_result)
        });
        tokio::pin!(delete_stream);

        while let Some(result) = delete_stream.next().await {
            let completed_batch = completed_batches.fetch_add(1, Ordering::Relaxed);
            match result? {
                (_path, None) => {}
                (_location, Some(error)) => {
                    return Err(DeleteBatchError::IOError(error.with_context(format!(
                        "Delete batch {completed_batch} out of {total_batches} failed",
                    ))));
                }
            }
        }

        Ok(())
    }

    async fn write(&self, path: &str, bytes: Bytes) -> Result<WriteOutcome, WriteError> {
        let adls_location = AdlsLocation::try_from_str(path, true)?;
        require_key(&adls_location)?;
        let client = self.get_file_client(&adls_location)?;
        let file_length = safe_usize_to_i64(bytes.len(), path)?;

        let created_e_tag = create_file(&client, path).await?;

        if bytes.len() <= MAX_BYTES_PER_REQUEST {
            if let Err(e) = append_chunk(&client, 0, bytes, path).await {
                delete_partial_file_logged_infallible(
                    &client,
                    path,
                    &created_e_tag,
                    "single-chunk append failed during bulk write",
                )
                .await;
                return Err(e);
            }
        } else {
            // Zero-copy chunking: `bytes.slice(range)` produces an owned
            // refcounted view that can be moved into per-chunk futures.
            let upload_futures = crate::chunk_ranges(bytes.len(), DEFAULT_BYTES_PER_REQUEST)
                .map(|(chunk_index, range)| {
                    let raw_offset = range.start;
                    let offset = i64::try_from(raw_offset).map_err(|_| {
                        WriteError::IOError(IOError::new(
                            ErrorKind::ConditionNotMatch,
                            format!(
                                "Calculated offset for write exceeds i64 limit: {raw_offset} > {}",
                                i64::MAX
                            ),
                            path.to_string(),
                        ))
                    })?;
                    let chunk = bytes.slice(range);
                    let client = client.clone();
                    let path = path.to_string();
                    Ok(async move {
                        append_chunk(&client, offset, chunk, &path)
                            .await
                            .map_err(|e| match e {
                                WriteError::IOError(io) => {
                                    WriteError::IOError(io.with_context(format!(
                                        "Multipart upload chunk {chunk_index}"
                                    )))
                                }
                                other @ WriteError::InvalidLocation(_) => other,
                            })
                    })
                })
                .collect::<Result<Vec<_>, WriteError>>()?;

            let path_for_join_err = path.to_string();
            let upload_stream = execute_with_parallelism(upload_futures, 10).map(move |result| {
                let path_for_err = path_for_join_err.clone();
                result.map_err(move |join_err| {
                    WriteError::IOError(IOError::new(
                        ErrorKind::Unexpected,
                        format!("Task join error during multipart upload: {join_err}"),
                        path_for_err,
                    ))
                })
            });
            tokio::pin!(upload_stream);

            // Drain the result stream even after the first failure so that any
            // already-spawned upload tasks finish (or fail) before we delete
            // the partial file. Keep the earliest error to surface.
            let mut first_error: Option<WriteError> = None;
            while let Some(result) = upload_stream.next().await {
                match result {
                    Err(write_err) | Ok(Err(write_err)) if first_error.is_none() => {
                        first_error = Some(write_err);
                    }
                    _ => {
                        // Already errored or success — drop result.
                    }
                }
            }
            if let Some(err) = first_error {
                delete_partial_file_logged_infallible(
                    &client,
                    path,
                    &created_e_tag,
                    "parallel multipart write failed",
                )
                .await;
                return Err(err);
            }
        }

        match flush_close(&client, file_length, path).await {
            Ok(outcome) => Ok(outcome),
            Err(e) => {
                delete_partial_file_logged_infallible(
                    &client,
                    path,
                    &created_e_tag,
                    "flush_close failed after bulk write",
                )
                .await;
                Err(e)
            }
        }
    }

    async fn writer(&self, path: &str) -> Result<Box<dyn LakekeeperFileWrite>, WriteError> {
        let adls_location = AdlsLocation::try_from_str(path, true)?;
        require_key(&adls_location)?;
        let client = self.get_file_client(&adls_location)?;
        let created_e_tag = create_file(&client, path).await?;
        Ok(Box::new(AdlsFileWrite {
            client,
            path: path.to_string(),
            created_e_tag,
            offset: 0,
            buffer: BytesMut::new(),
            state: AdlsWriterState::Active,
        }))
    }

    async fn read_single(&self, path: &str) -> Result<Bytes, ReadError> {
        let adls_location = AdlsLocation::try_from_str(path, true)?;

        // Get the container/filesystem name and the blob path (key)
        require_key(&adls_location)?;

        let client = self.get_file_client(&adls_location)?;

        client.read().await.map(|gfr| gfr.data).map_err(|e| {
            ReadError::IOError(
                parse_error(e, path).with_context("Failed to read ADLS file in single request."),
            )
        })
    }

    async fn metadata(&self, path: &str) -> Result<FileInfo, ReadError> {
        let adls_location = AdlsLocation::try_from_str(path, true)?;
        require_key(&adls_location)?;
        let client = self.get_file_client(&adls_location)?;
        let head_response = head(&client, &adls_location).await?;
        let size = head_response
            .content_length
            .and_then(|cl| crate::size_to_u64(cl, adls_location.location().as_str()));
        let last_modified = parse_offsetdatetime(&head_response.last_modified);
        Ok(
            FileInfo::new(last_modified, adls_location.location().clone(), size)
                .with_e_tag(Some(head_response.etag.clone())),
        )
    }

    async fn read(&self, path: &str) -> Result<ObjectRead, ReadError> {
        let adls_location = AdlsLocation::try_from_str(path, true)?;
        require_key(&adls_location)?;
        let client = self.get_file_client(&adls_location)?;

        // The first window is read in one ranged GET. Its `Content-Range`
        // carries the file size and its `Last-Modified`/`ETag` describe the
        // version served, so a file that fits the window costs one request and
        // `info` describes exactly the bytes returned.
        let Some(window) = fetch_first_window(&client, &adls_location).await? else {
            // Empty file, or a response without the file size.
            return read_via_head(&client, adls_location).await;
        };
        let info = FileInfo::new(
            parse_offsetdatetime(&window.last_modified),
            adls_location.location().clone(),
            Some(window.total_size),
        )
        .with_e_tag(Some(window.etag.clone()));

        // The bytes after the window are pinned to the window's `ETag`.
        let bytes = crate::read_from_window(
            std::future::ready(Ok(window.data)),
            MAX_BYTES_PER_REQUEST,
            window.total_size,
            DEFAULT_BYTES_PER_REQUEST,
            READ_PARALLELISM,
            adls_location.location().as_str(),
            chunk_fetcher(
                &client,
                &adls_location,
                MAX_BYTES_PER_REQUEST as u64,
                window.etag,
            ),
        )
        .await?;
        Ok(ObjectRead { bytes, info })
    }

    async fn read_range(
        &self,
        path: &str,
        range: std::ops::Range<u64>,
    ) -> Result<Bytes, ReadError> {
        self.read_file_range(path, None, range).await
    }

    async fn read_range_of(
        &self,
        path: &str,
        info: &FileInfo,
        range: std::ops::Range<u64>,
    ) -> Result<Bytes, ReadError> {
        self.read_file_range(path, info.e_tag(), range).await
    }

    async fn list(
        &self,
        path: &str,
        page_size: Option<usize>,
    ) -> Result<futures::stream::BoxStream<'_, Result<Vec<FileInfo>, IOError>>, InvalidLocationError>
    {
        let (base_location, pages) = self.list_paths(path, page_size)?;
        Ok(pages
            .map_ok(move |paths| {
                paths
                    .iter()
                    .filter_map(try_parse_file_info(&base_location))
                    .collect::<Vec<_>>()
            })
            .boxed())
    }

    async fn is_directory_empty(&self, path: &str) -> Result<bool, ReadError> {
        let (_, pages) = self.list_paths(path, Some(1))?;
        Ok(pages_are_empty(pages).await?)
    }

    /// Native ADLS Gen2 recursive delete via `DELETE` + `recursive=true`.
    ///
    /// The trailing slash is stripped before parsing: the ADLS API
    /// accepts either form for a path, and `recursive=true` is what signals
    /// directory semantics. For file paths the `recursive` flag is ignored
    /// server-side, so the same call safely handles both files and directories.
    ///
    /// `NotFound` responses are treated as success, matching the idempotent
    /// semantics of `delete` and `delete_batch` on this backend — removing an
    /// already-absent prefix is a no-op, not an error.
    async fn remove_all(&self, path: &str) -> Result<(), DeleteError> {
        let path = path.trim_end_matches('/');
        let adls_location = AdlsLocation::try_from_str(path, true)?;

        // Get the container/filesystem name and the blob path (key)
        require_key(&adls_location)?;

        let client = self.get_file_client(&adls_location)?;
        let mut delete_stream = client.delete().recursive(true).into_stream();

        while let Some(result) = delete_stream.next().await {
            let result = result.map(|_| ()).map_err(|e| parse_error(e, path));
            delete_not_found_is_ok(result).map_err(DeleteError::IOError)?;
        }

        Ok(())
    }

    /// Native ADLS Gen2 non-recursive delete, which the service rejects with
    /// `DirectoryNotEmpty` while the directory has entries.
    ///
    /// A non-recursive delete also removes files, so a `HEAD` first confirms the path is a
    /// directory, and the delete is conditioned on its `ETag`.
    async fn remove_empty_directory(
        &self,
        path: &str,
    ) -> Result<RemoveEmptyDirectoryOutcome, DeleteError> {
        let path = path.trim_end_matches('/');
        let adls_location = AdlsLocation::try_from_str(path, true)?;
        require_key(&adls_location)?;
        let client = self.get_directory_client(&adls_location)?;

        let Some(etag) = directory_etag(&client, path)
            .await
            .map_err(DeleteError::IOError)?
        else {
            return Ok(RemoveEmptyDirectoryOutcome::NotFound);
        };

        let mut delete_stream = client
            .delete(false)
            .if_match_condition(IfMatchCondition::Match(etag))
            .into_stream();
        while let Some(result) = delete_stream.next().await {
            let Err(e) = result else { continue };
            if let Some(http_err) = e.as_http_error() {
                if http_err.error_code() == Some("DirectoryNotEmpty") {
                    return Ok(RemoveEmptyDirectoryOutcome::NotEmpty);
                }
                // The directory was replaced after the `HEAD`, so it has a different `ETag`.
                if http_err.status() == azure_core::StatusCode::PreconditionFailed {
                    return Ok(RemoveEmptyDirectoryOutcome::NotFound);
                }
            }
            let e = parse_error(e, path);
            if e.kind() == ErrorKind::NotFound {
                return Ok(RemoveEmptyDirectoryOutcome::NotFound);
            }
            return Err(DeleteError::IOError(e));
        }

        Ok(RemoveEmptyDirectoryOutcome::Removed)
    }
}

/// Convert a `time::OffsetDateTime` to a `chrono::DateTime<Utc>`, preserving
/// nanosecond precision. Returns `None` if the seconds are out of range.
fn parse_offsetdatetime(t: &time::OffsetDateTime) -> Option<DateTime<chrono::Utc>> {
    DateTime::from_timestamp(t.unix_timestamp(), t.nanosecond())
}

fn try_parse_file_info(base_location: &Location) -> impl FnMut(&Path) -> Option<FileInfo> {
    |path| {
        // Create a location from account, filesystem and blob name
        let path_name = if path.is_directory {
            format!("{}/", path.name.trim_end_matches('/'))
        } else {
            path.name.clone()
        };
        let full_path = format!(
            "{}://{}/{}",
            base_location.scheme(),
            base_location.authority_with_host(),
            path_name
        );
        let location = Location::from_str(&full_path).ok()?;
        let last_modified = parse_offsetdatetime(&path.last_modified);
        let size = if path.is_directory {
            None
        } else {
            crate::size_to_u64(path.content_length, &full_path)
        };
        Some(FileInfo::new(last_modified, location, size).with_e_tag(listed_e_tag(&path.etag)))
    }
}

/// The `ETag` of a listed path in the form of the `ETag` header that `metadata` and writes
/// report. Listings return a bare value, which is quoted; a quoted or weak value is kept.
fn listed_e_tag(etag: &Etag) -> Option<String> {
    let etag = etag.as_ref();
    if etag.is_empty() {
        None
    } else if etag.starts_with('"') || etag.starts_with("W/") {
        Some(etag.to_string())
    } else {
        Some(format!("\"{etag}\""))
    }
}

fn require_key(adls_location: &AdlsLocation) -> Result<(), InvalidLocationError> {
    if adls_location.blob_name().is_empty() || adls_location.blob_name() == "/" {
        return Err(InvalidLocationError::new(
            adls_location.to_string(),
            "Operation requires a path inside the ADLS Filesystem".to_string(),
        ));
    }
    Ok(())
}

/// Groups paths by account and filesystem (container).
///
/// Returns a `HashMap` with keys as `(account_name, filesystem)` tuples and values as
/// vectors of `(blob_path, original_path)` tuples.
fn group_paths_by_container(
    paths: impl IntoIterator<Item = impl AsRef<str>>,
) -> Result<HashMap<(String, String), Vec<AdlsLocation>>, InvalidLocationError> {
    let mut grouped_paths: HashMap<(String, String), Vec<AdlsLocation>> = HashMap::new();

    for p in paths {
        let path = p.as_ref();
        let adls_location = AdlsLocation::try_from_str(path, true)?;

        // Make sure we have a key (blob path)
        require_key(&adls_location)?;

        let account = adls_location.account_name().to_string();
        let filesystem = adls_location.filesystem().to_string();

        grouped_paths
            .entry((account, filesystem))
            .or_default()
            .push(adls_location);
    }

    Ok(grouped_paths)
}

/// `ETag` of the directory at the client's path, or `None` if the path is absent or a file.
///
/// Issued as a raw `HEAD` because the SDK's `HeadPathResponse` drops `x-ms-resource-type`.
async fn directory_etag(client: &DirectoryClient, path: &str) -> Result<Option<String>, IOError> {
    const RESOURCE_TYPE: HeaderName = HeaderName::from_static("x-ms-resource-type");

    let url = client.url().map_err(|e| parse_error(e, path))?;
    let mut request = azure_core::Request::new(url, azure_core::Method::Head);
    let response = match client
        .send(&mut azure_core::Context::new(), &mut request)
        .await
    {
        Ok(response) => response,
        Err(e) => {
            let e = parse_error(e, path);
            return if e.kind() == ErrorKind::NotFound {
                Ok(None)
            } else {
                Err(e)
            };
        }
    };

    let headers = response.headers();
    if headers.get_optional_str(&RESOURCE_TYPE) != Some("directory") {
        return Ok(None);
    }
    Ok(headers.get_optional_string(&ETAG))
}

async fn head(client: &FileClient, location: &AdlsLocation) -> Result<HeadPathResponse, ReadError> {
    client.get_properties().await.map_err(|e| {
        ReadError::IOError(
            parse_error(e, location.location().as_str())
                .with_context("Failed to get ADLS file status"),
        )
    })
}

/// Download `range`, with `If-Match: <etag>` if `if_match` is set. A file
/// overwritten since that `ETag` fails with `ErrorKind::ConditionNotMatch`.
async fn fetch_range(
    client: &FileClient,
    range: std::ops::Range<u64>,
    if_match: Option<&str>,
    adls_location: &AdlsLocation,
) -> Result<GetFileResponse, ReadError> {
    let mut request = client.read().range(range);
    if let Some(etag) = if_match {
        request = request.if_match_condition(IfMatchCondition::Match(etag.to_string()));
    }
    request.await.map_err(|e| {
        ReadError::IOError(
            parse_error(e, &adls_location.to_string())
                .with_context("Failed to download byte range."),
        )
    })
}

/// The first window of a file and the metadata of the response that served it.
struct FirstWindow {
    data: Bytes,
    total_size: u64,
    last_modified: time::OffsetDateTime,
    etag: String,
}

/// Read `[0, MAX_BYTES_PER_REQUEST)` of a file in one GET.
///
/// Returns `None` when the response does not give the file size: the range is
/// unsatisfiable (`416`, an empty file), or `Content-Range` is missing or does
/// not cover exactly the first `min(window, size)` bytes. The caller sizes the
/// file with a `HEAD` then, so a server that ignores the range cannot truncate
/// the read.
async fn fetch_first_window(
    client: &FileClient,
    adls_location: &AdlsLocation,
) -> Result<Option<FirstWindow>, ReadError> {
    let response = match client.read().range(0..MAX_BYTES_PER_REQUEST as u64).await {
        Ok(response) => response,
        Err(e)
            if e.as_http_error().map(azure_core::error::HttpError::status)
                == Some(azure_core::StatusCode::RequestedRangeNotSatisfiable) =>
        {
            return Ok(None);
        }
        Err(e) => {
            return Err(ReadError::IOError(
                parse_error(e, &adls_location.to_string())
                    .with_context("Failed to download byte range."),
            ));
        }
    };
    // The SDK parses `Content-Range` without comparing it with the request.
    let window = MAX_BYTES_PER_REQUEST as u64;
    let Some(content_range) = response.content_range.filter(|range| {
        let total = range.total_length();
        range.start() == 0 && total > 0 && range.end() == window.min(total) - 1
    }) else {
        return Ok(None);
    };
    Ok(Some(FirstWindow {
        data: response.data,
        total_size: content_range.total_length(),
        last_modified: response.last_modified,
        etag: response.etag,
    }))
}

/// Read a file after sizing it with a `HEAD`.
async fn read_via_head(
    client: &FileClient,
    adls_location: AdlsLocation,
) -> Result<ObjectRead, ReadError> {
    let head_response = head(client, &adls_location).await?;

    let info = FileInfo::new(
        parse_offsetdatetime(&head_response.last_modified),
        adls_location.location().clone(),
        head_response
            .content_length
            .and_then(|cl| crate::size_to_u64(cl, adls_location.location().as_str())),
    )
    .with_e_tag(Some(head_response.etag.clone()));

    let Some(content_length) = head_response.content_length else {
        // If we do not get content_length, we cannot read in chunks,
        // so read the file in one request. We can use `fetch_range`
        // with `u64::MAX`, which is set by client if no range is provided
        let bytes = fetch_range(
            client,
            0..u64::MAX,
            Some(&head_response.etag),
            &adls_location,
        )
        .await?
        .data;
        return Ok(ObjectRead { bytes, info });
    };
    let file_size = validate_file_size(content_length, adls_location.location().as_str())?;

    let bytes = if file_size == 0 {
        Bytes::new()
    } else if file_size < MAX_BYTES_PER_REQUEST {
        // If the file is small enough, read it in a single request
        fetch_range(
            client,
            0..file_size as u64,
            Some(&head_response.etag),
            &adls_location,
        )
        .await?
        .data
    } else {
        parallel_chunked_read(client, &adls_location, 0, file_size, head_response.etag).await?
    };

    Ok(ObjectRead { bytes, info })
}

/// Run a parallel-chunked download over `[range_start, range_start + range_size)`,
/// every chunk with `If-Match: <if_match>`. A file overwritten while the
/// download is in flight fails it with `ErrorKind::ConditionNotMatch`.
async fn parallel_chunked_read(
    client: &FileClient,
    adls_location: &AdlsLocation,
    range_start: u64,
    range_size: usize,
    if_match: String,
) -> Result<Bytes, ReadError> {
    if range_size == 0 {
        return Ok(Bytes::new());
    }
    crate::parallel_chunked_read(
        std::future::ready(Ok(Bytes::new())),
        0,
        range_size,
        DEFAULT_BYTES_PER_REQUEST,
        READ_PARALLELISM,
        adls_location.location().as_str(),
        chunk_fetcher(client, adls_location, range_start, if_match),
    )
    .await
}

/// Fetches the chunks of a parallel download that starts at `range_start`,
/// each with `If-Match: <if_match>`.
fn chunk_fetcher(
    client: &FileClient,
    adls_location: &AdlsLocation,
    range_start: u64,
    if_match: String,
) -> impl Fn(usize, usize, usize) -> BoxFuture<'static, Result<(usize, Bytes), ReadError>>
+ Send
+ Sync
+ Clone
+ 'static {
    let client = client.clone();
    let adls_location = adls_location.clone();
    move |rel_start, rel_end, chunk_index| {
        let client = client.clone();
        let adls_location = adls_location.clone();
        let if_match = if_match.clone();
        let abs_start = range_start + rel_start as u64;
        let abs_end = range_start + rel_end as u64 + 1;
        Box::pin(async move {
            let response =
                fetch_range(&client, abs_start..abs_end, Some(&if_match), &adls_location)
                    .await
                    .map_err(|e| match e {
                        ReadError::IOError(io) => ReadError::IOError(io.with_context(format!(
                            "Failed to download chunk {chunk_index} (bytes {abs_start}-{abs_end})"
                        ))),
                        invalid_location_error @ ReadError::InvalidLocation(_) => {
                            invalid_location_error
                        }
                    })?;
            Ok((chunk_index, response.data))
        })
    }
}

/// Create the empty target file. ADLS requires an explicit `create` before
/// any append/flush. Returns the `ETag` of the created file.
async fn create_file(client: &FileClient, path: &str) -> Result<String, WriteError> {
    client
        .create()
        .await
        .map(|created| created.etag)
        .map_err(|e| {
            WriteError::IOError(parse_error(e, path).with_context("Failed to create ADLS file."))
        })
}

/// Append a chunk at the given byte offset.
async fn append_chunk(
    client: &FileClient,
    offset: i64,
    chunk: Bytes,
    path: &str,
) -> Result<(), WriteError> {
    // ADLS rejects an append of zero bytes, and an empty chunk leaves the file
    // as it is.
    if chunk.is_empty() {
        return Ok(());
    }
    let chunk_len = chunk.len();
    client.append(offset, chunk).await.map(|_| ()).map_err(|e| {
        WriteError::IOError(parse_error(e, path).with_context(format!(
            "Failed to upload chunk (bytes {offset}-{end})",
            end = offset.saturating_add_unsigned(chunk_len as u64)
        )))
    })
}

/// Finalise the file by flushing and closing it. ADLS reports no version.
async fn flush_close(
    client: &FileClient,
    file_length: i64,
    path: &str,
) -> Result<WriteOutcome, WriteError> {
    client
        .flush(file_length)
        .close(true)
        .await
        .map(|response| WriteOutcome {
            e_tag: response.etag,
            version: None,
        })
        .map_err(|e| {
            WriteError::IOError(parse_error(e, path).with_context(format!(
                "Failed to flush and close ADLS file (length {file_length})"
            )))
        })
}

/// Delete the target file as part of cleanup after a failed write, if it still
/// carries `created_e_tag`, the `ETag` its create returned.
///
/// Appends leave the `ETag` unchanged; a create or a flush changes it. So the
/// delete removes only the write's own partial file. A file another write
/// created or flushed at the path since stays, even when the cleanup runs late,
/// as the one a dropped writer spawns can. A file whose flush succeeded but
/// whose answer was lost is complete and also stays. This relies on writes
/// flushing only once, at the end.
///
/// Note on Azure auto-cleanup: the underlying Block Blob layer documents that
/// uncommitted blocks (and zero-byte blobs created only via uncommitted blocks)
/// are discarded one week after the last successful block upload. The ADLS
/// Gen2 (DFS) docs do not explicitly state the same guarantee for HNS path
/// objects, but they do not contradict it either. So in our current usage —
/// where `flush` is only ever issued at `close` time — a partial file would
/// most likely be garbage-collected by the underlying layer regardless.
///
/// We still delete explicitly because:
///   1. A 0-byte / unflushed file can linger for up to a week (Block Blob
///      documented behaviour) — long enough to confuse list operations,
///      monitoring, and any reader expecting only completed files.
///   2. lakekeeper-io's contract is that callers only ever observe finished
///      files; a partial file is never inspected or recovered.
async fn delete_file(
    client: &FileClient,
    path: &str,
    created_e_tag: &str,
) -> Result<(), WriteError> {
    // The Azure SDK's `IntoFuture` impl for `DeletePathBuilder` is broken: the
    // generated `fn into_future(self) { Self::into_future(self) }` recurses
    // into itself because no inherent `into_future` body is provided by
    // `operations/path_delete.rs`. Awaiting `client.delete()` directly blows
    // the stack during `IntoFuture::into_future`. The `into_stream()` API is
    // unaffected; consume its single page here to match the rest of this
    // module's delete usage.
    let mut delete_stream = client
        .delete()
        .if_match_condition(IfMatchCondition::Match(created_e_tag.to_string()))
        .into_stream();
    while let Some(result) = delete_stream.next().await {
        let Err(e) = result else { continue };
        if e.as_http_error()
            .is_some_and(|e| e.status() == azure_core::StatusCode::PreconditionFailed)
        {
            tracing::debug!(
                path = %path,
                "Left the ADLS file: it changed since this write created it, so it holds \
                 no partial data of this write.",
            );
            return Ok(());
        }
        return Err(WriteError::IOError(
            parse_error(e, path).with_context("Failed to delete partial ADLS file."),
        ));
    }
    Ok(())
}

/// Best-effort variant of [`delete_file`] that swallows the delete error after
/// logging it.
///
/// Use on cleanup paths where the caller propagates a different (original)
/// error and the delete failure is unactionable: `close`, bulk write, `Drop`.
/// The `context` field is included in the warn log to disambiguate which
/// cleanup site triggered the deletion.
async fn delete_partial_file_logged_infallible(
    client: &FileClient,
    path: &str,
    created_e_tag: &str,
    context: &str,
) {
    if let Err(e) = delete_file(client, path, created_e_tag).await {
        tracing::warn!(
            path = %path,
            error = ?e,
            context = %context,
            "Failed to delete partial ADLS file. The file may persist in target \
             location until manually removed or until the underlying \
             uncommitted-block GC runs.",
        );
    }
}

/// Streaming writer for ADLS.
///
/// The target file is created up-front by `writer`. Each `write` buffers
/// locally and flushes append calls once `DEFAULT_BYTES_PER_REQUEST` bytes
/// have accumulated. `close` flushes any remaining buffered bytes and
/// finalises the file.
///
/// Zero-copy invariant: incoming `Bytes` are appended into a local
/// `BytesMut` (one copy, unavoidable to span multiple `write` calls);
/// each chunk is then handed off to `append_chunk` zero-copy via
/// `BytesMut::split_to(N).freeze()`.
pub(crate) struct AdlsFileWrite {
    client: FileClient,
    path: String,
    /// `ETag` of the file `writer` created. Cleanup deletes the file only while it carries it.
    created_e_tag: String,
    offset: i64,
    buffer: BytesMut,
    state: AdlsWriterState,
}

enum AdlsWriterState {
    Active,
    Closed,
    Aborted,
    AbortFailed,
}

impl std::fmt::Debug for AdlsFileWrite {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("AdlsFileWrite")
            .field("path", &self.path)
            .field("offset", &self.offset)
            .field("buffered_bytes", &self.buffer.len())
            .field("state", &self.state)
            .finish_non_exhaustive()
    }
}

impl std::fmt::Debug for AdlsWriterState {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            Self::Active => f.write_str("Active"),
            Self::Closed => f.write_str("Closed"),
            Self::Aborted => f.write_str("Aborted"),
            Self::AbortFailed => f.write_str("AbortFailed"),
        }
    }
}

#[async_trait::async_trait]
impl LakekeeperFileWrite for AdlsFileWrite {
    async fn write(&mut self, bytes_in: Bytes) -> Result<(), WriteError> {
        match self.state {
            AdlsWriterState::Closed => {
                return Err(WriteError::IOError(IOError::new(
                    ErrorKind::ConditionNotMatch,
                    "Cannot write to closed writer",
                    self.path.clone(),
                )));
            }
            AdlsWriterState::Aborted => {
                return Err(WriteError::IOError(IOError::new(
                    ErrorKind::ConditionNotMatch,
                    "Cannot write to aborted writer",
                    self.path.clone(),
                )));
            }
            AdlsWriterState::AbortFailed => {
                return Err(WriteError::IOError(IOError::new(
                    ErrorKind::ConditionNotMatch,
                    "Cannot write to writer that failed to abort",
                    self.path.clone(),
                )));
            }
            AdlsWriterState::Active => {}
        }
        self.buffer.extend_from_slice(&bytes_in);
        while self.buffer.len() >= DEFAULT_BYTES_PER_REQUEST {
            let chunk = self.buffer.split_to(DEFAULT_BYTES_PER_REQUEST).freeze();
            let chunk_len =
                safe_usize_to_i64(chunk.len(), self.path.clone()).map_err(WriteError::IOError)?;
            if let Err(append_error) =
                append_chunk(&self.client, self.offset, chunk, &self.path).await
            {
                // Always surface the original append error. The cleanup
                // delete is best-effort; its failure is logged and
                // reflected in `state` for `Drop`, but never masks
                // `append_error`.
                match delete_file(&self.client, &self.path, &self.created_e_tag).await {
                    Ok(()) => self.state = AdlsWriterState::Aborted,
                    Err(delete_error) => {
                        self.state = AdlsWriterState::AbortFailed;
                        tracing::warn!(
                            path = %self.path,
                            error = ?delete_error,
                            "Failed to delete partial ADLS file after streaming append error; \
                             partial file may exist at target location. \
                             Original append error is being returned.",
                        );
                    }
                }
                return Err(append_error);
            }
            self.offset += chunk_len;
        }
        Ok(())
    }

    async fn close(&mut self) -> Result<WriteOutcome, WriteError> {
        let prev_state = std::mem::replace(&mut self.state, AdlsWriterState::Closed);
        match prev_state {
            AdlsWriterState::Closed | AdlsWriterState::Aborted | AdlsWriterState::AbortFailed => {
                return Err(WriteError::IOError(IOError::new(
                    ErrorKind::ConditionNotMatch,
                    "Writer already closed or aborted",
                    self.path.clone(),
                )));
            }
            AdlsWriterState::Active => {}
        }
        if !self.buffer.is_empty() {
            let chunk = self.buffer.split().freeze();
            let chunk_len = match safe_usize_to_i64(chunk.len(), self.path.clone()) {
                Ok(v) => v,
                Err(e) => {
                    delete_partial_file_logged_infallible(
                        &self.client,
                        &self.path,
                        &self.created_e_tag,
                        "buffer-size conversion failed during close",
                    )
                    .await;
                    return Err(WriteError::IOError(e));
                }
            };
            if let Err(e) = append_chunk(&self.client, self.offset, chunk, &self.path).await {
                delete_partial_file_logged_infallible(
                    &self.client,
                    &self.path,
                    &self.created_e_tag,
                    "tail append failed during close",
                )
                .await;
                return Err(e);
            }
            self.offset += chunk_len;
        }
        match flush_close(&self.client, self.offset, &self.path).await {
            Ok(outcome) => Ok(outcome),
            Err(e) => {
                delete_partial_file_logged_infallible(
                    &self.client,
                    &self.path,
                    &self.created_e_tag,
                    "flush_close failed during close",
                )
                .await;
                Err(e)
            }
        }
    }
}

impl Drop for AdlsFileWrite {
    fn drop(&mut self) {
        let prev_state = std::mem::replace(&mut self.state, AdlsWriterState::Aborted);
        if !matches!(prev_state, AdlsWriterState::Active) {
            // Closed / Aborted / AbortFailed: terminal states, no action.
            return;
        }

        // `Handle::current()` panics when called outside a tokio runtime
        // (runtime already shut down) or racing with shutdown.
        let Ok(handle) = tokio::runtime::Handle::try_current() else {
            self.state = AdlsWriterState::AbortFailed;
            tracing::warn!(
                path = %self.path,
                "AdlsFileWrite dropped without closing outside runtime, partial file cannot be deleted. Incomplete file may exist in target location.",
            );
            return;
        };

        // Once stable `std::future::AsyncDrop` exists we could change this to
        // `.delete_file(...).await` without `spawn`. The bounded
        // `DROP_CANCEL_DURATION` protects against a stuck delete call holding
        // the spawned task on a shutting-down runtime; the elapse path is
        // logged so a partial file left behind is observable.
        let client = self.client.clone();
        let path = self.path.clone();
        let created_e_tag = self.created_e_tag.clone();
        handle.spawn(async move {
            if tokio::time::timeout(
                DROP_CANCEL_DURATION,
                delete_partial_file_logged_infallible(
                    &client,
                    &path,
                    &created_e_tag,
                    "writer dropped without closing",
                ),
            )
            .await
            .is_err()
            {
                tracing::warn!(
                    path = %path,
                    timeout = ?DROP_CANCEL_DURATION,
                    "Best-effort delete of partial ADLS file timed out. Partial file may persist until manually removed or until uncommitted-block GC runs.",
                );
            }
        });
    }
}

#[cfg(test)]
mod tests {
    use std::sync::{Arc, atomic::AtomicUsize};

    use super::*;
    use crate::{
        adls::{AzureAuth, AzureSettings, AzureSharedAccessKeyAuth},
        delete_limit::{DeleteEndpoint, DeleteLimit},
    };

    /// A file of the account the test endpoints serve.
    const FILE: &str = "abfss://filesystem@account.dfs.core.windows.net/p/file.bin";

    /// Storage of account `account` whose endpoint `app` serves. Returns the endpoint's URL
    /// as well.
    async fn storage_serving(account: &str, app: axum::Router) -> (AdlsStorage, String) {
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let endpoint = format!("http://{}", listener.local_addr().unwrap());
        tokio::spawn(async move { axum::serve(listener, app).await.unwrap() });
        let storage = AzureSettings::builder()
            .cloud_location(CloudLocation::Custom {
                account: account.to_string(),
                uri: endpoint.clone(),
            })
            .build()
            .get_storage_client(&AzureAuth::SharedAccessKey(AzureSharedAccessKeyAuth {
                key: "dGVzdC1zaGFyZWQta2V5".to_string(),
            }))
            .await
            .unwrap();
        (storage, endpoint)
    }

    /// Storage of account `account` whose endpoint answers every request with `200 OK` and
    /// counts the requests. Returns the endpoint's URL as well.
    async fn counted_storage(account: &str) -> (AdlsStorage, String, Arc<AtomicUsize>) {
        let requests = Arc::new(AtomicUsize::new(0));
        let app = axum::Router::new().fallback({
            let requests = requests.clone();
            move || {
                requests.fetch_add(1, Ordering::SeqCst);
                std::future::ready(axum::http::StatusCode::OK)
            }
        });
        let (storage, endpoint) = storage_serving(account, app).await;
        (storage, format!("{endpoint}/"), requests)
    }

    /// The method and `If-Match` header of each request an endpoint received.
    type Requests = Arc<std::sync::Mutex<Vec<(axum::http::Method, Option<String>)>>>;

    /// Size of the file [`file_storage`] serves: larger than one request.
    const FILE_SIZE: u64 = MAX_BYTES_PER_REQUEST as u64 + 2;
    /// A range of [`FILE`] that one request reads.
    const SMALL_RANGE: std::ops::Range<u64> = 1..5;
    /// A range of [`FILE`] that two chunks read.
    const LARGE_RANGE: std::ops::Range<u64> = 1..FILE_SIZE;

    const GET: axum::http::Method = axum::http::Method::GET;
    const HEAD: axum::http::Method = axum::http::Method::HEAD;
    const PUT: axum::http::Method = axum::http::Method::PUT;
    const PATCH: axum::http::Method = axum::http::Method::PATCH;
    const DELETE: axum::http::Method = axum::http::Method::DELETE;

    /// Bytes `range` of the file [`file_storage`] serves: byte `i` is `i % 251`.
    fn file_bytes(range: std::ops::Range<u64>) -> Bytes {
        range.map(|i| u8::try_from(i % 251).unwrap()).collect()
    }

    /// Storage of account `account` whose endpoint serves one file of [`FILE_SIZE`] bytes,
    /// with the content of [`file_bytes`]. A GET returns the range its `x-ms-range` header
    /// names. The file has `ETag` `"0x1"` until `changed_after` requests have been answered,
    /// then `"0x2"` and a later last-modified time. A request whose `If-Match` differs from
    /// the current `ETag` gets `412`. The endpoint records every request.
    async fn file_storage(account: &str, changed_after: Option<usize>) -> (AdlsStorage, Requests) {
        use axum::response::IntoResponse as _;

        let requests = Requests::default();
        let app = axum::Router::new().fallback({
            let requests = requests.clone();
            move |method: axum::http::Method, headers: axum::http::HeaderMap| {
                let if_match = headers
                    .get("if-match")
                    .map(|value| value.to_str().unwrap().to_string());
                let mut requests = requests.lock().unwrap();
                let changed = changed_after.is_some_and(|answered| requests.len() >= answered);
                requests.push((method.clone(), if_match.clone()));
                let (e_tag, last_modified) = if changed {
                    ("\"0x2\"", "Thu, 05 Nov 2026 10:00:01 GMT")
                } else {
                    ("\"0x1\"", "Thu, 05 Nov 2026 10:00:00 GMT")
                };
                let response = if if_match.is_some_and(|if_match| if_match != e_tag) {
                    (
                        axum::http::StatusCode::PRECONDITION_FAILED,
                        [("x-ms-error-code", "ConditionNotMet")],
                    )
                        .into_response()
                } else if method == HEAD {
                    (
                        [
                            ("etag", e_tag),
                            ("last-modified", last_modified),
                            ("content-length", &FILE_SIZE.to_string()),
                        ],
                        axum::body::Body::empty(),
                    )
                        .into_response()
                } else {
                    // `bytes=<first>-<last>`, both inclusive.
                    let range = headers["x-ms-range"].to_str().unwrap();
                    let (first, last) = range
                        .strip_prefix("bytes=")
                        .and_then(|range| range.split_once('-'))
                        .unwrap();
                    let first: u64 = first.parse().unwrap();
                    let last = last.parse::<u64>().unwrap().min(FILE_SIZE - 1);
                    (
                        axum::http::StatusCode::PARTIAL_CONTENT,
                        [
                            ("etag", e_tag.to_string()),
                            ("last-modified", last_modified.to_string()),
                            ("content-range", format!("bytes {first}-{last}/{FILE_SIZE}")),
                        ],
                        file_bytes(first..last + 1),
                    )
                        .into_response()
                };
                std::future::ready(response)
            }
        });
        (storage_serving(account, app).await.0, requests)
    }

    fn info_with_e_tag(e_tag: Option<&str>) -> FileInfo {
        FileInfo::new(None, Location::from_str(FILE).unwrap(), Some(FILE_SIZE))
            .with_e_tag(e_tag.map(ToString::to_string))
    }

    /// The kind and HTTP status of a read's error.
    fn io_error(error: ReadError) -> (ErrorKind, Option<u16>) {
        let ReadError::IOError(error) = error else {
            panic!("expected an IO error, got {error:?}");
        };
        (error.kind(), error.http_status())
    }

    /// Storage whose endpoint answers every listing with one file named `name`.
    async fn storage_listing(name: &str) -> AdlsStorage {
        let body = serde_json::json!({"paths": [{
            "contentLength": "1",
            "etag": "0x1",
            "group": "group",
            "isDirectory": "false",
            "lastModified": "Thu, 05 Nov 2026 10:00:00 GMT",
            "name": name,
            "owner": "owner",
            "permissions": "rw-r-----",
        }]})
        .to_string();
        let app = axum::Router::new().fallback(move || {
            std::future::ready(([("content-type", "application/json")], body.clone()))
        });
        storage_serving("account", app).await.0
    }

    #[test]
    fn a_listed_etag_is_quoted_like_the_etag_header() {
        assert_eq!(
            listed_e_tag(&Etag::from("0x8DC")),
            Some("\"0x8DC\"".to_string())
        );
        assert_eq!(
            listed_e_tag(&Etag::from("\"0x8DC\"")),
            Some("\"0x8DC\"".to_string())
        );
        assert_eq!(
            listed_e_tag(&Etag::from("W/\"0x8DC\"")),
            Some("W/\"0x8DC\"".to_string())
        );
        assert_eq!(listed_e_tag(&Etag::from("")), None);
    }

    #[tokio::test]
    async fn a_listed_file_carries_its_etag() {
        let storage = storage_listing("p/file.bin").await;

        let listed = storage
            .list("abfss://filesystem@account.dfs.core.windows.net/p", None)
            .await
            .unwrap()
            .try_concat()
            .await
            .unwrap();

        assert_eq!(listed.len(), 1);
        assert_eq!(listed[0].location().as_str(), FILE);
        assert_eq!(listed[0].e_tag(), Some("\"0x1\""));
        assert_eq!(listed[0].version(), None);
    }

    #[tokio::test]
    async fn a_range_of_a_described_file_is_pinned_by_its_etag() {
        let (storage, requests) = file_storage("account", None).await;

        let bytes = storage
            .read_range_of(FILE, &info_with_e_tag(Some("\"0x1\"")), SMALL_RANGE)
            .await
            .unwrap();

        assert_eq!(bytes, file_bytes(SMALL_RANGE));
        assert_eq!(
            *requests.lock().unwrap(),
            vec![(GET, Some("\"0x1\"".to_string()))]
        );
    }

    #[tokio::test]
    async fn every_chunk_of_a_large_range_of_a_described_file_is_pinned_by_its_etag() {
        let (storage, requests) = file_storage("account", None).await;

        // Two chunks, and no `HEAD` to pin them.
        let bytes = storage
            .read_range_of(FILE, &info_with_e_tag(Some("\"0x1\"")), LARGE_RANGE)
            .await
            .unwrap();

        assert_eq!(bytes, file_bytes(LARGE_RANGE));
        assert_eq!(
            *requests.lock().unwrap(),
            vec![(GET, Some("\"0x1\"".to_string())); 2]
        );
    }

    #[tokio::test]
    async fn a_range_of_a_replaced_file_fails_the_precondition() {
        let (storage, requests) = file_storage("account", Some(0)).await;

        for range in [SMALL_RANGE, LARGE_RANGE] {
            let error = storage
                .read_range_of(FILE, &info_with_e_tag(Some("\"0x1\"")), range.clone())
                .await
                .unwrap_err();
            assert_eq!(
                io_error(error),
                (ErrorKind::ConditionNotMatch, Some(412)),
                "{range:?}"
            );
        }
        // The first chunk of the large range fails, so the second may not have been sent.
        let requests = requests.lock().unwrap();
        assert!(
            requests
                .iter()
                .all(|request| *request == (GET, Some("\"0x1\"".to_string()))),
            "{requests:?}"
        );
    }

    #[tokio::test]
    async fn a_file_replaced_between_the_chunks_of_a_range_fails_the_precondition() {
        // The first chunk is read before the file changes, the second after.
        let (storage, requests) = file_storage("account", Some(1)).await;

        let error = storage
            .read_range_of(FILE, &info_with_e_tag(Some("\"0x1\"")), LARGE_RANGE)
            .await
            .unwrap_err();

        assert_eq!(io_error(error), (ErrorKind::ConditionNotMatch, Some(412)));
        assert_eq!(
            *requests.lock().unwrap(),
            vec![(GET, Some("\"0x1\"".to_string())); 2]
        );
    }

    #[tokio::test]
    async fn a_single_request_range_without_an_etag_is_not_pinned() {
        let (storage, requests) = file_storage("account", None).await;

        let range_of = storage
            .read_range_of(FILE, &info_with_e_tag(None), SMALL_RANGE)
            .await
            .unwrap();
        let range = storage.read_range(FILE, SMALL_RANGE).await.unwrap();

        assert_eq!(range_of, file_bytes(SMALL_RANGE));
        assert_eq!(range, file_bytes(SMALL_RANGE));
        assert_eq!(*requests.lock().unwrap(), vec![(GET, None); 2]);
    }

    #[tokio::test]
    async fn chunks_without_an_etag_are_pinned_to_the_etag_of_a_head() {
        let (storage, requests) = file_storage("account", None).await;

        let range = storage.read_range(FILE, LARGE_RANGE).await.unwrap();
        let range_of = storage
            .read_range_of(FILE, &info_with_e_tag(None), LARGE_RANGE)
            .await
            .unwrap();

        assert_eq!(range, file_bytes(LARGE_RANGE));
        assert_eq!(range_of, file_bytes(LARGE_RANGE));
        let one_read = vec![
            (HEAD, None),
            (GET, Some("\"0x1\"".to_string())),
            (GET, Some("\"0x1\"".to_string())),
        ];
        assert_eq!(
            *requests.lock().unwrap(),
            [one_read.clone(), one_read].concat()
        );
    }

    #[tokio::test]
    async fn the_rest_of_a_read_is_pinned_to_the_etag_of_its_first_window() {
        let (storage, requests) = file_storage("account", None).await;

        let read = storage.read(FILE).await.unwrap();

        assert_eq!(read.bytes, file_bytes(0..FILE_SIZE));
        assert_eq!(read.info.e_tag(), Some("\"0x1\""));
        assert_eq!(
            *requests.lock().unwrap(),
            vec![(GET, None), (GET, Some("\"0x1\"".to_string()))]
        );
    }

    #[tokio::test]
    async fn a_file_changed_after_the_first_window_of_a_read_fails_the_precondition() {
        // The first window is answered before the file changes, the rest after.
        let (storage, requests) = file_storage("account", Some(1)).await;

        let error = storage.read(FILE).await.unwrap_err();

        assert_eq!(io_error(error), (ErrorKind::ConditionNotMatch, Some(412)));
        assert_eq!(
            *requests.lock().unwrap(),
            vec![(GET, None), (GET, Some("\"0x1\"".to_string()))]
        );
    }

    #[tokio::test]
    async fn an_empty_file_is_read_after_an_unsatisfiable_range() {
        use axum::response::IntoResponse as _;

        // A range of an empty file is unsatisfiable, so the read sizes it with a HEAD.
        let requests = Requests::default();
        let app = axum::Router::new().fallback({
            let requests = requests.clone();
            move |method: axum::http::Method, headers: axum::http::HeaderMap| {
                let status = if method == HEAD {
                    axum::http::StatusCode::OK
                } else {
                    axum::http::StatusCode::RANGE_NOT_SATISFIABLE
                };
                let if_match = headers
                    .get("if-match")
                    .map(|value| value.to_str().unwrap().to_string());
                requests.lock().unwrap().push((method, if_match));
                std::future::ready(
                    (
                        status,
                        [
                            ("etag", "\"0x1\""),
                            ("last-modified", "Thu, 05 Nov 2026 10:00:00 GMT"),
                            ("content-length", "0"),
                        ],
                    )
                        .into_response(),
                )
            }
        });
        let (storage, _) = storage_serving("account", app).await;

        let read = storage.read(FILE).await.unwrap();

        assert_eq!(read.bytes, Bytes::new());
        assert_eq!(read.info.size(), Some(0));
        assert_eq!(read.info.e_tag(), Some("\"0x1\""));
        assert_eq!(*requests.lock().unwrap(), vec![(GET, None), (HEAD, None)]);
    }

    #[tokio::test]
    async fn a_first_window_without_its_span_is_read_after_a_head() {
        use axum::{http::StatusCode, response::IntoResponse as _};

        // A first response without `Content-Range`, or with a span other than
        // the requested window, does not size the file `hello`.
        for content_range in [None, Some("bytes 1-4/5")] {
            let requests = Requests::default();
            let app = axum::Router::new().fallback({
                let requests = requests.clone();
                move |method: axum::http::Method, headers: axum::http::HeaderMap| {
                    let if_match = headers
                        .get("if-match")
                        .map(|value| value.to_str().unwrap().to_string());
                    let mut requests = requests.lock().unwrap();
                    requests.push((method.clone(), if_match));
                    let version = [
                        ("etag", "\"0x1\""),
                        ("last-modified", "Thu, 05 Nov 2026 10:00:00 GMT"),
                    ];
                    let response = match (method == HEAD, requests.len(), content_range) {
                        (true, _, _) => (
                            version,
                            [("content-length", "5")],
                            axum::body::Body::empty(),
                        )
                            .into_response(),
                        (false, 1, None) => (version, "hello").into_response(),
                        (false, 1, Some(span)) => (
                            StatusCode::PARTIAL_CONTENT,
                            version,
                            [("content-range", span)],
                            "ello",
                        )
                            .into_response(),
                        (false, _, _) => (
                            StatusCode::PARTIAL_CONTENT,
                            version,
                            [("content-range", "bytes 0-4/5")],
                            "hello",
                        )
                            .into_response(),
                    };
                    std::future::ready(response)
                }
            });
            let (storage, _) = storage_serving("account", app).await;

            let read = storage.read(FILE).await.unwrap();

            assert_eq!(
                read.bytes,
                Bytes::from_static(b"hello"),
                "{content_range:?}"
            );
            assert_eq!(
                *requests.lock().unwrap(),
                vec![
                    (GET, None),
                    (HEAD, None),
                    (GET, Some("\"0x1\"".to_string()))
                ],
                "{content_range:?}"
            );
        }
    }

    /// Asserts that a chunked read without an `ETag` failed because the file changed between
    /// its chunks: both chunks were pinned to the `ETag` of the `HEAD`, and the second failed.
    fn assert_changed_between_the_chunks(error: ReadError, requests: &Requests) {
        assert_eq!(io_error(error), (ErrorKind::ConditionNotMatch, Some(412)));
        assert_eq!(
            *requests.lock().unwrap(),
            vec![
                (HEAD, None),
                (GET, Some("\"0x1\"".to_string())),
                (GET, Some("\"0x1\"".to_string())),
            ]
        );
    }

    #[tokio::test]
    async fn a_file_changed_during_a_chunked_read_without_an_etag_fails_the_precondition() {
        // The `HEAD` and the first chunk are answered before the file changes, the second
        // chunk after.
        let changed_after = Some(2);

        let (storage, requests) = file_storage("account", changed_after).await;
        let error = storage.read_range(FILE, LARGE_RANGE).await.unwrap_err();
        assert_changed_between_the_chunks(error, &requests);

        let (storage, requests) = file_storage("account", changed_after).await;
        let error = storage
            .read_range_of(FILE, &info_with_e_tag(None), LARGE_RANGE)
            .await
            .unwrap_err();
        assert_changed_between_the_chunks(error, &requests);
    }

    #[tokio::test]
    async fn a_version_in_the_info_is_not_read() {
        let versioned = |e_tag: Option<&str>| {
            info_with_e_tag(e_tag).with_version(Some("2026-11-05T10:00:00Z".to_string()))
        };

        for e_tag in [None, Some("\"0x1\"")] {
            let (storage, requests) = file_storage("account", None).await;

            let bytes = storage
                .read_range_of(FILE, &versioned(e_tag), SMALL_RANGE)
                .await
                .unwrap();

            assert_eq!(bytes, file_bytes(SMALL_RANGE), "{e_tag:?}");
            assert_eq!(
                *requests.lock().unwrap(),
                vec![(GET, e_tag.map(ToString::to_string))],
                "{e_tag:?}"
            );
        }
    }

    #[cfg(feature = "object-store")]
    #[tokio::test]
    async fn a_ranged_get_through_the_bridge_is_pinned_to_its_head() {
        use object_store::{ObjectStoreExt as _, path::Path as ObjectPath};

        use crate::object_store_bridge::ObjectStoreBridge;

        for (account, base) in [
            (
                "account",
                "abfss://filesystem@account.dfs.core.windows.net/p",
            ),
            (
                "onelake",
                "abfss://workspace@onelake.dfs.fabric.microsoft.com/lh",
            ),
        ] {
            let base = Location::from_str(base).unwrap();
            let path = ObjectPath::from("file.bin");

            let (storage, requests) = file_storage(account, None).await;
            let bridge = ObjectStoreBridge::new(Arc::new(storage), &base);
            let bytes = bridge.get_range(&path, SMALL_RANGE).await.unwrap();
            assert_eq!(bytes, file_bytes(SMALL_RANGE), "{account}");
            assert_eq!(
                *requests.lock().unwrap(),
                vec![(HEAD, None), (GET, Some("\"0x1\"".to_string()))],
                "{account}"
            );

            // The file changes after the `HEAD`.
            let (storage, requests) = file_storage(account, Some(1)).await;
            let bridge = ObjectStoreBridge::new(Arc::new(storage), &base);
            let error = bridge.get_range(&path, SMALL_RANGE).await.unwrap_err();
            let object_store::Error::Precondition { path: failed, .. } = &error else {
                panic!("{account}: expected Precondition, got {error:?}");
            };
            assert_eq!(failed, "file.bin", "{account}");
            assert_eq!(
                *requests.lock().unwrap(),
                vec![(HEAD, None), (GET, Some("\"0x1\"".to_string()))],
                "{account}"
            );
        }
    }

    #[tokio::test]
    async fn a_name_that_is_not_a_location_makes_the_directory_non_empty() {
        let storage = storage_listing("p/a#b").await;
        let path = "abfss://filesystem@account.dfs.core.windows.net/p";

        let listed = storage
            .list(path, None)
            .await
            .unwrap()
            .try_concat()
            .await
            .unwrap();
        assert!(listed.is_empty(), "{listed:?}");
        assert!(!storage.is_directory_empty(path).await.unwrap());
    }

    #[tokio::test]
    async fn batch_delete_waits_for_the_delete_limit_of_its_account() {
        let (storage, endpoint, requests) = counted_storage("limitaccount").await;
        let held = DeleteLimit::of(&DeleteEndpoint::Adls {
            endpoint: &endpoint,
            workspace: None,
        })
        .hold_all()
        .await;

        let delete = tokio::spawn(async move {
            storage
                .delete_batch(&[
                    "abfss://filesystem@limitaccount.dfs.core.windows.net/key".to_string()
                ])
                .await
        });
        tokio::time::sleep(Duration::from_millis(200)).await;
        assert_eq!(requests.load(Ordering::SeqCst), 0);

        drop(held);
        delete.await.unwrap().unwrap();
        assert_eq!(requests.load(Ordering::SeqCst), 1);
    }

    #[tokio::test]
    async fn workspaces_of_one_endpoint_have_separate_delete_limits() {
        let (storage, endpoint, requests) = counted_storage("onelake").await;
        let _held_workspace = DeleteLimit::of(&DeleteEndpoint::Adls {
            endpoint: &endpoint,
            workspace: Some("workspace-a"),
        })
        .hold_all()
        .await;
        let _held_endpoint = DeleteLimit::of(&DeleteEndpoint::Adls {
            endpoint: &endpoint,
            workspace: None,
        })
        .hold_all()
        .await;

        let paths = ["abfss://workspace-b@onelake.dfs.fabric.microsoft.com/lh/key".to_string()];
        let delete = storage.delete_batch(&paths);
        tokio::time::timeout(Duration::from_secs(5), delete)
            .await
            .expect("the delete waited for the limit of another workspace")
            .unwrap();
        assert_eq!(requests.load(Ordering::SeqCst), 1);
    }

    /// `ETag` of the file the endpoint of [`writable_storage`] creates.
    const CREATED_E_TAG: &str = "\"0x1\"";

    /// Storage whose endpoint answers a create (`PUT`) with `ETag` [`CREATED_E_TAG`], every
    /// `PATCH` (append or flush) with `append`, and every other request with `delete`. The
    /// endpoint records every request.
    async fn writable_storage(
        append: axum::http::StatusCode,
        delete: axum::http::StatusCode,
    ) -> (AdlsStorage, Requests) {
        use axum::response::IntoResponse as _;

        let requests = Requests::default();
        let app = axum::Router::new().fallback({
            let requests = requests.clone();
            move |method: axum::http::Method, headers: axum::http::HeaderMap| {
                let if_match = headers
                    .get("if-match")
                    .map(|value| value.to_str().unwrap().to_string());
                requests.lock().unwrap().push((method.clone(), if_match));
                let response = if method == PUT {
                    (
                        axum::http::StatusCode::CREATED,
                        [
                            ("etag", CREATED_E_TAG),
                            ("last-modified", "Thu, 05 Nov 2026 10:00:00 GMT"),
                        ],
                    )
                        .into_response()
                } else if method == PATCH {
                    append.into_response()
                } else {
                    delete.into_response()
                };
                std::future::ready(response)
            }
        });
        (storage_serving("account", app).await.0, requests)
    }

    #[tokio::test]
    async fn a_failed_write_deletes_only_the_file_it_created() {
        let (storage, requests) = writable_storage(
            axum::http::StatusCode::BAD_REQUEST,
            axum::http::StatusCode::OK,
        )
        .await;

        storage
            .write(FILE, Bytes::from_static(b"data"))
            .await
            .unwrap_err();

        assert_eq!(
            *requests.lock().unwrap(),
            vec![
                (PUT, None),
                (PATCH, None),
                (DELETE, Some(CREATED_E_TAG.to_string())),
            ]
        );
    }

    #[tokio::test]
    async fn a_dropped_writer_deletes_only_the_file_it_created() {
        let (storage, requests) =
            writable_storage(axum::http::StatusCode::ACCEPTED, axum::http::StatusCode::OK).await;

        drop(storage.writer(FILE).await.unwrap());

        // The delete runs in a task `Drop` spawns.
        tokio::time::timeout(Duration::from_secs(5), async {
            while requests.lock().unwrap().len() < 2 {
                tokio::time::sleep(Duration::from_millis(10)).await;
            }
        })
        .await
        .expect("the dropped writer sent no delete");
        assert_eq!(
            *requests.lock().unwrap(),
            vec![(PUT, None), (DELETE, Some(CREATED_E_TAG.to_string()))]
        );
    }

    #[tokio::test]
    async fn a_cleanup_delete_of_a_replaced_file_reports_no_error() {
        let (storage, requests) = writable_storage(
            axum::http::StatusCode::ACCEPTED,
            axum::http::StatusCode::PRECONDITION_FAILED,
        )
        .await;
        let client = storage
            .get_file_client(&AdlsLocation::try_from_str(FILE, true).unwrap())
            .unwrap();

        delete_file(&client, FILE, CREATED_E_TAG).await.unwrap();

        assert_eq!(
            *requests.lock().unwrap(),
            vec![(DELETE, Some(CREATED_E_TAG.to_string()))]
        );
    }

    /// The URI of each request an endpoint received.
    type RequestUris = Arc<std::sync::Mutex<Vec<axum::http::Uri>>>;

    /// Storage of account `account` whose endpoint answers every request with `status` and
    /// records its URI.
    async fn uri_recording_storage(status: axum::http::StatusCode) -> (AdlsStorage, RequestUris) {
        let uris = RequestUris::default();
        let app = axum::Router::new().fallback({
            let uris = uris.clone();
            move |uri: axum::http::Uri| {
                uris.lock().unwrap().push(uri);
                std::future::ready(status)
            }
        });
        (storage_serving("account", app).await.0, uris)
    }

    /// The path of each recorded request, decoded once, as the service decodes it.
    fn decoded_request_paths(uris: &RequestUris) -> Vec<String> {
        uris.lock()
            .unwrap()
            .iter()
            .map(|uri| {
                percent_encoding::percent_decode_str(uri.path())
                    .decode_utf8()
                    .unwrap()
                    .to_string()
            })
            .collect()
    }

    /// A path whose last segment ends with a space names another folder than the path
    /// without the space. A recursive delete of one must not reach the other.
    #[tokio::test]
    async fn remove_all_deletes_the_path_with_its_trailing_spaces() {
        for (path, decoded_request_path) in [
            ("p/victim ", "/filesystem/p/victim "),
            ("p/victim  /", "/filesystem/p/victim  "),
            ("p/a b", "/filesystem/p/a b"),
        ] {
            let (storage, uris) = uri_recording_storage(axum::http::StatusCode::OK).await;

            storage
                .remove_all(&format!(
                    "abfss://filesystem@account.dfs.core.windows.net/{path}"
                ))
                .await
                .unwrap();

            assert_eq!(
                decoded_request_paths(&uris),
                vec![decoded_request_path],
                "{path:?}"
            );
        }
    }

    #[tokio::test]
    async fn remove_empty_directory_asks_for_the_path_with_its_trailing_space() {
        let (storage, uris) = uri_recording_storage(axum::http::StatusCode::OK).await;

        let outcome = storage
            .remove_empty_directory("abfss://filesystem@account.dfs.core.windows.net/p/victim ")
            .await
            .unwrap();

        // The endpoint does not answer as a directory, so only the `HEAD` is sent.
        assert_eq!(outcome, RemoveEmptyDirectoryOutcome::NotFound);
        assert_eq!(decoded_request_paths(&uris), vec!["/filesystem/p/victim "]);
    }

    /// A listing names its directory in a query parameter, which the SDK encodes itself.
    #[tokio::test]
    async fn list_asks_for_the_directory_it_was_given() {
        let (storage, uris) = uri_recording_storage(axum::http::StatusCode::NOT_FOUND).await;

        let pages: Vec<_> = storage
            .list(
                "abfss://filesystem@account.dfs.core.windows.net/p/x y%41",
                None,
            )
            .await
            .unwrap()
            .collect()
            .await;

        assert!(pages.iter().all(Result::is_ok), "{pages:?}");
        let directories: Vec<_> = uris
            .lock()
            .unwrap()
            .iter()
            .map(|uri| {
                url::form_urlencoded::parse(uri.query().unwrap_or_default().as_bytes())
                    .find(|(name, _)| name == "directory")
                    .map(|(_, value)| value.into_owned())
            })
            .collect();
        assert_eq!(directories, vec![Some("p/x y%41/".to_string())]);
    }

    /// Tests against the ADLS account configured via `LAKEKEEPER_TEST__AZURE_*`.
    mod azure_integration_tests {
        use super::*;
        use crate::{adls::AzureClientCredentialsAuth, error::read_error_kind};

        /// Storage of the test account and a fresh folder in its test filesystem.
        async fn storage_and_folder() -> (AdlsStorage, String) {
            let var = |name: &str| std::env::var(name).unwrap_or_else(|_| panic!("{name} not set"));
            let account = var("LAKEKEEPER_TEST__AZURE_STORAGE_ACCOUNT_NAME");
            let filesystem = var("LAKEKEEPER_TEST__AZURE_STORAGE_FILESYSTEM");
            let storage = AzureSettings {
                authority_host: None,
                cloud_location: CloudLocation::Public {
                    account: account.clone(),
                },
            }
            .get_storage_client(&AzureAuth::ClientCredentials(AzureClientCredentialsAuth {
                client_id: var("LAKEKEEPER_TEST__AZURE_CLIENT_ID"),
                client_secret: var("LAKEKEEPER_TEST__AZURE_CLIENT_SECRET"),
                tenant_id: var("LAKEKEEPER_TEST__AZURE_TENANT_ID"),
            }))
            .await
            .unwrap();
            let folder = format!(
                "abfss://{filesystem}@{account}.dfs.core.windows.net/lakekeeper-io-unit-tests/{}",
                uuid::Uuid::new_v4()
            );
            (storage, folder)
        }

        /// A file whose name ends with spaces is checked, written and read under that name,
        /// not under the name without them.
        #[tokio::test]
        async fn a_file_name_keeps_its_trailing_spaces() {
            let (storage, folder) = storage_and_folder().await;
            let plain = format!("{folder}/file");
            storage
                .write(&plain, Bytes::from_static(b"no space"))
                .await
                .unwrap();
            let mut observed = Vec::new();
            for spaces in [" ", "  "] {
                let path = format!("{plain}{spaces}");
                let existed = storage.exists(&path).await.unwrap();
                storage
                    .write(&path, Bytes::from(format!("{} spaces", spaces.len())))
                    .await
                    .unwrap();
                observed.push((existed, storage.read_single(&path).await.unwrap()));
            }
            let plain_content = storage.read_single(&plain).await.unwrap();
            // Removed before the checks, so a failed check leaves no file behind.
            let cleanup = storage.remove_all(&folder).await;

            assert_eq!(
                observed,
                vec![
                    (false, Bytes::from_static(b"1 spaces")),
                    (false, Bytes::from_static(b"2 spaces")),
                ]
            );
            assert_eq!(plain_content, Bytes::from_static(b"no space"));
            cleanup.unwrap();
        }

        /// Deleting a file whose name ends with a space deletes that file, and keeps the file
        /// of the same name without it.
        #[tokio::test]
        async fn delete_of_a_file_with_a_trailing_space_keeps_the_file_without_it() {
            let (storage, folder) = storage_and_folder().await;
            let plain = format!("{folder}/file");
            let spaced = format!("{plain} ");
            for path in [&plain, &spaced] {
                storage
                    .write(path, Bytes::from_static(b"content"))
                    .await
                    .unwrap();
            }

            let deleted = storage.delete(&spaced).await;
            let remaining = (
                storage.exists(&plain).await.unwrap(),
                storage.exists(&spaced).await.unwrap(),
            );
            let cleanup = storage.remove_all(&folder).await;

            deleted.unwrap();
            assert_eq!(remaining, (true, false));
            cleanup.unwrap();
        }

        /// `remove_all` of a directory whose name ends with spaces removes that directory,
        /// and keeps the directory of the same name without them.
        #[tokio::test]
        async fn remove_all_of_a_directory_with_trailing_spaces_keeps_the_one_without_them() {
            let (storage, folder) = storage_and_folder().await;
            let victim = format!("{folder}/victim/data/file");
            storage
                .write(&victim, Bytes::from_static(b"victim"))
                .await
                .unwrap();
            let mut observed = Vec::new();
            for spaces in [" ", "  "] {
                let directory = format!("{folder}/victim{spaces}");
                let inside = format!("{directory}/data/file");
                storage
                    .write(&inside, Bytes::from_static(b"inside"))
                    .await
                    .unwrap();
                let removed = storage
                    .remove_all(&directory)
                    .await
                    .map_err(|e| e.to_string());
                observed.push((
                    spaces.len(),
                    removed,
                    storage.exists(&victim).await.unwrap(),
                    storage.exists(&inside).await.unwrap(),
                ));
            }
            let cleanup = storage.remove_all(&folder).await;

            assert_eq!(
                observed,
                vec![(1, Ok(()), true, false), (2, Ok(()), true, false)]
            );
            cleanup.unwrap();
        }

        /// A listing finds the files of a directory whose name holds a `%` escape: the
        /// directory goes into the query as written.
        #[tokio::test]
        async fn list_finds_the_files_of_a_directory_with_an_escape_in_its_name() {
            let (storage, folder) = storage_and_folder().await;
            let file = format!("{folder}/a%41/file");
            storage
                .write(&file, Bytes::from_static(b"content"))
                .await
                .unwrap();

            let listed = match storage.list(&format!("{folder}/a%41"), None).await {
                Ok(pages) => pages
                    .try_collect::<Vec<_>>()
                    .await
                    .map(|pages| {
                        pages
                            .into_iter()
                            .flatten()
                            .map(|info| info.location().to_string())
                            .collect::<Vec<_>>()
                    })
                    .map_err(|e| e.to_string()),
                Err(e) => Err(e.to_string()),
            };
            let cleanup = storage.remove_all(&folder).await;

            assert_eq!(listed, Ok(vec![file]));
            cleanup.unwrap();
        }

        /// The chunks after the first window are pinned to the window's `ETag`,
        /// so a chunk of a file overwritten since then must fail and not
        /// return the new bytes.
        #[tokio::test]
        async fn a_chunk_pinned_to_an_overwritten_etag_fails() {
            let (storage, folder) = storage_and_folder().await;
            let path = format!("{folder}/file");
            let location = AdlsLocation::try_from_str(&path, true).unwrap();
            let client = storage.get_file_client(&location).unwrap();

            storage
                .write(&path, Bytes::from_static(b"version one"))
                .await
                .unwrap();
            let first_e_tag = storage
                .read(&path)
                .await
                .unwrap()
                .info
                .e_tag()
                .unwrap()
                .to_string();
            storage
                .write(&path, Bytes::from_static(b"version two"))
                .await
                .unwrap();

            let stale = chunk_fetcher(&client, &location, 0, first_e_tag)(8, 10, 0).await;
            let current_e_tag = storage
                .read(&path)
                .await
                .unwrap()
                .info
                .e_tag()
                .unwrap()
                .to_string();
            let current = chunk_fetcher(&client, &location, 0, current_e_tag)(8, 10, 0).await;
            // Deleted before the checks, so a failed check leaves no file behind.
            storage.delete(&path).await.unwrap();

            let error = stale.unwrap_err();
            assert_eq!(
                read_error_kind(&error),
                Some(ErrorKind::ConditionNotMatch),
                "{error:?}"
            );
            // The same chunk pinned to the current `ETag` reads the new bytes.
            let (index, chunk) = current.unwrap();
            assert_eq!((index, &chunk[..]), (0, &b"two"[..]));
        }
    }
}
