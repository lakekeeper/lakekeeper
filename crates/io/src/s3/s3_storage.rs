use std::{collections::HashMap, ops::Range, str::FromStr, sync::Arc, time::Duration};

use aws_sdk_s3::{
    error::SdkError,
    operation::{abort_multipart_upload::AbortMultipartUploadError, head_object::HeadObjectOutput},
    types::{Object, ObjectIdentifier, ServerSideEncryption, Tag, Tagging},
};
use bytes::Bytes;
use chrono::{DateTime, Utc};
use futures::{StreamExt, TryStreamExt, future::BoxFuture, stream};
use tracing::Instrument as _;

use crate::{
    DeleteBatchError, DeleteError, DeleteMarker, ErrorKind, FileInfo, IOError,
    InvalidLocationError, LakekeeperFileWrite, LakekeeperStorage, ListPages, Location, ObjectRead,
    ObjectTags, ObjectVersion, ObjectVersionEntry, ReadError, RetryableError, WriteError,
    WriteOutcome,
    delete_limit::{DeleteEndpoint, DeleteLimit, S3_DELETE_REQUESTS},
    execute_with_parallelism, pages_are_empty,
    s3::{
        S3Location,
        s3_error::{
            is_delete_marker, parse_aws_sdk_error, parse_batch_delete_error,
            parse_complete_multipart_upload_error, parse_create_multipart_upload_error,
            parse_delete_error, parse_get_bucket_policy_error, parse_get_object_error,
            parse_head_object_error, parse_list_objects_v2_error, parse_put_object_error,
            parse_s3_operation_error, parse_upload_part_error,
        },
    },
    safe_usize_to_i32, validate_file_size, validate_tags,
};

// Convert MB constants to bytes - these will always be safe conversions from u16
const MAX_BYTES_PER_REQUEST: usize = 25 * 1024 * 1024;
const DEFAULT_BYTES_PER_REQUEST: usize = 16 * 1024 * 1024;
const READ_PARALLELISM: usize = 10;
const MAX_PARTS_PER_UPLOAD: usize = 10_000; // S3 limit for multipart uploads
const MAX_DELETE_BATCH_SIZE: usize = 1000;
/// Upper bound on best-effort cleanup work spawned from `Drop`. The abort
/// future is dropped on elapse; we still log the timeout so an orphaned
/// multipart upload is observable (S3 lifecycle rules eventually GC it,
/// but storage cost accrues until then).
const DROP_CANCEL_DURATION: Duration = Duration::from_secs(10);

#[derive(Debug, Clone)]
pub struct S3Storage {
    client: aws_sdk_s3::Client,
    aws_kms_key_arn: Option<String>,
    /// Names the S3 service for the process-wide [`DeleteLimit`] of its buckets.
    service_scope: String,
}

impl S3Storage {
    /// Batch deletes of buckets with the same name in the same region share one process-wide
    /// limit: the client exposes no endpoint.
    #[must_use]
    pub fn new(client: aws_sdk_s3::Client, aws_kms_key_arn: Option<String>) -> Self {
        let service_scope = client
            .config()
            .region()
            .map_or_else(|| "aws".to_string(), |region| format!("aws-{region}"));
        Self {
            client,
            aws_kms_key_arn,
            service_scope,
        }
    }

    /// Names the S3 service of the client, for the [`DeleteLimit`] of its buckets.
    #[must_use]
    pub(crate) fn with_service_scope(mut self, service_scope: String) -> Self {
        self.service_scope = service_scope;
        self
    }

    #[must_use]
    pub fn client(&self) -> &aws_sdk_s3::Client {
        &self.client
    }

    #[must_use]
    pub fn aws_kms_key_arn(&self) -> Option<&String> {
        self.aws_kms_key_arn.as_ref()
    }

    /// The policy document of `bucket`, or `None` if it has none.
    ///
    /// # Errors
    /// Fails if the policy cannot be read, for example because the credential
    /// is not allowed to.
    pub async fn bucket_policy(&self, bucket: &str) -> Result<Option<String>, IOError> {
        match self.client.get_bucket_policy().bucket(bucket).send().await {
            Ok(output) => Ok(output.policy),
            Err(e) => parse_get_bucket_policy_error(e, bucket),
        }
    }
}

#[async_trait::async_trait]
impl LakekeeperStorage for S3Storage {
    async fn delete(&self, path: &str) -> Result<(), DeleteError> {
        let s3_location = S3Location::try_from_str(path, true)?;

        self.client
            .delete_object()
            .bucket(s3_location.bucket_name())
            .key(s3_key_to_str(&s3_location.key()))
            .send()
            .await
            .map_err(|e| parse_delete_error(e, &s3_location))?;

        Ok(())
    }

    async fn delete_batch(&self, paths: &[String]) -> Result<(), DeleteBatchError> {
        let buckets = group_paths_by_bucket(paths)?;
        // The keys move into their chunks. A request builds its SDK input once it holds a
        // permit, so at most `S3_DELETE_REQUESTS` inputs per bucket exist at once. Each bucket
        // runs its own requests, so a bucket whose permits are taken does not hold up the others.
        let mut per_bucket = Vec::with_capacity(buckets.len());
        for (bucket, keys) in buckets {
            let limit = DeleteLimit::of(&DeleteEndpoint::S3 {
                scope: &self.service_scope,
                bucket: &bucket,
            });
            let bucket = Arc::<str>::from(bucket);
            let mut keys = keys.into_iter().peekable();
            let mut chunks = Vec::new();
            while keys.peek().is_some() {
                chunks.push(DeleteChunk {
                    bucket: bucket.clone(),
                    limit: limit.clone(),
                    keys: keys.by_ref().take(MAX_DELETE_BATCH_SIZE).collect(),
                });
            }
            let client = self.client.clone();
            let requests = chunks
                .into_iter()
                .map(move |chunk| delete_chunk(client.clone(), chunk));
            per_bucket.push(Box::pin(execute_with_parallelism(
                requests,
                S3_DELETE_REQUESTS,
            )));
        }

        let mut results = stream::select_all(per_bucket);
        while let Some(result) = results.next().await {
            result.map_err(|join_error| {
                IOError::new_without_location(
                    ErrorKind::Unexpected,
                    format!("Delete task panicked: {join_error}"),
                )
                .with_context("S3 batch delete")
            })??;
        }
        Ok(())
    }

    async fn write(&self, path: &str, bytes: Bytes) -> Result<WriteOutcome, WriteError> {
        let s3_location = S3Location::try_from_str(path, true)?;

        if bytes.len() < MAX_BYTES_PER_REQUEST {
            return put_object_single(
                &self.client,
                &s3_location,
                self.aws_kms_key_arn.as_deref(),
                bytes,
            )
            .await;
        }

        // Large file: parallel multipart upload.
        let file_size = bytes.len();
        let mut chunk_size = DEFAULT_BYTES_PER_REQUEST;
        if file_size.div_ceil(chunk_size) > MAX_PARTS_PER_UPLOAD {
            chunk_size = file_size.div_ceil(MAX_PARTS_PER_UPLOAD);
        }

        // Dropping this future before the upload completes aborts the upload.
        let upload =
            UploadGuard::start(&self.client, &s3_location, self.aws_kms_key_arn.as_deref()).await?;
        let upload_id = upload.upload_id().to_string();

        // Zero-copy chunking: `bytes.slice(range)` produces an owned
        // refcounted view that can be moved into per-part futures.
        let upload_futures = crate::chunk_ranges(file_size, chunk_size).map(|(idx, range)| {
            let part_number = idx + 1;
            let chunk = bytes.slice(range);
            let client = self.client.clone();
            let location = s3_location.clone();
            let upload_id = upload_id.clone();
            async move {
                let part_number = safe_usize_to_i32(part_number, location.as_str())
                    .map_err(|e| e.with_context("Too many parts to write"))?;
                let part = upload_part(&client, &location, &upload_id, part_number, chunk).await?;
                Ok::<(i32, aws_sdk_s3::types::CompletedPart), WriteError>((part_number, part))
            }
        });

        let upload_results = execute_with_parallelism(upload_futures, 10);
        tokio::pin!(upload_results);

        // Drain the result stream even after the first failure so that any
        // already-spawned upload tasks finish (or fail) before we abort the
        // upload session. Keep the earliest error to surface to the caller.
        let mut completed_parts: Vec<(i32, aws_sdk_s3::types::CompletedPart)> = Vec::new();
        let mut first_error: Option<WriteError> = None;
        while let Some(result) = upload_results.next().await {
            match result {
                Err(join_err) if first_error.is_none() => {
                    first_error = Some(WriteError::IOError(IOError::new(
                        ErrorKind::Unexpected,
                        format!("Upload task panicked: {join_err}"),
                        s3_location.to_string(),
                    )));
                }
                Ok(Err(write_err)) if first_error.is_none() => {
                    first_error = Some(write_err);
                }
                Ok(Ok((part_number, completed_part))) if first_error.is_none() => {
                    completed_parts.push((part_number, completed_part));
                }
                _ => {
                    // Already errored — drop subsequent results, the upload
                    // session is going to be aborted anyway.
                }
            }
        }
        if let Some(err) = first_error {
            abort_multipart_logged_infallible(
                &self.client,
                &s3_location,
                &upload_id,
                "parallel multipart write failed",
            )
            .await;
            upload.disarm();
            return Err(err);
        }
        completed_parts.sort_by_key(|(part_number, _)| *part_number);
        let completed_parts: Vec<_> = completed_parts
            .into_iter()
            .map(|(_, completed_part)| completed_part)
            .collect();

        match complete_multipart(&self.client, &s3_location, &upload_id, completed_parts).await {
            Ok(outcome) => {
                upload.disarm();
                Ok(outcome)
            }
            Err(e) => {
                abort_multipart_logged_infallible(
                    &self.client,
                    &s3_location,
                    &upload_id,
                    "complete_multipart failed after parallel write",
                )
                .await;
                upload.disarm();
                Err(e)
            }
        }
    }

    async fn writer(&self, path: &str) -> Result<Box<dyn LakekeeperFileWrite>, WriteError> {
        let s3_location = S3Location::try_from_str(path, true)?;
        Ok(Box::new(S3FileWrite {
            client: self.client.clone(),
            location: s3_location,
            kms_key_arn: self.aws_kms_key_arn.clone(),
            state: S3WriterState::Buffering(bytes::BytesMut::new()),
        }))
    }

    async fn read(&self, path: &str) -> Result<ObjectRead, ReadError> {
        let s3_location = S3Location::try_from_str(path, true)?;

        // The first window is read in one ranged GET. Its `Content-Range`
        // carries the object size and its `Last-Modified`/`ETag` describe the
        // version served, so an object that fits the window costs one request
        // and `info` describes exactly the bytes returned.
        let Some(window) =
            fetch_first_window(&self.client, &s3_location, MAX_BYTES_PER_REQUEST).await?
        else {
            // Empty object, or a response without the object size.
            return read_object(&self.client, &s3_location, None).await;
        };
        let info = FileInfo::new(
            window.last_modified,
            s3_location.location().clone(),
            Some(window.total_size),
        )
        .with_e_tag(window.e_tag.clone())
        .with_version(window.version);

        // The bytes after the window are pinned to the window's `ETag`. Without
        // one, an object larger than the window is read from a `HEAD`.
        if window.total_size > window.size as u64 && window.e_tag.is_none() {
            return read_object(&self.client, &s3_location, None).await;
        }
        let bytes = crate::read_from_window(
            collect_body(window.body, None, window.size as u64, &s3_location),
            window.size,
            window.total_size,
            DEFAULT_BYTES_PER_REQUEST,
            READ_PARALLELISM,
            s3_location.as_str(),
            chunk_fetcher(
                &self.client,
                &s3_location,
                window.size as u64,
                ChunkPin {
                    version: None,
                    e_tag: window.e_tag,
                },
            ),
        )
        .await?;
        Ok(ObjectRead { bytes, info })
    }

    async fn read_range(&self, path: &str, range: Range<u64>) -> Result<Bytes, ReadError> {
        let s3_location = S3Location::try_from_str(path, true)?;
        read_object_range(&self.client, &s3_location, ChunkPin::default(), range).await
    }

    async fn read_version(&self, path: &str, version: &str) -> Result<ObjectRead, ReadError> {
        let s3_location = S3Location::try_from_str(path, true)?;
        read_object(&self.client, &s3_location, Some(version)).await
    }

    async fn metadata_version(&self, path: &str, version: &str) -> Result<FileInfo, ReadError> {
        let s3_location = S3Location::try_from_str(path, true)?;
        let head_response = head(&self.client, &s3_location, Some(version)).await?;
        Ok(head_file_info(&s3_location, &head_response))
    }

    async fn read_range_version(
        &self,
        path: &str,
        version: &str,
        range: Range<u64>,
    ) -> Result<Bytes, ReadError> {
        let s3_location = S3Location::try_from_str(path, true)?;
        let pin = ChunkPin {
            version: Some(version.to_string()),
            e_tag: None,
        };
        read_object_range(&self.client, &s3_location, pin, range).await
    }

    async fn read_range_of(
        &self,
        path: &str,
        info: &FileInfo,
        range: Range<u64>,
    ) -> Result<Bytes, ReadError> {
        let s3_location = S3Location::try_from_str(path, true)?;
        // The `ETag` pins the object without a version id, which would need the permission
        // to read object versions.
        let pin = ChunkPin {
            version: None,
            e_tag: info.e_tag().map(ToString::to_string),
        };
        read_object_range(&self.client, &s3_location, pin, range).await
    }

    async fn list_versions(
        &self,
        path: &str,
        page_size: Option<usize>,
    ) -> Result<futures::stream::BoxStream<'_, Result<Vec<ObjectVersionEntry>, IOError>>, ReadError>
    {
        let path = format!("{}/", path.trim_end_matches('/'));
        let s3_location = S3Location::try_from_str(&path, true)?;
        let base_location = s3_location.location().clone();
        let s3_bucket = s3_location.bucket_name().to_string();

        let mut request_template = self
            .client
            .list_object_versions()
            .bucket(s3_bucket.clone())
            .prefix(s3_key_to_str(&s3_location.key()));
        if let Some(size) = page_size {
            request_template = request_template.max_keys(i32::try_from(size).unwrap_or(i32::MAX));
        }

        // (key marker, version id marker, is_done)
        let stream = stream::unfold(
            (None::<String>, None::<String>, false),
            move |(key_marker, version_id_marker, is_done)| {
                let base_location = base_location.clone();
                let markers = (key_marker.clone(), version_id_marker.clone());
                let request = request_template
                    .clone()
                    .set_key_marker(key_marker)
                    .set_version_id_marker(version_id_marker);
                let s3_bucket = s3_bucket.clone();

                async move {
                    if is_done {
                        return None;
                    }
                    let response = send_with_retry(|| async {
                        request.clone().send().await.map_err(|e| {
                            parse_s3_operation_error(e, "version listing", base_location.as_str())
                        })
                    })
                    .await;
                    match response.and_then(|response| {
                        let entries = parse_version_page(&response, &base_location, &s3_bucket)?;
                        let next_state = next_version_markers(&response, &markers, &base_location)?;
                        Ok((entries, next_state))
                    }) {
                        Ok((entries, next_state)) => Some((Ok(entries), next_state)),
                        Err(error) => Some((Err(error), (None, None, true))),
                    }
                }
            },
        );

        Ok(stream.boxed())
    }

    async fn get_tags(&self, path: &str, version: Option<&str>) -> Result<ObjectTags, ReadError> {
        let s3_location = S3Location::try_from_str(path, true)?;
        let request = self
            .client
            .get_object_tagging()
            .bucket(s3_location.bucket_name())
            .key(s3_key_to_str(&s3_location.key()))
            .set_version_id(version.map(ToString::to_string));
        let response = match send_with_retry(|| async {
            request.clone().send().await.map_err(|e| {
                version_error(e, version, s3_location.as_str(), |e, location| {
                    parse_s3_operation_error(e, "get object tagging", location)
                })
            })
        })
        .await
        {
            Ok(response) => response,
            Err(error) => {
                return Err(tag_error(&self.client, &s3_location, version, error)
                    .await
                    .into());
            }
        };
        Ok(response
            .tag_set()
            .iter()
            .map(|tag| (tag.key().to_string(), tag.value().to_string()))
            .collect())
    }

    async fn put_tags(
        &self,
        path: &str,
        version: Option<&str>,
        tags: &ObjectTags,
    ) -> Result<(), WriteError> {
        let s3_location = S3Location::try_from_str(path, true)?;
        validate_tags(tags, s3_location.as_str())?;
        let build_error = |e: aws_sdk_s3::error::BuildError| {
            IOError::new(
                ErrorKind::ConditionNotMatch,
                format!("Could not build S3 tag set: {e}"),
                s3_location.to_string(),
            )
        };
        let tag_set = tags
            .iter()
            .map(|(key, value)| Tag::builder().key(key).value(value).build())
            .collect::<Result<Vec<_>, _>>()
            .map_err(build_error)?;
        let tagging = Tagging::builder()
            .set_tag_set(Some(tag_set))
            .build()
            .map_err(build_error)?;
        let request = self
            .client
            .put_object_tagging()
            .bucket(s3_location.bucket_name())
            .key(s3_key_to_str(&s3_location.key()))
            .set_version_id(version.map(ToString::to_string))
            .tagging(tagging);
        match send_with_retry(|| async {
            request.clone().send().await.map_err(|e| {
                version_error(e, version, s3_location.as_str(), |e, location| {
                    parse_s3_operation_error(e, "put object tagging", location)
                })
            })
        })
        .await
        {
            Ok(_) => Ok(()),
            Err(error) => Err(tag_error(&self.client, &s3_location, version, error)
                .await
                .into()),
        }
    }

    async fn remove_tags(&self, path: &str, version: Option<&str>) -> Result<(), WriteError> {
        let s3_location = S3Location::try_from_str(path, true)?;
        let request = self
            .client
            .delete_object_tagging()
            .bucket(s3_location.bucket_name())
            .key(s3_key_to_str(&s3_location.key()))
            .set_version_id(version.map(ToString::to_string));
        match send_with_retry(|| async {
            request.clone().send().await.map_err(|e| {
                version_error(e, version, s3_location.as_str(), |e, location| {
                    parse_s3_operation_error(e, "delete object tagging", location)
                })
            })
        })
        .await
        {
            Ok(_) => Ok(()),
            Err(error) => Err(tag_error(&self.client, &s3_location, version, error)
                .await
                .into()),
        }
    }

    async fn read_single(&self, path: &str) -> Result<Bytes, ReadError> {
        let s3_location = S3Location::try_from_str(path, true)?;

        let response = self
            .client
            .get_object()
            .bucket(s3_location.bucket_name())
            .key(s3_key_to_str(&s3_location.key()))
            .send()
            .await
            .map_err(|e| parse_get_object_error(e, &s3_location))?;

        let bytes = read_body(response.body, response.content_length)
            .await
            .map_err(|e| {
                IOError::new(
                    ErrorKind::Unexpected,
                    format!("Error in S3 get bytestream: {e}"),
                    s3_location.to_string(),
                )
                .set_source(anyhow::anyhow!(e))
            })?;

        Ok(bytes)
    }

    async fn metadata(&self, path: &str) -> Result<FileInfo, ReadError> {
        let s3_location = S3Location::try_from_str(path, true)?;
        let head_response = head(&self.client, &s3_location, None).await?;
        Ok(head_file_info(&s3_location, &head_response))
    }

    async fn list(
        &self,
        path: &str,
        page_size: Option<usize>,
    ) -> Result<futures::stream::BoxStream<'_, Result<Vec<FileInfo>, IOError>>, InvalidLocationError>
    {
        let (s3_location, pages) = self.list_objects(path, page_size)?;
        let base_location = s3_location.location().clone();
        let s3_bucket = s3_location.bucket_name().to_string();
        Ok(pages
            .map_ok(move |objects| {
                objects
                    .iter()
                    .filter_map(try_parse_file_info(&base_location, &s3_bucket))
                    .collect::<Vec<_>>()
            })
            .boxed())
    }

    async fn is_directory_empty(&self, path: &str) -> Result<bool, ReadError> {
        let (_, pages) = self.list_objects(path, Some(1))?;
        Ok(pages_are_empty(pages).await?)
    }
}

impl S3Storage {
    /// Pages of every object under the prefix `path`, also of keys that are not a valid
    /// [`Location`].
    fn list_objects(
        &self,
        path: &str,
        page_size: Option<usize>,
    ) -> Result<(S3Location, ListPages<'_, Object>), InvalidLocationError> {
        let path = format!("{}/", path.trim_end_matches('/'));
        let s3_location = S3Location::try_from_str(&path, true)?;
        let base_location = s3_location.location().clone();

        let list_request_template = self
            .client
            .list_objects_v2()
            .bucket(s3_location.bucket_name())
            .prefix(s3_key_to_str(&s3_location.key()));

        let stream = stream::unfold(
            (None, false), // (continuation_token, is_done)
            move |(continuation_token, is_done)| {
                let base_location = base_location.clone();
                let list_request = list_request_template.clone();

                async move {
                    if is_done {
                        return None;
                    }

                    let mut list_request = list_request;

                    if let Some(token) = continuation_token {
                        list_request = list_request.continuation_token(token);
                    }

                    if let Some(size) = page_size {
                        list_request =
                            list_request.max_keys(i32::try_from(size).unwrap_or(i32::MAX));
                    }

                    let result = send_with_retry(|| async {
                        list_request
                            .clone()
                            .send()
                            .await
                            .map_err(|e| parse_list_objects_v2_error(e, base_location.as_str()))
                    })
                    .await;

                    match result {
                        Ok(response) => {
                            let next_continuation_token = response
                                .next_continuation_token()
                                .map(std::string::ToString::to_string);
                            let is_truncated = response.is_truncated().unwrap_or(false);
                            let next_state = (next_continuation_token, !is_truncated);

                            Some((Ok(response.contents.unwrap_or_default()), next_state))
                        }
                        Err(error) => Some((Err(error), (None, true))),
                    }
                }
            },
        );

        Ok((s3_location, stream.boxed()))
    }
}

fn try_parse_file_info(
    base_location: &Location,
    s3_bucket: &str,
) -> impl FnMut(&Object) -> Option<FileInfo> {
    move |object| {
        let key = object.key()?;
        let last_modified = object.last_modified().and_then(parse_timestamp);
        let scheme = base_location.scheme();
        let full_path = format!("{scheme}://{s3_bucket}/{key}");
        let location = Location::from_str(&full_path).ok()?;
        let size = object
            .size()
            .and_then(|s| crate::size_to_u64(s, &full_path));
        Some(
            FileInfo::new(last_modified, location, size)
                .with_e_tag(object.e_tag().map(ToString::to_string)),
        )
    }
}

/// Send a request, retrying errors that [`RetryableError::should_retry`] marks temporary.
async fn send_with_retry<T, F, Fut>(send: F) -> Result<T, IOError>
where
    F: Fn() -> Fut,
    Fut: std::future::Future<Output = Result<T, IOError>>,
{
    let result = tryhard::retry_fn(|| async {
        match send().await {
            Ok(response) => Ok(Ok(response)),
            Err(error) if error.should_retry() => Err(error),
            Err(error) => Ok(Err(error)),
        }
    })
    .retries(3)
    .exponential_backoff(std::time::Duration::from_millis(100))
    .max_delay(std::time::Duration::from_secs(10))
    .await;
    // The outer error is a temporary one the retries did not resolve.
    result.and_then(|inner| inner)
}

/// The markers the next `ListObjectVersions` page starts after, and whether the listing
/// is done. A truncated page needs both markers: without the key marker the listing would
/// restart, without the version id marker it would skip the rest of that key's versions,
/// and the markers the page started after would repeat it. Such a page fails the listing.
fn next_version_markers(
    response: &aws_sdk_s3::operation::list_object_versions::ListObjectVersionsOutput,
    current: &(Option<String>, Option<String>),
    base_location: &Location,
) -> Result<(Option<String>, Option<String>, bool), IOError> {
    if !response.is_truncated().unwrap_or(false) {
        return Ok((None, None, true));
    }
    let non_empty = |marker: Option<&str>| marker.filter(|m| !m.is_empty()).map(String::from);
    let next = (
        non_empty(response.next_key_marker()),
        non_empty(response.next_version_id_marker()),
    );
    if next.0.is_none() || next.1.is_none() || &next == current {
        return Err(IOError::new(
            ErrorKind::ConditionNotMatch,
            "S3 version listing is truncated but returned no new key and version id markers",
            base_location.to_string(),
        ));
    }
    Ok((next.0, next.1, false))
}

/// The entries of one `ListObjectVersions` page, ordered by key and newest first within a
/// key. S3 returns versions and delete markers as two lists, each in that order, so a
/// version and a delete marker with the same modification time keep no defined order.
fn parse_version_page(
    response: &aws_sdk_s3::operation::list_object_versions::ListObjectVersionsOutput,
    base_location: &Location,
    s3_bucket: &str,
) -> Result<Vec<ObjectVersionEntry>, IOError> {
    let scheme = base_location.scheme();
    let entry_location = |key: Option<&str>, version_id: Option<&str>| {
        let (Some(key), Some(version_id)) = (key, version_id) else {
            return Err(IOError::new(
                ErrorKind::ConditionNotMatch,
                "S3 version listing returned an entry without key or version id",
                base_location.to_string(),
            ));
        };
        let full_path = format!("{scheme}://{s3_bucket}/{key}");
        let location = Location::from_str(&full_path).map_err(|e| {
            IOError::new(
                ErrorKind::ConditionNotMatch,
                format!("Failed to parse S3 key returned from version listing: {e}"),
                full_path.clone(),
            )
        })?;
        Ok((location, version_id.to_string(), full_path))
    };

    let version_entry = |version: &aws_sdk_s3::types::ObjectVersion| {
        let (location, version_id, full_path) =
            entry_location(version.key(), version.version_id())?;
        Ok(ObjectVersionEntry::Version(
            ObjectVersion::builder()
                .location(location)
                .version(version_id)
                .e_tag(version.e_tag().map(ToString::to_string))
                .size(
                    version
                        .size()
                        .and_then(|s| crate::size_to_u64(s, &full_path)),
                )
                .last_modified(version.last_modified().and_then(parse_timestamp))
                .is_latest(version.is_latest().unwrap_or(false))
                .build(),
        ))
    };
    let marker_entry = |marker: &aws_sdk_s3::types::DeleteMarkerEntry| {
        let (location, version_id, _) = entry_location(marker.key(), marker.version_id())?;
        Ok(ObjectVersionEntry::DeleteMarker(
            DeleteMarker::builder()
                .location(location)
                .version(version_id)
                .last_modified(marker.last_modified().and_then(parse_timestamp))
                .is_latest(marker.is_latest().unwrap_or(false))
                .build(),
        ))
    };

    // S3 returns the versions and the delete markers in two lists, each ordered by key and
    // newest first within a key. Merging them compares a version only with a delete marker:
    // a multipart upload's `LastModified` is when the upload started, so timestamps do not
    // order the versions among themselves.
    let mut versions = response.versions().iter().peekable();
    let mut markers = response.delete_markers().iter().peekable();
    let mut entries = Vec::with_capacity(versions.len() + markers.len());
    loop {
        let marker_first = match (versions.peek(), markers.peek()) {
            (None, None) => break,
            (Some(_), None) => false,
            (None, Some(_)) => true,
            (Some(version), Some(marker)) => match marker.key().cmp(&version.key()) {
                std::cmp::Ordering::Less => true,
                std::cmp::Ordering::Greater => false,
                std::cmp::Ordering::Equal => marker_precedes(version, marker),
            },
        };
        let entry = if marker_first {
            markers.next().map(marker_entry)
        } else {
            versions.next().map(version_entry)
        };
        if let Some(entry) = entry {
            entries.push(entry?);
        }
    }
    Ok(entries)
}

/// Whether the delete marker `marker` comes before the version `version` of the same key:
/// the current entry comes first, then the newer one. A marker as old as the version comes
/// after it.
fn marker_precedes(
    version: &aws_sdk_s3::types::ObjectVersion,
    marker: &aws_sdk_s3::types::DeleteMarkerEntry,
) -> bool {
    match (version.is_latest(), marker.is_latest()) {
        (Some(true), _) => false,
        (_, Some(true)) => true,
        _ => marker.last_modified() > version.last_modified(),
    }
}

/// The [`FileInfo`] a `HeadObject` response describes.
fn head_file_info(location: &S3Location, head_response: &HeadObjectOutput) -> FileInfo {
    let location_str = location.to_string();
    FileInfo::new(
        head_response.last_modified().and_then(parse_timestamp),
        location.location().clone(),
        head_response
            .content_length()
            .and_then(|n| crate::size_to_u64(n, &location_str)),
    )
    .with_e_tag(head_response.e_tag().map(ToString::to_string))
    .with_version(reported_version(head_response.version_id()))
}

/// Read the current object, or the object version `version`.
async fn read_object(
    client: &aws_sdk_s3::Client,
    s3_location: &S3Location,
    version: Option<&str>,
) -> Result<ObjectRead, ReadError> {
    let head_response = head(client, s3_location, version).await?;
    // The current object is read from here only after a `GET` of it, so an
    // empty one needs no second `GET`. A version still gets its `GET`, which
    // fails for a version that cannot be read, such as an archived one.
    // Without a reported length the size is unknown, not zero: the full `GET`
    // below reads whatever the object holds.
    if version.is_none() && head_response.content_length() == Some(0) {
        return Ok(ObjectRead {
            bytes: Bytes::new(),
            info: head_file_info(s3_location, &head_response),
        });
    }
    let content_length = head_response.content_length().unwrap_or(0);
    let file_size = validate_file_size(content_length, s3_location.as_str())?;
    if file_size >= MAX_BYTES_PER_REQUEST {
        // The chunks are pinned to the object the `head` describes, so its
        // metadata describes the bytes.
        let info = head_file_info(s3_location, &head_response);
        let pin = chunk_pin(version, &head_response);
        let bytes = parallel_chunked_read(client, s3_location, 0, file_size, pin).await?;
        return Ok(ObjectRead { bytes, info });
    }
    // One request returns the bytes together with the metadata of the object
    // they belong to, even if the object was replaced after the `head`.
    get_object(client, s3_location, version).await
}

/// Read a byte range of the object `pin` names: the current object, or the object version
/// `pin.version`, and only while its `ETag` is `pin.e_tag` if set.
async fn read_object_range(
    client: &aws_sdk_s3::Client,
    s3_location: &S3Location,
    pin: ChunkPin,
    range: Range<u64>,
) -> Result<Bytes, ReadError> {
    if range.end < range.start {
        return Err(ReadError::IOError(IOError::new(
            ErrorKind::ConditionNotMatch,
            format!(
                "Invalid range: start ({}) > end ({})",
                range.start, range.end
            ),
            s3_location.to_string(),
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
            s3_location.to_string(),
        ))
    })?;

    if range_size <= MAX_BYTES_PER_REQUEST {
        return fetch_range(
            client,
            s3_location,
            pin.version.as_deref(),
            range,
            pin.e_tag.as_deref(),
        )
        .await;
    }

    let pin = if pin.e_tag.is_some() {
        pin
    } else {
        let version = pin.version.as_deref();
        chunk_pin(version, &head(client, s3_location, version).await?)
    };
    parallel_chunked_read(client, s3_location, range.start, range_size, pin).await
}

/// What keeps the chunks of one parallel read on the same object. Each chunk
/// reads `version` if set, and sends `If-Match` with `e_tag` if set, so bytes
/// replaced while the download is in flight fail the read. The `ETag` matters
/// for a version too: some providers replace a version's bytes in place, and the
/// `"null"` version is replaced by any write.
#[derive(Debug, Clone, Default)]
struct ChunkPin {
    version: Option<String>,
    e_tag: Option<String>,
}

fn chunk_pin(version: Option<&str>, head_response: &HeadObjectOutput) -> ChunkPin {
    ChunkPin {
        version: version.map(ToString::to_string),
        e_tag: head_response.e_tag().map(ToString::to_string),
    }
}

/// Read a whole object, or the object version `version`, in one request.
async fn get_object(
    client: &aws_sdk_s3::Client,
    location: &S3Location,
    version: Option<&str>,
) -> Result<ObjectRead, ReadError> {
    let response = client
        .get_object()
        .bucket(location.bucket_name())
        .key(s3_key_to_str(&location.key()))
        .set_version_id(version.map(ToString::to_string))
        .send()
        .await
        .map_err(|e| version_error(e, version, location.as_str(), parse_get_object_error))?;
    check_version(version, response.version_id(), location)?;

    let location_str = location.to_string();
    let info = FileInfo::new(
        response.last_modified().and_then(parse_timestamp),
        location.location().clone(),
        response
            .content_length()
            .and_then(|n| crate::size_to_u64(n, &location_str)),
    )
    .with_e_tag(response.e_tag().map(ToString::to_string))
    .with_version(reported_version(response.version_id()));

    let bytes = read_body(response.body, response.content_length)
        .await
        .map_err(|e| {
            IOError::new(
                ErrorKind::Unexpected,
                format!("Error collecting S3 object bytestream: {e}"),
                location.to_string(),
            )
            .set_source(anyhow::anyhow!(e))
        })?;
    Ok(ObjectRead { bytes, info })
}

async fn fetch_range(
    client: &aws_sdk_s3::Client,
    location: &S3Location,
    version: Option<&str>,
    range: std::ops::Range<u64>,
    if_match: Option<&str>,
) -> Result<Bytes, ReadError> {
    let mut request = client
        .get_object()
        .bucket(location.bucket_name())
        .key(s3_key_to_str(&location.key()))
        .set_version_id(version.map(ToString::to_string))
        // range header for s3 client is inclusive
        .range(format!("bytes={}-{}", range.start, range.end - 1));
    if let Some(etag) = if_match {
        request = request.if_match(etag);
    }
    let response = request
        .send()
        .await
        .map_err(|e| version_error(e, version, location.as_str(), parse_get_object_error))?;
    check_version(version, response.version_id(), location)?;
    collect_body(
        response.body,
        response.content_length,
        range.end - range.start,
        location,
    )
    .await
}

/// Reads the body of a response to a request for `requested` bytes into one buffer.
async fn collect_body(
    body: aws_sdk_s3::primitives::ByteStream,
    content_length: Option<i64>,
    requested: u64,
    location: &S3Location,
) -> Result<Bytes, ReadError> {
    // Reserves at most the range; the buffer grows if the response is longer.
    let requested = i64::try_from(requested).unwrap_or(i64::MAX);
    let len = content_length.map_or(requested, |declared| declared.min(requested));
    let bytes = read_body(body, Some(len)).await.map_err(|e| {
        IOError::new(
            ErrorKind::Unexpected,
            format!("Error collecting S3 range bytestream: {e}"),
            location.to_string(),
        )
        .set_source(anyhow::anyhow!(e))
    })?;
    Ok(bytes)
}

/// Why [`read_body`] failed.
#[derive(Debug, thiserror::Error)]
enum ReadBodyError {
    #[error("Cannot reserve {len} bytes for the declared length")]
    Reserve {
        len: usize,
        source: std::collections::TryReserveError,
    },
    #[error(transparent)]
    Stream(#[from] aws_sdk_s3::primitives::ByteStreamError),
}

/// Reads `body` into one buffer, reserved up front for the `len` bytes expected. A length
/// the allocator refuses fails the read before any byte is read.
async fn read_body(
    mut body: aws_sdk_s3::primitives::ByteStream,
    len: Option<i64>,
) -> Result<Bytes, ReadBodyError> {
    let mut buffer = Vec::new();
    if let Some(len) = len.and_then(|len| usize::try_from(len).ok()) {
        // Fallible, so a bogus length cannot abort the process.
        buffer
            .try_reserve_exact(len)
            .map_err(|source| ReadBodyError::Reserve { len, source })?;
    }
    while let Some(chunk) = body.try_next().await? {
        buffer.extend_from_slice(&chunk);
    }
    // `Bytes` keeps the whole capacity of the buffer it takes over.
    if buffer.len() < buffer.capacity() {
        buffer.shrink_to_fit();
    }
    Ok(Bytes::from(buffer))
}

/// The first window of an object and the metadata of the response that serves
/// it. The body is still streaming.
struct FirstWindow {
    body: aws_sdk_s3::primitives::ByteStream,
    /// Bytes of the object the body holds, from its start.
    size: usize,
    total_size: u64,
    last_modified: Option<DateTime<Utc>>,
    e_tag: Option<String>,
    version: Option<String>,
}

/// Request `[0, window)` of an object in one GET and return once its headers
/// arrive.
///
/// A response without `Content-Range` and with a body shorter than the window
/// is the whole object, whatever its status: a server that ignored the range
/// sent all of it, and its `Content-Length` is the object size. A body as long
/// as the window may be the first part of a larger object.
///
/// Returns `None` when the response does not give the object size: the range
/// is unsatisfiable (`416`, an empty object), `Content-Range` has an unknown
/// (`*`) total or does not cover exactly the bytes requested, or a response
/// without `Content-Range` has no `Content-Length` or fills the window. The
/// caller sizes the object with a `HEAD` then, so a server that answers in an
/// unexpected way cannot truncate the read.
async fn fetch_first_window(
    client: &aws_sdk_s3::Client,
    location: &S3Location,
    window: usize,
) -> Result<Option<FirstWindow>, ReadError> {
    let response = match client
        .get_object()
        .bucket(location.bucket_name())
        .key(s3_key_to_str(&location.key()))
        // range header for s3 client is inclusive
        .range(format!("bytes=0-{}", window - 1))
        .send()
        .await
    {
        Ok(response) => response,
        Err(e) if e.raw_response().map(|r| r.status().as_u16()) == Some(416) => return Ok(None),
        Err(e) => {
            return Err(ReadError::IOError(parse_get_object_error(
                e,
                location.as_str(),
            )));
        }
    };

    let window_len = window as u64;
    let sizes = match response.content_range() {
        Some(range) => {
            content_range_total(range, window_len).map(|total| (total.min(window_len), total))
        }
        None => response
            .content_length()
            .and_then(|len| u64::try_from(len).ok())
            .filter(|&len| len < window_len)
            .map(|len| (len, len)),
    };
    let Some((Ok(size), total_size)) = sizes.map(|(size, total)| (usize::try_from(size), total))
    else {
        return Ok(None);
    };
    let last_modified = response.last_modified().and_then(parse_timestamp);
    let e_tag = response.e_tag().map(ToString::to_string);
    let version = reported_version(response.version_id());

    Ok(Some(FirstWindow {
        body: response.body,
        size,
        total_size,
        last_modified,
        e_tag,
        version,
    }))
}

/// The complete length from the `Content-Range: bytes <start>-<end>/<length>`
/// header of a response to a request for the first `window` bytes, or `None` if
/// the length is unknown (`*`), the header is malformed, or its span is not
/// exactly the first `min(window, length)` bytes.
fn content_range_total(header: &str, window: u64) -> Option<u64> {
    let (span, total) = header.trim().strip_prefix("bytes ")?.split_once('/')?;
    let total: u64 = total.trim().parse().ok()?;
    let (start, end) = span.split_once('-')?;
    let start: u64 = start.parse().ok()?;
    let end: u64 = end.parse().ok()?;
    (start == 0 && total > 0 && end == window.min(total) - 1).then_some(total)
}

async fn head(
    client: &aws_sdk_s3::Client,
    location: &S3Location,
    version: Option<&str>,
) -> Result<HeadObjectOutput, ReadError> {
    let response = client
        .head_object()
        .bucket(location.bucket_name())
        .key(s3_key_to_str(&location.key()))
        .set_version_id(version.map(ToString::to_string))
        .send()
        .await
        .map_err(|e| {
            version_error(e, version, location.as_str(), |e, location| {
                parse_head_object_error(e, location, version)
            })
        })?;
    check_version(version, response.version_id(), location)?;
    Ok(response)
}

/// S3's version id for an object written while versioning was off or suspended. The next
/// such write to the key replaces that version.
const NULL_VERSION: &str = "null";

/// The version S3 reported, as [`FileInfo::version`] and [`WriteOutcome::version`] carry it.
fn reported_version(version_id: Option<&str>) -> Option<String> {
    version_id
        .filter(|version| *version != NULL_VERSION)
        .map(ToString::to_string)
}

/// Fails unless a response for `requested` is for that version: a store that ignores the
/// version id serves the current object.
fn check_version(
    requested: Option<&str>,
    returned: Option<&str>,
    location: &S3Location,
) -> Result<(), IOError> {
    let Some(requested) = requested else {
        return Ok(());
    };
    // S3 may omit the version id of the "null" version.
    if returned == Some(requested) || (requested == NULL_VERSION && returned.is_none()) {
        return Ok(());
    }
    Err(IOError::new(
        ErrorKind::ConditionNotMatch,
        format!("S3 answered a request for version `{requested}` with version {returned:?}"),
        location.to_string(),
    ))
}

/// The error of a request that names `version`, if it names one. S3 refuses a request for
/// a delete marker's version id with 405 and `x-amz-delete-marker: true`, which means the
/// version holds no object. Any other 405 is a refused method.
fn version_error<E>(
    error: SdkError<E>,
    version: Option<&str>,
    location: &str,
    parse: impl FnOnce(SdkError<E>, &str) -> IOError,
) -> IOError {
    match version {
        Some(version) if is_delete_marker(&error) => IOError::new(
            ErrorKind::NotFound,
            format!("Version `{version}` is a delete marker"),
            location.to_string(),
        ),
        _ => parse(error, location),
    }
}

/// The error of a tag request for `version` that failed with `error`. S3 refuses to tag a
/// delete marker with a 405 that, unlike a `GET` or `HEAD`, does not name it a delete
/// marker, so a refused request has the version's `HEAD` tell a delete marker
/// ([`ErrorKind::NotFound`]) from a store without tagging ([`ErrorKind::Unsupported`]).
async fn tag_error(
    client: &aws_sdk_s3::Client,
    location: &S3Location,
    version: Option<&str>,
    error: IOError,
) -> IOError {
    let Some(version) = version.filter(|_| error.kind() == ErrorKind::Unsupported) else {
        return error;
    };
    match head(client, location, Some(version)).await {
        Err(ReadError::IOError(head_error)) if head_error.kind() == ErrorKind::NotFound => {
            head_error
        }
        _ => error,
    }
}

fn parse_timestamp(timestamp: &aws_smithy_types::DateTime) -> Option<DateTime<Utc>> {
    DateTime::from_timestamp(timestamp.secs(), timestamp.subsec_nanos())
}

/// Run a parallel-chunked download over `[range_start, range_start + range_size)`.
///
/// Each chunk fetch is pinned by `pin`: a file overwritten while the download is
/// in flight returns a `ReadError` when `pin` carries an `ETag`.
async fn parallel_chunked_read(
    client: &aws_sdk_s3::Client,
    s3_location: &S3Location,
    range_start: u64,
    range_size: usize,
    pin: ChunkPin,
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
        s3_location.as_str(),
        chunk_fetcher(client, s3_location, range_start, pin),
    )
    .await
}

/// Fetches the chunks of a parallel download that starts at `range_start`,
/// each pinned by `pin`.
fn chunk_fetcher(
    client: &aws_sdk_s3::Client,
    s3_location: &S3Location,
    range_start: u64,
    pin: ChunkPin,
) -> impl Fn(usize, usize, usize) -> BoxFuture<'static, Result<(usize, Bytes), ReadError>>
+ Send
+ Sync
+ Clone
+ 'static {
    let client = client.clone();
    let location = s3_location.clone();
    move |rel_start, rel_end, chunk_index| {
        let client = client.clone();
        let location = location.clone();
        let pin = pin.clone();
        let abs_start = range_start + rel_start as u64;
        let abs_end = range_start + rel_end as u64 + 1;
        Box::pin(async move {
            let chunk = fetch_range(
                &client,
                &location,
                pin.version.as_deref(),
                abs_start..abs_end,
                pin.e_tag.as_deref(),
            )
            .await
            .map_err(|e| match e {
                ReadError::IOError(io) => ReadError::IOError(io.with_context(format!(
                    "Failed to download chunk {chunk_index} (bytes {abs_start}-{abs_end})"
                ))),
                invalid_location_error @ ReadError::InvalidLocation(_) => invalid_location_error,
            })?;
            Ok((chunk_index, chunk))
        })
    }
}

/// Upload a small object in a single PUT request.
async fn put_object_single(
    client: &aws_sdk_s3::Client,
    location: &S3Location,
    kms_key_arn: Option<&str>,
    bytes: Bytes,
) -> Result<WriteOutcome, WriteError> {
    let mut put = client
        .put_object()
        .bucket(location.bucket_name())
        .key(s3_key_to_str(&location.key()))
        .body(bytes.into());
    if let Some(arn) = kms_key_arn {
        put = put
            .set_server_side_encryption(Some(ServerSideEncryption::AwsKms))
            .set_ssekms_key_id(Some(arn.to_string()));
    }
    let output = put
        .customize()
        .config_override(crate::s3::transfer_config_override())
        .send()
        .await
        .map_err(|e| WriteError::IOError(parse_put_object_error(e, location.as_str())))?;
    Ok(WriteOutcome {
        e_tag: output.e_tag().map(ToString::to_string),
        version: reported_version(output.version_id()),
    })
}

/// Initiate a multipart upload, returning the SDK-issued upload id.
async fn start_multipart(
    client: &aws_sdk_s3::Client,
    location: &S3Location,
    kms_key_arn: Option<&str>,
) -> Result<String, WriteError> {
    let mut create = client
        .create_multipart_upload()
        .bucket(location.bucket_name())
        .key(s3_key_to_str(&location.key()));
    if let Some(arn) = kms_key_arn {
        create = create
            .set_server_side_encryption(Some(ServerSideEncryption::AwsKms))
            .set_ssekms_key_id(Some(arn.to_string()));
    }
    let response = create.send().await.map_err(|e| {
        WriteError::IOError(
            parse_create_multipart_upload_error(e, location.as_str())
                .with_context("Failed to create multipart upload."),
        )
    })?;
    response
        .upload_id()
        .map(ToString::to_string)
        .ok_or_else(|| {
            WriteError::IOError(IOError::new(
                ErrorKind::Unexpected,
                "S3 multipart upload response missing upload_id".to_string(),
                location.to_string(),
            ))
        })
}

/// Upload a single multipart part. Returns the SDK [`CompletedPart`]
/// descriptor expected by `complete_multipart`.
async fn upload_part(
    client: &aws_sdk_s3::Client,
    location: &S3Location,
    upload_id: &str,
    part_number: i32,
    bytes: Bytes,
) -> Result<aws_sdk_s3::types::CompletedPart, WriteError> {
    let chunk_len = bytes.len();
    let response = client
        .upload_part()
        .bucket(location.bucket_name())
        .key(s3_key_to_str(&location.key()))
        .upload_id(upload_id)
        .part_number(part_number)
        .body(bytes.into())
        .customize()
        .config_override(crate::s3::transfer_config_override())
        .send()
        .await
        .map_err(|e| {
            WriteError::IOError(parse_upload_part_error(e, location.as_str()).with_context(
                format!("Failed to upload part {part_number} ({chunk_len} bytes)"),
            ))
        })?;
    let etag = response.e_tag().ok_or_else(|| {
        WriteError::IOError(IOError::new(
            ErrorKind::Unexpected,
            format!("S3 upload part response missing ETag for part {part_number}"),
            location.to_string(),
        ))
    })?;
    Ok(aws_sdk_s3::types::CompletedPart::builder()
        .part_number(part_number)
        .e_tag(etag)
        .build())
}

/// Finalise a multipart upload using the previously uploaded parts.
async fn complete_multipart(
    client: &aws_sdk_s3::Client,
    location: &S3Location,
    upload_id: &str,
    completed_parts: Vec<aws_sdk_s3::types::CompletedPart>,
) -> Result<WriteOutcome, WriteError> {
    let multipart = aws_sdk_s3::types::CompletedMultipartUpload::builder()
        .set_parts(Some(completed_parts))
        .build();
    let output = client
        .complete_multipart_upload()
        .bucket(location.bucket_name())
        .key(s3_key_to_str(&location.key()))
        .upload_id(upload_id)
        .multipart_upload(multipart)
        .customize()
        .config_override(crate::s3::transfer_config_override())
        .send()
        .await
        .map_err(|e| {
            WriteError::IOError(
                parse_complete_multipart_upload_error(e, location.as_str())
                    .with_context("Failed to complete multipart upload."),
            )
        })?;
    Ok(WriteOutcome {
        e_tag: output.e_tag().map(ToString::to_string),
        version: reported_version(output.version_id()),
    })
}

/// Best-effort multipart abort used on the streaming-writer error path. Succeeds for an
/// upload S3 does not know, such as one already aborted or completed.
async fn abort_multipart(
    client: &aws_sdk_s3::Client,
    location: &S3Location,
    upload_id: &str,
) -> Result<(), WriteError> {
    let result = client
        .abort_multipart_upload()
        .bucket(location.bucket_name())
        .key(s3_key_to_str(&location.key()))
        .upload_id(upload_id)
        .send()
        .await;
    match result {
        Ok(_) => Ok(()),
        Err(e)
            if e.as_service_error()
                .is_some_and(AbortMultipartUploadError::is_no_such_upload) =>
        {
            Ok(())
        }
        Err(e) => Err(WriteError::IOError(IOError::new(
            ErrorKind::Unexpected,
            format!(
                "Failed to abort S3 multipart upload. Partial upload may result in storage cost. {e}"
            ),
            location.to_string(),
        ))),
    }
}

/// Best-effort multipart abort that swallows the abort error after logging it.
///
/// Use on cleanup paths where the caller propagates a different (original)
/// error and the abort failure is unactionable: one-shot bulk write, a
/// `complete_multipart` failure, or `Drop`. The `context` field is included in
/// the warn log to disambiguate which abort site triggered the cleanup.
async fn abort_multipart_logged_infallible(
    client: &aws_sdk_s3::Client,
    location: &S3Location,
    upload_id: &str,
    context: &str,
) {
    if let Err(e) = abort_multipart(client, location, upload_id).await {
        tracing::warn!(
            location = %location,
            error = ?e,
            context = %context,
            "Failed to abort S3 multipart upload. Incomplete upload may exist in target location and incur storage cost until bucket lifecycle rules clean it up.",
        );
    }
}

/// Best-effort multipart abort for `Drop`, which cannot await: the abort runs on a
/// spawned task bounded by `DROP_CANCEL_DURATION`, and not at all outside a runtime.
fn abort_multipart_from_drop(
    client: &aws_sdk_s3::Client,
    location: &S3Location,
    upload_id: String,
    context: &'static str,
) {
    // `Handle::current()` panics outside a tokio runtime (runtime already shut
    // down) or when racing with shutdown.
    let Ok(handle) = tokio::runtime::Handle::try_current() else {
        tracing::warn!(
            location = %location,
            context = %context,
            "Dropped outside runtime, cannot abort S3 multipart upload. Incomplete file may exist in target location."
        );
        return;
    };

    // The bound keeps a stuck abort from holding the task, for example on a runtime
    // that shuts down. A timed out abort is logged, so the open upload is observable.
    let client = client.clone();
    let location = location.clone();
    handle.spawn(async move {
        if tokio::time::timeout(
            DROP_CANCEL_DURATION,
            abort_multipart_logged_infallible(&client, &location, &upload_id, context),
        )
        .await
        .is_err()
        {
            tracing::warn!(
                location = %location,
                context = %context,
                timeout = ?DROP_CANCEL_DURATION,
                "Best-effort abort of S3 multipart upload timed out. Incomplete upload may exist until S3 lifecycle GC.",
            );
        }
    });
}

/// A started multipart upload that is aborted, best effort, when dropped before
/// [`Self::disarm`].
struct UploadGuard {
    client: aws_sdk_s3::Client,
    location: S3Location,
    upload_id: String,
    armed: bool,
}

impl UploadGuard {
    /// Starts a multipart upload on its own task. If this future is dropped while the
    /// upload starts, the task drops the guard once the upload exists, which aborts it.
    async fn start(
        client: &aws_sdk_s3::Client,
        location: &S3Location,
        kms_key_arn: Option<&str>,
    ) -> Result<Self, WriteError> {
        let start = {
            let client = client.clone();
            let location = location.clone();
            let kms_key_arn = kms_key_arn.map(ToString::to_string);
            async move {
                let upload_id = start_multipart(&client, &location, kms_key_arn.as_deref()).await?;
                Ok(Self {
                    client,
                    location,
                    upload_id,
                    armed: true,
                })
            }
        };
        tokio::spawn(start.in_current_span())
            .await
            .unwrap_or_else(|join_error| {
                Err(WriteError::IOError(IOError::new(
                    ErrorKind::Unexpected,
                    format!("Task starting the multipart upload failed: {join_error}"),
                    location.to_string(),
                )))
            })
    }

    fn upload_id(&self) -> &str {
        &self.upload_id
    }

    /// Hands over the upload id; the guard then drops without aborting.
    fn disarm(mut self) -> String {
        self.armed = false;
        std::mem::take(&mut self.upload_id)
    }
}

impl Drop for UploadGuard {
    fn drop(&mut self) {
        if self.armed {
            abort_multipart_from_drop(
                &self.client,
                &self.location,
                std::mem::take(&mut self.upload_id),
                "upload dropped before it completed",
            );
        }
    }
}

/// Streaming writer for S3.
///
/// Buffers bytes locally; falls back to `PutObject` for files that fit in
/// `MAX_BYTES_PER_REQUEST`, and switches to a multipart upload as soon as
/// more than that has been written. Each part flush uses
/// `DEFAULT_BYTES_PER_REQUEST` (≥ S3's 5 `MiB` minimum, except the final
/// part which has no minimum).
///
/// Zero-copy invariant: incoming `Bytes` are appended into a local
/// `BytesMut` (one copy, unavoidable to span multiple `write` calls);
/// each part is then handed off to `upload_part` zero-copy via
/// `BytesMut::split_to(N).freeze()`.
pub(crate) struct S3FileWrite {
    client: aws_sdk_s3::Client,
    location: S3Location,
    kms_key_arn: Option<String>,
    state: S3WriterState,
}

impl std::fmt::Debug for S3FileWrite {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("S3FileWrite")
            .field("location", &self.location)
            .field("state", &self.state)
            .finish_non_exhaustive()
    }
}

enum S3WriterState {
    Buffering(bytes::BytesMut),
    Multipart {
        upload_id: String,
        next_part_number: i32,
        completed_parts: Vec<aws_sdk_s3::types::CompletedPart>,
        buffer: bytes::BytesMut,
    },
    /// A part upload or the completion is in flight. A `write` or `close` dropped
    /// meanwhile leaves the writer here: later calls fail, and dropping the writer
    /// aborts the upload.
    InFlight {
        upload_id: String,
    },
    Closed,
    Aborted,
    AbortFailed,
}

impl std::fmt::Debug for S3WriterState {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            Self::Buffering(buffer) => f
                .debug_tuple("Buffering")
                .field(&format_args!("{} bytes", buffer.len()))
                .finish(),
            Self::Multipart {
                next_part_number,
                completed_parts,
                buffer,
                ..
            } => f
                .debug_struct("Multipart")
                .field("next_part_number", next_part_number)
                .field("completed_parts", &completed_parts.len())
                .field("buffered_bytes", &buffer.len())
                .finish_non_exhaustive(),
            Self::InFlight { .. } => f.write_str("InFlight"),
            Self::Closed => f.write_str("Closed"),
            Self::Aborted => f.write_str("Aborted"),
            Self::AbortFailed => f.write_str("AbortFailed"),
        }
    }
}

#[async_trait::async_trait]
impl LakekeeperFileWrite for S3FileWrite {
    async fn write(&mut self, bytes_in: Bytes) -> Result<(), WriteError> {
        match &mut self.state {
            S3WriterState::Closed => {
                return Err(WriteError::IOError(IOError::new(
                    ErrorKind::ConditionNotMatch,
                    "Cannot write to closed writer",
                    self.location.to_string(),
                )));
            }
            S3WriterState::InFlight { .. } => return Err(cancelled_call_error(&self.location)),
            S3WriterState::Aborted => {
                return Err(WriteError::IOError(IOError::new(
                    ErrorKind::ConditionNotMatch,
                    "Cannot write to aborted writer",
                    self.location.to_string(),
                )));
            }
            S3WriterState::AbortFailed => {
                return Err(WriteError::IOError(IOError::new(
                    ErrorKind::ConditionNotMatch,
                    "Cannot write to writer that failed to abort",
                    self.location.to_string(),
                )));
            }
            S3WriterState::Buffering(buffer) => {
                buffer.extend_from_slice(&bytes_in);
                if buffer.len() < MAX_BYTES_PER_REQUEST {
                    return Ok(());
                }
                // Once started, the state holds the upload, which `Drop` aborts.
                let upload_id =
                    UploadGuard::start(&self.client, &self.location, self.kms_key_arn.as_deref())
                        .await?
                        .disarm();
                let rest = std::mem::take(buffer);
                self.state = S3WriterState::Multipart {
                    upload_id,
                    next_part_number: 1,
                    completed_parts: Vec::new(),
                    buffer: rest,
                };
                self.flush_multipart_buffer().await?;
            }
            S3WriterState::Multipart { buffer, .. } => {
                buffer.extend_from_slice(&bytes_in);
                self.flush_multipart_buffer().await?;
            }
        }
        Ok(())
    }

    /// Closes the streaming write to S3.
    ///
    /// If an error occurred during closing, subsequent calls will only
    /// return generic error. Callers need to inspect `write` errors
    /// or first `close` error, if required.
    async fn close(&mut self) -> Result<WriteOutcome, WriteError> {
        let state = std::mem::replace(&mut self.state, S3WriterState::Closed);
        match state {
            S3WriterState::Closed | S3WriterState::Aborted | S3WriterState::AbortFailed => {
                Err(WriteError::IOError(IOError::new(
                    ErrorKind::ConditionNotMatch,
                    "Writer already closed or aborted",
                    self.location.to_string(),
                )))
            }
            in_flight @ S3WriterState::InFlight { .. } => {
                // Keeps the upload for `Drop`.
                self.state = in_flight;
                Err(cancelled_call_error(&self.location))
            }
            S3WriterState::Buffering(buffer) => {
                put_object_single(
                    &self.client,
                    &self.location,
                    self.kms_key_arn.as_deref(),
                    buffer.freeze(),
                )
                .await
            }
            S3WriterState::Multipart {
                upload_id,
                next_part_number,
                mut completed_parts,
                buffer,
            } => {
                self.state = S3WriterState::InFlight {
                    upload_id: upload_id.clone(),
                };
                if !buffer.is_empty() {
                    let part = match upload_part(
                        &self.client,
                        &self.location,
                        &upload_id,
                        next_part_number,
                        buffer.freeze(),
                    )
                    .await
                    {
                        Ok(part) => part,
                        Err(upload_error) => {
                            // Always surface the original upload error. The
                            // abort attempt is best-effort; its failure is
                            // logged and reflected in `state` for `Drop`,
                            // but never masks `upload_error`.
                            match abort_multipart(&self.client, &self.location, &upload_id).await {
                                Ok(()) => self.state = S3WriterState::Aborted,
                                Err(abort_error) => {
                                    self.state = S3WriterState::AbortFailed;
                                    tracing::warn!(
                                        location = %self.location,
                                        error = ?abort_error,
                                        "Failed to abort S3 multipart upload after tail upload error during close; \
                                         incomplete upload may exist until S3-side expiry. \
                                         Original upload error is being returned.",
                                    );
                                }
                            }
                            return Err(upload_error);
                        }
                    };
                    // Note: no need to increase next_part_number here,
                    // because state is dropped after `close` finishes
                    // and we can no longer reach the `Multipart` state.
                    // We still need to record `completed_parts` to finish
                    // the the multipart upload.
                    completed_parts.push(part);
                }
                let completed =
                    complete_multipart(&self.client, &self.location, &upload_id, completed_parts)
                        .await;
                if completed.is_err() {
                    abort_multipart_logged_infallible(
                        &self.client,
                        &self.location,
                        &upload_id,
                        "complete_multipart failed during close",
                    )
                    .await;
                }
                self.state = S3WriterState::Closed;
                completed
            }
        }
    }
}

impl S3FileWrite {
    /// Flush every full `DEFAULT_BYTES_PER_REQUEST`-sized part the multipart
    /// buffer can produce. Any tail smaller than the part size remains
    /// buffered and is flushed by `close` as the final (size-unconstrained)
    /// part. The caller is responsible for appending new bytes to the
    /// buffer before invoking this method.
    async fn flush_multipart_buffer(&mut self) -> Result<(), WriteError> {
        let state = std::mem::replace(&mut self.state, S3WriterState::Closed);
        let S3WriterState::Multipart {
            upload_id,
            mut next_part_number,
            mut completed_parts,
            mut buffer,
        } = state
        else {
            self.state = state;
            return Ok(());
        };
        // A part leaves the buffer before it uploads. If this future is dropped
        // meanwhile, the writer stays `InFlight`, so no later call completes the
        // upload without that part.
        self.state = S3WriterState::InFlight {
            upload_id: upload_id.clone(),
        };

        while buffer.len() >= DEFAULT_BYTES_PER_REQUEST {
            let part_bytes = buffer.split_to(DEFAULT_BYTES_PER_REQUEST).freeze();
            match upload_part(
                &self.client,
                &self.location,
                &upload_id,
                next_part_number,
                part_bytes,
            )
            .await
            {
                Ok(part) => {
                    completed_parts.push(part);
                    next_part_number += 1;
                }
                Err(upload_error) => {
                    // Always surface the original upload error. The abort
                    // attempt is best-effort; its failure is logged and
                    // reflected in `state` for `Drop`, but never masks
                    // `upload_error`.
                    match abort_multipart(&self.client, &self.location, &upload_id).await {
                        Ok(()) => self.state = S3WriterState::Aborted,
                        Err(abort_error) => {
                            self.state = S3WriterState::AbortFailed;
                            tracing::warn!(
                                location = %self.location,
                                error = ?abort_error,
                                "Failed to abort S3 multipart upload after part upload error; \
                                 incomplete upload may exist until S3-side expiry. \
                                 Original upload error is being returned.",
                            );
                        }
                    }
                    return Err(upload_error);
                }
            }
        }
        self.state = S3WriterState::Multipart {
            upload_id,
            next_part_number,
            completed_parts,
            buffer,
        };
        Ok(())
    }
}

/// The error of a call to a writer whose earlier `write` or `close` was dropped while
/// a request was in flight.
fn cancelled_call_error(location: &S3Location) -> WriteError {
    WriteError::IOError(IOError::new(
        ErrorKind::ConditionNotMatch,
        "Cannot use a writer whose earlier write or close was cancelled",
        location.to_string(),
    ))
}

impl Drop for S3FileWrite {
    fn drop(&mut self) {
        let state = std::mem::replace(&mut self.state, S3WriterState::Aborted);
        let (S3WriterState::Multipart { upload_id, .. } | S3WriterState::InFlight { upload_id }) =
            state
        else {
            // Buffering: nothing on S3 yet.
            // Closed / Aborted / AbortFailed: terminal states, no action.
            return;
        };
        abort_multipart_from_drop(
            &self.client,
            &self.location,
            upload_id,
            "writer dropped without closing",
        );
    }
}

/// Groups paths by S3 bucket and ensures uniqueness of keys per bucket.
/// Returns a map from bucket name to a map of S3 key to original path.
///
/// Output is a `HashMap` where:
/// - Key: Bucket name
/// - Value: A `HashMap` of S3 keys to their original paths
fn group_paths_by_bucket(
    paths: impl IntoIterator<Item = impl AsRef<str>>,
) -> Result<HashMap<String, HashMap<String, String>>, InvalidLocationError> {
    let mut s3_locations: HashMap<String, HashMap<String, String>> = HashMap::new();

    for p in paths {
        let path = p.as_ref();
        let s3_location = S3Location::try_from_str(path, true)?;
        let bucket = s3_location.bucket_name().to_string();
        let key = s3_key_to_str(&s3_location.key());
        s3_locations
            .entry(bucket)
            .or_default()
            .insert(key, path.to_string());
    }

    Ok(s3_locations)
}

/// Keys of one bucket, each with the path it was given as, deleted with one `DeleteObjects`
/// request.
struct DeleteChunk {
    bucket: Arc<str>,
    limit: DeleteLimit,
    keys: Vec<(String, String)>,
}

/// Deletes the keys of `chunk` while holding a permit of the bucket's [`DeleteLimit`].
async fn delete_chunk(
    client: aws_sdk_s3::Client,
    chunk: DeleteChunk,
) -> Result<(), DeleteBatchError> {
    let DeleteChunk {
        bucket,
        limit,
        keys,
    } = chunk;
    let output = limit
        .run(async {
            let objects = keys
                .iter()
                .map(|(key, _)| {
                    ObjectIdentifier::builder().key(key).build().map_err(|e| {
                        InvalidLocationError::new(
                            key.clone(),
                            format!("Could not build S3 ObjectIdentifier: {e}"),
                        )
                    })
                })
                .collect::<Result<Vec<_>, _>>()?;
            let delete = aws_sdk_s3::types::Delete::builder()
                .set_objects(Some(objects))
                .build()
                .map_err(|e| {
                    InvalidLocationError::new(
                        format!("s3://{bucket}"),
                        format!("Could not build S3 Delete: {e}"),
                    )
                })?;
            client
                .delete_objects()
                .bucket(bucket.as_ref())
                .delete(delete)
                .send()
                .await
                .map_err(|e| {
                    DeleteBatchError::from(parse_batch_delete_error(e).with_context(format!(
                        "Failed to delete {} keys of bucket {bucket}",
                        keys.len()
                    )))
                })
        })
        .await?;

    // Some S3-compatible stores report a key that does not exist; it counts as deleted.
    let mut errors = output
        .errors()
        .iter()
        .filter(|error| error.code() != Some("NoSuchKey"));
    let Some(error) = errors.next() else {
        return Ok(());
    };
    let failed = 1 + errors.count();
    let key = error.key().unwrap_or_default();
    let path = keys
        .iter()
        .find(|(sent, _)| sent == key)
        .map_or_else(|| format!("s3://{bucket}/{key}"), |(_, path)| path.clone());
    Err(parse_aws_sdk_error(error, &path)
        .with_context(format!(
            "{failed} of {} keys of bucket {bucket} were not deleted",
            keys.len()
        ))
        .into())
}

fn s3_key_to_str(key: &[&str]) -> String {
    if key.is_empty() {
        return String::new();
    }
    key.join("/")
}

#[cfg(test)]
mod tests {
    use std::sync::{
        Arc,
        atomic::{AtomicUsize, Ordering},
    };

    use super::*;
    use crate::{MAX_OBJECT_TAGS, error::read_error_kind};

    #[test]
    fn test_s3_key_to_str() {
        // Keys should not start with a slash!
        assert_eq!(s3_key_to_str(&[]), "");
        assert_eq!(s3_key_to_str(&["a"]), "a");
        assert_eq!(s3_key_to_str(&["a", "b"]), "a/b");
        assert_eq!(s3_key_to_str(&["a", ""]), "a/");
    }

    /// Storage whose endpoint answers every request with `status` and `body`.
    async fn storage_answering(status: &'static str, body: &'static str) -> S3Storage {
        storage_answering_with(status, "", body).await
    }

    /// Storage whose endpoint answers every request with `status`, the extra `headers`
    /// (each ending in `\r\n`) and `body`.
    async fn storage_answering_with(
        status: &'static str,
        headers: &'static str,
        body: &'static str,
    ) -> S3Storage {
        storage_sending(format!(
            "HTTP/1.1 {status}\r\nContent-Type: application/xml\r\n{headers}Content-Length: {}\r\nConnection: close\r\n\r\n{body}",
            body.len()
        ))
        .await
    }

    /// Storage whose endpoint answers every request with the raw HTTP `response`, then
    /// closes the connection.
    async fn storage_sending(response: String) -> S3Storage {
        use tokio::io::{AsyncReadExt as _, AsyncWriteExt as _};

        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();
        tokio::spawn(async move {
            while let Ok((mut socket, _)) = listener.accept().await {
                let mut request = [0; 4096];
                let _ = socket.read(&mut request).await;
                let _ = socket.write_all(response.as_bytes()).await;
            }
        });
        let config = aws_sdk_s3::Config::builder()
            .behavior_version(aws_sdk_s3::config::BehaviorVersion::latest())
            .region(aws_sdk_s3::config::Region::new("eu01"))
            .endpoint_url(format!("http://{addr}"))
            .force_path_style(true)
            .credentials_provider(aws_sdk_s3::config::Credentials::new(
                "access", "secret", None, None, "test",
            ))
            .retry_config(aws_sdk_s3::config::retry::RetryConfig::disabled())
            .build();
        S3Storage::new(aws_sdk_s3::Client::from_conf(config), None)
    }

    const EMPTY_DELETE_RESULT: &str = r#"<?xml version="1.0" encoding="UTF-8"?><DeleteResult xmlns="http://s3.amazonaws.com/doc/2006-03-01/"></DeleteResult>"#;

    fn delete_result_with_error(key: &str, code: &str) -> String {
        format!(
            r#"<?xml version="1.0" encoding="UTF-8"?><DeleteResult xmlns="http://s3.amazonaws.com/doc/2006-03-01/"><Error><Key>{key}</Key><Code>{code}</Code><Message>{code}</Message></Error></DeleteResult>"#
        )
    }

    fn xml(body: String) -> impl axum::response::IntoResponse {
        ([("content-type", "application/xml")], body)
    }

    /// Serves `app` on a local endpoint and returns its URL.
    async fn serve(app: axum::Router) -> String {
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let endpoint = format!("http://{}", listener.local_addr().unwrap());
        tokio::spawn(async move { axum::serve(listener, app).await.unwrap() });
        endpoint
    }

    /// Storage of the S3 service at `endpoint`, built the way a warehouse builds it.
    async fn storage_at(endpoint: &str) -> S3Storage {
        let credential = crate::s3::S3Auth::AccessKey(
            crate::s3::S3AccessKeyAuth::builder()
                .aws_access_key_id("access".to_string())
                .aws_secret_access_key("secret".to_string())
                .build(),
        );
        crate::s3::S3Settings::builder()
            .endpoint(Some(endpoint.parse().unwrap()))
            .region("local".to_string())
            .path_style_access(Some(true))
            .build()
            .get_storage_client(Some(&credential))
            .await
    }

    fn paths(bucket: &str, count: usize) -> Vec<String> {
        (0..count)
            .map(|i| format!("s3://{bucket}/key-{i}"))
            .collect()
    }

    #[tokio::test]
    async fn a_key_reported_missing_counts_as_deleted() {
        let app = axum::Router::new()
            .fallback(|| async { xml(delete_result_with_error("missing", "NoSuchKey")) });
        let storage = storage_at(&serve(app).await).await;
        storage
            .delete_batch(&["s3://bucket-a/missing".to_string()])
            .await
            .unwrap();
    }

    #[tokio::test]
    async fn a_key_error_names_the_path_in_its_bucket() {
        // The same key in two buckets; only the second bucket refuses it.
        let app = axum::Router::new().fallback(|uri: axum::http::Uri| async move {
            if uri.path().starts_with("/bucket-b") {
                xml(delete_result_with_error("same/key", "AccessDenied"))
            } else {
                xml(EMPTY_DELETE_RESULT.to_string())
            }
        });
        let storage = storage_at(&serve(app).await).await;
        let error = storage
            .delete_batch(&[
                "s3a://bucket-a/same/key".to_string(),
                "s3://bucket-b/same/key".to_string(),
            ])
            .await
            .unwrap_err();
        let DeleteBatchError::IOError(error) = error else {
            panic!("expected an IO error, got {error:?}");
        };
        assert_eq!(error.kind(), ErrorKind::PermissionDenied);
        assert_eq!(error.location(), Some("s3://bucket-b/same/key"));
    }

    #[tokio::test]
    async fn a_bucket_whose_limit_is_taken_does_not_hold_up_the_other_buckets() {
        let free_requests = Arc::new(AtomicUsize::new(0));
        let app = axum::Router::new().fallback({
            let free_requests = free_requests.clone();
            move |uri: axum::http::Uri| {
                let free_requests = free_requests.clone();
                async move {
                    if uri.path().starts_with("/free") {
                        free_requests.fetch_add(1, Ordering::SeqCst);
                    }
                    xml(EMPTY_DELETE_RESULT.to_string())
                }
            }
        });
        let storage = storage_at(&serve(app).await).await;
        // Each held bucket has as many chunks as one bucket may send at once. The buckets of a
        // batch come in any order, so several held buckets make it likely that one comes first.
        let mut held = Vec::new();
        let mut batch = paths("free", 1);
        for bucket in ["held-a", "held-b", "held-c"] {
            let limit = DeleteLimit::of(&DeleteEndpoint::S3 {
                scope: &storage.service_scope,
                bucket,
            });
            held.push(limit.hold_all().await);
            batch.extend(paths(bucket, S3_DELETE_REQUESTS * MAX_DELETE_BATCH_SIZE));
        }

        let delete = tokio::spawn(async move { storage.delete_batch(&batch).await });
        tokio::time::timeout(Duration::from_secs(5), async {
            while free_requests.load(Ordering::SeqCst) == 0 {
                tokio::time::sleep(Duration::from_millis(10)).await;
            }
        })
        .await
        .expect("the free bucket waited for the limits of the held buckets");
        delete.abort();
    }

    /// Endpoint that holds every request until its gate has permits, and counts requests.
    struct GatedEndpoint {
        url: String,
        gate: Arc<tokio::sync::Semaphore>,
        in_flight: Arc<AtomicUsize>,
        max_in_flight: Arc<AtomicUsize>,
        requests: Arc<AtomicUsize>,
    }

    impl GatedEndpoint {
        async fn start() -> Self {
            let gate = Arc::new(tokio::sync::Semaphore::new(0));
            let in_flight = Arc::new(AtomicUsize::new(0));
            let max_in_flight = Arc::new(AtomicUsize::new(0));
            let requests = Arc::new(AtomicUsize::new(0));
            let app = axum::Router::new().fallback({
                let (gate, in_flight, max_in_flight, requests) = (
                    gate.clone(),
                    in_flight.clone(),
                    max_in_flight.clone(),
                    requests.clone(),
                );
                move || {
                    let (gate, in_flight, max_in_flight, requests) = (
                        gate.clone(),
                        in_flight.clone(),
                        max_in_flight.clone(),
                        requests.clone(),
                    );
                    async move {
                        let now = in_flight.fetch_add(1, Ordering::SeqCst) + 1;
                        max_in_flight.fetch_max(now, Ordering::SeqCst);
                        let _pass = gate.acquire().await.unwrap();
                        in_flight.fetch_sub(1, Ordering::SeqCst);
                        requests.fetch_add(1, Ordering::SeqCst);
                        xml(EMPTY_DELETE_RESULT.to_string())
                    }
                }
            });
            Self {
                url: serve(app).await,
                gate,
                in_flight,
                max_in_flight,
                requests,
            }
        }

        /// Waits until `expected` requests are held, checks that no more arrive, then lets
        /// every request through.
        async fn hold_then_release(&self, expected: usize) {
            tokio::time::timeout(Duration::from_secs(10), async {
                while self.in_flight.load(Ordering::SeqCst) < expected {
                    tokio::time::sleep(Duration::from_millis(10)).await;
                }
            })
            .await
            .expect("requests reach the endpoint");
            tokio::time::sleep(Duration::from_millis(200)).await;
            assert_eq!(self.in_flight.load(Ordering::SeqCst), expected);
            self.gate.add_permits(1000);
        }
    }

    #[tokio::test]
    async fn batch_deletes_of_one_bucket_share_the_delete_limit() {
        let endpoint = GatedEndpoint::start().await;
        let first = storage_at(&endpoint.url).await;
        let second = storage_at(&endpoint.url).await;
        let paths = paths("shared", 6 * MAX_DELETE_BATCH_SIZE);
        let deletes = async {
            let (a, b) = tokio::join!(first.delete_batch(&paths), second.delete_batch(&paths));
            a.unwrap();
            b.unwrap();
        };
        tokio::join!(deletes, endpoint.hold_then_release(4));
        assert_eq!(endpoint.requests.load(Ordering::SeqCst), 12);
        assert_eq!(endpoint.max_in_flight.load(Ordering::SeqCst), 4);
    }

    #[tokio::test]
    async fn batch_deletes_of_different_buckets_have_separate_delete_limits() {
        let endpoint = GatedEndpoint::start().await;
        let storage = storage_at(&endpoint.url).await;
        let one = paths("one", 6 * MAX_DELETE_BATCH_SIZE);
        let two = paths("two", 6 * MAX_DELETE_BATCH_SIZE);
        let deletes = async {
            let (a, b) = tokio::join!(storage.delete_batch(&one), storage.delete_batch(&two));
            a.unwrap();
            b.unwrap();
        };
        tokio::join!(deletes, endpoint.hold_then_release(8));
        assert_eq!(endpoint.requests.load(Ordering::SeqCst), 12);
        assert_eq!(endpoint.max_in_flight.load(Ordering::SeqCst), 8);
    }

    #[tokio::test]
    async fn s3_services_have_separate_retry_partitions() {
        let first = storage_at("http://127.0.0.1:1").await;
        let second = storage_at("http://127.0.0.1:2").await;
        let partition = |storage: &S3Storage| {
            storage
                .client()
                .config()
                .retry_partition()
                .map(ToString::to_string)
        };
        assert_eq!(
            partition(&first).as_deref(),
            Some("lakekeeper-s3-http://127.0.0.1:1")
        );
        assert_eq!(
            partition(&second).as_deref(),
            Some("lakekeeper-s3-http://127.0.0.1:2")
        );
    }

    const ASSUME_ROLE_RESPONSE: &str = r#"<AssumeRoleResponse xmlns="https://sts.amazonaws.com/doc/2011-06-15/"><AssumeRoleResult><Credentials><AccessKeyId>test-access-key</AccessKeyId><SecretAccessKey>test-secret-key</SecretAccessKey><SessionToken>test-session-token</SessionToken><Expiration>2099-01-01T00:00:00Z</Expiration></Credentials><AssumedRoleUser><Arn>arn:aws:sts::000000000000:assumed-role/test-role/test-session</Arn><AssumedRoleId>TESTROLEID:test-session</AssumedRoleId></AssumedRoleUser></AssumeRoleResult></AssumeRoleResponse>"#;

    /// Settings and a credential that assume a role through a local STS endpoint answering after
    /// `sts_delay`, and the number of STS requests.
    async fn settings_assuming_role(
        sts_delay: Duration,
    ) -> (crate::s3::S3Settings, crate::s3::S3Auth, Arc<AtomicUsize>) {
        let sts_requests = Arc::new(AtomicUsize::new(0));
        let sts = serve(axum::Router::new().fallback({
            let sts_requests = sts_requests.clone();
            move || {
                sts_requests.fetch_add(1, Ordering::SeqCst);
                async move {
                    tokio::time::sleep(sts_delay).await;
                    xml(ASSUME_ROLE_RESPONSE.to_string())
                }
            }
        }))
        .await;
        let s3 =
            serve(axum::Router::new().fallback(|| async { axum::http::StatusCode::NO_CONTENT }))
                .await;
        let credential = crate::s3::S3Auth::AccessKey(
            crate::s3::S3AccessKeyAuth::builder()
                .aws_access_key_id("access".to_string())
                .aws_secret_access_key("secret".to_string())
                .build(),
        );
        let settings = crate::s3::S3Settings::builder()
            .endpoint(Some(s3.parse().unwrap()))
            .sts_endpoint(Some(sts.parse().unwrap()))
            .assume_role_arn(Some("arn:aws:iam::000000000000:role/test-role".to_string()))
            .region("local".to_string())
            .path_style_access(Some(true))
            .build();
        (settings, credential, sts_requests)
    }

    /// Storage that assumes a role through a local STS endpoint answering after `sts_delay`,
    /// and the number of STS requests.
    async fn storage_assuming_role(sts_delay: Duration) -> (S3Storage, Arc<AtomicUsize>) {
        let (settings, credential, sts_requests) = settings_assuming_role(sts_delay).await;
        let storage = settings.get_storage_client(Some(&credential)).await;
        (storage, sts_requests)
    }

    #[tokio::test]
    async fn one_storage_reuses_assumed_role_credentials() {
        let (storage, sts_requests) = storage_assuming_role(Duration::ZERO).await;
        storage.delete("s3://bucket/first").await.unwrap();
        storage.delete("s3://bucket/second").await.unwrap();
        assert_eq!(sts_requests.load(Ordering::SeqCst), 1);
    }

    #[tokio::test]
    async fn storages_with_equal_settings_share_assumed_role_credentials() {
        let (settings, credential, sts_requests) = settings_assuming_role(Duration::ZERO).await;
        for _ in 0..3 {
            let storage = settings.get_storage_client(Some(&credential)).await;
            storage.delete("s3://bucket/key").await.unwrap();
        }
        assert_eq!(sts_requests.load(Ordering::SeqCst), 1);
    }

    #[tokio::test]
    async fn a_slow_role_assumption_still_succeeds() {
        // Longer than the SDK's default limit of 5 seconds for loading credentials.
        let (storage, sts_requests) = storage_assuming_role(Duration::from_secs(6)).await;
        storage.delete("s3://bucket/key").await.unwrap();
        assert_eq!(sts_requests.load(Ordering::SeqCst), 1);
    }

    // A paused clock cannot test the timeout itself: it jumps past the connect timeout
    // while the local connection is still being set up.
    #[tokio::test]
    async fn every_request_attempt_has_a_time_limit() {
        let storage = storage_at("http://127.0.0.1:1").await;
        let timeouts = storage.client().config().timeout_config().cloned();
        assert_eq!(
            timeouts.and_then(|t| t.operation_attempt_timeout()),
            Some(Duration::from_mins(2))
        );
    }

    #[test]
    fn uploads_keep_the_connect_timeout_and_connector_pool() {
        let transfer = &*crate::s3::TRANSFER_TIMEOUT_CONFIG;
        let default = &*crate::s3::TIMEOUT_CONFIG;
        assert_eq!(transfer.connect_timeout(), default.connect_timeout());
        assert_eq!(transfer.read_timeout(), default.read_timeout());
        assert_eq!(
            transfer.operation_attempt_timeout(),
            Some(Duration::from_mins(15))
        );
    }

    #[test]
    fn version_page_interleaves_markers_by_key_and_recency() {
        use aws_sdk_s3::{
            operation::list_object_versions::ListObjectVersionsOutput,
            types::{DeleteMarkerEntry, ObjectVersion as S3ObjectVersion},
        };
        let at = aws_smithy_types::DateTime::from_secs;
        let version = |key: &str, id: &str, latest: bool, secs: i64| {
            S3ObjectVersion::builder()
                .key(key)
                .version_id(id)
                .is_latest(latest)
                .last_modified(at(secs))
                .e_tag(format!("\"{id}\""))
                .size(3)
                .build()
        };
        let output = ListObjectVersionsOutput::builder()
            .versions(version("p/a", "a2", false, 20))
            .versions(version("p/a", "a1", false, 10))
            .versions(version("p/b", "b1", true, 5))
            .delete_markers(
                DeleteMarkerEntry::builder()
                    .key("p/a")
                    .version_id("m1")
                    .is_latest(true)
                    .last_modified(at(30))
                    .build(),
            )
            .build();
        let base = Location::from_str("s3://bucket/p/").unwrap();

        let entries = parse_version_page(&output, &base, "bucket").unwrap();
        let summary: Vec<(&str, &str, bool, bool)> = entries
            .iter()
            .map(|entry| {
                (
                    entry.location().as_str(),
                    entry.version(),
                    entry.is_latest(),
                    matches!(entry, ObjectVersionEntry::DeleteMarker(_)),
                )
            })
            .collect();
        assert_eq!(
            summary,
            vec![
                ("s3://bucket/p/a", "m1", true, true),
                ("s3://bucket/p/a", "a2", false, false),
                ("s3://bucket/p/a", "a1", false, false),
                ("s3://bucket/p/b", "b1", true, false),
            ]
        );
        let ObjectVersionEntry::Version(a2) = &entries[1] else {
            panic!("expected a version, got {:?}", entries[1]);
        };
        assert_eq!(a2.e_tag.as_deref(), Some("\"a2\""));
        assert_eq!(a2.size, Some(3));
    }

    #[test]
    fn version_page_keeps_the_order_s3_lists_versions_in() {
        use aws_sdk_s3::{
            operation::list_object_versions::ListObjectVersionsOutput,
            types::{DeleteMarkerEntry, ObjectVersion as S3ObjectVersion},
        };
        let at = aws_smithy_types::DateTime::from_secs;
        let version = |id: &str, secs: i64| {
            S3ObjectVersion::builder()
                .key("p/a")
                .version_id(id)
                .is_latest(false)
                .last_modified(at(secs))
                .build()
        };
        // `late` is a multipart upload that started before `early` and completed after it,
        // so S3 lists it first although its `LastModified` is older.
        let output = ListObjectVersionsOutput::builder()
            .versions(version("late", 10))
            .versions(version("early", 20))
            .delete_markers(
                DeleteMarkerEntry::builder()
                    .key("p/a")
                    .version_id("marker")
                    .is_latest(true)
                    .last_modified(at(30))
                    .build(),
            )
            .delete_markers(
                DeleteMarkerEntry::builder()
                    .key("p/a")
                    .version_id("old-marker")
                    .is_latest(false)
                    .last_modified(at(5))
                    .build(),
            )
            .build();
        let base = Location::from_str("s3://bucket/p/").unwrap();

        let entries = parse_version_page(&output, &base, "bucket").unwrap();
        let versions: Vec<&str> = entries.iter().map(ObjectVersionEntry::version).collect();
        assert_eq!(versions, vec!["marker", "late", "early", "old-marker"]);
    }

    #[test]
    fn version_page_without_version_id_is_an_error() {
        let output =
            aws_sdk_s3::operation::list_object_versions::ListObjectVersionsOutput::builder()
                .versions(
                    aws_sdk_s3::types::ObjectVersion::builder()
                        .key("p/a")
                        .build(),
                )
                .build();
        let base = Location::from_str("s3://bucket/p/").unwrap();
        let error = parse_version_page(&output, &base, "bucket").unwrap_err();
        assert_eq!(error.kind(), ErrorKind::ConditionNotMatch);
    }

    #[test]
    fn version_markers_advance_or_fail_the_listing() {
        use aws_sdk_s3::operation::list_object_versions::ListObjectVersionsOutput;
        let base = Location::from_str("s3://bucket/p/").unwrap();
        let start = (None, None);

        let last_page = ListObjectVersionsOutput::builder()
            .is_truncated(false)
            .build();
        assert_eq!(
            next_version_markers(&last_page, &start, &base).unwrap(),
            (None, None, true)
        );

        let next = ListObjectVersionsOutput::builder()
            .is_truncated(true)
            .next_key_marker("p/a")
            .next_version_id_marker("v1")
            .build();
        assert_eq!(
            next_version_markers(&next, &start, &base).unwrap(),
            (Some("p/a".to_string()), Some("v1".to_string()), false)
        );

        // No key marker would restart the listing, no version id marker would skip the
        // rest of the key, and the same markers would repeat the page. An empty marker
        // element counts as missing.
        let without_key_marker = ListObjectVersionsOutput::builder()
            .is_truncated(true)
            .next_version_id_marker("v1")
            .build();
        let without_version_marker = ListObjectVersionsOutput::builder()
            .is_truncated(true)
            .next_key_marker("p/a")
            .next_version_id_marker("")
            .build();
        let repeated = ListObjectVersionsOutput::builder()
            .is_truncated(true)
            .next_key_marker("p/a")
            .next_version_id_marker("v1")
            .build();
        let current = (Some("p/a".to_string()), Some("v1".to_string()));
        for (response, markers) in [
            (&without_key_marker, &start),
            (&without_version_marker, &start),
            (&repeated, &current),
        ] {
            let error = next_version_markers(response, markers, &base).unwrap_err();
            assert_eq!(error.kind(), ErrorKind::ConditionNotMatch, "{error}");
        }
    }

    #[tokio::test]
    async fn a_version_that_is_a_delete_marker_is_not_found() {
        // S3 answers a HEAD for a delete marker's version id with a bodiless 405.
        let storage = storage_answering_with(
            "405 Method Not Allowed",
            "x-amz-delete-marker: true\r\n",
            "",
        )
        .await;
        let error = storage
            .read_version("s3://my-bucket/key", "marker-id")
            .await
            .unwrap_err();
        assert_eq!(
            read_error_kind(&error),
            Some(ErrorKind::NotFound),
            "{error}"
        );
    }

    #[tokio::test]
    async fn a_refused_method_on_a_version_is_unsupported() {
        // Only a 405 that names a delete marker means the version holds no object.
        let storage = storage_answering(
            "405 Method Not Allowed",
            "<Error><Code>MethodNotAllowed</Code><Message>The specified method is not allowed against this resource.</Message></Error>",
        )
        .await;
        let error = storage
            .put_tags("s3://my-bucket/key", Some("v1"), &ObjectTags::new())
            .await
            .unwrap_err();
        let WriteError::IOError(error) = error else {
            panic!("expected an IO error, got {error:?}");
        };
        assert_eq!(error.kind(), ErrorKind::Unsupported, "{error}");
        let storage = storage_answering("405 Method Not Allowed", "").await;
        let error = storage
            .metadata_version("s3://my-bucket/key", "v1")
            .await
            .unwrap_err();
        assert_eq!(
            read_error_kind(&error),
            Some(ErrorKind::Unsupported),
            "{error}"
        );
    }

    #[tokio::test]
    async fn tagging_a_delete_marker_is_not_found() {
        // S3 refuses the tag request with a plain 405; the HEAD of the version names it a
        // delete marker.
        let app = axum::Router::new().fallback(|method: axum::http::Method| async move {
            use axum::response::IntoResponse as _;
            let status = axum::http::StatusCode::METHOD_NOT_ALLOWED;
            if method == axum::http::Method::HEAD {
                ([("x-amz-delete-marker", "true")], status).into_response()
            } else {
                (
                    status,
                    [("content-type", "application/xml")],
                    "<Error><Code>MethodNotAllowed</Code><Message>The specified method is not allowed against this resource.</Message></Error>",
                )
                    .into_response()
            }
        });
        let storage = storage_at(&serve(app).await).await;
        let error = storage
            .get_tags("s3://bucket/key", Some("marker-id"))
            .await
            .unwrap_err();
        assert_eq!(
            read_error_kind(&error),
            Some(ErrorKind::NotFound),
            "{error}"
        );
    }

    #[tokio::test]
    async fn a_bodiless_bad_request_without_a_version_is_unexpected() {
        // Without a version id, a 400 says nothing about the request, for example an
        // expired token.
        let storage = storage_answering("400 Bad Request", "").await;
        let error = storage.metadata("s3://my-bucket/key").await.unwrap_err();
        assert_eq!(
            read_error_kind(&error),
            Some(ErrorKind::Unexpected),
            "{error}"
        );
    }

    #[tokio::test]
    async fn a_range_of_a_described_object_is_pinned_by_its_etag() {
        let requests = Arc::new(std::sync::Mutex::new(Vec::new()));
        let app = axum::Router::new().fallback({
            let requests = requests.clone();
            move |uri: axum::http::Uri, headers: axum::http::HeaderMap| {
                let if_match = headers
                    .get("if-match")
                    .map(|value| value.to_str().unwrap().to_string());
                requests
                    .lock()
                    .unwrap()
                    .push((uri.query().unwrap_or_default().to_string(), if_match));
                async { (axum::http::StatusCode::PARTIAL_CONTENT, "data") }
            }
        });
        let storage = storage_at(&serve(app).await).await;
        let info = FileInfo::new(
            None,
            Location::from_str("s3://bucket/key").unwrap(),
            Some(10),
        )
        .with_e_tag(Some("\"e\"".to_string()))
        .with_version(Some("v1".to_string()));

        let bytes = storage
            .read_range_of("s3://bucket/key", &info, 0..4)
            .await
            .unwrap();

        assert_eq!(&bytes[..], b"data");
        let requests = requests.lock().unwrap();
        assert_eq!(requests.len(), 1);
        let (query, if_match) = &requests[0];
        assert!(!query.contains("versionId"), "{query}");
        assert_eq!(if_match.as_deref(), Some("\"e\""));
    }

    #[tokio::test]
    async fn the_rest_of_a_read_is_pinned_to_the_etag_of_its_first_window() {
        use axum::{http::StatusCode, response::IntoResponse as _};

        // An object one byte larger than the window: the window holds `w`, the
        // last byte is `r`.
        let total = MAX_BYTES_PER_REQUEST + 1;
        let if_matches = Arc::new(std::sync::Mutex::new(Vec::new()));
        let app = axum::Router::new().fallback({
            let if_matches = if_matches.clone();
            move |headers: axum::http::HeaderMap| {
                let header = |name: &str| {
                    headers
                        .get(name)
                        .map(|value| value.to_str().unwrap().to_string())
                };
                if_matches.lock().unwrap().push(header("if-match"));
                let window = format!("0-{}", total - 2);
                let (span, body) = if header("range") == Some(format!("bytes={window}")) {
                    (window, vec![b'w'; total - 1])
                } else {
                    (format!("{0}-{0}", total - 1), b"r".to_vec())
                };
                std::future::ready(
                    (
                        StatusCode::PARTIAL_CONTENT,
                        [
                            ("etag", "\"w\"".to_string()),
                            ("content-range", format!("bytes {span}/{total}")),
                        ],
                        body,
                    )
                        .into_response(),
                )
            }
        });
        let storage = storage_at(&serve(app).await).await;

        let read = storage.read("s3://bucket/key").await.unwrap();

        assert_eq!(read.bytes.len(), total);
        assert_eq!(read.bytes[total - 1], b'r');
        assert_eq!(
            *if_matches.lock().unwrap(),
            [None, Some("\"w\"".to_string())]
        );
    }

    #[tokio::test]
    async fn a_single_delete_does_not_wait_for_the_delete_limit() {
        let endpoint =
            serve(axum::Router::new().fallback(|| async { axum::http::StatusCode::NO_CONTENT }))
                .await;
        let storage = storage_at(&endpoint).await;
        let _held = DeleteLimit::of(&DeleteEndpoint::S3 {
            scope: &storage.service_scope,
            bucket: "single-delete",
        })
        .hold_all()
        .await;

        tokio::time::timeout(
            Duration::from_secs(5),
            storage.delete("s3://single-delete/key"),
        )
        .await
        .expect("a single delete waited for the bulk-delete limit")
        .unwrap();
    }

    #[tokio::test]
    async fn the_service_scope_is_the_endpoint_origin() {
        let storage = storage_at("http://127.0.0.1:1").await;
        assert_eq!(storage.service_scope, "http://127.0.0.1:1");
    }

    /// Storage whose endpoint answers the n-th request with `responses[n]`, a
    /// raw HTTP response. The request lines it received are collected.
    async fn storage_serving(
        responses: Vec<String>,
    ) -> (S3Storage, std::sync::Arc<std::sync::Mutex<Vec<String>>>) {
        use tokio::io::{AsyncReadExt as _, AsyncWriteExt as _};

        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();
        let requests = std::sync::Arc::new(std::sync::Mutex::new(Vec::new()));
        let seen = requests.clone();
        tokio::spawn(async move {
            for response in responses {
                let Ok((mut socket, _)) = listener.accept().await else {
                    return;
                };
                let mut request = [0; 4096];
                let n = socket.read(&mut request).await.unwrap_or(0);
                let request = String::from_utf8_lossy(&request[..n]);
                let method = request.split(' ').next().unwrap_or_default().to_string();
                seen.lock().unwrap().push(method);
                let _ = socket.write_all(response.as_bytes()).await;
            }
        });
        let config = aws_sdk_s3::Config::builder()
            .behavior_version(aws_sdk_s3::config::BehaviorVersion::latest())
            .region(aws_sdk_s3::config::Region::new("eu01"))
            .endpoint_url(format!("http://{addr}"))
            .force_path_style(true)
            .credentials_provider(aws_sdk_s3::config::Credentials::new(
                "access", "secret", None, None, "test",
            ))
            .retry_config(aws_sdk_s3::config::retry::RetryConfig::disabled())
            .build();
        (
            S3Storage::new(aws_sdk_s3::Client::from_conf(config), None),
            requests,
        )
    }

    const LAST_MODIFIED: &str = "Wed, 21 Oct 2015 07:28:00 GMT";

    /// A raw HTTP response with an `ETag` and `Last-Modified` header.
    fn object_response(status: &str, extra_headers: &str, body: &str) -> String {
        format!(
            "HTTP/1.1 {status}\r\nETag: \"v1\"\r\nLast-Modified: {LAST_MODIFIED}\r\n{extra_headers}Content-Length: {}\r\nConnection: close\r\n\r\n{body}",
            body.len()
        )
    }

    /// A raw `HEAD` response for an object of `size` bytes.
    fn head_response(size: usize) -> String {
        format!(
            "HTTP/1.1 200 OK\r\nETag: \"v1\"\r\nLast-Modified: {LAST_MODIFIED}\r\nContent-Length: {size}\r\nConnection: close\r\n\r\n"
        )
    }

    const PATH: &str = "s3://bucket/object.bin";

    #[tokio::test]
    async fn a_small_object_is_read_with_one_get() {
        let (storage, requests) = storage_serving(vec![object_response(
            "206 Partial Content",
            "Content-Range: bytes 0-4/5\r\n",
            "hello",
        )])
        .await;

        let read = storage.read(PATH).await.unwrap();

        assert_eq!(read.bytes, Bytes::from_static(b"hello"));
        assert_eq!(read.info.size(), Some(5));
        assert_eq!(read.info.e_tag(), Some("\"v1\""));
        assert_eq!(
            read.info.last_modified(),
            DateTime::from_timestamp(1_445_412_480, 0)
        );
        assert_eq!(*requests.lock().unwrap(), ["GET"]);
    }

    #[tokio::test]
    async fn a_read_answered_with_the_whole_object_takes_one_get() {
        // A server that ignores the range answers with the whole object.
        let (storage, requests) =
            storage_serving(vec![object_response("200 OK", "", "hello")]).await;

        let read = storage.read(PATH).await.unwrap();

        assert_eq!(read.bytes, Bytes::from_static(b"hello"));
        assert_eq!(read.info.size(), Some(5));
        assert_eq!(read.info.e_tag(), Some("\"v1\""));
        assert_eq!(*requests.lock().unwrap(), ["GET"]);
    }

    #[tokio::test]
    async fn a_window_without_content_range_is_the_object_only_when_shorter() {
        // Without `Content-Range` a body that fills the window may be the first
        // part of a larger object, so only a shorter body gives the size.
        let location = S3Location::try_from_str(PATH, true).unwrap();
        for (body, size) in [("hell", None), ("hel", Some(3))] {
            let (storage, _) =
                storage_serving(vec![object_response("206 Partial Content", "", body)]).await;

            let window = fetch_first_window(&storage.client, &location, 4)
                .await
                .unwrap();

            assert_eq!(
                window.map(|w| (w.size, w.total_size)),
                size.map(|s| (s, 3)),
                "{body}"
            );
        }
    }

    #[tokio::test]
    async fn a_read_with_a_malformed_span_is_sized_with_a_head() {
        // The span does not cover the bytes requested, so its total is not trusted.
        for content_range in ["bytes invalid/5", "bytes 0-3/5", "bytes 1-4/5"] {
            let (storage, requests) = storage_serving(vec![
                object_response(
                    "206 Partial Content",
                    &format!("Content-Range: {content_range}\r\n"),
                    "hell",
                ),
                head_response(5),
                object_response(
                    "206 Partial Content",
                    "Content-Range: bytes 0-4/5\r\n",
                    "hello",
                ),
            ])
            .await;

            let read = storage.read(PATH).await.unwrap();

            assert_eq!(read.bytes, Bytes::from_static(b"hello"), "{content_range}");
            assert_eq!(read.info.size(), Some(5), "{content_range}");
            assert_eq!(
                *requests.lock().unwrap(),
                ["GET", "HEAD", "GET"],
                "{content_range}"
            );
        }
    }

    #[tokio::test]
    async fn a_read_with_an_unknown_total_is_sized_with_a_head() {
        let (storage, requests) = storage_serving(vec![
            object_response(
                "206 Partial Content",
                "Content-Range: bytes 0-4/*\r\n",
                "hello",
            ),
            head_response(5),
            object_response(
                "206 Partial Content",
                "Content-Range: bytes 0-4/5\r\n",
                "hello",
            ),
        ])
        .await;

        let read = storage.read(PATH).await.unwrap();

        assert_eq!(read.bytes, Bytes::from_static(b"hello"));
        assert_eq!(read.info.size(), Some(5));
        assert_eq!(*requests.lock().unwrap(), ["GET", "HEAD", "GET"]);
    }

    #[tokio::test]
    async fn a_read_larger_than_a_window_without_an_etag_is_sized_with_a_head() {
        // Without an `ETag` the bytes after the window cannot be pinned. The read
        // never polls the window body, so the response ends after its headers.
        let window = MAX_BYTES_PER_REQUEST;
        let (storage, requests) = storage_serving(vec![
            format!(
                "HTTP/1.1 206 Partial Content\r\nContent-Range: bytes 0-{}/{}\r\nContent-Length: {window}\r\nConnection: close\r\n\r\n",
                window - 1,
                window + 1
            ),
            head_response(5),
            object_response("200 OK", "", "hello"),
        ])
        .await;

        let read = storage.read(PATH).await.unwrap();

        assert_eq!(read.bytes, Bytes::from_static(b"hello"));
        assert_eq!(*requests.lock().unwrap(), ["GET", "HEAD", "GET"]);
    }

    #[tokio::test]
    async fn an_empty_object_is_read_after_an_unsatisfiable_range() {
        let (storage, requests) = storage_serving(vec![
            object_response(
                "416 Requested Range Not Satisfiable",
                "Content-Type: application/xml\r\nContent-Range: bytes */0\r\n",
                "<Error><Code>InvalidRange</Code><Message>The requested range is not satisfiable</Message></Error>",
            ),
            head_response(0),
        ])
        .await;

        let read = storage.read(PATH).await.unwrap();

        assert_eq!(read.bytes, Bytes::new());
        assert_eq!(read.info.size(), Some(0));
        assert_eq!(read.info.e_tag(), Some("\"v1\""));
        assert_eq!(*requests.lock().unwrap(), ["GET", "HEAD"]);
    }

    #[tokio::test]
    async fn a_head_without_a_length_falls_back_to_a_full_get() {
        let (storage, requests) = storage_serving(vec![
            object_response(
                "206 Partial Content",
                "Content-Range: bytes 0-4/*\r\n",
                "hello",
            ),
            format!(
                "HTTP/1.1 200 OK
ETag: \"v1\"
Last-Modified: {LAST_MODIFIED}
Connection: close

"
            ),
            object_response("200 OK", "", "hello"),
        ])
        .await;

        let read = storage.read(PATH).await.unwrap();

        assert_eq!(read.bytes, Bytes::from_static(b"hello"));
        assert_eq!(*requests.lock().unwrap(), ["GET", "HEAD", "GET"]);
    }

    #[tokio::test]
    async fn a_failed_read_is_not_retried_with_a_head() {
        let (storage, requests) = storage_serving(vec![object_response(
            "403 Forbidden",
            "Content-Type: application/xml\r\n",
            "<Error><Code>AccessDenied</Code><Message>Access Denied</Message></Error>",
        )])
        .await;

        let Err(ReadError::IOError(error)) = storage.read(PATH).await else {
            panic!("expected the read to fail");
        };

        assert_eq!(error.kind(), ErrorKind::PermissionDenied, "{error}");
        assert_eq!(*requests.lock().unwrap(), ["GET"]);
    }

    #[tokio::test]
    async fn an_error_code_without_a_kind_is_unexpected() {
        // The HTTP status decides only for a response without an error code.
        let (storage, requests) = storage_serving(vec![object_response(
            "403 Forbidden",
            "Content-Type: application/xml\r\n",
            "<Error><Code>InvalidObjectState</Code><Message>The operation is not valid for the object's storage class</Message></Error>",
        )])
        .await;

        let error = storage.read(PATH).await.unwrap_err();

        assert_eq!(
            read_error_kind(&error),
            Some(ErrorKind::Unexpected),
            "{error:?}"
        );
        assert_eq!(*requests.lock().unwrap(), ["GET"]);
    }

    #[tokio::test]
    async fn an_empty_version_is_read_with_a_get() {
        // No `GET` has reached the version before its `HEAD`.
        let version = "x-amz-version-id: v1\r\n";
        let (storage, requests) = storage_serving(vec![
            format!(
                "HTTP/1.1 200 OK\r\nETag: \"v1\"\r\n{version}Content-Length: 0\r\nConnection: close\r\n\r\n"
            ),
            object_response("200 OK", version, ""),
        ])
        .await;

        let read = storage.read_version(PATH, "v1").await.unwrap();

        assert_eq!(read.bytes, Bytes::new());
        assert_eq!(*requests.lock().unwrap(), ["HEAD", "GET"]);
    }

    #[tokio::test]
    async fn a_missing_object_without_an_error_body_is_not_found() {
        let (storage, requests) = storage_serving(vec![
            "HTTP/1.1 404 Not Found\r\nContent-Length: 0\r\nConnection: close\r\n\r\n".to_string(),
        ])
        .await;

        let Err(ReadError::IOError(error)) = storage.read(PATH).await else {
            panic!("expected the read to fail");
        };

        assert_eq!(error.kind(), ErrorKind::NotFound, "{error}");
        assert_eq!(*requests.lock().unwrap(), ["GET"]);
    }

    #[test]
    fn content_range_total_reads_the_complete_length() {
        assert_eq!(content_range_total("bytes 0-4/5", 10), Some(5));
        assert_eq!(content_range_total("bytes 0-9/25", 10), Some(25));
        assert_eq!(content_range_total("bytes */0", 10), None);
        assert_eq!(content_range_total("bytes 0-4/*", 10), None);
        assert_eq!(content_range_total("bytes 0-4", 10), None);
        assert_eq!(content_range_total("bytes invalid/5", 10), None);
        assert_eq!(content_range_total("bytes 0-3/5", 10), None);
        assert_eq!(content_range_total("bytes 1-4/5", 10), None);
        assert_eq!(content_range_total("bytes 0-9/5", 10), None);
        assert_eq!(content_range_total("", 10), None);
    }

    #[tokio::test]
    async fn a_refused_head_without_a_version_is_unsupported() {
        // Only a request that names a version can hit a delete marker.
        let storage = storage_answering("405 Method Not Allowed", "").await;
        let error = storage.metadata("s3://my-bucket/key").await.unwrap_err();
        assert_eq!(
            read_error_kind(&error),
            Some(ErrorKind::Unsupported),
            "{error}"
        );
        let error = storage.exists("s3://my-bucket/key").await.unwrap_err();
        assert_eq!(
            read_error_kind(&error),
            Some(ErrorKind::Unsupported),
            "{error}"
        );
    }

    #[tokio::test]
    async fn a_response_for_another_version_fails_the_read() {
        // A store that ignores the version id serves the current object.
        let storage = storage_answering_with(
            "200 OK",
            "x-amz-version-id: current\r\nETag: \"e\"\r\n",
            "body",
        )
        .await;
        let head = storage
            .metadata_version("s3://my-bucket/key", "old")
            .await
            .unwrap_err();
        let get = storage
            .read_range_version("s3://my-bucket/key", "old", 0..4)
            .await
            .unwrap_err();
        for error in [head, get] {
            let ReadError::IOError(error) = error else {
                panic!("expected an IO error, got {error:?}");
            };
            assert_eq!(error.kind(), ErrorKind::ConditionNotMatch);
            assert_eq!(
                error.reason(),
                "S3 answered a request for version `old` with version Some(\"current\")"
            );
        }
    }

    #[tokio::test]
    async fn the_null_version_is_no_version() {
        // A versioning-suspended bucket reports the "null" version, which the next
        // write replaces.
        let storage =
            storage_answering_with("200 OK", "x-amz-version-id: null\r\nETag: \"e\"\r\n", "").await;
        let outcome = storage
            .write("s3://my-bucket/key", Bytes::from_static(b"data"))
            .await
            .unwrap();
        assert_eq!(
            outcome,
            WriteOutcome::builder()
                .e_tag(Some("\"e\"".to_string()))
                .build()
        );
        let info = storage.metadata("s3://my-bucket/key").await.unwrap();
        assert_eq!(info.version(), None);
        // The "null" version can still be read by its id, with or without a version
        // header in the response.
        let info = storage
            .metadata_version("s3://my-bucket/key", "null")
            .await
            .unwrap();
        assert_eq!(info.version(), None);
        let storage = storage_answering_with("200 OK", "ETag: \"e\"\r\n", "").await;
        let info = storage
            .metadata_version("s3://my-bucket/key", "null")
            .await
            .unwrap();
        assert_eq!(info.version(), None);
    }

    #[tokio::test]
    async fn an_unparseable_version_id_is_a_permanent_error() {
        // S3 answers a version id it cannot parse with 400, which a HEAD carries no body for.
        let storage = storage_answering("400 Bad Request", "").await;
        let error = storage
            .read_version("s3://my-bucket/key", "not-a-version")
            .await
            .unwrap_err();
        assert_eq!(
            read_error_kind(&error),
            Some(ErrorKind::ConditionNotMatch),
            "{error}"
        );
    }

    #[tokio::test]
    async fn a_tag_set_beyond_the_limits_is_refused_before_sending() {
        // The endpoint would accept anything; the limits are checked first.
        let storage = storage_answering("200 OK", "").await;
        let tags: ObjectTags = (0..=MAX_OBJECT_TAGS)
            .map(|i| (format!("key-{i}"), "value".to_string()))
            .collect();
        let Err(WriteError::IOError(error)) = storage
            .put_tags("s3://my-bucket/key", Some("v1"), &tags)
            .await
        else {
            panic!("expected the tag set to be refused");
        };
        assert_eq!(error.kind(), ErrorKind::ConditionNotMatch);
        assert_eq!(
            error.reason(),
            "An object version carries at most 10 tags, got 11"
        );
    }

    #[tokio::test]
    async fn a_bad_request_is_a_permanent_error() {
        let storage = storage_answering(
            "400 Bad Request",
            "<Error><Code>BadRequest</Code><Message>Object tags cannot be greater than 10</Message></Error>",
        )
        .await;
        let error = storage
            .get_tags("s3://my-bucket/key", Some("v1"))
            .await
            .unwrap_err();
        assert_eq!(
            read_error_kind(&error),
            Some(ErrorKind::ConditionNotMatch),
            "{error}"
        );
    }

    #[tokio::test]
    async fn a_refused_version_head_is_permission_denied() {
        let storage = storage_answering("403 Forbidden", "").await;
        let error = storage
            .metadata_version("s3://my-bucket/key", "v1")
            .await
            .unwrap_err();
        assert_eq!(
            read_error_kind(&error),
            Some(ErrorKind::PermissionDenied),
            "{error}"
        );
    }

    #[tokio::test]
    async fn an_invalid_tag_is_a_permanent_error() {
        let storage = storage_answering(
            "400 Bad Request",
            "<Error><Code>InvalidTag</Code><Message>The TagValue you have provided is invalid</Message></Error>",
        )
        .await;
        let error = storage
            .put_tags("s3://my-bucket/key", Some("v1"), &ObjectTags::new())
            .await
            .unwrap_err();
        let WriteError::IOError(error) = error else {
            panic!("expected an IO error, got {error:?}");
        };
        assert_eq!(error.kind(), ErrorKind::ConditionNotMatch, "{error}");
    }

    #[tokio::test]
    async fn a_provider_without_version_listing_is_unsupported() {
        let storage = storage_answering(
            "501 Not Implemented",
            "<Error><Code>NotImplemented</Code><Message>A header you provided implies functionality that is not implemented</Message></Error>",
        )
        .await;
        let mut pages = storage
            .list_versions("s3://my-bucket/prefix", None)
            .await
            .unwrap();
        let error = pages.next().await.unwrap().unwrap_err();
        assert_eq!(error.kind(), ErrorKind::Unsupported, "{error}");
        assert!(pages.next().await.is_none());
    }

    #[tokio::test]
    async fn a_bucket_without_a_policy_has_none() {
        let storage = storage_answering(
            "404 Not Found",
            "<Error><Code>NoSuchBucketPolicy</Code><Message>The specified bucket does not have a bucket policy.</Message></Error>",
        )
        .await;
        assert_eq!(storage.bucket_policy("my-bucket").await.unwrap(), None);
    }

    #[tokio::test]
    async fn a_bucket_policy_is_returned_verbatim() {
        let storage = storage_answering("200 OK", r#"{"Statement":[]}"#).await;
        assert_eq!(
            storage.bucket_policy("my-bucket").await.unwrap().as_deref(),
            Some(r#"{"Statement":[]}"#)
        );
    }

    #[tokio::test]
    async fn a_body_shorter_than_declared_fails_the_read() {
        let storage = storage_sending(
            "HTTP/1.1 200 OK\r\nContent-Length: 10\r\nConnection: close\r\n\r\nbody".to_string(),
        )
        .await;
        let errors = [
            storage.read_single("s3://bucket/key").await.unwrap_err(),
            storage.read("s3://bucket/key").await.unwrap_err(),
            storage
                .read_range("s3://bucket/key", 0..10)
                .await
                .unwrap_err(),
        ];
        for error in errors {
            assert_eq!(
                read_error_kind(&error),
                Some(ErrorKind::Unexpected),
                "{error}"
            );
        }
    }

    #[tokio::test]
    async fn a_length_too_large_to_reserve_fails_only_the_read() {
        // The declared length is too large to reserve, and the body is shorter.
        let storage = storage_sending(format!(
            "HTTP/1.1 200 OK\r\nContent-Length: {}\r\nConnection: close\r\n\r\nbody",
            i64::MAX
        ))
        .await;
        // `read` takes the declared length of the whole object as its size.
        let errors = [
            storage.read_single("s3://bucket/key").await.unwrap_err(),
            storage.read("s3://bucket/key").await.unwrap_err(),
            storage
                .read_range("s3://bucket/key", 0..4)
                .await
                .unwrap_err(),
        ];
        for error in errors {
            assert_eq!(
                read_error_kind(&error),
                Some(ErrorKind::Unexpected),
                "{error}"
            );
        }
    }

    #[tokio::test]
    async fn a_short_part_fails_a_parallel_range_read() {
        // Every part of the range read answers with the same 4 bytes.
        let storage = storage_sending(
            "HTTP/1.1 206 Partial Content\r\nContent-Length: 4\r\nConnection: close\r\n\r\nbody"
                .to_string(),
        )
        .await;
        let end = u64::try_from(MAX_BYTES_PER_REQUEST).unwrap() + 1;
        let error = storage
            .read_range("s3://bucket/key", 0..end)
            .await
            .unwrap_err();
        assert_eq!(
            read_error_kind(&error),
            Some(ErrorKind::Unexpected),
            "{error}"
        );
    }

    #[tokio::test]
    async fn a_body_without_a_declared_length_is_read_whole() {
        let storage = storage_sending(
            "HTTP/1.1 200 OK\r\nTransfer-Encoding: chunked\r\nConnection: close\r\n\r\n4\r\nbody\r\n0\r\n\r\n"
                .to_string(),
        )
        .await;
        assert_eq!(
            &storage.read_single("s3://bucket/key").await.unwrap()[..],
            b"body"
        );
        assert_eq!(
            &storage.read("s3://bucket/key").await.unwrap().bytes[..],
            b"body"
        );
        assert_eq!(
            &storage.read_range("s3://bucket/key", 0..4).await.unwrap()[..],
            b"body"
        );
    }

    #[tokio::test]
    async fn a_body_read_holds_no_spare_capacity() {
        // Without a declared length, the buffer grows past the 4 bytes of the body.
        let body = aws_sdk_s3::primitives::ByteStream::from_static(b"body");
        let bytes = read_body(body, None).await.unwrap();
        assert_eq!(bytes.try_into_mut().unwrap().capacity(), 4);
    }

    #[tokio::test]
    async fn a_length_too_large_to_reserve_fails_before_the_body_is_read() {
        let body = aws_sdk_s3::primitives::ByteStream::from_static(b"body");
        let error = read_body(body, Some(i64::MAX)).await.unwrap_err();
        assert!(
            matches!(error, ReadBodyError::Reserve { len, .. } if len == usize::try_from(i64::MAX).unwrap()),
            "{error:?}"
        );
    }

    #[tokio::test]
    async fn aborting_an_upload_s3_does_not_know_succeeds() {
        // S3 answers the abort of an upload that is already aborted or completed so.
        let storage = storage_answering(
            "404 Not Found",
            "<Error><Code>NoSuchUpload</Code><Message>The specified upload does not exist.</Message></Error>",
        )
        .await;
        let location = S3Location::try_from_str("s3://my-bucket/key", true).unwrap();
        abort_multipart(storage.client(), &location, "upload-id")
            .await
            .unwrap();

        let storage = storage_answering(
            "403 Forbidden",
            "<Error><Code>AccessDenied</Code><Message>Access Denied</Message></Error>",
        )
        .await;
        let error = abort_multipart(storage.client(), &location, "upload-id")
            .await
            .unwrap_err();
        let WriteError::IOError(error) = error else {
            panic!("expected an IO error, got {error:?}");
        };
        assert_eq!(error.kind(), ErrorKind::Unexpected, "{error}");
    }

    #[tokio::test]
    async fn a_refused_policy_read_is_permission_denied() {
        let storage = storage_answering(
            "403 Forbidden",
            "<Error><Code>AccessDenied</Code><Message>Access Denied</Message></Error>",
        )
        .await;
        let error = storage.bucket_policy("my-bucket").await.unwrap_err();
        assert_eq!(error.kind(), ErrorKind::PermissionDenied, "{error}");
    }

    /// Tests against the S3-compatible store configured via `LAKEKEEPER_TEST__S3_*`.
    mod s3_compat_integration_tests {
        use super::*;

        async fn storage() -> S3Storage {
            let var = |name: &str| std::env::var(name).unwrap_or_else(|_| panic!("{name} not set"));
            let credential = crate::s3::S3Auth::AccessKey(
                crate::s3::S3AccessKeyAuth::builder()
                    .aws_access_key_id(var("LAKEKEEPER_TEST__S3_ACCESS_KEY"))
                    .aws_secret_access_key(var("LAKEKEEPER_TEST__S3_SECRET_KEY"))
                    .build(),
            );
            crate::s3::S3Settings::builder()
                .endpoint(Some(var("LAKEKEEPER_TEST__S3_ENDPOINT").parse().unwrap()))
                .region(var("LAKEKEEPER_TEST__S3_REGION"))
                .path_style_access(Some(true))
                .build()
                .get_storage_client(Some(&credential))
                .await
        }

        fn test_path() -> String {
            format!(
                "s3://{}/lakekeeper-io-unit-tests/{}/object",
                std::env::var("LAKEKEEPER_TEST__S3_BUCKET").unwrap(),
                uuid::Uuid::new_v4()
            )
        }

        /// The chunks after the first window are pinned to the window's `ETag`,
        /// so a chunk of an object overwritten since then must fail and not
        /// return the new bytes.
        #[tokio::test]
        async fn a_chunk_pinned_to_an_overwritten_etag_fails() {
            let storage = storage().await;
            let path = test_path();
            let location = S3Location::try_from_str(&path, true).unwrap();

            storage
                .write(&path, Bytes::from_static(b"version one"))
                .await
                .unwrap();
            let first = storage.read(&path).await.unwrap();
            let first_e_tag = first.info.e_tag().expect("S3 reports an ETag").to_string();
            storage
                .write(&path, Bytes::from_static(b"version two"))
                .await
                .unwrap();

            let pinned_to = |e_tag: String| {
                chunk_fetcher(
                    &storage.client,
                    &location,
                    0,
                    ChunkPin {
                        version: None,
                        e_tag: Some(e_tag),
                    },
                )
            };

            let stale = pinned_to(first_e_tag)(8, 10, 0).await;
            let current_e_tag = storage
                .read(&path)
                .await
                .unwrap()
                .info
                .e_tag()
                .unwrap()
                .to_string();
            let current = pinned_to(current_e_tag)(8, 10, 0).await;
            // Deleted before the checks, so a failed check leaves no object behind.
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
