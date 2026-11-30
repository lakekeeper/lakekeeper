use core::panic;
use std::{
    collections::HashMap,
    future::Future,
    sync::{
        Arc, LazyLock, Mutex,
        atomic::{AtomicUsize, Ordering},
    },
};

use anyhow::Context as _;
use bytes::Bytes;
use futures::StreamExt;
#[cfg(feature = "storage-gcs")]
use lakekeeper_io::SoftDeletedVersion;
use lakekeeper_io::{
    ErrorKind, LakekeeperStorage, ObjectTags, ReadError, RemoveEmptyDirectoryOutcome,
    StorageBackend, execute_with_parallelism,
};
#[cfg(any(
    feature = "storage-in-memory",
    feature = "storage-s3",
    feature = "storage-gcs"
))]
use lakekeeper_io::{IOError, ObjectVersionEntry};
use tokio::{
    runtime::Runtime,
    time::{Duration, Instant, sleep},
};

// we need to use a shared runtime since the static client is shared between tests here
// and tokio::test creates a new runtime for each test. For now, we only encounter the
// issue here, eventually, we may want to move this to a proc macro like tokio::test or
// sqlx::test
static COMMON_RUNTIME: LazyLock<Runtime> = LazyLock::new(|| {
    tokio::runtime::Builder::new_multi_thread()
        .enable_all()
        .build()
        .expect("failed to start Tokio runtime")
});

#[track_caller]
pub(crate) fn execute_in_common_runtime<F: Future>(f: F) -> F::Output {
    COMMON_RUNTIME.block_on(f)
}

#[cfg(feature = "storage-in-memory")]
/// Storage backend initialization functions
async fn create_memory_storage() -> anyhow::Result<(StorageBackend, TestConfig)> {
    let storage = StorageBackend::Memory(lakekeeper_io::memory::MemoryStorage::new());
    let config = TestConfig {
        base_path: format!("memory://test-{}", uuid::Uuid::new_v4()),
    };
    Ok((storage, config))
}

#[cfg(feature = "storage-s3")]
async fn create_s3_storage() -> anyhow::Result<(StorageBackend, TestConfig)> {
    create_s3_storage_in("LAKEKEEPER_TEST__S3_BUCKET").await
}

/// S3 storage on a bucket with versioning enabled, reached with the
/// `LAKEKEEPER_TEST__S3_*` endpoint and credentials.
#[cfg(feature = "storage-s3")]
async fn create_s3_versioned_storage() -> anyhow::Result<(StorageBackend, TestConfig)> {
    create_s3_storage_in("LAKEKEEPER_TEST__S3_VERSIONED_BUCKET").await
}

#[cfg(feature = "storage-s3")]
async fn create_s3_storage_in(
    bucket_env_var: &str,
) -> anyhow::Result<(StorageBackend, TestConfig)> {
    let (storage, config) = create_s3_client_storage_in(bucket_env_var).await?;
    Ok((StorageBackend::S3(storage), config))
}

#[cfg(feature = "storage-s3")]
async fn create_s3_client_storage_in(
    bucket_env_var: &str,
) -> anyhow::Result<(lakekeeper_io::s3::S3Storage, TestConfig)> {
    let bucket =
        std::env::var(bucket_env_var).map_err(|_| anyhow::anyhow!("{bucket_env_var} not set"))?;
    let region = std::env::var("LAKEKEEPER_TEST__S3_REGION")
        .map_err(|_| anyhow::anyhow!("LAKEKEEPER_TEST__S3_REGION not set"))?;
    let access_key = std::env::var("LAKEKEEPER_TEST__S3_ACCESS_KEY")
        .map_err(|_| anyhow::anyhow!("LAKEKEEPER_TEST__S3_ACCESS_KEY not set"))?;
    let secret_key = std::env::var("LAKEKEEPER_TEST__S3_SECRET_KEY")
        .map_err(|_| anyhow::anyhow!("LAKEKEEPER_TEST__S3_SECRET_KEY not set"))?;
    let endpoint = std::env::var("LAKEKEEPER_TEST__S3_ENDPOINT").ok();

    let s3_settings = lakekeeper_io::s3::S3Settings::builder()
        .endpoint(
            endpoint
                .map(|e| e.parse())
                .transpose()
                .map_err(|e| anyhow::anyhow!("Invalid S3 endpoint URL: {e}"))?,
        )
        .region(region)
        .path_style_access(Some(true))
        .build();
    let s3_auth = lakekeeper_io::s3::S3Auth::AccessKey(lakekeeper_io::s3::S3AccessKeyAuth {
        aws_access_key_id: access_key,
        aws_secret_access_key: secret_key,
        aws_session_token: None,
        external_id: None,
    });

    let storage = s3_settings.get_storage_client(Some(&s3_auth)).await;
    let base_path = format!(
        "s3://{}/lakekeeper-io-integration-tests/{}",
        bucket,
        uuid::Uuid::new_v4()
    );
    let config = TestConfig { base_path };

    Ok((storage, config))
}

#[cfg(feature = "storage-s3")]
async fn create_oss_storage() -> anyhow::Result<(StorageBackend, TestConfig)> {
    let bucket = std::env::var("LAKEKEEPER_TEST__OSS_BUCKET")
        .map_err(|_| anyhow::anyhow!("LAKEKEEPER_TEST__OSS_BUCKET not set"))?;
    let region = std::env::var("LAKEKEEPER_TEST__OSS_REGION")
        .map_err(|_| anyhow::anyhow!("LAKEKEEPER_TEST__OSS_REGION not set"))?;
    let endpoint = std::env::var("LAKEKEEPER_TEST__OSS_ENDPOINT")
        .map_err(|_| anyhow::anyhow!("LAKEKEEPER_TEST__OSS_ENDPOINT not set"))?;
    let access_key = std::env::var("LAKEKEEPER_TEST__OSS_ACCESS_KEY_ID")
        .map_err(|_| anyhow::anyhow!("LAKEKEEPER_TEST__OSS_ACCESS_KEY_ID not set"))?;
    let secret_key = std::env::var("LAKEKEEPER_TEST__OSS_SECRET_ACCESS_KEY")
        .map_err(|_| anyhow::anyhow!("LAKEKEEPER_TEST__OSS_SECRET_ACCESS_KEY not set"))?;

    // Alibaba Cloud OSS is virtual-hosted only (so we must NOT set path_style_access) and needs the
    // S3-compatibility checksum accommodations (`s3_compat_checksums`)
    let s3_settings = lakekeeper_io::s3::S3Settings::builder()
        .endpoint(Some(
            endpoint
                .parse()
                .map_err(|e| anyhow::anyhow!("Invalid OSS endpoint URL: {e}"))?,
        ))
        .region(region)
        .s3_compat_checksums(true)
        .build();
    let s3_auth = lakekeeper_io::s3::S3Auth::AccessKey(lakekeeper_io::s3::S3AccessKeyAuth {
        aws_access_key_id: access_key,
        aws_secret_access_key: secret_key,
        aws_session_token: None,
        external_id: None,
    });

    let storage = StorageBackend::S3(s3_settings.get_storage_client(Some(&s3_auth)).await);
    let base_path = format!(
        "s3://{}/lakekeeper-io-integration-tests/{}",
        bucket,
        uuid::Uuid::new_v4()
    );
    let config = TestConfig { base_path };

    Ok((storage, config))
}

#[cfg(feature = "storage-adls")]
async fn create_adls_storage() -> anyhow::Result<(StorageBackend, TestConfig)> {
    let client_id = std::env::var("LAKEKEEPER_TEST__AZURE_CLIENT_ID")
        .map_err(|_| anyhow::anyhow!("LAKEKEEPER_TEST__AZURE_CLIENT_ID not set"))?;
    let tenant_id = std::env::var("LAKEKEEPER_TEST__AZURE_TENANT_ID")
        .map_err(|_| anyhow::anyhow!("LAKEKEEPER_TEST__AZURE_TENANT_ID not set"))?;
    let client_secret = std::env::var("LAKEKEEPER_TEST__AZURE_CLIENT_SECRET")
        .map_err(|_| anyhow::anyhow!("LAKEKEEPER_TEST__AZURE_CLIENT_SECRET not set"))?;

    let account = std::env::var("LAKEKEEPER_TEST__AZURE_STORAGE_ACCOUNT_NAME")
        .map_err(|_| anyhow::anyhow!("LAKEKEEPER_TEST__AZURE_STORAGE_ACCOUNT_NAME not set"))?;
    let filesystem = std::env::var("LAKEKEEPER_TEST__AZURE_STORAGE_FILESYSTEM")
        .map_err(|_| anyhow::anyhow!("LAKEKEEPER_TEST__AZURE_STORAGE_FILESYSTEM not set"))?;

    let settings = lakekeeper_io::adls::AzureSettings {
        authority_host: None,
        cloud_location: lakekeeper_io::adls::CloudLocation::Public {
            account: account.clone(),
        },
    };
    let auth = lakekeeper_io::adls::AzureAuth::ClientCredentials(
        lakekeeper_io::adls::AzureClientCredentialsAuth {
            client_id,
            client_secret,
            tenant_id,
        },
    );

    let storage = StorageBackend::Adls(
        settings
            .get_storage_client(&auth)
            .await
            .map_err(|e| anyhow::anyhow!(e))?,
    );
    let base_path = format!(
        "abfss://{filesystem}@{account}.dfs.core.windows.net/lakekeeper-io-integration-tests/{}",
        uuid::Uuid::new_v4()
    );
    let config = TestConfig { base_path };

    Ok((storage, config))
}

#[cfg(feature = "storage-gcs")]
async fn create_gcs_storage(bucket_env_var: &str) -> anyhow::Result<(StorageBackend, TestConfig)> {
    let credential = std::env::var("LAKEKEEPER_TEST__GCS_CREDENTIAL")
        .map_err(|_| anyhow::anyhow!("LAKEKEEPER_TEST__GCS_CREDENTIAL not set"))?;
    let bucket =
        std::env::var(bucket_env_var).map_err(|_| anyhow::anyhow!("{bucket_env_var} not set"))?;

    let key: lakekeeper_io::gcs::GcsServiceAccountKey = serde_json::from_str(&credential)
        .map_err(|e| anyhow::anyhow!("Failed to parse GCS service account key: {e}"))?;

    let settings = lakekeeper_io::gcs::GCSSettings {};
    let auth = lakekeeper_io::gcs::GcsAuth::ServiceAccountKey { key };

    let storage = StorageBackend::Gcs(
        settings
            .get_storage_client(&auth)
            .await
            .map_err(|e| anyhow::anyhow!(e))?,
    );
    let base_path = format!(
        "gs://{bucket}/lakekeeper-io-integration-tests/{}",
        uuid::Uuid::new_v4()
    );
    let config = TestConfig { base_path };

    Ok((storage, config))
}

/// A Hugging Face Storage Bucket below the test prefix, or `None` when the test
/// environment names no bucket.
///
/// A bucket is not a job-local service like MinIO or SeaweedFS, so the bucket and the token
/// are optional: the Hugging Face tests below run when `LAKEKEEPER_TEST__HF_BUCKET`
/// (`<namespace>/<name>`) and `LAKEKEEPER_TEST__HF_TOKEN` are set, and skip otherwise.
#[cfg(feature = "storage-hf")]
async fn create_hf_storage() -> anyhow::Result<Option<(StorageBackend, TestConfig)>> {
    // A secret that a workflow does not have arrives as an empty value, not as an unset one.
    let set = |name: &str| std::env::var(name).ok().filter(|value| !value.is_empty());
    let Some(bucket) = set("LAKEKEEPER_TEST__HF_BUCKET") else {
        return Ok(None);
    };
    let token = set("LAKEKEEPER_TEST__HF_TOKEN")
        .ok_or_else(|| anyhow::anyhow!("LAKEKEEPER_TEST__HF_TOKEN not set"))?;

    let storage = StorageBackend::Hf(lakekeeper_io::hf::HfStorage::new(
        lakekeeper_io::hf::HfAuth::AccessToken { token },
    ));
    let base_path = format!(
        "hf://buckets/{bucket}/lakekeeper-io-integration-tests/{}",
        uuid::Uuid::new_v4()
    );
    let config = TestConfig { base_path };

    Ok(Some((storage, config)))
}

/// Macro to generate parameterized tests for all available storage backends.
///
/// `except_adls:` leaves out ADLS, which creates the file when a writer opens it.
macro_rules! test_all_storages {
    ($test_name:ident, $test_fn:ident) => {
        test_all_storages!(except_adls: $test_name, $test_fn);

        pastey::paste! {
            #[cfg(feature = "storage-adls")]
            #[test]
            fn [<$test_name _adls>]() -> anyhow::Result<()> {
                execute_in_common_runtime(async {
                    let (storage, config) = create_adls_storage().await?;
                    $test_fn(&storage, &config).await
                })
            }
        }
    };
    (except_adls: $test_name:ident, $test_fn:ident) => {
        pastey::paste! {
            #[cfg(feature = "storage-in-memory")]
            #[test]
            fn [<$test_name _memory>]() -> anyhow::Result<()> {
                execute_in_common_runtime(async {
                    let (storage, config) = create_memory_storage().await?;
                    $test_fn(&storage, &config).await
                })
            }

            #[cfg(feature = "storage-s3")]
            #[test]
            fn [<$test_name _s3>]() -> anyhow::Result<()> {
                execute_in_common_runtime(async {
                    let (storage, config) = create_s3_storage().await?;
                    $test_fn(&storage, &config).await
                })
            }

            #[cfg(feature = "storage-s3")]
            #[test]
            fn [<$test_name _oss>]() -> anyhow::Result<()> {
                execute_in_common_runtime(async {
                    let (storage, config) = create_oss_storage().await?;
                    $test_fn(&storage, &config).await
                })
            }

            #[cfg(feature = "storage-gcs")]
            #[test]
            fn [<$test_name _gcs_regular>]() -> anyhow::Result<()> {
                execute_in_common_runtime(async {
                    let (storage, config) = create_gcs_storage("LAKEKEEPER_TEST__GCS_BUCKET").await?;
                    $test_fn(&storage, &config).await
                })
            }

            #[cfg(feature = "storage-gcs")]
            #[test]
            fn [<$test_name _gcs_hns>]() -> anyhow::Result<()> {
                execute_in_common_runtime(async {
                    let (storage, config) = create_gcs_storage("LAKEKEEPER_TEST__GCS_HNS_BUCKET").await?;
                    $test_fn(&storage, &config).await
                })
            }
        }
    };
}

/// Macro to generate parameterized tests for the backends that keep object versions
macro_rules! test_versioned_storages {
    ($test_name:ident, $test_fn:ident) => {
        pastey::paste! {
            #[cfg(feature = "storage-in-memory")]
            #[test]
            fn [<$test_name _memory>]() -> anyhow::Result<()> {
                execute_in_common_runtime(async {
                    let (storage, config) = create_memory_storage().await?;
                    $test_fn(&storage, &config).await
                })
            }

            #[cfg(feature = "storage-s3")]
            #[test]
            fn [<$test_name _s3_versioned>]() -> anyhow::Result<()> {
                execute_in_common_runtime(async {
                    let (storage, config) = create_s3_versioned_storage().await?;
                    $test_fn(&storage, &config).await
                })
            }
        }
    };
}

/// Test configuration for different storage backends
#[derive(Debug)]
pub struct TestConfig {
    /// Base path prefix for all test operations
    pub base_path: String,
}

impl TestConfig {
    /// Generate a unique test path with the given suffix
    pub fn test_path(&self, suffix: &str) -> String {
        let uuid = uuid::Uuid::new_v4();
        format!("{}/test-{}/{}", self.base_path, uuid, suffix)
    }

    /// Generate a unique test directory path
    pub fn test_dir_path(&self, suffix: &str) -> String {
        let uuid = uuid::Uuid::new_v4();
        format!("{}/test-dir-{}/{}/", self.base_path, uuid, suffix)
    }
}

// Generate parameterized tests for all storage backends
test_all_storages!(test_write_read, test_write_read_impl);
test_all_storages!(test_multiple_files, test_multiple_files_impl);
test_all_storages!(test_delete, test_delete_impl);
test_all_storages!(test_batch_delete, test_batch_delete_impl);
test_all_storages!(test_list, test_list_impl);
test_all_storages!(test_list_with_page_size, test_list_with_page_size_impl);
test_all_storages!(
    test_list_prefix_boundaries,
    test_list_prefix_boundaries_impl
);
test_all_storages!(test_is_directory_empty, test_is_directory_empty_impl);
test_all_storages!(test_remove_all, test_remove_all_impl);
test_all_storages!(
    test_remove_all_treats_input_as_dir,
    test_remove_all_treats_input_as_dir_impl
);
test_all_storages!(test_empty_files, test_empty_files_impl);
test_all_storages!(test_large_files, test_large_files_impl);
test_all_storages!(test_special_characters, test_special_characters_impl);
test_all_storages!(
    test_special_characters_in_url_segments,
    test_special_characters_in_url_segments_impl
);
test_all_storages!(test_error_handling, test_error_handling_impl);
test_all_storages!(
    test_delete_non_existent_files,
    test_delete_non_existent_files_impl
);
test_all_storages!(
    test_remove_all_deletes_directory,
    test_remove_all_deletes_directory_impl
);
test_all_storages!(
    test_remove_empty_directory,
    test_remove_empty_directory_impl
);
test_all_storages!(
    test_batch_delete_many_items_some_nonexistant,
    test_batch_delete_many_items_some_nonexistant_impl
);
test_all_storages!(
    test_percent_encoding_does_not_alias,
    test_percent_encoding_does_not_alias_impl
);
#[cfg(feature = "object-store")]
test_all_storages!(
    test_object_store_bridge_roundtrip,
    test_object_store_bridge_roundtrip_impl
);
test_all_storages!(
    test_list_non_existent_directory,
    test_list_non_existent_directory_impl
);
test_all_storages!(test_writer_basic, test_writer_basic_impl);
test_all_storages!(test_writer_multi_chunks, test_writer_multi_chunks_impl);
test_all_storages!(
    test_writer_large_streaming,
    test_writer_large_streaming_impl
);
test_all_storages!(
    test_writer_close_twice_errors,
    test_writer_close_twice_errors_impl
);
test_all_storages!(
    test_writer_write_after_close_errors,
    test_writer_write_after_close_errors_impl
);
test_all_storages!(test_writer_drop_cleanup, test_writer_drop_cleanup_impl);
test_all_storages!(
    except_adls: test_writer_drop_never_finalizes,
    test_writer_drop_never_finalizes_impl
);
test_all_storages!(test_read_range_basic, test_read_range_basic_impl);
test_all_storages!(test_read_range_large, test_read_range_large_impl);
test_all_storages!(test_metadata_basic, test_metadata_basic_impl);
test_all_storages!(test_metadata_not_found, test_metadata_not_found_impl);
test_all_storages!(test_exists, test_exists_impl);
test_all_storages!(
    test_writer_then_read_range,
    test_writer_then_read_range_impl
);
test_all_storages!(test_writer_then_metadata, test_writer_then_metadata_impl);
test_all_storages!(
    test_write_then_read_single_and_read,
    test_write_then_read_single_and_read_impl
);
test_all_storages!(test_read_returns_metadata, test_read_returns_metadata_impl);
test_all_storages!(
    test_read_window_boundaries,
    test_read_window_boundaries_impl
);
test_all_storages!(test_read_during_overwrite, test_read_during_overwrite_impl);
test_all_storages!(
    test_write_outcome_identifies_the_object,
    test_write_outcome_identifies_the_object_impl
);
test_versioned_storages!(test_version_history, test_version_history_impl);
test_versioned_storages!(
    test_old_version_reads_its_own_bytes,
    test_old_version_reads_its_own_bytes_impl
);
test_versioned_storages!(
    test_version_listing_pages_across_keys,
    test_version_listing_pages_across_keys_impl
);
test_versioned_storages!(
    test_tags_address_one_version,
    test_tags_address_one_version_impl
);
test_versioned_storages!(
    test_writer_close_returns_the_version,
    test_writer_close_returns_the_version_impl
);

#[cfg(feature = "storage-adls")]
#[test]
fn test_read_range_of_a_described_file_adls() -> anyhow::Result<()> {
    execute_in_common_runtime(async {
        let (storage, config) = create_adls_storage().await?;
        // ADLS reads up to 7 MiB in one request and refuses a stale `ETag` with `412`.
        test_read_range_of_a_described_file_impl(&storage, &config, 7, Some(412)).await
    })
}

#[cfg(feature = "storage-gcs")]
#[test]
fn test_read_range_of_a_described_file_gcs() -> anyhow::Result<()> {
    execute_in_common_runtime(async {
        let (storage, config) = create_gcs_storage("LAKEKEEPER_TEST__GCS_BUCKET").await?;
        // GCS reads up to 25 MiB in one request and answers a replaced generation with
        // `404`; the `ConditionNotMatch` built from it carries no status.
        test_read_range_of_a_described_file_impl(&storage, &config, 25, None).await
    })
}

/// The cleanup of a dropped writer deletes the file the writer created, also after appends, and
/// leaves a file another write put at the path since.
#[cfg(feature = "storage-adls")]
#[test]
fn test_dropped_writer_deletes_only_its_own_file_adls() -> anyhow::Result<()> {
    execute_in_common_runtime(async {
        let (storage, config) = create_adls_storage().await?;
        let own = config.test_path("dropped-writer-own.bin");
        let replaced = config.test_path("dropped-writer-replaced.bin");
        let replacement = Bytes::from_static(b"replacement");

        {
            let mut writer = storage.writer(&own).await?;
            // More than one request, so the writer appends before it is dropped.
            writer.write(generate_test_data(5)).await?;
        }
        {
            let mut writer = storage.writer(&replaced).await?;
            writer.write(generate_test_data(5)).await?;
            storage.write(&replaced, replacement.clone()).await?;
        }

        // The cleanup a dropped writer spawns gives up after 10 seconds.
        sleep(Duration::from_secs(11)).await;
        assert!(
            !storage.exists(&own).await?,
            "file {own} exists after its writer was dropped"
        );
        assert_eq!(storage.read_single(&replaced).await?, replacement);
        storage.delete(&replaced).await?;
        Ok(())
    })
}

// // Performance tests for storage backend initialization
// #[cfg(feature = "storage-in-memory")]
// #[test]
// fn test_initialization_performance_memory() -> anyhow::Result<()> {
//     execute_in_common_runtime(async {
//         test_initialization_performance_impl(|| Box::pin(create_memory_storage())).await
//     })
// }

// #[cfg(feature = "storage-s3")]
// #[test]
// fn test_initialization_performance_s3() -> anyhow::Result<()> {
//     execute_in_common_runtime(async {
//         test_initialization_performance_impl(|| Box::pin(create_s3_storage())).await
//     })
// }

// #[cfg(feature = "storage-adls")]
// #[test]
// fn test_initialization_performance_adls() -> anyhow::Result<()> {
//     execute_in_common_runtime(async {
//         test_initialization_performance_impl(|| Box::pin(create_adls_storage())).await
//     })
// }

// #[cfg(feature = "storage-gcs")]
// #[test]
// fn test_initialization_performance_gcs_regular() -> anyhow::Result<()> {
//     execute_in_common_runtime(async {
//         test_initialization_performance_impl(|| {
//             Box::pin(create_gcs_storage("LAKEKEEPER_TEST__GCS_BUCKET"))
//         })
//         .await
//     })
// }

// #[cfg(feature = "storage-gcs")]
// #[test]
// fn test_initialization_performance_gcs_hns() -> anyhow::Result<()> {
//     execute_in_common_runtime(async {
//         test_initialization_performance_impl(|| {
//             Box::pin(create_gcs_storage("LAKEKEEPER_TEST__GCS_HNS_BUCKET"))
//         })
//         .await
//     })
// }

/// Performance test implementation for storage backend initialization
#[allow(dead_code)]
async fn test_initialization_performance_impl<F, Fut>(create_storage: F) -> anyhow::Result<()>
where
    F: Fn() -> Fut + Clone,
    Fut: std::future::Future<Output = anyhow::Result<(StorageBackend, TestConfig)>>,
{
    println!("Testing storage backend initialization and write performance...");

    // First initialization (cold start)
    let start_first = Instant::now();
    let (storage1, config1) = create_storage().await?;
    let first_init_duration = start_first.elapsed();

    // Measure first write operation
    let test_path = config1.test_path("perf-test.txt");
    let test_data = Bytes::from("Performance test data");

    let start_first_write = Instant::now();
    storage1.write(&test_path, test_data.clone()).await?;
    let first_write_duration = start_first_write.elapsed();

    // Verify the write worked
    let read_data = storage1.read(&test_path).await?.bytes;
    assert_eq!(test_data, read_data);
    storage1.delete(&test_path).await?;

    // Second initialization (potential caching effects)
    let start_second = Instant::now();
    let (storage2, config2) = create_storage().await?;
    let second_init_duration = start_second.elapsed();

    // Measure second write operation
    let test_path2 = config2.test_path("perf-test-2.txt");

    let start_second_write = Instant::now();
    storage2.write(&test_path2, test_data.clone()).await?;
    let second_write_duration = start_second_write.elapsed();

    // Verify the write worked
    let read_data2 = storage2.read(&test_path2).await?.bytes;
    assert_eq!(test_data, read_data2);
    storage2.delete(&test_path2).await?;

    // Log initialization times
    println!("First initialization took: {first_init_duration:?}");
    println!("Second initialization took: {second_init_duration:?}");

    // Log write times
    println!("First write operation took: {first_write_duration:?}");
    println!("Second write operation took: {second_write_duration:?}");

    // Log the ratios to see if there's significant difference
    let init_ratio =
        first_init_duration.as_secs_f64() / second_init_duration.as_secs_f64().max(0.001);
    let write_ratio =
        first_write_duration.as_secs_f64() / second_write_duration.as_secs_f64().max(0.001);

    println!("First/Second initialization time ratio: {init_ratio:.2}x");
    println!("First/Second write time ratio: {write_ratio:.2}x");

    // Log total time for first vs second complete operation
    let total_first = first_init_duration + first_write_duration;
    let total_second = second_init_duration + second_write_duration;
    let total_ratio = total_first.as_secs_f64() / total_second.as_secs_f64().max(0.001);

    println!("Total first operation (init + write): {total_first:?}");
    println!("Total second operation (init + write): {total_second:?}");
    println!("First/Second total time ratio: {total_ratio:.2}x");

    // Basic validation that both operations succeeded
    assert!(
        first_init_duration.as_millis() > 0,
        "First initialization should take some time"
    );
    assert!(
        second_init_duration.as_millis() > 0,
        "Second initialization should take some time"
    );
    Ok(())
}

/// Basic write and read test implementation
async fn test_write_read_impl(storage: &StorageBackend, config: &TestConfig) -> anyhow::Result<()> {
    let test_path = config.test_path("basic-write-read.txt");
    let test_data = Bytes::from("Hello, World! This is a test file.");

    // Write data
    storage.write(&test_path, test_data.clone()).await?;

    // Read data back
    let read_data = storage.read(&test_path).await?.bytes;
    assert_eq!(test_data, read_data, "Read data should match written data");

    // Clean up
    storage.delete(&test_path).await?;

    // Should not be able to read after deletion
    let read_result = storage.read(&test_path).await;
    assert!(
        read_result.is_err(),
        "Reading deleted file should fail, but succeeded"
    );

    Ok(())
}

/// Test writing multiple files and reading them back implementation
async fn test_multiple_files_impl(
    storage: &StorageBackend,
    config: &TestConfig,
) -> anyhow::Result<()> {
    let test_files = vec![
        ("file1.txt", "Content of file 1"),
        ("file2.txt", "Content of file 2"),
        ("subdir/file3.txt", "Content of file 3 in subdirectory"),
    ];

    let mut written_paths = Vec::new();

    // Write all files
    for (filename, content) in &test_files {
        let path = config.test_path(filename);
        storage.write(&path, Bytes::from(*content)).await?;
        written_paths.push(path);
    }

    // Read all files back and verify content
    for (i, (_, expected_content)) in test_files.iter().enumerate() {
        let read_data = storage.read(&written_paths[i]).await?.bytes;
        let read_content = String::from_utf8(read_data.to_vec())?;
        assert_eq!(read_content, *expected_content);
    }

    // Clean up
    for path in written_paths {
        storage.delete(&path).await?;
    }

    Ok(())
}

/// Test delete operations implementation
async fn test_delete_impl(storage: &StorageBackend, config: &TestConfig) -> anyhow::Result<()> {
    let test_path = config.test_path("delete-test.txt");
    let test_data = Bytes::from("This file will be deleted");

    // Write file
    storage.write(&test_path, test_data).await?;

    // Verify file exists
    storage.read(&test_path).await?;

    // Delete file
    storage.delete(&test_path).await?;

    // Verify file is deleted (should return an error)
    let read_result = storage.read(&test_path).await;
    assert!(read_result.is_err(), "Reading deleted file should fail");

    Ok(())
}

/// Test batch delete operations implementation
async fn test_batch_delete_impl(
    storage: &StorageBackend,
    config: &TestConfig,
) -> anyhow::Result<()> {
    let test_files = vec![
        "batch-delete-1.txt",
        "batch-delete-2.txt",
        "batch-delete-3.txt",
        "subdir/batch-delete-4.txt",
    ];

    let mut written_paths = Vec::new();

    // Write all files
    for filename in &test_files {
        let path = config.test_path(filename);
        storage
            .write(&path, Bytes::from(format!("Content of {filename}")))
            .await?;
        written_paths.push(path);
    }

    // Verify all files can be read
    for path in &written_paths {
        let read_result = storage.read(path).await;
        assert!(read_result.is_ok(), "File should be readable: {path}");
    }

    // Batch delete all files
    storage.delete_batch(&written_paths).await?;

    // Verify all files are deleted
    for path in &written_paths {
        let read_result = storage.read(path).await;
        assert!(read_result.is_err(), "File should be deleted: {path}");
    }

    Ok(())
}

/// Test batch delete operations implementation
/// This test verifies that batch delete works even if some files don't exist
/// Uses parallelism for faster execution and minimal verification
async fn test_batch_delete_many_items_some_nonexistant_impl(
    storage: &StorageBackend,
    config: &TestConfig,
) -> anyhow::Result<()> {
    // Create a base directory for this test
    let base_dir = config.test_dir_path("batch-delete-mixed");

    // Define the number of files to create and delete
    const EXISTING_FILES_COUNT: usize = 1100; // Larger than single S3 batch
    const NON_EXISTENT_FILES_COUNT: usize = 200;
    const PARALLEL_BATCH_SIZE: usize = 50; // Number of files to create in parallel

    let mut written_paths = Vec::with_capacity(EXISTING_FILES_COUNT);
    let mut non_existent_paths = Vec::with_capacity(NON_EXISTENT_FILES_COUNT);

    // Prepare all paths first
    for i in 0..EXISTING_FILES_COUNT {
        let filename = format!("file-{i:04}.txt");
        let path = format!("{base_dir}{filename}");
        written_paths.push(path);
    }

    // Generate paths for non-existent files
    for i in 0..NON_EXISTENT_FILES_COUNT {
        let filename = format!("non-existent-{i:04}.txt");
        let path = format!("{base_dir}{filename}");
        non_existent_paths.push(path);
    }

    let write_futures = written_paths.iter().map(|path| {
        let path = path.clone();
        let content = Bytes::from(format!("Content of {path}"));
        let storage = storage.clone();
        async move { storage.write(&path, content).await }
    });
    let write_execution = execute_with_parallelism(write_futures, PARALLEL_BATCH_SIZE);
    tokio::pin!(write_execution);

    // Wait for all write operations to complete
    while let Some(result) = write_execution.next().await {
        result??;
    }
    println!("Write complete.");

    // Verify files exist by listing directory (much faster than reading each file)
    let mut list_stream = storage.list(&base_dir, None).await?;
    let mut listed_file_infos = Vec::new();

    while let Some(result) = list_stream.next().await {
        let file_infos = result?;
        listed_file_infos.extend(file_infos);
    }

    // Filter out directory entries (ending with '/')
    let listed_files: Vec<_> = listed_file_infos
        .iter()
        .filter(|file_info| !file_info.location().to_string().ends_with('/'))
        .collect();

    // Just verify we have at least as many files as we wrote
    assert!(
        listed_files.len() == EXISTING_FILES_COUNT,
        "Should find {} files in directory, found {}",
        EXISTING_FILES_COUNT,
        listed_files.len()
    );

    // Combine both lists for batch deletion
    let all_paths: Vec<String> = written_paths
        .iter()
        .chain(non_existent_paths.iter())
        .cloned()
        .collect();

    // Batch delete all files (including non-existent ones)
    let delete_result = storage.delete_batch(&all_paths).await;

    // The operation should succeed even with non-existent files
    assert!(
        delete_result.is_ok(),
        "Batch delete should succeed even with non-existent files"
    );

    // Verify deletion using list operation instead of individual reads
    let mut list_stream = storage.list(&base_dir, None).await?;
    let mut remaining_file_infos = Vec::new();

    while let Some(result) = list_stream.next().await {
        let file_infos = result?;
        remaining_file_infos.extend(file_infos);
    }

    // Filter out directory entries (ending with '/')
    let remaining_files: Vec<_> = remaining_file_infos
        .iter()
        .filter(|file_info| !file_info.location().to_string().ends_with('/'))
        .collect();

    assert!(
        remaining_files.is_empty(),
        "All files should be deleted, but found {} remaining files",
        remaining_files.len()
    );

    Ok(())
}

/// Test list operations implementation
async fn test_list_impl(storage: &StorageBackend, config: &TestConfig) -> anyhow::Result<()> {
    let base_dir = config.test_dir_path("list-test");
    let test_files = vec![
        "file1.txt",
        "file2.txt",
        "subdir/file3.txt",
        "subdir/nested/file4.txt",
        "other/file5.txt",
    ];

    let mut written_paths = Vec::new();

    // Write test files
    for filename in &test_files {
        let path = format!("{base_dir}{filename}");
        storage
            .write(&path, Bytes::from(format!("Content of {filename}")))
            .await?;
        written_paths.push(path);
    }

    // List all files in the base directory
    let mut list_stream = storage.list(&base_dir, None).await?;
    let mut all_file_infos = Vec::new();

    while let Some(result) = list_stream.next().await {
        let file_infos = result?;
        all_file_infos.extend(file_infos);
    }

    // Debug: print what we actually found
    println!(
        "Expected {} files, found {} files:",
        test_files.len(),
        all_file_infos.len()
    );
    for file_info in &all_file_infos {
        println!("  Found:    {}", file_info.location());
    }
    for path in &written_paths {
        println!("  Expected: {path}");
    }

    let min_expected_items = test_files.len();

    // Should have at least the minimum expected items
    assert!(
        all_file_infos.len() >= min_expected_items,
        "Should list at least {} items, found {}",
        min_expected_items,
        all_file_infos.len()
    );

    // Verify that we can find our test files in the results
    let location_strings: Vec<String> = all_file_infos
        .iter()
        .map(|file_info| file_info.location().to_string())
        .collect();

    for expected_path in &written_paths {
        assert!(
            location_strings.iter().any(|loc| loc == expected_path),
            "Should find path {expected_path} in list results"
        );
    }

    // Make sure all that was found but not expected are directories that end with a slash
    for file_info in &all_file_infos {
        if !written_paths.contains(&file_info.location().to_string()) {
            assert!(
                file_info.location().to_string().ends_with('/'),
                "Unexpected location found that is not a directory: {}",
                file_info.location(),
            );
        }
    }

    // Test listing with a more specific prefix (subdir)
    let subdir_path = format!("{base_dir}subdir/");
    let mut subdir_stream = storage.list(&subdir_path, None).await?;
    let mut subdir_locations = Vec::new();

    while let Some(result) = subdir_stream.next().await {
        let locations = result?;
        subdir_locations.extend(locations);
    }

    // Should have files in subdir (file3.txt and nested/file4.txt)
    assert!(
        subdir_locations.len() >= 2,
        "Should find at least 2 files in subdir, found {}",
        subdir_locations.len()
    );

    // Clean up
    for path in written_paths {
        storage.delete(&path).await?;
    }

    Ok(())
}

/// Test list operations with page size implementation
async fn test_list_with_page_size_impl(
    storage: &StorageBackend,
    config: &TestConfig,
) -> anyhow::Result<()> {
    let base_dir = config.test_dir_path("list-page-size-test");

    // Create a larger number of files to test pagination
    let num_files = 15;
    let mut written_paths = Vec::new();

    // Write test files
    for i in 0..num_files {
        let filename = format!("file{i:03}.txt");
        let path = format!("{base_dir}{filename}");
        storage
            .write(&path, Bytes::from(format!("Content of file {i}")))
            .await?;
        written_paths.push(path);
    }

    // Test with different page sizes
    let page_sizes = vec![3, 5, 7, 10];

    for page_size in page_sizes {
        println!("Testing with page size: {page_size}");

        let mut list_stream = storage.list(&base_dir, Some(page_size)).await?;
        let mut all_file_infos = Vec::new();
        let mut page_count = 0;

        while let Some(result) = list_stream.next().await {
            let file_infos = result?;
            page_count += 1;

            // Each page (except possibly the last) should have at most page_size items
            assert!(
                file_infos.len() <= page_size,
                "Page {page_count} has {} items, which exceeds page size {page_size}",
                file_infos.len()
            );

            // If this is not the last page, it should have exactly page_size items
            // (we can't easily check if it's the last page without consuming the stream)

            all_file_infos.extend(file_infos);
        }

        // Should have collected all our files
        assert!(
            all_file_infos.len() >= num_files,
            "Should list at least {num_files} items with page size {page_size}, found {}",
            all_file_infos.len()
        );

        // Verify we got multiple pages for smaller page sizes
        if page_size < num_files {
            assert!(
                page_count > 1,
                "With page size {page_size} and {num_files} files, should have multiple pages, got {page_count}"
            );
        }

        // Verify that we can find our test files in the results
        let location_strings: Vec<String> = all_file_infos
            .iter()
            .map(|file_info| file_info.location().to_string())
            .collect();
        for expected_path in &written_paths {
            assert!(
                location_strings.iter().any(|loc| loc == expected_path),
                "Should find path {expected_path} in paginated list results with page size {page_size}"
            );
        }
    }

    // Test with page size of 1 (edge case)
    let mut list_stream = storage.list(&base_dir, Some(1)).await?;
    let mut single_page_file_infos = Vec::new();
    let mut single_page_count = 0;

    while let Some(result) = list_stream.next().await {
        let file_infos = result?;
        single_page_count += 1;

        // Each page should have exactly 1 item (except empty pages which shouldn't happen)
        if !file_infos.is_empty() {
            assert_eq!(
                file_infos.len(),
                1,
                "With page size 1, each non-empty page should have exactly 1 item, got {}",
                file_infos.len()
            );
        }

        single_page_file_infos.extend(file_infos);
    }

    // Should have at least as many pages as files
    assert!(
        single_page_count >= num_files,
        "With page size 1, should have at least {num_files} pages, got {single_page_count}"
    );

    // Test with very large page size (should get everything in one page)
    let mut list_stream = storage.list(&base_dir, Some(1000)).await?;
    let mut large_page_file_infos = Vec::new();
    let mut large_page_count = 0;

    while let Some(result) = list_stream.next().await {
        let file_infos = result?;
        large_page_count += 1;
        large_page_file_infos.extend(file_infos);
    }

    // Should get everything in one or very few pages
    assert!(
        large_page_count <= 2,
        "With large page size, should have at most 2 pages, got {large_page_count}"
    );

    // Clean up
    for path in written_paths {
        storage.delete(&path).await?;
    }

    Ok(())
}

/// Test remove_all (recursive delete) operations implementation
async fn test_remove_all_impl(storage: &StorageBackend, config: &TestConfig) -> anyhow::Result<()> {
    let base_dir = config.test_dir_path("remove-all-test");
    let test_files = vec![
        "file1.txt",
        "file2.txt",
        "subdir/file3.txt",
        "subdir/nested/file4.txt",
        "subdir/nested/deep/file5.txt",
    ];

    let mut written_paths = Vec::new();

    // Write test files
    for filename in &test_files {
        let path = format!("{base_dir}{filename}");
        storage
            .write(&path, Bytes::from(format!("Content of {filename}")))
            .await?;
        written_paths.push(path);
    }

    // Verify files exist
    for path in &written_paths {
        storage.read(path).await?;
    }

    // Remove all files in the directory
    storage.remove_all(&base_dir).await?;

    // Wait a bit for eventual consistency (important for S3)
    sleep(Duration::from_millis(100)).await;

    // Verify all files are deleted
    for path in &written_paths {
        let read_result = storage.read(path).await;
        assert!(
            read_result.is_err(),
            "File should be deleted after remove_all: {path}"
        );
    }

    Ok(())
}

/// Test remove_all (recursive delete) operations implementation
async fn test_remove_all_treats_input_as_dir_impl(
    storage: &StorageBackend,
    config: &TestConfig,
) -> anyhow::Result<()> {
    let base_dir = config.test_dir_path("remove-all-test");
    let test_files = vec![
        "file1.txt",
        "file2.txt",
        "subdir/file3.txt",
        "subdir/nested/file4.txt",
        "subdir/nested/deep/file5.txt",
        "subdir-2/file6.txt",
        "subdir-2/nested/file7.txt",
    ];

    let mut written_paths = Vec::new();

    // Write test files
    for filename in &test_files {
        let path = format!("{base_dir}{filename}");
        storage
            .write(&path, Bytes::from(format!("Content of {filename}")))
            .await?;
        written_paths.push(path);
    }

    // Verify files exist
    for path in &written_paths {
        storage.read(path).await?;
    }

    // Remove all files in the directory
    let remove_dir = format!("{}/subdir", base_dir.trim_end_matches('/'));
    storage.remove_all(&remove_dir).await?;

    // Wait a bit for eventual consistency (important for S3)
    sleep(Duration::from_millis(100)).await;

    // Verify all files are deleted
    for path in &written_paths {
        let read_result = storage.read(path).await;
        if path.contains("subdir/") {
            assert!(
                read_result.is_err(),
                "File should be deleted after remove_all: {path}"
            );
        } else {
            assert!(
                read_result.is_ok(),
                "File should still exist outside of removed subdir: {path}"
            );
        }
    }

    Ok(())
}

/// Whether `storage` is ADLS. The `Adls` variant only exists with `storage-adls`.
fn is_adls(storage: &StorageBackend) -> bool {
    match storage {
        #[cfg(feature = "storage-adls")]
        StorageBackend::Adls(_) => true,
        _ => false,
    }
}

/// Test with empty files implementation
async fn test_empty_files_impl(
    storage: &StorageBackend,
    config: &TestConfig,
) -> anyhow::Result<()> {
    let test_path = config.test_path("empty-file.txt");
    let empty_data = Bytes::new();

    // Write empty file
    storage.write(&test_path, empty_data.clone()).await?;

    // Read empty file back
    let read = storage.read(&test_path).await?;
    let read_data = read.bytes;
    assert_eq!(read_data.len(), 0, "Empty file should have zero length");
    assert_eq!(read_data, empty_data, "Empty file content should match");
    assert_eq!(read.info.size(), Some(0), "Empty file should report size 0");
    let meta = storage.metadata(&test_path).await?;
    assert_eq!(read.info.e_tag(), meta.e_tag());

    // Clean up
    storage.delete(&test_path).await?;

    Ok(())
}

/// Test with large files (to test streaming behavior) implementation
async fn test_large_files_impl(
    storage: &StorageBackend,
    config: &TestConfig,
) -> anyhow::Result<()> {
    let test_path = config.test_path("large-file.txt");

    // Larger than one request on every backend, so the write and the read are split into parts.
    let large_data = generate_test_data(30);

    // Write large file
    storage.write(&test_path, large_data.clone()).await?;

    // Read large file back
    let read_data = storage.read(&test_path).await?.bytes;
    let read_single = storage.read_single(&test_path).await?;

    assert_eq!(
        read_data.len(),
        large_data.len(),
        "Large file size for multi-part download should match"
    );
    assert_eq!(
        read_single.len(),
        large_data.len(),
        "Large file size for single-part download should match"
    );
    assert!(
        read_single == large_data,
        "Large file content for single-part download should match"
    );
    assert!(
        read_data == large_data,
        "Large file content for multi-part download should match"
    );

    // Clean up
    storage.delete(&test_path).await?;

    Ok(())
}

/// Test operations with special characters in paths implementation
async fn test_special_characters_impl(
    storage: &StorageBackend,
    config: &TestConfig,
) -> anyhow::Result<()> {
    // Sub-delims (`!`, `=`, `-`, `_`, `.`, `+`, `*`, `'`, `$`, `,`, `;`) and
    // multibyte UTF-8 are accepted literally. Reserved chars `?` and `#`
    // are rejected by `Location::from_str` and must be percent-encoded;
    // their round-trip is covered by `test_special_characters_in_url_segments`.
    let special_files = vec![
        "file with spaces.txt",
        "file-with-dashes.txt",
        "y fl ! -_ä oats=1.2.txt",
        "file_with_underscores.txt",
        "file.with.dots.txt",
        "file-with-ue-ü.txt",
        "alpha-beta-gamma-encoded-αβγ-unicode.txt", // Unicode characters
    ];

    // Create a specific directory for this test to make listing easier
    let base_dir = config.test_dir_path("special-chars-test");
    let mut written_paths = Vec::new();

    // Write files with special characters
    for filename in &special_files {
        let path = format!("{base_dir}{filename}");
        storage
            .write(&path, Bytes::from(format!("Content of {filename}")))
            .await?;
        written_paths.push(path);
    }

    // Read all files back
    for (i, filename) in special_files.iter().enumerate() {
        let read_data = storage.read(&written_paths[i]).await?.bytes;
        let read_content = String::from_utf8(read_data.to_vec())?;
        assert_eq!(read_content, format!("Content of {filename}"));
    }

    // Test listing files with special characters
    let mut list_stream = storage.list(&base_dir, None).await?;
    let mut all_file_infos = Vec::new();

    while let Some(result) = list_stream.next().await {
        let file_infos = result?;
        all_file_infos.extend(file_infos);
    }

    // Verify all files with special characters are listed
    let listed_locations: Vec<String> = all_file_infos
        .iter()
        .map(|file_info| file_info.location().to_string())
        .collect();
    assert_eq!(
        listed_locations.len(),
        special_files.len(),
        "Number of listed files should match the number of written files"
    );

    for expected_path in &written_paths {
        assert!(
            listed_locations.iter().any(|loc| loc == expected_path),
            "Should find path {expected_path} in list results: {listed_locations:?}"
        )
    }

    // Clean up
    for path in &written_paths {
        storage.delete(path).await?;
    }

    // Ensure we cannot read any of the special character files anymore
    for (i, filename) in special_files.iter().enumerate() {
        let read_data = storage.read(&written_paths[i]).await;
        assert!(
            read_data.is_err(),
            "Reading deleted file with special characters should fail: {filename}"
        );
    }

    Ok(())
}

/// Like `test_special_characters_impl` but the special chars appear as
/// pre-percent-encoded URL segments (e.g. `%3F`, `%20`) — what
/// Lakekeeper REST receives when a client provides a URL-style location.
async fn test_special_characters_in_url_segments_impl(
    storage: &StorageBackend,
    config: &TestConfig,
) -> anyhow::Result<()> {
    // Each entry: a URL-encoded path segment that should round-trip through
    // write → read → list when used as a directory name in a URL location.
    // Positive: segments that must round-trip end-to-end.
    let positive_segments = vec![
        "%3F",     // ?
        "%22",     // "
        "x%20y",   // space in the middle
        "%20x",    // leading space
        "x%20",    // trailing space
        "x%20%20", // trailing double space
        "%2A",     // *
        "%24",     // $
        "%27",     // '
        "%2B",     // +
        "üñîçødé",
        "日本語",
    ];
    // Negative: segments that must be rejected up-front. The reasons differ
    // (Azure InvalidUri for whitespace-only; `url::Url` normalises encoded
    // dot-segments and encoded `/`) but the outcome is the same: silent
    // path divergence that we surface as a clean parse-time error.
    let negative_segments = vec![
        "%20", "%09", "%20%20", // whitespace-only
        "%2E", "%2e", "%2E%2E", "%2e%2e", // dot-segments
        "%2F",    // encoded slash
    ];

    let base_dir = config.test_dir_path("special-chars-url-segments");
    let mut written_paths = Vec::new();
    let mut failures = Vec::new();

    for seg in &positive_segments {
        let path = format!("{base_dir}{seg}/data/metadata/00000-test.metadata.json");
        match storage
            .write(&path, Bytes::from(format!("Content for {seg}")))
            .await
        {
            Ok(_) => written_paths.push((seg.to_string(), path)),
            Err(e) => failures.push(format!("write({seg}): {e}")),
        }
    }

    for (seg, path) in &written_paths {
        match storage.read(path).await {
            Ok(read) => {
                let s = String::from_utf8(read.bytes.to_vec())?;
                if s != format!("Content for {seg}") {
                    failures.push(format!("read({seg}): mismatch (got {s:?})"));
                }
            }
            Err(e) => failures.push(format!("read({seg}): {e}")),
        }
    }
    for (_, path) in &written_paths {
        let _ = storage.delete(path).await;
    }

    // The decoded-segment rejections live in `AdlsLocation` only — S3 keys
    // and GCS object names accept these chars literally, so the test is
    // ADLS-specific.
    if matches!(storage, StorageBackend::Adls(_)) {
        for seg in &negative_segments {
            let path = format!("{base_dir}{seg}/data/metadata/00000-test.metadata.json");
            match storage.write(&path, Bytes::from("x")).await {
                Ok(_) => {
                    failures.push(format!("write({seg}): expected reject, got Ok"));
                    let _ = storage.delete(&path).await;
                }
                Err(_) => { /* expected */ }
            }
        }
    }

    if !failures.is_empty() {
        anyhow::bail!(
            "{} segment(s) failed:\n  {}",
            failures.len(),
            failures.join("\n  ")
        );
    }
    Ok(())
}

/// Test error handling for invalid paths implementation
async fn test_error_handling_impl(
    storage: &StorageBackend,
    config: &TestConfig,
) -> anyhow::Result<()> {
    // Test reading non-existent file using the correct scheme for this storage backend
    let non_existent_path = config.test_path("this/file/does/not/exist.txt");
    let read_result = storage.read(&non_existent_path).await;
    assert!(
        read_result.is_err(),
        "Reading non-existent file should fail"
    );

    // Test batch delete with non-existent files using the correct scheme
    let non_existent_paths = vec![
        config.test_path("does/not/exist1.txt"),
        config.test_path("does/not/exist2.txt"),
    ];
    storage.delete_batch(&non_existent_paths).await?;

    Ok(())
}

/// Test delete non-existent files implementation
async fn test_delete_non_existent_files_impl(
    storage: &StorageBackend,
    config: &TestConfig,
) -> anyhow::Result<()> {
    let non_existent_path = config.test_path("non-existent-file.txt");
    let delete_result = storage.delete(&non_existent_path).await;
    assert!(
        delete_result.is_ok(),
        "Deleting non-existent file should not fail" // S3 natively works this way
    );
    Ok(())
}

/// Test list non-existent directory implementation
async fn test_list_non_existent_directory_impl(
    storage: &StorageBackend,
    config: &TestConfig,
) -> anyhow::Result<()> {
    let non_existent_dir = config.test_dir_path("non-existent-directory/");
    let mut list_stream = storage.list(&non_existent_dir, None).await?;
    let mut all_locations = Vec::new();
    while let Some(result) = list_stream.next().await {
        let locations = result?;
        all_locations.extend(locations);
    }

    // If the directory does not exist, we should get an empty list
    assert!(
        all_locations.is_empty(),
        "Listing non-existent directory should return no items"
    );

    Ok(())
}

async fn test_is_directory_empty_impl(
    storage: &StorageBackend,
    config: &TestConfig,
) -> anyhow::Result<()> {
    let dir = config.test_dir_path("is-empty");
    let dir = dir.trim_end_matches('/');
    assert!(storage.is_directory_empty(dir).await?);

    // A sibling whose name starts with the directory name is not inside it.
    storage
        .write(&format!("{dir}-sibling/file"), Bytes::from_static(b"x"))
        .await?;
    assert!(storage.is_directory_empty(dir).await?);

    storage
        .write(&format!("{dir}/nested/file"), Bytes::from_static(b"x"))
        .await?;
    assert!(!storage.is_directory_empty(dir).await?);
    assert!(!storage.is_directory_empty(&format!("{dir}/")).await?);

    storage.remove_all(dir).await?;
    assert!(storage.is_directory_empty(dir).await?);
    storage.remove_all(&format!("{dir}-sibling")).await?;
    Ok(())
}

/// An object whose key is not a valid `Location` makes its directory non-empty, although `list`
/// leaves it out.
#[cfg(feature = "storage-s3")]
#[test]
fn test_is_directory_empty_counts_keys_that_are_not_locations_s3() -> anyhow::Result<()> {
    execute_in_common_runtime(async {
        let (storage, config) = create_s3_storage().await?;
        let StorageBackend::S3(s3) = &storage else {
            unreachable!("create_s3_storage returns S3 storage");
        };
        let dir = config.test_dir_path("not-a-location");
        let dir = dir.trim_end_matches('/');
        let (bucket, prefix) = dir
            .strip_prefix("s3://")
            .and_then(|rest| rest.split_once('/'))
            .expect("S3 test paths are s3://bucket/key");
        let key = format!("{prefix}/a#b");
        s3.client()
            .put_object()
            .bucket(bucket)
            .key(&key)
            .body(Bytes::from_static(b"x").into())
            .send()
            .await?;

        let mut listed = Vec::new();
        let mut pages = storage.list(dir, None).await?;
        while let Some(page) = pages.next().await {
            listed.extend(page?);
        }
        assert!(listed.is_empty(), "{listed:?}");
        assert!(!storage.is_directory_empty(dir).await?);

        // `remove_all` on S3 deletes only what `list` returns.
        s3.client()
            .delete_object()
            .bucket(bucket)
            .key(&key)
            .send()
            .await?;
        assert!(storage.is_directory_empty(dir).await?);
        Ok(())
    })
}

async fn test_remove_empty_directory_impl(
    storage: &StorageBackend,
    config: &TestConfig,
) -> anyhow::Result<()> {
    #[cfg(feature = "storage-adls")]
    let hierarchical = matches!(storage, StorageBackend::Adls(_));
    #[cfg(not(feature = "storage-adls"))]
    let hierarchical = false;

    let parent_dir = config.test_dir_path("remove-empty-dir-test");
    let empty_dir = format!("{parent_dir}empty/");
    let non_empty_dir = format!("{parent_dir}non-empty/");
    let nested_file = format!("{non_empty_dir}nested/file.txt");
    let plain_file = format!("{parent_dir}plain-file");

    // Deleting the only file leaves its directory behind on hierarchical storage.
    let marker = format!("{empty_dir}marker.txt");
    storage.write(&marker, Bytes::from("marker")).await?;
    storage.delete(&marker).await?;
    storage.write(&nested_file, Bytes::from("nested")).await?;
    storage.write(&plain_file, Bytes::from("plain")).await?;

    if hierarchical {
        // Paths the request URL would resolve to `empty_dir` are rejected.
        let empty_dir_name = empty_dir.trim_end_matches('/');
        for path in [
            format!("{empty_dir_name} /"),
            format!("{parent_dir}x/..\\empty"),
        ] {
            assert!(
                storage.remove_empty_directory(&path).await.is_err(),
                "{path}"
            );
        }

        assert_eq!(
            storage.remove_empty_directory(&empty_dir).await?,
            RemoveEmptyDirectoryOutcome::Removed
        );
        let mut entries = Vec::new();
        let mut list_stream = storage.list(&parent_dir, None).await?;
        while let Some(result) = list_stream.next().await {
            entries.extend(result?.into_iter().map(|f| f.location().to_string()));
        }
        assert!(
            !entries.iter().any(|l| l.starts_with(&empty_dir)),
            "Empty directory should be removed, found: {entries:?}"
        );

        for (path, expected) in [
            (empty_dir.as_str(), RemoveEmptyDirectoryOutcome::NotFound),
            (
                non_empty_dir.as_str(),
                RemoveEmptyDirectoryOutcome::NotEmpty,
            ),
            (
                non_empty_dir.trim_end_matches('/'),
                RemoveEmptyDirectoryOutcome::NotEmpty,
            ),
            (plain_file.as_str(), RemoveEmptyDirectoryOutcome::NotFound),
        ] {
            assert_eq!(
                storage.remove_empty_directory(path).await?,
                expected,
                "{path}"
            );
        }
    } else {
        for path in [&empty_dir, &non_empty_dir, &plain_file] {
            assert_eq!(
                storage.remove_empty_directory(path).await?,
                RemoveEmptyDirectoryOutcome::Unsupported,
                "{path}"
            );
        }
    }

    assert_eq!(
        storage.read(&nested_file).await?.bytes,
        Bytes::from("nested")
    );
    assert_eq!(storage.read(&plain_file).await?.bytes, Bytes::from("plain"));

    storage.remove_all(&config.base_path).await?;
    Ok(())
}

/// Test that remove_all deletes the directory itself implementation
async fn test_remove_all_deletes_directory_impl(
    storage: &StorageBackend,
    config: &TestConfig,
) -> anyhow::Result<()> {
    // Create a unique parent directory for this test
    let parent_dir = config.test_dir_path("remove-all-dir-test");
    let target_dir = format!("{parent_dir}target-directory/");

    let test_files = vec![
        "file1.txt",
        "file2.txt",
        "subdir/file3.txt",
        "subdir/nested/file4.txt",
    ];

    let mut written_paths = Vec::new();

    // Write test files in the target directory
    for filename in &test_files {
        let path = format!("{target_dir}{filename}");
        storage
            .write(&path, Bytes::from(format!("Content of {filename}")))
            .await?;
        written_paths.push(path);
    }

    // Also create a sibling directory to ensure we don't delete too much
    let sibling_dir = format!("{parent_dir}sibling-directory/");
    let sibling_file = format!("{sibling_dir}sibling-file.txt");
    storage
        .write(&sibling_file, Bytes::from("Sibling content"))
        .await?;

    // Verify files exist before removal
    for path in &written_paths {
        storage.read(path).await?;
    }
    storage.read(&sibling_file).await?;

    // List parent directory before removal to confirm target directory exists
    let mut pre_list_stream = storage.list(&parent_dir, None).await?;
    let mut pre_file_infos = Vec::new();
    while let Some(result) = pre_list_stream.next().await {
        let file_infos = result?;
        pre_file_infos.extend(file_infos);
    }

    // Should find both target and sibling directories
    let pre_location_strings: Vec<String> = pre_file_infos
        .iter()
        .map(|file_info| file_info.location().to_string())
        .collect();
    let has_target_dir = pre_location_strings
        .iter()
        .any(|loc| loc.starts_with(&target_dir));
    let has_sibling_dir = pre_location_strings
        .iter()
        .any(|loc| loc.starts_with(&sibling_dir));

    assert!(
        has_target_dir,
        "Target directory should exist before removal"
    );
    assert!(
        has_sibling_dir,
        "Sibling directory should exist before removal"
    );

    // Remove all files and the directory itself
    storage.remove_all(&target_dir).await?;

    // Wait a bit for eventual consistency (important for S3)
    sleep(Duration::from_millis(100)).await;

    // Verify all files in target directory are deleted
    for path in &written_paths {
        let read_result = storage.read(path).await;
        assert!(
            read_result.is_err(),
            "File should be deleted after remove_all: {path}"
        );
    }

    // Verify sibling file still exists
    let sibling_read = storage.read(&sibling_file).await;
    assert!(
        sibling_read.is_ok(),
        "Sibling file should still exist after remove_all on target directory"
    );

    // List parent directory after removal to confirm target directory is gone
    let mut post_list_stream = storage.list(&parent_dir, None).await?;
    let mut post_file_infos = Vec::new();
    while let Some(result) = post_list_stream.next().await {
        let file_infos = result?;
        post_file_infos.extend(file_infos);
    }

    let post_location_strings: Vec<String> = post_file_infos
        .iter()
        .map(|file_infos| file_infos.location().to_string())
        .collect();
    let still_has_target_dir = post_location_strings
        .iter()
        .any(|loc| loc.starts_with(&target_dir));
    let still_has_sibling_dir = post_location_strings
        .iter()
        .any(|loc| loc.starts_with(&sibling_dir));

    // The target directory should be completely gone
    assert!(
        !still_has_target_dir,
        "Target directory should be completely removed after remove_all. Found locations: {post_location_strings:?}"
    );

    // The sibling directory should still exist
    assert!(
        still_has_sibling_dir,
        "Sibling directory should still exist after remove_all on target directory"
    );

    // Clean up sibling file
    storage.delete(&sibling_file).await?;

    Ok(())
}

/// Test that list operations correctly handle directory prefix boundaries
/// Ensures that when listing 'a/b/' the results contain 'a/b/c' but not 'a/b-c' or 'a/b-c/d'
async fn test_list_prefix_boundaries_impl(
    storage: &StorageBackend,
    config: &TestConfig,
) -> anyhow::Result<()> {
    // Create a test directory structure with specific paths to test boundary conditions
    let base_dir = config.test_dir_path("list-prefix-boundaries");

    // Define the test directory structure:
    // - base/dir/ (the directory we'll list)
    // - base/dir/file.txt (should be included in listing)
    // - base/dir/subdir/nested.txt (should be included in listing)
    // - base/dir-similar/file.txt (should NOT be included - different directory)
    // - base/dir-similar/subdir/file.txt (should NOT be included - different directory path)

    let files_to_create = vec![
        // Files that should be included when listing base/dir/
        "dir/file.txt",
        "dir/subdir/nested.txt",
        // Files that should NOT be included when listing base/dir/
        "dir-similar/file.txt",
        "dir-similar/subdir/file.txt",
    ];

    let mut all_paths = Vec::new();

    // Create all the test files
    for file in &files_to_create {
        let path = format!("{base_dir}{file}");
        storage
            .write(&path, Bytes::from(format!("Content of {file}")))
            .await?;
        all_paths.push(path);
    }

    for list_dir in &[format!("{base_dir}dir"), format!("{base_dir}dir/")] {
        // List contents of the specific directory
        let mut list_stream = storage.list(list_dir, None).await?;
        let mut listed_file_infos = Vec::new();

        while let Some(result) = list_stream.next().await {
            let file_infos = result?;
            listed_file_infos.extend(file_infos);
        }

        // Debug output
        // println!("Listed {} items in {}", listed_locations.len(), list_dir);
        for file_info in &listed_file_infos {
            println!("  Found: {}", file_info.location());
        }

        // Convert locations to strings for easier comparison
        let location_strings: Vec<String> = listed_file_infos
            .iter()
            .map(|file_info| file_info.location().to_string())
            .collect();

        // Verify that only the correct files are included in the results
        // Should include: base/dir/file.txt and base/dir/subdir/nested.txt
        let expected_in_dir = vec![
            format!("{base_dir}dir/file.txt"),
            format!("{base_dir}dir/subdir/nested.txt"),
            format!("{base_dir}dir/subdir/"), // The subdirectory itself might be listed
        ];

        // Check that expected files are included
        for expected_path in &expected_in_dir {
            // Skip directory entries that might not be consistently returned by all storage backends
            if expected_path.ends_with('/') {
                continue;
            }

            assert!(
                location_strings.iter().any(|loc| loc == expected_path),
                "Expected path {expected_path} should be included in list results"
            );
        }

        for listed_location in location_strings.iter() {
            if listed_location.contains("dir-similar") {
                panic!(
                    "Listed location {listed_location} should NOT be included in results for {list_dir}"
                );
            }
        }

        // Also verify that all returned paths start with the requested directory prefix
        for location in &location_strings {
            let list_dir_with_slash = format!("{}/", list_dir.trim_end_matches('/'));
            assert!(
                location.starts_with(&list_dir_with_slash),
                "Listed path {location} should start with {list_dir}"
            );
        }
    }

    // Clean up
    for path in all_paths {
        let _ = storage.delete(&path).await; // Ignore errors during cleanup
    }

    Ok(())
}

/// Write `data` through the streaming `writer` API in fixed-size slices.
async fn writer_write_in_chunks(
    storage: &StorageBackend,
    path: &str,
    data: &Bytes,
    chunk_size: usize,
) -> anyhow::Result<()> {
    let mut writer = storage.writer(path).await?;
    let mut offset = 0usize;
    while offset < data.len() {
        let end = (offset + chunk_size).min(data.len());
        writer.write(data.slice(offset..end)).await?;
        offset = end;
    }
    writer.close().await?;
    Ok(())
}

/// Streaming writer: single write call then close, content survives round-trip.
async fn test_writer_basic_impl(
    storage: &StorageBackend,
    config: &TestConfig,
) -> anyhow::Result<()> {
    let path = config.test_path("writer-basic.bin");
    let data = Bytes::from_static(b"streaming writer payload");

    let mut writer = storage.writer(&path).await?;
    writer.write(data.clone()).await?;
    writer.close().await?;

    let read_back = storage.read(&path).await?.bytes;
    assert_eq!(read_back, data);

    storage.delete(&path).await?;
    Ok(())
}

/// Streaming writer: many small write calls accumulate correctly across close.
async fn test_writer_multi_chunks_impl(
    storage: &StorageBackend,
    config: &TestConfig,
) -> anyhow::Result<()> {
    let path = config.test_path("writer-multi-chunks.bin");

    let chunks: Vec<Bytes> = (0..16u8).map(|i| Bytes::from(vec![i; 1024])).collect();
    let mut expected = bytes::BytesMut::new();
    for chunk in &chunks {
        expected.extend_from_slice(chunk);
    }
    let expected = expected.freeze();

    let mut writer = storage.writer(&path).await?;
    for chunk in chunks {
        writer.write(chunk).await?;
    }
    writer.close().await?;

    let read_back = storage.read(&path).await?.bytes;
    assert_eq!(read_back, expected);

    storage.delete(&path).await?;
    Ok(())
}

/// Streaming writer with payload large enough to trigger backend-specific
/// multipart promotion (S3/GCS at 25 MiB, ADLS at 7 MiB; 30 MiB triggers all).
async fn test_writer_large_streaming_impl(
    storage: &StorageBackend,
    config: &TestConfig,
) -> anyhow::Result<()> {
    let path = config.test_path("writer-large.bin");
    let data = generate_test_data(30);

    writer_write_in_chunks(storage, &path, &data, 8 * 1024 * 1024).await?;

    let read_back = storage.read(&path).await?.bytes;
    assert_eq!(read_back.len(), data.len());
    assert!(
        read_back == data,
        "streaming-written large file content mismatch"
    );

    storage.delete(&path).await?;
    Ok(())
}

/// Closing an already-closed writer must fail.
async fn test_writer_close_twice_errors_impl(
    storage: &StorageBackend,
    config: &TestConfig,
) -> anyhow::Result<()> {
    let path = config.test_path("writer-close-twice.bin");

    let mut writer = storage.writer(&path).await?;
    writer.write(Bytes::from_static(b"hi")).await?;
    writer.close().await?;

    let second = writer.close().await;
    assert!(second.is_err(), "second close() should fail");

    storage.delete(&path).await?;
    Ok(())
}

/// Writing after `close` must fail.
async fn test_writer_write_after_close_errors_impl(
    storage: &StorageBackend,
    config: &TestConfig,
) -> anyhow::Result<()> {
    let path = config.test_path("writer-write-after-close.bin");

    let mut writer = storage.writer(&path).await?;
    writer.write(Bytes::from_static(b"hi")).await?;
    writer.close().await?;

    let after = writer.write(Bytes::from_static(b"more")).await;
    assert!(after.is_err(), "write() after close() should fail");

    storage.delete(&path).await?;
    Ok(())
}

/// Dropping a streaming writer without `close` should(!) not leave a file at the
/// target path (best-effort `Drop` impl may fail for other reasons).
/// Writes 30 MiB to force backend-side state (S3 multipart, GCS
/// resumable session, ADLS up-front file create), then drops the writer and
/// polls every 20 ms for absence with a 10s budget — matching the
/// `DROP_CANCEL_DURATION` upper bound on the spawned cleanup task. Memory
/// backend never persists buffered bytes, so absence is immediate.
/// Unfortunately this test is flaky by its' design, so a failure is not
/// indicative for a broken `Drop` impl.
async fn test_writer_drop_cleanup_impl(
    storage: &StorageBackend,
    config: &TestConfig,
) -> anyhow::Result<()> {
    let path = config.test_path("writer-drop-cleanup.bin");
    let data = generate_test_data(30);

    {
        let mut writer = storage.writer(&path).await?;
        writer.write(data).await?;
        // Drop without close — Drop impl spawns best-effort cleanup.
    }

    let deadline = Instant::now() + Duration::from_secs(10);
    let poll_interval = Duration::from_millis(20);
    loop {
        if !storage.exists(&path).await? {
            return Ok(());
        }
        if Instant::now() >= deadline {
            return Err(anyhow::anyhow!(
                "file {path} still exists 10s after writer Drop; cleanup task did not succeed within its' budget"
            ));
        }
        sleep(poll_interval).await;
    }
}

/// Writes 30 MiB, drops the writer without closing it, and checks for 3s that the
/// object never appears: an unfinished upload must not be committed as a truncated
/// object.
async fn test_writer_drop_never_finalizes_impl(
    storage: &StorageBackend,
    config: &TestConfig,
) -> anyhow::Result<()> {
    let path = config.test_path("writer-drop-never-finalizes.bin");
    let data = generate_test_data(30);

    {
        let mut writer = storage.writer(&path).await?;
        writer.write(data).await?;
    }

    let deadline = Instant::now() + Duration::from_secs(3);
    while Instant::now() < deadline {
        assert!(
            !storage.exists(&path).await?,
            "file {path} exists after its writer was dropped without closing"
        );
        sleep(Duration::from_millis(100)).await;
    }
    Ok(())
}

/// `read_range` returns exactly the requested slice on a small file, including
/// tail-aligned, interior, and empty ranges.
async fn test_read_range_basic_impl(
    storage: &StorageBackend,
    config: &TestConfig,
) -> anyhow::Result<()> {
    let path = config.test_path("range-basic.bin");
    let data: Vec<u8> = (0..=255u8).cycle().take(4096).collect();
    let data = Bytes::from(data);
    storage.write(&path, data.clone()).await?;

    // Full range
    let full = storage.read_range(&path, 0..4096).await?;
    assert_eq!(full, data);

    // Tail-aligned
    let tail = storage.read_range(&path, 4000..4096).await?;
    assert_eq!(tail, data.slice(4000..4096));

    // Interior
    let mid = storage.read_range(&path, 100..200).await?;
    assert_eq!(mid, data.slice(100..200));

    // Empty (start == end) must yield empty bytes without backend round-trip
    let empty = storage.read_range(&path, 50..50).await?;
    assert_eq!(empty.len(), 0);

    storage.delete(&path).await?;
    Ok(())
}

/// `read_range` over a large file: small interior range and a >25 MiB span
/// that forces the parallel-chunked download path on every cloud backend.
async fn test_read_range_large_impl(
    storage: &StorageBackend,
    config: &TestConfig,
) -> anyhow::Result<()> {
    let path = config.test_path("range-large.bin");
    let data = generate_test_data(30);
    storage.write(&path, data.clone()).await?;

    // Small range near start (single fetch path)
    let head = storage.read_range(&path, 0..1024).await?;
    assert_eq!(head, data.slice(0..1024));

    // Large interior range (>25 MiB) forces parallel chunked read
    let big_range = 1024usize..(29 * 1024 * 1024);
    let big = storage
        .read_range(&path, big_range.start as u64..big_range.end as u64)
        .await?;
    let expected = data.slice(big_range.clone());
    assert_eq!(big.len(), expected.len());
    assert!(big == expected, "chunked range-read content mismatch");

    storage.delete(&path).await?;
    Ok(())
}

/// A range read of a file described by a listing or by `metadata` returns its bytes while
/// the file is unchanged, and fails with `ConditionNotMatch` and `stale_status` once the
/// file is replaced, also when the range is read in parallel chunks. `request_mib` is the
/// largest read, in MiB, the backend sends as one request.
#[cfg(any(feature = "storage-adls", feature = "storage-gcs"))]
async fn test_read_range_of_a_described_file_impl(
    storage: &StorageBackend,
    config: &TestConfig,
    request_mib: usize,
    stale_status: Option<u16>,
) -> anyhow::Result<()> {
    let dir = config.test_dir_path("pinned");
    let path = format!("{dir}object.bin");
    let old_bytes = generate_test_data(request_mib + 1);
    storage.write(&path, old_bytes.clone()).await?;

    let listed: Vec<_> = storage
        .list(&dir, None)
        .await?
        .collect::<Vec<_>>()
        .await
        .into_iter()
        .collect::<Result<Vec<_>, _>>()?
        .into_iter()
        .flatten()
        .collect();
    assert_eq!(listed.len(), 1);
    let described = [
        ("listed", listed[0].clone()),
        ("metadata", storage.metadata(&path).await?),
    ];
    // Larger than one request, so it is read in chunks.
    let large = 1..u64::try_from(request_mib * 1024 * 1024 + 2)?;
    for (source, info) in &described {
        assert_eq!(
            storage.read_range_of(&path, info, 1..4).await?,
            old_bytes.slice(1..4),
            "{source}"
        );
        let read = storage.read_range_of(&path, info, large.clone()).await?;
        assert!(
            read == old_bytes.slice(large.start as usize..large.end as usize),
            "{source}: chunked pinned range-read content mismatch"
        );
    }

    let new_bytes = Bytes::from(
        old_bytes
            .iter()
            .map(|b| b.wrapping_add(1))
            .collect::<Vec<_>>(),
    );
    storage.write(&path, new_bytes).await?;
    for (source, info) in &described {
        for range in [1..4, large.clone()] {
            let stale = storage
                .read_range_of(&path, info, range.clone())
                .await
                .map(|bytes| bytes.len());
            assert!(
                matches!(
                    &stale,
                    Err(ReadError::IOError(e))
                        if e.kind() == ErrorKind::ConditionNotMatch && e.http_status() == stale_status
                ),
                "{source}: expected ConditionNotMatch with status {stale_status:?} for {range:?}, got {stale:?}"
            );
        }
    }

    storage.delete(&path).await?;
    Ok(())
}

/// `metadata` returns size matching the bytes written and a location ending
/// with the requested suffix.
async fn test_metadata_basic_impl(
    storage: &StorageBackend,
    config: &TestConfig,
) -> anyhow::Result<()> {
    let path = config.test_path("metadata-basic.bin");
    let data = Bytes::from(vec![0xab; 4096]);
    storage.write(&path, data.clone()).await?;

    let info = storage.metadata(&path).await?;
    assert_eq!(info.size(), Some(data.len() as u64));
    // Backends may canonicalize the URL; assert the suffix matches.
    assert!(
        info.location().to_string().ends_with("metadata-basic.bin"),
        "metadata location {} does not end with expected suffix",
        info.location()
    );

    storage.delete(&path).await?;
    Ok(())
}

/// `read` returns the object bytes together with metadata that matches a
/// standalone `metadata` call — callers get `size`/`last_modified` without a
/// second round-trip.
async fn test_read_returns_metadata_impl(
    storage: &StorageBackend,
    config: &TestConfig,
) -> anyhow::Result<()> {
    let path = config.test_path("read-metadata.bin");
    let data = Bytes::from(vec![0xcd; 8192]);
    storage.write(&path, data.clone()).await?;

    let read = storage.read(&path).await?;
    assert_eq!(read.bytes, data, "read bytes should match written data");
    assert_eq!(
        read.info.size(),
        Some(data.len() as u64),
        "read should report the object size"
    );
    assert!(
        read.info
            .location()
            .to_string()
            .ends_with("read-metadata.bin"),
        "read location {} does not end with expected suffix",
        read.info.location()
    );

    // Every backend surfaces an ETag, so the agreement check below can't pass
    // vacuously via `None == None`.
    assert!(
        read.info.e_tag().is_some(),
        "backend should surface an ETag on read",
    );

    // The metadata surfaced by `read` matches a standalone `metadata` call.
    let meta = storage.metadata(&path).await?;
    assert_eq!(read.info.size(), meta.size());
    assert_eq!(read.info.last_modified(), meta.last_modified());
    assert_eq!(read.info.e_tag(), meta.e_tag());

    storage.delete(&path).await?;
    Ok(())
}

/// `read` returns every byte and the exact size for objects at and just past
/// the size a backend reads in its first request (7 MiB for ADLS, 25 MiB for
/// S3 and GCS).
async fn test_read_window_boundaries_impl(
    storage: &StorageBackend,
    config: &TestConfig,
) -> anyhow::Result<()> {
    const MIB: usize = 1024 * 1024;
    let data = generate_test_data(26);
    for size in [7 * MIB, 7 * MIB + 1, 25 * MIB, 25 * MIB + 1] {
        let path = config.test_path(&format!("read-window-{size}.bin"));
        let expected = data.slice(0..size);
        storage.write(&path, expected.clone()).await?;

        let read = storage.read(&path).await;
        let meta = storage.metadata(&path).await;
        // Deleted before the checks, so a failed check leaves no object behind.
        storage.delete(&path).await?;
        let (read, meta) = (read?, meta?);
        assert_eq!(
            read.bytes.len(),
            size,
            "read length for a {size} byte object"
        );
        assert!(
            read.bytes == expected,
            "read content for a {size} byte object"
        );
        assert_eq!(read.info.size(), Some(size as u64));
        assert_eq!(read.info.e_tag(), meta.e_tag());
        assert_eq!(read.info.last_modified(), meta.last_modified());
    }
    Ok(())
}

/// The error a `read` fails with when the object is overwritten between two of
/// its requests, or `None` if the backend never fails a read that way.
fn overwritten_during_read_kind(storage: &StorageBackend) -> Option<ErrorKind> {
    // Every request after the first is pinned to the version the first one
    // saw. The backend rejects it once an overwrite has replaced that version.
    match storage {
        #[cfg(feature = "storage-s3")]
        StorageBackend::S3(_) => Some(ErrorKind::ConditionNotMatch),
        #[cfg(feature = "storage-gcs")]
        StorageBackend::Gcs(_) => Some(ErrorKind::ConditionNotMatch),
        #[cfg(feature = "storage-adls")]
        StorageBackend::Adls(_) => Some(ErrorKind::ConditionNotMatch),
        _ => None,
    }
}

/// A `read` that races with overwrites of a multi-request object returns one
/// written version in full, or fails with the backend's overwrite error. It
/// never mixes the bytes of two versions, and its `info` describes the bytes
/// it returns.
///
/// An ADLS write creates an empty file and then appends to it, so on ADLS a
/// read during a write can also return the empty file.
async fn test_read_during_overwrite_impl(
    storage: &StorageBackend,
    config: &TestConfig,
) -> anyhow::Result<()> {
    const SIZE: usize = 30 * 1024 * 1024;
    const LAST_VERSION: u8 = 11;
    // Version `n` is `SIZE` bytes of value `n`. Every write has its own content,
    // so each ETag belongs to exactly one content, and a zero-filled gap is no
    // version.
    let version = |n: u8| Bytes::from(vec![n; SIZE]);
    let path = config.test_path("read-during-overwrite.bin");
    // Every ETag a write created, with the version it holds.
    let written = Arc::new(Mutex::new(HashMap::new()));

    // The checks run in one block, so the object is deleted whatever their outcome.
    let checked = async {
        let outcome = storage.write(&path, version(1)).await?;
        written
            .lock()
            .unwrap()
            .insert(outcome.e_tag.context("the write returns its ETag")?, 1);
        let read = storage.read(&path).await?;
        anyhow::ensure!(read.bytes == version(1), "the first version is read");

        let returns_empty_file_during_write = is_adls(storage);

        // The writer writes the next versions. After each write it waits for
        // one more read, so reads keep running during the writes even on a
        // backend whose writes are instant.
        let completed_reads = Arc::new(AtomicUsize::new(0));
        let writer = {
            let storage = storage.clone();
            let path = path.clone();
            let written = written.clone();
            let completed_reads = completed_reads.clone();
            tokio::spawn(async move {
                for n in 2..=LAST_VERSION {
                    let reads_before = completed_reads.load(Ordering::SeqCst);
                    let outcome = storage.write(&path, version(n)).await?;
                    written
                        .lock()
                        .unwrap()
                        .insert(outcome.e_tag.context("the write returns its ETag")?, n);
                    while completed_reads.load(Ordering::SeqCst) == reads_before {
                        sleep(Duration::from_millis(1)).await;
                    }
                }
                anyhow::Ok(())
            })
        };

        let expected_error = overwritten_during_read_kind(storage);
        let read_outcome = async {
            let mut read_e_tags = Vec::new();
            let mut reads = 0;
            let mut raced_reads = 0;
            while !writer.is_finished() {
                // Only the overwrite error or the empty file show that a read
                // raced a write. A clean read of any version can follow a
                // finished write.
                match storage.read(&path).await {
                    Ok(read) => {
                        anyhow::ensure!(
                            read.info.size() == Some(read.bytes.len() as u64),
                            "read reported size {:?} for {} bytes",
                            read.info.size(),
                            read.bytes.len()
                        );
                        if returns_empty_file_during_write && read.bytes.is_empty() {
                            // No write returns the ETag of the empty file.
                            raced_reads += 1;
                        } else {
                            let content = read.bytes.first().copied().unwrap_or_default();
                            anyhow::ensure!(
                                read.bytes.len() == SIZE
                                    && read.bytes.iter().all(|&byte| byte == content),
                                "read returned {} bytes that are not one written version",
                                read.bytes.len()
                            );
                            let e_tag = read.info.e_tag().context("a read returns its ETag")?;
                            read_e_tags.push((e_tag.to_string(), content));
                        }
                    }
                    Err(ReadError::IOError(e)) if Some(e.kind()) == expected_error => {
                        raced_reads += 1;
                    }
                    Err(e) => anyhow::bail!("read failed during overwrites: {e:?}"),
                }
                reads += 1;
                completed_reads.store(reads, Ordering::SeqCst);
            }
            anyhow::Ok((reads, raced_reads, read_e_tags))
        }
        .await;
        // Stop the writer if the reads failed, and wait until it has stopped.
        writer.abort();
        let write_outcome = writer.await;
        let (reads, raced_reads, read_e_tags) = read_outcome?;
        write_outcome??;

        // A read can see a new version before the writer has recorded its ETag,
        // so the ETags are checked once the writer has finished.
        let written = written.lock().unwrap().clone();
        for (e_tag, content) in &read_e_tags {
            anyhow::ensure!(
                written.get(e_tag) == Some(content),
                "ETag {e_tag} was returned with version {content}"
            );
        }
        // S3 PUTs are atomic and in-memory writes are instant, so a run can end
        // without a race. The count is logged and not asserted.
        println!(
            "{reads} reads during {} overwrites, {raced_reads} of them raced a write",
            LAST_VERSION - 1
        );

        let read = storage.read(&path).await?;
        anyhow::ensure!(
            read.bytes == version(LAST_VERSION),
            "the last written version is read"
        );
        let meta = storage.metadata(&path).await?;
        anyhow::ensure!(
            read.info.e_tag() == meta.e_tag(),
            "the final read reports the ETag of the object"
        );
        anyhow::Ok(())
    }
    .await;

    // Delete the object in every case, and return the first error.
    let deleted = storage.delete(&path).await;
    checked?;
    deleted?;
    Ok(())
}

/// `metadata` on a missing path surfaces `ErrorKind::NotFound`.
async fn test_metadata_not_found_impl(
    storage: &StorageBackend,
    config: &TestConfig,
) -> anyhow::Result<()> {
    let path = config.test_path("metadata-missing.bin");
    let result = storage.metadata(&path).await;
    match result {
        Err(ReadError::IOError(e)) if e.kind() == ErrorKind::NotFound => Ok(()),
        Err(other) => Err(anyhow::anyhow!("expected NotFound IOError, got {other:?}")),
        Ok(_) => Err(anyhow::anyhow!("expected metadata to fail on missing file")),
    }
}

/// `exists` flips false → true → false across the file lifecycle.
async fn test_exists_impl(storage: &StorageBackend, config: &TestConfig) -> anyhow::Result<()> {
    let path = config.test_path("exists.bin");

    assert!(
        !storage.exists(&path).await?,
        "file must not exist before write"
    );

    storage.write(&path, Bytes::from_static(b"hi")).await?;
    assert!(storage.exists(&path).await?, "file must exist after write");

    storage.delete(&path).await?;
    assert!(
        !storage.exists(&path).await?,
        "file must not exist after delete"
    );

    Ok(())
}

/// Mixed flow: write via streaming `writer`, then `read_range` interior bytes.
async fn test_writer_then_read_range_impl(
    storage: &StorageBackend,
    config: &TestConfig,
) -> anyhow::Result<()> {
    let path = config.test_path("writer-then-range.bin");
    let data: Vec<u8> = (0..=255u8).cycle().take(8192).collect();
    let data = Bytes::from(data);

    let mut writer = storage.writer(&path).await?;
    writer.write(data.slice(0..4096)).await?;
    writer.write(data.slice(4096..8192)).await?;
    writer.close().await?;

    let middle = storage.read_range(&path, 4000..4200).await?;
    assert_eq!(middle, data.slice(4000..4200));

    storage.delete(&path).await?;
    Ok(())
}

/// Mixed flow: write via streaming `writer` with multipart payload, then
/// `metadata` reports the correct size.
async fn test_writer_then_metadata_impl(
    storage: &StorageBackend,
    config: &TestConfig,
) -> anyhow::Result<()> {
    let path = config.test_path("writer-then-metadata.bin");
    let data = generate_test_data(30);

    writer_write_in_chunks(storage, &path, &data, 8 * 1024 * 1024).await?;

    let info = storage.metadata(&path).await?;
    assert_eq!(info.size(), Some(data.len() as u64));

    storage.delete(&path).await?;
    Ok(())
}

/// Mixed flow: bulk `write`, then read with both `read_single` and `read`
/// on a payload large enough to exercise the multipart download path.
async fn test_write_then_read_single_and_read_impl(
    storage: &StorageBackend,
    config: &TestConfig,
) -> anyhow::Result<()> {
    let path = config.test_path("write-then-reads.bin");
    let data = generate_test_data(30);
    storage.write(&path, data.clone()).await?;

    let read_single = storage.read_single(&path).await?;
    let read_multi = storage.read(&path).await?.bytes;

    assert_eq!(read_single.len(), data.len());
    assert_eq!(read_multi.len(), data.len());
    assert!(read_single == data, "read_single content mismatch");
    assert!(read_multi == data, "read content mismatch");

    storage.delete(&path).await?;
    Ok(())
}

/// Pin the byte-literal storage-key model: two paths that differ only by
/// percent-encoding of an unreserved/sub-delim character must address two
/// physically distinct objects. If any backend silently aliases them, the
/// catalog cannot rely on raw `fs_location` bytes for uniqueness — and
/// canonicalisation (or backend-specific rejection) becomes mandatory.
///
/// This is the empirical premise behind dropping `Location::from_str`
/// canonicalisation. A failure here is the signal that the byte-literal
/// model does NOT hold for the failing backend, and policy-level mitigation
/// is required for that backend specifically.
async fn test_percent_encoding_does_not_alias_impl(
    storage: &StorageBackend,
    config: &TestConfig,
) -> anyhow::Result<()> {
    // Pairs of paths that share the same URI-decoded form but differ
    // byte-for-byte. Under the byte-literal model each pair produces two
    // distinct storage objects.
    //
    // Each entry: (decoded form, percent-encoded form, label).
    // - "Abc" vs "%41bc": alphanumeric — pchar unreserved
    // - "foo-bar" vs "foo%2Dbar": `-` — pchar unreserved
    // - "foo+bar" vs "foo%2Bbar": `+` — pchar sub-delim
    // - "%3F" vs "%3f": hex case in surviving %XX
    let pairs: &[(&str, &str, &str)] = &[
        ("Abc", "%41bc", "alpha-A"),
        ("foo-bar", "foo%2Dbar", "dash"),
        ("foo+bar", "foo%2Bbar", "plus"),
        ("%3F", "%3f", "hex-case-Q"),
    ];

    let base_dir = config.test_dir_path("percent-alias-test");
    let mut failures = Vec::new();
    let mut to_cleanup = Vec::new();

    for (decoded, encoded, label) in pairs {
        let path_decoded = format!("{base_dir}{decoded}/data.bin");
        let path_encoded = format!("{base_dir}{encoded}/data.bin");

        // Distinct payloads so we can detect aliasing by content swap.
        let payload_decoded = Bytes::from(format!("DECODED:{label}"));
        let payload_encoded = Bytes::from(format!("ENCODED:{label}"));

        // Write the decoded path first, then the encoded path. If the
        // backend aliases, the second write overwrites the first.
        if let Err(e) = storage.write(&path_decoded, payload_decoded.clone()).await {
            failures.push(format!("{label}: write decoded `{decoded}` failed: {e}"));
            continue;
        }
        to_cleanup.push(path_decoded.clone());

        if let Err(e) = storage.write(&path_encoded, payload_encoded.clone()).await {
            failures.push(format!("{label}: write encoded `{encoded}` failed: {e}"));
            continue;
        }
        to_cleanup.push(path_encoded.clone());

        // Read back from the originally-written paths. If the backend
        // aliases the two, the decoded-path read returns the encoded-path
        // payload (or vice versa, depending on which write "won").
        match storage.read(&path_decoded).await.map(|r| r.bytes) {
            Ok(got) if got == payload_decoded => {} // expected — distinct
            Ok(got) if got == payload_encoded => {
                failures.push(format!(
                    "{label}: ALIAS DETECTED — decoded path `{decoded}` returned encoded payload (write to `{encoded}` overwrote it)"
                ));
            }
            Ok(got) => {
                failures.push(format!(
                    "{label}: decoded path returned unexpected payload: {got:?}"
                ));
            }
            Err(e) => failures.push(format!("{label}: read decoded `{decoded}` failed: {e}")),
        }

        match storage.read(&path_encoded).await.map(|r| r.bytes) {
            Ok(got) if got == payload_encoded => {} // expected — distinct
            Ok(got) if got == payload_decoded => {
                failures.push(format!(
                    "{label}: ALIAS DETECTED — encoded path `{encoded}` returned decoded payload"
                ));
            }
            Ok(got) => {
                failures.push(format!(
                    "{label}: encoded path returned unexpected payload: {got:?}"
                ));
            }
            Err(e) => failures.push(format!("{label}: read encoded `{encoded}` failed: {e}")),
        }
    }

    // Cleanup regardless of outcome.
    for path in to_cleanup {
        let _ = storage.delete(&path).await;
    }

    if !failures.is_empty() {
        anyhow::bail!(
            "{} percent-encoding alias check(s) failed:\n  {}",
            failures.len(),
            failures.join("\n  ")
        );
    }
    Ok(())
}

/// Round-trip through `ObjectStoreBridge` across every backend: keys are written
/// verbatim through the backend (as an iceberg writer would), then listed, read
/// and deleted through the bridge. Guards that:
/// - listed keys carrying a literal `%` round-trip unchanged (`Path::parse`, not
///   `Path::from`, so `a%20b` is not re-encoded to `a%2520b`);
/// - directory-marker entries (e.g. ADLS `sub/`) never surface as objects.
#[cfg(feature = "object-store")]
async fn test_object_store_bridge_roundtrip_impl(
    storage: &StorageBackend,
    config: &TestConfig,
) -> anyhow::Result<()> {
    use std::{str::FromStr, sync::Arc};

    use lakekeeper_io::{
        Location,
        object_store::{
            MultipartUpload, ObjectStore, ObjectStoreExt, PutPayload, path::Path as OsPath,
        },
        object_store_bridge::ObjectStoreBridge,
    };

    // Root the bridge at a unique directory (no trailing slash) for this run.
    let base_dir = config.test_dir_path("object-store-bridge");
    let base_str = base_dir.trim_end_matches('/').to_string();
    let base = Location::from_str(&base_str)?;
    let io: Arc<dyn LakekeeperStorage> = Arc::new(storage.clone());
    let bridge = ObjectStoreBridge::new(io, &base);

    // Literal `%` sequences (`%20`, `%2B`) round-trip on every backend
    // (see `test_special_characters_in_url_segments`); `sub/deep.txt` forces a
    // sub-"directory" so backends that emit directory markers are exercised.
    let names = ["plain.txt", "a%20b.txt", "pct%2Bplus.txt", "sub/deep.txt"];
    for name in &names {
        storage
            .write(
                &format!("{base_str}/{name}"),
                Bytes::from(format!("content:{name}")),
            )
            .await?;
    }

    // List through the bridge: exactly the written keys, verbatim, no markers.
    let listed: Vec<OsPath> = bridge
        .list(None)
        .collect::<Vec<_>>()
        .await
        .into_iter()
        .map(|m| m.map(|meta| meta.location))
        .collect::<Result<Vec<_>, _>>()?;
    let mut listed_str: Vec<String> = listed.iter().map(|p| p.as_ref().to_string()).collect();
    listed_str.sort();
    let mut expected: Vec<String> = names.iter().map(ToString::to_string).collect();
    expected.sort();
    assert_eq!(
        listed_str, expected,
        "bridge listing must match written keys verbatim"
    );

    // Each listed path must resolve back to its own object via `get`, and the
    // full get must report the same metadata as `head` — a real `last_modified`
    // (sourced from the read, not the epoch fallback) and the same `e_tag`.
    for path in &listed {
        let name = path.as_ref();
        let head_meta = bridge.head(path).await?;
        let got = bridge.get(path).await?;
        assert_eq!(
            got.meta.last_modified, head_meta.last_modified,
            "get and head last_modified must agree for `{name}`"
        );
        assert_ne!(
            got.meta.last_modified.timestamp(),
            0,
            "full get must report a real last_modified for `{name}`, not the epoch"
        );
        assert_eq!(
            got.meta.e_tag, head_meta.e_tag,
            "get and head e_tag must agree for `{name}`"
        );
        let bytes = got.bytes().await?;
        assert_eq!(
            &bytes[..],
            format!("content:{name}").as_bytes(),
            "round-trip get for `{name}`"
        );
    }

    // Batch delete via `delete_stream`, then confirm nothing remains.
    let del = futures::stream::iter(listed.clone().into_iter().map(Ok)).boxed();
    let deleted: Vec<OsPath> = bridge
        .delete_stream(del)
        .collect::<Vec<_>>()
        .await
        .into_iter()
        .collect::<Result<Vec<_>, _>>()?;
    // `delete_stream` yields one result per input path, in input order, so the
    // echoed paths must equal the input exactly.
    assert_eq!(
        deleted, listed,
        "delete_stream must echo the input paths in order"
    );

    let remaining = bridge.list(None).collect::<Vec<_>>().await;
    assert!(
        remaining.is_empty(),
        "all objects deleted, listing must be empty: {remaining:?}"
    );

    // Multipart upload exercises `GatedMultipartUpload` over the real backend
    // writer — the path compaction uses for files above the single-request
    // threshold. Three 10 MiB parts exceed every backend's threshold (25 MiB on
    // S3/GCS, 7 MiB on ADLS), so this is a genuine multi-part write. Each part
    // carries a distinct byte so the read-back pins the parts' order (the gate
    // chain's whole purpose), not just the total length.
    const PART_SIZE: usize = 10 * 1024 * 1024;
    let part_bytes = [0xaa_u8, 0xbb, 0xcc];
    let mp_path = OsPath::from("multipart/big.bin");
    let mut upload = bridge.put_multipart(&mp_path).await?;
    for &b in &part_bytes {
        upload
            .put_part(PutPayload::from(Bytes::from(vec![b; PART_SIZE])))
            .await?;
    }
    upload.complete().await?;
    let got = bridge.get(&mp_path).await?.bytes().await?;
    assert_eq!(
        got.len(),
        part_bytes.len() * PART_SIZE,
        "multipart object size"
    );
    for (i, &b) in part_bytes.iter().enumerate() {
        let slice = &got[i * PART_SIZE..(i + 1) * PART_SIZE];
        assert!(
            slice.iter().all(|&x| x == b),
            "multipart part {i} must read back in order as {b:#x}"
        );
    }
    bridge.delete(&mp_path).await?;

    Ok(())
}

/// Generate test data of specified size in MB
///
/// This function efficiently creates a Bytes object containing random data
/// of the specified size without allocating all of it at once.
fn generate_test_data(size_mb: usize) -> Bytes {
    use bytes::{BufMut, BytesMut};
    const CHUNK_SIZE: usize = 1024 * 1024; // 1MB chunks
    let total_size = size_mb * CHUNK_SIZE;

    let mut buffer = BytesMut::with_capacity(total_size);
    let mut rng = fastrand::Rng::with_seed(42);

    // Generate data in 1MB chunks to avoid large allocations
    let mut remaining = total_size;
    while remaining > 0 {
        let chunk_size = remaining.min(CHUNK_SIZE);
        let mut chunk = vec![0u8; chunk_size];
        rng.fill(&mut chunk);
        buffer.put_slice(&chunk);
        remaining -= chunk_size;
    }

    buffer.freeze()
}

/// Every entry `list_versions` returns under `prefix`.
#[cfg(any(
    feature = "storage-in-memory",
    feature = "storage-s3",
    feature = "storage-gcs"
))]
async fn all_versions(
    storage: &StorageBackend,
    prefix: &str,
) -> anyhow::Result<Vec<ObjectVersionEntry>> {
    let pages: Vec<Result<Vec<ObjectVersionEntry>, IOError>> =
        storage.list_versions(prefix, None).await?.collect().await;
    let mut entries = Vec::new();
    for page in pages {
        entries.extend(page?);
    }
    Ok(entries)
}

fn assert_unsupported_read(result: Result<impl std::fmt::Debug, ReadError>) {
    assert!(
        matches!(&result, Err(ReadError::IOError(e)) if e.kind() == ErrorKind::Unsupported),
        "expected Unsupported, got {result:?}"
    );
}

#[cfg(any(feature = "storage-adls", feature = "storage-gcs"))]
fn assert_unsupported_write(result: Result<(), lakekeeper_io::WriteError>) {
    assert!(
        matches!(&result, Err(lakekeeper_io::WriteError::IOError(e)) if e.kind() == ErrorKind::Unsupported),
        "expected Unsupported, got {result:?}"
    );
}

#[cfg(any(
    feature = "storage-in-memory",
    feature = "storage-s3",
    feature = "storage-gcs"
))]
fn assert_read_not_found(result: Result<impl std::fmt::Debug, ReadError>) {
    assert!(
        matches!(&result, Err(ReadError::IOError(e)) if e.kind() == ErrorKind::NotFound),
        "expected NotFound, got {result:?}"
    );
}

/// The identity a write returns is the one `metadata`, `list` and `list_versions` report
/// for the same object.
async fn test_write_outcome_identifies_the_object_impl(
    storage: &StorageBackend,
    config: &TestConfig,
) -> anyhow::Result<()> {
    let dir = config.test_dir_path("identity");
    let path = format!("{dir}object.bin");
    let outcome = storage.write(&path, Bytes::from("identity")).await?;
    assert!(
        outcome.e_tag.is_some(),
        "write returned no ETag: {outcome:?}"
    );

    let metadata = storage.metadata(&path).await?;
    assert_eq!(metadata.e_tag(), outcome.e_tag.as_deref());
    assert_eq!(metadata.version(), outcome.version.as_deref());

    let listed: Vec<_> = storage
        .list(&dir, None)
        .await?
        .collect::<Vec<_>>()
        .await
        .into_iter()
        .collect::<Result<Vec<_>, _>>()?
        .into_iter()
        .flatten()
        .collect();
    assert_eq!(listed.len(), 1);

    match storage {
        #[cfg(feature = "storage-adls")]
        StorageBackend::Adls(_) => {
            // ADLS listings carry the ETag and no version.
            assert_eq!(listed[0].e_tag(), outcome.e_tag.as_deref());
            assert_eq!(listed[0].version(), None);
            assert_unsupported_read(storage.list_versions(&dir, None).await.map(|_| ()));
            assert_unsupported_read(storage.list_soft_deleted(&dir, None).await.map(|_| ()));
            assert_unsupported_read(storage.read_version(&path, "1").await);
            assert_unsupported_read(storage.read_range_version(&path, "1", 0..1).await);
            assert_unsupported_read(storage.metadata_version(&path, "1").await);
            assert_unsupported_read(storage.get_tags(&path, Some("1")).await);
            assert_unsupported_write(storage.put_tags(&path, Some("1"), &ObjectTags::new()).await);
            assert_unsupported_write(storage.remove_tags(&path, Some("1")).await);
        }
        #[cfg(feature = "storage-gcs")]
        StorageBackend::Gcs(_) => {
            // GCS lists the generation; it is the version.
            assert_eq!(listed[0].e_tag(), outcome.e_tag.as_deref());
            assert_eq!(listed[0].version(), outcome.version.as_deref());
            let version = outcome.version.clone().expect("GCS reports a generation");
            let versions = all_versions(storage, &dir).await?;
            assert_eq!(versions.len(), 1);
            assert_eq!(versions[0].version(), version);
            assert!(versions[0].is_latest());
            assert_eq!(
                storage.read_version(&path, &version).await?.bytes,
                Bytes::from("identity")
            );
            assert_eq!(
                storage.read_range_version(&path, &version, 1..4).await?,
                Bytes::from("den")
            );
            assert_eq!(
                storage.metadata_version(&path, &version).await?.version(),
                Some(version.as_str())
            );
            // A generation the object does not have is not read as the current one.
            let other = (version.parse::<i64>()? + 1).to_string();
            assert_read_not_found(storage.read_version(&path, &other).await);
            assert_read_not_found(storage.read_range_version(&path, &other, 1..4).await);
            assert_unsupported_read(storage.get_tags(&path, Some(version.as_str())).await);
            assert_unsupported_write(
                storage
                    .put_tags(&path, Some(version.as_str()), &ObjectTags::new())
                    .await,
            );
            assert_unsupported_write(storage.remove_tags(&path, Some(version.as_str())).await);
        }
        #[cfg(feature = "storage-in-memory")]
        StorageBackend::Memory(_) => {
            // Like S3, a listing carries the ETag and no version.
            assert_eq!(listed[0].e_tag(), outcome.e_tag.as_deref());
            assert_eq!(listed[0].version(), None);
            let version = outcome.version.clone().expect("memory reports a version");
            let versions = all_versions(storage, &dir).await?;
            assert_eq!(versions.len(), 1);
            assert_eq!(versions[0].version(), version);
            assert!(versions[0].is_latest());
            assert_unsupported_read(storage.list_soft_deleted(&dir, None).await.map(|_| ()));
        }
        #[cfg(feature = "storage-hf")]
        StorageBackend::Hf(_) => {
            // A bucket reports no ETag for a write, so this test does not cover it.
            unreachable!("Hugging Face storage is not part of `test_all_storages!`")
        }
        #[cfg(feature = "storage-s3")]
        StorageBackend::S3(_) => {
            // S3 listings carry the ETag and no version.
            assert_eq!(listed[0].e_tag(), outcome.e_tag.as_deref());
            assert_eq!(listed[0].version(), None);
            // The `_s3` and `_oss` buckets are unversioned: the write gets no version id,
            // and version listing reports the object as version "null".
            assert_eq!(outcome.version, None);
            let versions = all_versions(storage, &dir).await?;
            assert_eq!(versions.len(), 1);
            assert_eq!(versions[0].version(), "null");
            assert!(versions[0].is_latest());
            assert_unsupported_read(storage.list_soft_deleted(&dir, None).await.map(|_| ()));
        }
    }

    storage.delete(&path).await?;
    Ok(())
}

/// Deleted objects are listed among the soft-deleted generations, with the generations
/// their writes returned, in key order.
#[cfg(feature = "storage-gcs")]
async fn test_soft_deleted_versions_impl(
    storage: &StorageBackend,
    config: &TestConfig,
) -> anyhow::Result<()> {
    let dir = config.test_dir_path("soft-deleted");
    let mut written = Vec::new();
    for name in ["a.bin", "b.bin"] {
        let path = format!("{dir}{name}");
        let outcome = storage.write(&path, Bytes::from("soft-deleted")).await?;
        written.push((path, outcome));
    }
    let pages: Vec<Result<Vec<SoftDeletedVersion>, IOError>> =
        storage.list_soft_deleted(&dir, None).await?.collect().await;
    assert_eq!(
        pages.into_iter().collect::<Result<Vec<_>, _>>()?.concat(),
        vec![]
    );
    for (path, _) in &written {
        storage.delete(path).await?;
    }
    // A deleted sibling whose name extends the prefix's last segment.
    let sibling = format!("{}-sibling/c.bin", dir.trim_end_matches('/'));
    storage.write(&sibling, Bytes::from("outside")).await?;
    storage.delete(&sibling).await?;

    // Paging continues after the last entry of each page, and the listing stays inside
    // the prefix, given with or without its trailing slash.
    let pages: Vec<Result<Vec<SoftDeletedVersion>, IOError>> = storage
        .list_soft_deleted(dir.trim_end_matches('/'), Some(1))
        .await?
        .collect()
        .await;
    let pages = pages.into_iter().collect::<Result<Vec<_>, _>>()?;
    assert_eq!(pages.iter().map(Vec::len).collect::<Vec<_>>(), vec![1, 1]);
    for (entry, (path, outcome)) in pages.concat().iter().zip(&written) {
        assert_eq!(entry.location.as_str(), path);
        assert_eq!(Some(entry.version.as_str()), outcome.version.as_deref());
        assert_eq!(entry.size, Some(12));
        let soft_delete_time = entry.soft_delete_time.expect("GCS reports the delete time");
        let hard_delete_time = entry.hard_delete_time.expect("GCS reports the purge time");
        assert!(soft_delete_time < hard_delete_time, "{entry:?}");
    }
    // Only soft delete keeps them.
    assert!(all_versions(storage, &dir).await?.is_empty());
    Ok(())
}

#[cfg(feature = "storage-gcs")]
#[test]
fn test_soft_deleted_versions_gcs_regular() -> anyhow::Result<()> {
    execute_in_common_runtime(async {
        let (storage, config) = create_gcs_storage("LAKEKEEPER_TEST__GCS_BUCKET").await?;
        test_soft_deleted_versions_impl(&storage, &config).await
    })
}

#[cfg(feature = "storage-gcs")]
#[test]
fn test_soft_deleted_versions_gcs_hns() -> anyhow::Result<()> {
    execute_in_common_runtime(async {
        let (storage, config) = create_gcs_storage("LAKEKEEPER_TEST__GCS_HNS_BUCKET").await?;
        test_soft_deleted_versions_impl(&storage, &config).await
    })
}

/// Write, overwrite and delete one key: both versions stay readable and listed, with the
/// ids the writes returned, under a delete marker.
#[cfg(any(feature = "storage-in-memory", feature = "storage-s3"))]
async fn test_version_history_impl(
    storage: &StorageBackend,
    config: &TestConfig,
) -> anyhow::Result<()> {
    let dir = config.test_dir_path("history");
    let path = format!("{dir}object.bin");
    let first = storage.write(&path, Bytes::from("first")).await?;
    // Larger than one request, so the overwrite is a multipart upload.
    let second_bytes = generate_test_data(30);
    let second = storage.write(&path, second_bytes.clone()).await?;
    storage.delete(&path).await?;

    let first_version = first.version.clone().expect("versioned write");
    let second_version = second.version.clone().expect("versioned write");
    assert_ne!(first_version, second_version);

    let entries = all_versions(storage, &dir).await?;
    assert_eq!(entries.len(), 3, "{entries:?}");
    // Paging continues after the last entry of each page.
    let pages: Vec<Result<Vec<ObjectVersionEntry>, IOError>> =
        storage.list_versions(&dir, Some(1)).await?.collect().await;
    let pages = pages.into_iter().collect::<Result<Vec<_>, _>>()?;
    assert_eq!(
        pages.iter().map(Vec::len).collect::<Vec<_>>(),
        vec![1, 1, 1]
    );
    assert_eq!(pages.concat(), entries);
    let ObjectVersionEntry::DeleteMarker(marker) = &entries[0] else {
        panic!("expected the delete marker first, got {:?}", entries[0]);
    };
    assert!(marker.is_latest);
    assert_eq!(marker.location.as_str(), path);
    let mut summary = Vec::new();
    for entry in &entries[1..] {
        let ObjectVersionEntry::Version(v) = entry else {
            panic!("expected a version, got {entry:?}");
        };
        summary.push((v.version.clone(), v.e_tag.clone(), v.size, v.is_latest));
    }
    assert_eq!(
        summary,
        vec![
            (
                second_version.clone(),
                second.e_tag.clone(),
                Some(second_bytes.len() as u64),
                false
            ),
            (first_version.clone(), first.e_tag.clone(), Some(5), false),
        ]
    );

    assert_read_not_found(storage.read(&path).await);
    // A delete marker is a version id with no object behind it.
    assert_read_not_found(storage.read_version(&path, &marker.version).await);
    assert_read_not_found(storage.metadata_version(&path, &marker.version).await);
    assert_read_not_found(storage.get_tags(&path, Some(marker.version.as_str())).await);
    // A value that is no version id of the store is refused, not looked up.
    let refused = storage.read_version(&path, "not-a-version").await;
    assert!(
        matches!(&refused, Err(ReadError::IOError(e)) if e.kind() == ErrorKind::ConditionNotMatch),
        "expected ConditionNotMatch, got {refused:?}"
    );

    let read = storage.read_version(&path, &first_version).await?;
    assert_eq!(read.bytes, Bytes::from("first"));
    assert_eq!(read.info.version(), Some(first_version.as_str()));
    let info = storage.metadata_version(&path, &first_version).await?;
    assert_eq!(info.e_tag(), first.e_tag.as_deref());
    assert_eq!(info.size(), Some(5));
    let read = storage.read_version(&path, &second_version).await?;
    assert_eq!(read.bytes, second_bytes);
    // Larger than one request, so the range is read in pinned parallel chunks.
    let range = 1..29 * 1024 * 1024;
    assert_eq!(
        storage
            .read_range_version(&path, &second_version, range.clone())
            .await?,
        second_bytes.slice(range.start as usize..range.end as usize)
    );
    assert_eq!(
        storage
            .read_range_version(&path, &first_version, 1..4)
            .await?,
        Bytes::from("irs")
    );
    Ok(())
}

/// An old version reads back its own bytes while a newer version is current, also when the
/// read is split into parallel chunks.
#[cfg(any(feature = "storage-in-memory", feature = "storage-s3"))]
async fn test_old_version_reads_its_own_bytes_impl(
    storage: &StorageBackend,
    config: &TestConfig,
) -> anyhow::Result<()> {
    let path = config.test_path("overwritten.bin");
    // Larger than one request, so the reads below are split into chunks.
    let old_bytes = generate_test_data(30);
    let new_bytes = Bytes::from(
        old_bytes
            .iter()
            .map(|b| b.wrapping_add(1))
            .collect::<Vec<_>>(),
    );
    let old = storage
        .write(&path, old_bytes.clone())
        .await?
        .version
        .expect("versioned write");
    let new = storage
        .write(&path, new_bytes.clone())
        .await?
        .version
        .expect("versioned write");

    let read = storage.read_version(&path, &old).await?;
    assert_eq!(read.bytes, old_bytes);
    assert_eq!(read.info.version(), Some(old.as_str()));
    let range = 1..29 * 1024 * 1024;
    assert_eq!(
        storage
            .read_range_version(&path, &old, range.clone())
            .await?,
        old_bytes.slice(range.start as usize..range.end as usize)
    );
    let current = storage.read(&path).await?;
    assert_eq!(current.bytes, new_bytes);
    assert_eq!(current.info.version(), Some(new.as_str()));
    storage.delete(&path).await?;
    Ok(())
}

/// Version listing pages split the versions of several keys; the pages hold every version
/// once, and the listing stays inside its prefix.
#[cfg(any(feature = "storage-in-memory", feature = "storage-s3"))]
async fn test_version_listing_pages_across_keys_impl(
    storage: &StorageBackend,
    config: &TestConfig,
) -> anyhow::Result<()> {
    let base = config.test_dir_path("paging");
    let dir = format!("{base}dir/");
    let mut expected = Vec::new();
    for key in ["a", "b", "c"] {
        let path = format!("{dir}{key}");
        let mut written = Vec::new();
        for content in ["one", "two"] {
            let outcome = storage.write(&path, Bytes::from(content)).await?;
            written.push(outcome.version.expect("versioned write"));
        }
        written.reverse();
        expected.extend(written.into_iter().map(|version| (path.clone(), version)));
    }
    // A sibling whose name extends the prefix's last segment.
    storage
        .write(&format!("{base}dirty/a"), Bytes::from("outside"))
        .await?;

    let summary = |entries: &[ObjectVersionEntry]| {
        entries
            .iter()
            .map(|entry| (entry.location().to_string(), entry.version().to_string()))
            .collect::<Vec<_>>()
    };
    let without_slash = dir.trim_end_matches('/');
    assert_eq!(
        summary(&all_versions(storage, without_slash).await?),
        expected
    );
    let pages: Vec<Result<Vec<ObjectVersionEntry>, IOError>> =
        storage.list_versions(&dir, Some(4)).await?.collect().await;
    let pages = pages.into_iter().collect::<Result<Vec<_>, _>>()?;
    assert_eq!(pages.iter().map(Vec::len).collect::<Vec<_>>(), vec![4, 2]);
    assert_eq!(summary(&pages.concat()), expected);
    Ok(())
}

/// A tag put on an overwritten version stays on that version.
#[cfg(any(feature = "storage-in-memory", feature = "storage-s3"))]
async fn test_tags_address_one_version_impl(
    storage: &StorageBackend,
    config: &TestConfig,
) -> anyhow::Result<()> {
    let path = config.test_path("tagged.bin");
    let first = storage
        .write(&path, Bytes::from("first"))
        .await?
        .version
        .expect("versioned write");
    let second = storage
        .write(&path, Bytes::from("second"))
        .await?
        .version
        .expect("versioned write");
    let tags = ObjectTags::from([
        ("state".to_string(), "expired".to_string()),
        ("owner".to_string(), "io-tests".to_string()),
    ]);

    storage.put_tags(&path, Some(first.as_str()), &tags).await?;
    assert_eq!(storage.get_tags(&path, Some(first.as_str())).await?, tags);
    assert_eq!(
        storage.get_tags(&path, Some(second.as_str())).await?,
        ObjectTags::new()
    );

    // A put replaces the whole tag set.
    let replacement = ObjectTags::from([("state".to_string(), "kept".to_string())]);
    storage
        .put_tags(&path, Some(first.as_str()), &replacement)
        .await?;
    assert_eq!(
        storage.get_tags(&path, Some(first.as_str())).await?,
        replacement
    );

    storage.remove_tags(&path, Some(first.as_str())).await?;
    assert_eq!(
        storage.get_tags(&path, Some(first.as_str())).await?,
        ObjectTags::new()
    );

    // Without a version, the tags address the current object.
    storage.put_tags(&path, None, &tags).await?;
    assert_eq!(storage.get_tags(&path, Some(second.as_str())).await?, tags);
    assert_eq!(storage.get_tags(&path, None).await?, tags);

    storage.delete(&path).await?;
    Ok(())
}

/// The streaming writer's `close` returns the version it created, for a single request
/// and for a multipart or resumable upload.
#[cfg(any(
    feature = "storage-in-memory",
    feature = "storage-s3",
    feature = "storage-gcs"
))]
async fn test_writer_close_returns_the_version_impl(
    storage: &StorageBackend,
    config: &TestConfig,
) -> anyhow::Result<()> {
    for (name, size_mb) in [("small.bin", 1), ("multipart.bin", 30)] {
        let path = config.test_path(name);
        let data = generate_test_data(size_mb);
        let mut writer = storage.writer(&path).await?;
        writer.write(data.clone()).await?;
        let outcome = writer.close().await?;
        let version = outcome.version.clone().expect("versioned write");

        let read = storage.read_version(&path, &version).await?;
        assert_eq!(read.bytes, data);
        assert_eq!(read.info.e_tag(), outcome.e_tag.as_deref());
        assert_eq!(read.info.version(), Some(version.as_str()));
        storage.delete(&path).await?;
    }
    Ok(())
}

/// GCS reports a generation for every write, on any bucket.
#[cfg(feature = "storage-gcs")]
#[test]
fn test_writer_close_returns_the_version_gcs_regular() -> anyhow::Result<()> {
    execute_in_common_runtime(async {
        let (storage, config) = create_gcs_storage("LAKEKEEPER_TEST__GCS_BUCKET").await?;
        test_writer_close_returns_the_version_impl(&storage, &config).await
    })
}

#[cfg(feature = "storage-gcs")]
#[test]
fn test_writer_close_returns_the_version_gcs_hns() -> anyhow::Result<()> {
    execute_in_common_runtime(async {
        let (storage, config) = create_gcs_storage("LAKEKEEPER_TEST__GCS_HNS_BUCKET").await?;
        test_writer_close_returns_the_version_impl(&storage, &config).await
    })
}

/// On an unversioned S3 bucket a write reports no version.
#[cfg(feature = "storage-s3")]
#[test]
fn test_unversioned_write_has_no_version_s3() -> anyhow::Result<()> {
    execute_in_common_runtime(async {
        let (storage, config) = create_s3_storage().await?;
        let dir = config.test_dir_path("unversioned");
        let path = format!("{dir}object.bin");
        let small = storage.write(&path, Bytes::from("small")).await?;
        let multipart = storage.write(&path, generate_test_data(30)).await?;
        let mut writer = storage.writer(&path).await?;
        writer.write(Bytes::from("streamed")).await?;
        let streamed = writer.close().await?;
        assert_eq!(
            (small.version, multipart.version, streamed.version.clone()),
            (None, None, None)
        );
        assert_eq!(storage.metadata(&path).await?.version(), None);

        // The object is listed as version "null", which reads it.
        let versions = all_versions(&storage, &dir).await?;
        assert_eq!(versions.len(), 1);
        assert_eq!(versions[0].version(), "null");
        assert!(versions[0].is_latest());
        let read = storage.read_version(&path, "null").await?;
        assert_eq!(read.bytes, Bytes::from("streamed"));
        assert_eq!(read.info.e_tag(), streamed.e_tag.as_deref());
        storage.delete(&path).await?;
        Ok(())
    })
}

/// The multipart uploads pending under `path`.
#[cfg(feature = "storage-s3")]
async fn pending_uploads(
    storage: &lakekeeper_io::s3::S3Storage,
    path: &str,
) -> anyhow::Result<usize> {
    let (bucket, key) = path
        .strip_prefix("s3://")
        .and_then(|rest| rest.split_once('/'))
        .ok_or_else(|| anyhow::anyhow!("not an S3 path: {path}"))?;
    let uploads = storage
        .client()
        .list_multipart_uploads()
        .bucket(bucket)
        .prefix(key)
        .send()
        .await?;
    Ok(uploads.uploads().len())
}

/// Waits until no multipart upload is pending under `path`, and fails after 20 seconds:
/// the abort of a dropped upload is limited to 10 seconds.
#[cfg(feature = "storage-s3")]
async fn assert_no_pending_upload(
    storage: &lakekeeper_io::s3::S3Storage,
    path: &str,
) -> anyhow::Result<()> {
    let deadline = Instant::now() + Duration::from_secs(20);
    while pending_uploads(storage, path).await? != 0 {
        assert!(
            Instant::now() < deadline,
            "multipart upload for {path} still pending 20s after it was dropped"
        );
        sleep(Duration::from_millis(50)).await;
    }
    Ok(())
}

/// An S3 request a [`RequestHold`] can hold.
#[cfg(feature = "storage-s3")]
#[derive(Debug, Clone, Copy)]
enum S3Request {
    CreateMultipartUpload,
    UploadPart,
    CompleteMultipartUpload,
}

#[cfg(feature = "storage-s3")]
impl S3Request {
    fn matches(self, request: &aws_smithy_runtime_api::client::orchestrator::HttpRequest) -> bool {
        let query = request.uri().split_once('?').map_or("", |(_, query)| query);
        let has_param = |name: &str| {
            query
                .split('&')
                .any(|param| param.split('=').next() == Some(name))
        };
        match self {
            Self::CreateMultipartUpload => request.method() == "POST" && has_param("uploads"),
            Self::UploadPart => request.method() == "PUT" && has_param("partNumber"),
            Self::CompleteMultipartUpload => request.method() == "POST" && has_param("uploadId"),
        }
    }
}

/// Where a [`RequestHold`] holds a request.
#[cfg(feature = "storage-s3")]
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum HoldPoint {
    /// Before it is sent: the store has not handled it.
    BeforeSending,
    /// After its response arrived: the store has handled it.
    AfterResponse,
}

/// Holds one kind of S3 request until released, so a test can drop a future while such a
/// request is in flight.
#[cfg(feature = "storage-s3")]
#[derive(Debug)]
struct RequestHold {
    request: std::sync::Mutex<Option<(S3Request, HoldPoint)>>,
    reached: tokio::sync::Notify,
    released: tokio::sync::Semaphore,
}

#[cfg(feature = "storage-s3")]
impl RequestHold {
    fn new() -> std::sync::Arc<Self> {
        std::sync::Arc::new(Self {
            request: std::sync::Mutex::new(None),
            reached: tokio::sync::Notify::new(),
            released: tokio::sync::Semaphore::new(0),
        })
    }

    /// Holds the requests of kind `request` at `point` from now on.
    fn hold(&self, request: S3Request, point: HoldPoint) {
        *self.request.lock().unwrap() = Some((request, point));
    }

    /// Where `request` is held, if it is.
    fn point(
        &self,
        request: &aws_smithy_runtime_api::client::orchestrator::HttpRequest,
    ) -> Option<HoldPoint> {
        let held = *self.request.lock().unwrap();
        held.filter(|(kind, _)| kind.matches(request))
            .map(|(_, point)| point)
    }

    /// Waits until a request is held.
    async fn reached(&self) {
        self.reached.notified().await;
    }

    /// Holds the calling request until [`Self::release`].
    async fn wait(&self) {
        self.reached.notify_one();
        // Fails once the hold is released.
        let _ = self.released.acquire().await;
    }

    /// Lets every held and later request through.
    fn release(&self) {
        self.released.close();
    }
}

/// HTTP connector whose requests a [`RequestHold`] can hold.
#[cfg(feature = "storage-s3")]
#[derive(Debug)]
struct HoldingConnector {
    inner: aws_smithy_runtime_api::client::http::SharedHttpConnector,
    hold: std::sync::Arc<RequestHold>,
}

#[cfg(feature = "storage-s3")]
impl aws_smithy_runtime_api::client::http::HttpConnector for HoldingConnector {
    fn call(
        &self,
        request: aws_smithy_runtime_api::client::orchestrator::HttpRequest,
    ) -> aws_smithy_runtime_api::client::http::HttpConnectorFuture {
        let point = self.hold.point(&request);
        let (inner, hold) = (self.inner.clone(), self.hold.clone());
        aws_smithy_runtime_api::client::http::HttpConnectorFuture::new(async move {
            if point == Some(HoldPoint::BeforeSending) {
                hold.wait().await;
            }
            let response = inner.call(request).await?;
            if point == Some(HoldPoint::AfterResponse) {
                hold.wait().await;
            }
            Ok(response)
        })
    }
}

/// S3 storage like [`create_s3_storage`] whose requests `hold` can hold.
#[cfg(feature = "storage-s3")]
async fn create_s3_storage_holding(
    hold: &std::sync::Arc<RequestHold>,
) -> anyhow::Result<(lakekeeper_io::s3::S3Storage, TestConfig)> {
    use aws_smithy_runtime_api::client::http::{HttpClient as _, SharedHttpConnector};

    let (storage, config) = create_s3_client_storage_in("LAKEKEEPER_TEST__S3_BUCKET").await?;
    let s3_config = storage.client().config();
    let inner = s3_config
        .http_client()
        .ok_or_else(|| anyhow::anyhow!("S3 client has no HTTP client"))?;
    let hold = hold.clone();
    let http_client =
        aws_smithy_runtime_api::client::http::http_client_fn(move |settings, components| {
            SharedHttpConnector::new(HoldingConnector {
                inner: inner.http_connector(settings, components),
                hold: hold.clone(),
            })
        });
    let client =
        aws_sdk_s3::Client::from_conf(s3_config.to_builder().http_client(http_client).build());
    Ok((lakekeeper_io::s3::S3Storage::new(client, None), config))
}

/// A streaming multipart write dropped before `close` leaves no pending upload.
#[cfg(feature = "storage-s3")]
#[test]
fn test_dropped_writer_leaves_no_multipart_upload_s3() -> anyhow::Result<()> {
    execute_in_common_runtime(async {
        let (storage, config) = create_s3_client_storage_in("LAKEKEEPER_TEST__S3_BUCKET").await?;
        let path = config.test_path("dropped.bin");
        {
            let mut writer = storage.writer(&path).await?;
            // More than one request, so the writer has started a multipart upload.
            writer.write(generate_test_data(30)).await?;
            assert_eq!(pending_uploads(&storage, &path).await?, 1);
        }
        assert_no_pending_upload(&storage, &path).await
    })
}

/// A streaming writer dropped while it starts its multipart upload leaves no pending upload.
#[cfg(feature = "storage-s3")]
#[test]
fn test_writer_dropped_while_starting_leaves_no_multipart_upload_s3() -> anyhow::Result<()> {
    execute_in_common_runtime(async {
        let hold = RequestHold::new();
        let (storage, config) = create_s3_storage_holding(&hold).await?;
        let path = config.test_path("dropped-while-starting.bin");
        hold.hold(S3Request::CreateMultipartUpload, HoldPoint::AfterResponse);
        {
            let mut writer = storage.writer(&path).await?;
            // 25 MiB: the writer starts a multipart upload.
            let data = generate_test_data(25);
            tokio::select! {
                result = writer.write(data) => panic!("the write ended: {result:?}"),
                () = hold.reached() => {}
            }
            // The store has started the upload; the writer has not received its id.
            assert_eq!(pending_uploads(&storage, &path).await?, 1);
        }
        hold.release();
        assert_no_pending_upload(&storage, &path).await
    })
}

/// A streaming writer dropped while `close` uploads its last part leaves no pending upload.
#[cfg(feature = "storage-s3")]
#[test]
fn test_writer_dropped_while_closing_leaves_no_multipart_upload_s3() -> anyhow::Result<()> {
    execute_in_common_runtime(async {
        let hold = RequestHold::new();
        let (storage, config) = create_s3_storage_holding(&hold).await?;
        let path = config.test_path("dropped-while-closing.bin");
        {
            let mut writer = storage.writer(&path).await?;
            // 25 MiB: the writer uploads one part and buffers the rest for `close`.
            writer.write(generate_test_data(25)).await?;
            hold.hold(S3Request::UploadPart, HoldPoint::AfterResponse);
            tokio::select! {
                result = writer.close() => panic!("close ended: {result:?}"),
                () = hold.reached() => {}
            }
        }
        hold.release();
        assert_no_pending_upload(&storage, &path).await
    })
}

/// A streaming writer dropped while `close` completes its upload leaves no pending upload.
#[cfg(feature = "storage-s3")]
#[test]
fn test_writer_dropped_while_completing_leaves_no_multipart_upload_s3() -> anyhow::Result<()> {
    execute_in_common_runtime(async {
        let hold = RequestHold::new();
        let (storage, config) = create_s3_storage_holding(&hold).await?;
        let path = config.test_path("dropped-while-completing.bin");
        {
            let mut writer = storage.writer(&path).await?;
            // 32 MiB: the writer uploads two parts and buffers nothing for `close`.
            writer.write(generate_test_data(32)).await?;
            hold.hold(S3Request::CompleteMultipartUpload, HoldPoint::BeforeSending);
            tokio::select! {
                result = writer.close() => panic!("close ended: {result:?}"),
                () = hold.reached() => {}
            }
        }
        hold.release();
        assert_no_pending_upload(&storage, &path).await
    })
}

/// A streaming writer whose `write` was dropped while a part uploads refuses to close, and
/// dropping it leaves no pending upload.
#[cfg(feature = "storage-s3")]
#[test]
fn test_writer_after_a_dropped_write_refuses_to_close_s3() -> anyhow::Result<()> {
    execute_in_common_runtime(async {
        let hold = RequestHold::new();
        let (storage, config) = create_s3_storage_holding(&hold).await?;
        let path = config.test_path("dropped-while-uploading-a-part.bin");
        hold.hold(S3Request::UploadPart, HoldPoint::AfterResponse);
        {
            let mut writer = storage.writer(&path).await?;
            // 25 MiB: the writer starts a multipart upload and uploads one part.
            let data = generate_test_data(25);
            tokio::select! {
                result = writer.write(data) => panic!("the write ended: {result:?}"),
                () = hold.reached() => {}
            }
            hold.release();
            // The part has left the writer's buffer: completing would leave it out.
            let Err(lakekeeper_io::WriteError::IOError(error)) = writer.close().await else {
                panic!("the writer closed after a dropped write");
            };
            assert_eq!(error.kind(), ErrorKind::ConditionNotMatch);
            assert_eq!(
                error.reason(),
                "Cannot use a writer whose earlier write or close was cancelled"
            );
        }
        assert_no_pending_upload(&storage, &path).await?;
        assert!(!storage.exists(&path).await?);
        Ok(())
    })
}

/// A write in one call dropped while it uploads its parts leaves no pending upload.
#[cfg(feature = "storage-s3")]
#[test]
fn test_write_dropped_while_uploading_leaves_no_multipart_upload_s3() -> anyhow::Result<()> {
    execute_in_common_runtime(async {
        let hold = RequestHold::new();
        let (storage, config) = create_s3_storage_holding(&hold).await?;
        let path = config.test_path("dropped-write.bin");
        hold.hold(S3Request::UploadPart, HoldPoint::AfterResponse);
        // 25 MiB: the write is a multipart upload.
        let data = generate_test_data(25);
        tokio::select! {
            result = storage.write(&path, data) => panic!("the write ended: {result:?}"),
            () = hold.reached() => {}
        }
        hold.release();
        assert_no_pending_upload(&storage, &path).await
    })
}

/// A Hugging Face Storage Bucket holds, lists and deletes objects, and its writer buffers
/// the chunks until it closes. Runs only where `LAKEKEEPER_TEST__HF_BUCKET` is set.
#[cfg(feature = "storage-hf")]
#[test]
fn test_hf_storage() -> anyhow::Result<()> {
    execute_in_common_runtime(async {
        let Some((storage, config)) = create_hf_storage().await? else {
            return Ok(());
        };
        let dir = config.test_dir_path("hf");
        let path = format!("{dir}object.bin");

        storage.write(&path, Bytes::from_static(b"hello")).await?;
        assert_eq!(
            storage.read_single(&path).await?,
            Bytes::from_static(b"hello")
        );
        // The metadata a read returns describes the bytes it returns.
        let read = storage.read(&path).await?;
        assert_eq!(read.bytes, Bytes::from_static(b"hello"));
        assert_eq!(read.info.size(), Some(5));
        assert_eq!(read.info.location().as_str(), path);
        assert_eq!(
            storage.read_range(&path, 1..4).await?,
            Bytes::from_static(b"ell")
        );
        let metadata = storage.metadata(&path).await?;
        assert_eq!(metadata.size(), Some(5));
        assert_eq!(metadata.location().as_str(), path);
        assert!(storage.exists(&path).await?);

        let listed: Vec<_> = storage
            .list(&dir, None)
            .await?
            .collect::<Vec<_>>()
            .await
            .into_iter()
            .collect::<Result<Vec<_>, _>>()?
            .into_iter()
            .flatten()
            .collect();
        assert_eq!(listed.len(), 1);
        assert_eq!(listed[0].location().as_str(), path);
        assert_eq!(listed[0].size(), Some(5));

        // The listing is of the folder, not of a key prefix: a sibling whose name extends
        // the last segment of `dir` stays out, with or without the trailing slash.
        let sibling = format!("{}-sibling/object.bin", dir.trim_end_matches('/'));
        storage
            .write(&sibling, Bytes::from_static(b"outside"))
            .await?;
        for listed_path in [dir.as_str(), dir.trim_end_matches('/')] {
            let listed: Vec<_> = storage
                .list(listed_path, Some(1))
                .await?
                .collect::<Vec<_>>()
                .await
                .into_iter()
                .collect::<Result<Vec<_>, _>>()?
                .into_iter()
                .flatten()
                .collect();
            assert_eq!(
                listed.len(),
                1,
                "{listed_path}: {:?}",
                listed
                    .iter()
                    .map(|f| f.location().as_str().to_string())
                    .collect::<Vec<_>>()
            );
            assert_eq!(listed[0].location().as_str(), path);
        }
        assert!(
            !storage
                .is_directory_empty(dir.trim_end_matches('/'))
                .await?
        );
        storage.delete(&sibling).await?;

        let mut writer = storage.writer(&path).await?;
        writer.write(Bytes::from_static(b"chunk1")).await?;
        writer.write(Bytes::from_static(b"chunk2")).await?;
        writer.close().await?;
        assert_eq!(
            storage.read_single(&path).await?,
            Bytes::from_static(b"chunk1chunk2")
        );

        let other = format!("{dir}other.bin");
        storage.write(&other, Bytes::from_static(b"other")).await?;
        storage.delete_batch(&[other.clone(), path.clone()]).await?;
        assert!(!storage.exists(&path).await?);
        assert!(!storage.exists(&other).await?);
        // Deleting an object that is already gone succeeds.
        storage.delete(&path).await?;
        assert!(
            storage
                .is_directory_empty(dir.trim_end_matches('/'))
                .await?
        );

        Ok(())
    })
}
