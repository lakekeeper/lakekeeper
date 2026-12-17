use std::{
    collections::BTreeMap,
    sync::{Arc, LazyLock},
    time::Duration,
};

use aws_config::{
    AppName, BehaviorVersion, SdkConfig, retry::RetryConfig, sts::AssumeRoleProvider,
    timeout::TimeoutConfig,
};
use aws_sdk_s3::config::{
    IdentityCache, RequestChecksumCalculation, SharedAsyncSleep, SharedCredentialsProvider,
    SharedHttpClient,
    endpoint::{DefaultResolver, Params, ParamsBuilder, ResolveEndpoint},
    http::HttpRequest,
    retry::RetryPartition,
};
use aws_smithy_async::{
    rt::sleep::{self, TokioSleep},
    time::SharedTimeSource,
};
use aws_smithy_runtime_api::{
    box_error::BoxError,
    client::{
        interceptors::{Intercept, context::BeforeTransmitInterceptorContextMut},
        orchestrator::Metadata,
        runtime_components::RuntimeComponents,
    },
};
use aws_smithy_types::{base64, config_bag::ConfigBag};
use futures::FutureExt as _;
use veil::Redact;

mod s3_error;
mod s3_location;
mod s3_storage;
pub use s3_location::{InvalidBucketName, S3Location, validate_bucket_name};
pub use s3_storage::S3Storage;

// Seed the smithy trust store with webpki roots on top of the OS-native roots.
// `rustls-native-certs` returns an empty list on minimal images that lack a CA
// bundle (e.g. UBI-micro), so without this fallback every public TLS handshake
// fails with `InvalidCertificate(UnknownIssuer)`. Native roots stay enabled to
// honor `SSL_CERT_FILE` / `SSL_CERT_DIR` and host-installed CAs.
fn smithy_trust_store() -> aws_smithy_http_client::tls::TrustStore {
    webpki_root_certs::TLS_SERVER_ROOT_CERTS.iter().fold(
        aws_smithy_http_client::tls::TrustStore::default(),
        |ts, der| {
            let b64 = base64::encode(der.as_ref());
            let pem = format!("-----BEGIN CERTIFICATE-----\n{b64}\n-----END CERTIFICATE-----\n");
            ts.with_pem_certificate(pem)
        },
    )
}

static SMITHY_HTTP_CLIENT: LazyLock<SharedHttpClient> = LazyLock::new(|| {
    let tls_context = aws_smithy_http_client::tls::TlsContext::builder()
        .with_trust_store(smithy_trust_store())
        .build()
        .expect("valid TLS context");
    aws_smithy_http_client::Builder::new()
        .tls_provider(aws_smithy_http_client::tls::Provider::Rustls(
            aws_smithy_http_client::tls::rustls_provider::CryptoMode::AwsLc,
        ))
        .tls_context(tls_context)
        .pool_idle_timeout(Duration::from_mins(1))
        .build_https()
});

static RETRY_CONFIG: LazyLock<RetryConfig> = LazyLock::new(RetryConfig::adaptive);
/// Limit for one attempt of a request: resolving credentials, sending the request and
/// receiving the response, except a streamed body (reads), which the SDK fails when it stalls.
/// The SDK retries a timed out attempt. Uploads use [`TRANSFER_ATTEMPT_TIMEOUT`].
const ATTEMPT_TIMEOUT: Duration = Duration::from_mins(2);
/// Limit for one attempt of an upload and of completing a multipart upload. An upload takes as
/// long as the bandwidth allows, which parallel parts share, and S3 may take minutes to
/// assemble a large object. The SDK fails an upload whose body stalls.
const TRANSFER_ATTEMPT_TIMEOUT: Duration = Duration::from_mins(15);
/// Limit for loading credentials, including the retries of an STS call to assume a role.
const CREDENTIALS_LOAD_TIMEOUT: Duration = Duration::from_mins(1);
// `TimeoutConfig` replaces the SDK default wherever it is set, so the connect
// timeout is spelled out here. One explicit value across every auth branch also
// keeps them on a single connector pool, which is keyed by the (connect, read)
// timeout pair.
static TIMEOUT_CONFIG: LazyLock<TimeoutConfig> = LazyLock::new(|| {
    TimeoutConfig::builder()
        .connect_timeout(crate::CONNECT_TIMEOUT)
        .operation_attempt_timeout(ATTEMPT_TIMEOUT)
        .build()
});
// A config override replaces the whole `TimeoutConfig`, so uploads repeat the connect timeout:
// they keep its limit and the connector pool of all other requests.
static TRANSFER_TIMEOUT_CONFIG: LazyLock<TimeoutConfig> = LazyLock::new(|| {
    TimeoutConfig::builder()
        .connect_timeout(crate::CONNECT_TIMEOUT)
        .operation_attempt_timeout(TRANSFER_ATTEMPT_TIMEOUT)
        .build()
});

/// Config override for a request that uploads data or completes a multipart upload.
pub(crate) fn transfer_config_override() -> aws_sdk_s3::config::Builder {
    aws_sdk_s3::config::Builder::new().timeout_config(TRANSFER_TIMEOUT_CONFIG.clone())
}
static TIME_SOURCE: LazyLock<SharedTimeSource> = LazyLock::new(SharedTimeSource::default);
static TOKIO_SLEEP: LazyLock<Arc<dyn sleep::AsyncSleep>> =
    LazyLock::new(|| Arc::new(TokioSleep::new()) as Arc<dyn sleep::AsyncSleep>);
static SLEEP_IMPL: LazyLock<SharedAsyncSleep> =
    LazyLock::new(|| SharedAsyncSleep::from(TOKIO_SLEEP.clone()));

/// Holds the SDK configs of the system identity and of assumed roles. Clients built from equal
/// settings and an equal credential share one config, and with it the credentials provider and
/// the credentials it loaded. The key holds the whole credential, an access key's secret
/// included, so only a caller with the same secret gets the same config. An entry lives for 5
/// minutes. A config built after that loads its credentials again, so it uses keys changed in the
/// AWS profile files.
static SHARED_SDK_CONFIGS: LazyLock<moka::future::Cache<(S3Settings, Option<S3Auth>), SdkConfig>> =
    LazyLock::new(|| {
        moka::future::Cache::builder()
            .max_capacity(1000)
            .time_to_live(Duration::from_mins(5))
            .build()
    });

/// Macro to apply common AWS configuration to any builder that supports these methods.
/// Without an identity cache argument it uses `no_cache`, which suits static keys and requests
/// without credentials.
macro_rules! apply_aws_config {
    ($builder:expr, $region:expr) => {
        apply_aws_config!($builder, $region, IdentityCache::no_cache())
    };
    ($builder:expr, $region:expr, $identity_cache:expr) => {
        $builder
            .region($region)
            .retry_config(RETRY_CONFIG.clone())
            .timeout_config(TIMEOUT_CONFIG.clone())
            .time_source(TIME_SOURCE.clone())
            .sleep_impl(SLEEP_IMPL.clone())
            .behavior_version(BehaviorVersion::latest())
            .http_client((*SMITHY_HTTP_CLIENT).clone())
            .identity_cache($identity_cache)
            .app_name(AppName::new("lakekeeper").unwrap())
    };
}

#[derive(Debug, Hash, Clone, PartialEq, Eq, derive_more::From)]
pub enum S3Auth {
    AccessKey(S3AccessKeyAuth),
    AwsSystemIdentity(S3AwsSystemIdentityAuth),
}

impl S3Auth {
    /// Get the external ID for the credential.
    #[must_use]
    pub fn external_id(&self) -> Option<&str> {
        match self {
            S3Auth::AccessKey(S3AccessKeyAuth { external_id, .. })
            | S3Auth::AwsSystemIdentity(S3AwsSystemIdentityAuth { external_id }) => {
                external_id.as_deref()
            }
        }
    }
}

#[derive(Redact, Hash, Clone, PartialEq, Eq)]
pub struct S3AwsSystemIdentityAuth {
    #[redact(partial)]
    pub external_id: Option<String>,
}

#[derive(Redact, Hash, Clone, PartialEq, Eq, typed_builder::TypedBuilder)]
pub struct S3AccessKeyAuth {
    pub aws_access_key_id: String,
    #[redact(partial)]
    pub aws_secret_access_key: String,
    /// Session token for temporary credentials (vended via STS).
    #[builder(default)]
    #[redact(partial)]
    pub aws_session_token: Option<String>,
    #[builder(default)]
    #[redact(partial)]
    pub external_id: Option<String>,
}

/// Where an S3 URL names the bucket.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum S3UrlStyle {
    /// The first path segment names the bucket.
    Path,
    /// The host names the bucket.
    VirtualHost,
}

#[derive(Debug, Eq, Clone, PartialEq, Hash, typed_builder::TypedBuilder)]
pub struct S3Settings {
    // -------- AWS Settings for multiple services --------
    #[builder(default)]
    pub assume_role_arn: Option<String>,
    #[builder(default)]
    /// STS Session Tags to pass when assuming a role.
    /// Each tag is a key-value pair.
    /// Only has effect if `assume_role_arn` is set.
    pub sts_session_tags: BTreeMap<String, String>,
    #[builder(default)]
    pub endpoint: Option<url::Url>,
    /// Optional separate endpoint for STS requests.
    /// If not set, the S3 `endpoint` is used for STS as well.
    #[builder(default)]
    pub sts_endpoint: Option<url::Url>,
    pub region: String,
    // -------- S3 specific settings --------
    #[builder(default)]
    pub path_style_access: Option<bool>,
    #[builder(default)]
    pub aws_kms_key_arn: Option<String>,
    #[builder(default)]
    pub legacy_md5_behavior: Option<bool>,
    /// Strict s3 compatible behaviour (currently required for Alibaba Cloud OSS):
    /// - Sets request-checksum calculation to `WhenRequired` instead of the SDK default (`WhenSupported`).
    ///   The default makes the SDK add a CRC32 checksum to `PutObject`/`UploadPart`
    ///   and transmit it via `aws-chunked` + `STREAMING-UNSIGNED-PAYLOAD-TRAILER`, which OSS rejects
    ///   with `NotImplemented: Aws MultiChunkedEncoding ... is not supported`.
    /// - Applies the [`LegacyMD5Interceptor`] so checksum-required operations such as `DeleteObjects`
    ///   carry a `Content-MD5` header, which OSS requires (it returns `MissingArgument` otherwise).
    #[builder(default)]
    pub s3_compat_checksums: bool,
}

impl S3Settings {
    pub async fn get_storage_client(&self, s3_credential: Option<&S3Auth>) -> S3Storage {
        let sdk_config = self.get_sdk_config(s3_credential).await;
        let s3_config: aws_sdk_s3::config::Config = (&sdk_config).into();
        let mut s3_builder = s3_config.to_builder();

        if self.path_style_access.unwrap_or(false) {
            s3_builder.set_force_path_style(Some(true));
        }

        if self.legacy_md5_behavior.unwrap_or(false) || self.s3_compat_checksums {
            s3_builder = s3_builder.interceptor(LegacyMD5Interceptor);
        }

        if self.s3_compat_checksums {
            s3_builder =
                s3_builder.request_checksum_calculation(RequestChecksumCalculation::WhenRequired);
        }

        // The SDK shares retry budgets and its client-side rate limit by partition name across
        // the process. Its default names one partition per region, so throttling by one S3
        // service would also slow retries for every other service in that region.
        let service_scope = self.service_scope();
        s3_builder = s3_builder.retry_partition(RetryPartition::new(format!(
            "lakekeeper-s3-{service_scope}"
        )));

        let client = aws_sdk_s3::Client::from_conf(s3_builder.build());
        S3Storage::new(client, self.aws_kms_key_arn.clone()).with_service_scope(service_scope)
    }

    /// The host the S3 client connects to for requests on `bucket`. The SDK derives it from the
    /// endpoint, the region and the addressing style. `None` if the SDK cannot build an endpoint
    /// from these settings.
    #[must_use]
    pub fn bucket_host(&self, bucket: &str) -> Option<url::Host> {
        let params = self
            .endpoint_params(bucket)
            .force_path_style(self.path_style_access.unwrap_or(false));
        resolve_endpoint(params)?.host().map(|host| host.to_owned())
    }

    /// The URLs the SDK builds for `bucket` in `style`. Besides the default endpoint, they
    /// include the endpoints a client can turn on: the global endpoint in us-east-1, and the
    /// dual-stack, FIPS and transfer acceleration endpoints. A custom endpoint has none of these.
    /// There are no virtual-host URLs if the bucket cannot be part of a host name, as with a
    /// bucket name with dots over https or with an IP endpoint.
    #[must_use]
    pub fn bucket_urls(&self, bucket: &str, style: S3UrlStyle) -> Vec<url::Url> {
        let variants: [fn(ParamsBuilder) -> ParamsBuilder; 7] = [
            |params| params,
            |params| params.use_global_endpoint(true),
            |params| params.use_dual_stack(true),
            |params| params.use_fips(true),
            |params| params.use_fips(true).use_dual_stack(true),
            |params| params.accelerate(true),
            |params| params.accelerate(true).use_dual_stack(true),
        ];
        let resolve = |path_style: bool| {
            variants
                .into_iter()
                .filter_map(|variant| {
                    resolve_endpoint(variant(
                        self.endpoint_params(bucket).force_path_style(path_style),
                    ))
                })
                .collect::<Vec<_>>()
        };
        let mut urls = match style {
            S3UrlStyle::Path => resolve(true),
            S3UrlStyle::VirtualHost => {
                // The SDK falls back to path style where the bucket cannot be part of the host.
                let path_style_urls = resolve(true);
                resolve(false)
                    .into_iter()
                    .filter(|url| !path_style_urls.contains(url))
                    .collect()
            }
        };
        urls.sort();
        urls.dedup();
        urls
    }

    /// The endpoint resolver parameters for requests on `bucket`.
    fn endpoint_params(&self, bucket: &str) -> ParamsBuilder {
        let params = Params::builder().bucket(bucket).region(self.region.clone());
        match &self.endpoint {
            Some(endpoint) => params.endpoint(endpoint.to_string()),
            None => params,
        }
    }

    /// Names the S3 service: the origin of its endpoint, or the AWS region.
    fn service_scope(&self) -> String {
        self.endpoint.as_ref().map_or_else(
            || format!("aws-{}", self.region),
            |endpoint| endpoint.origin().ascii_serialization(),
        )
    }

    /// The SDK config for these settings and `s3_credential`. If they use the system identity or
    /// assume a role, calls with equal settings and an equal credential share one config for up to
    /// 5 minutes, so the credentials are not loaded again for every client.
    pub async fn get_sdk_config(&self, s3_credential: Option<&S3Auth>) -> SdkConfig {
        let shared = self.assume_role_arn.is_some()
            || matches!(s3_credential, Some(S3Auth::AwsSystemIdentity(_)));
        if !shared {
            return self.load_sdk_config(s3_credential).await;
        }
        SHARED_SDK_CONFIGS
            .get_with(
                (self.clone(), s3_credential.cloned()),
                self.load_sdk_config(s3_credential),
            )
            .await
    }

    async fn load_sdk_config(&self, s3_credential: Option<&S3Auth>) -> SdkConfig {
        let S3Settings {
            assume_role_arn,
            sts_session_tags,
            endpoint,
            sts_endpoint,
            region,
            // S3 specific settings
            path_style_access: _,
            aws_kms_key_arn: _,
            legacy_md5_behavior: _,
            s3_compat_checksums: _,
        } = self;

        let region = aws_config::Region::new(region.clone());

        let sdk_config = match s3_credential {
            Some(S3Auth::AccessKey(S3AccessKeyAuth {
                aws_access_key_id,
                aws_secret_access_key,
                aws_session_token,
                external_id: _, // External ID handled below in assume role path
            })) => {
                let aws_credentials = aws_credential_types::Credentials::new(
                    aws_access_key_id,
                    aws_secret_access_key,
                    aws_session_token.clone(),
                    None,
                    "lakekeeper-secret-storage",
                );
                let credential_provider = SharedCredentialsProvider::new(aws_credentials);

                let mut builder = apply_aws_config!(SdkConfig::builder(), region)
                    .credentials_provider(credential_provider);
                if let Some(endpoint) = endpoint {
                    builder = builder.endpoint_url(endpoint.to_string());
                }
                builder.build()
            }
            Some(S3Auth::AwsSystemIdentity(S3AwsSystemIdentityAuth {
                external_id: _, // External ID handled below in this function in the assume role path
            })) => {
                let mut builder = apply_aws_config!(
                    aws_config::from_env(),
                    region,
                    IdentityCache::lazy().build()
                );
                if let Some(endpoint) = endpoint {
                    builder = builder.endpoint_url(endpoint.to_string());
                }
                // The SDK's config loader future is large. Boxed, it does not inflate the
                // future of every caller that builds a client.
                Box::pin(builder.load()).await
            }
            None => {
                let mut builder = apply_aws_config!(SdkConfig::builder(), region);
                if let Some(endpoint) = endpoint {
                    builder.set_endpoint_url(Some(endpoint.to_string()));
                }
                builder.build()
            }
        };

        if let Some(assume_role_arn) = assume_role_arn {
            // If a separate STS endpoint is configured, build a dedicated SdkConfig
            // so that STS calls go to the correct endpoint.
            let sts_sdk_config;
            let configure_from = if let Some(sts_ep) = sts_endpoint {
                sts_sdk_config = sdk_config
                    .to_builder()
                    .endpoint_url(sts_ep.to_string())
                    .build();
                &sts_sdk_config
            } else {
                &sdk_config
            };
            let mut assume_role_provider = AssumeRoleProvider::builder(assume_role_arn)
                .configure(configure_from)
                .session_name("lakekeeper-assume-role");

            if let Some(external_id) = s3_credential.and_then(S3Auth::external_id) {
                assume_role_provider = assume_role_provider.external_id(external_id);
            }
            if !sts_session_tags.is_empty() {
                let tags = sts_session_tags.iter();
                assume_role_provider = assume_role_provider.tags(tags);
            }
            // Boxed like `load` above: `build` can run the SDK's config loader.
            let assume_role_provider = Box::pin(assume_role_provider.build()).await;

            // The provider calls STS on every request, so this config caches its credentials.
            sdk_config
                .into_builder()
                .credentials_provider(SharedCredentialsProvider::new(assume_role_provider))
                .identity_cache(
                    IdentityCache::lazy()
                        .load_timeout(CREDENTIALS_LOAD_TIMEOUT)
                        .build(),
                )
                .build()
        } else {
            sdk_config
        }
    }
}

#[derive(Debug, Default)]
struct LegacyMD5Interceptor;

impl LegacyMD5Interceptor {
    /// This function mutates the request to insert a Content-MD5 header if one is not present.
    fn calculate_md5_checksum(http_request: &mut HttpRequest) {
        // Return early if a Content-MD5 header is already present
        if http_request.headers().contains_key("Content-MD5") {
            return;
        }

        // Check if the body is present if it isn't (streaming request) we skip adding the header
        if let Some(bytes) = http_request.body().bytes() {
            let md5 = md5::compute(bytes);
            let checksum_value = base64::encode(md5.as_slice());
            http_request
                .headers_mut()
                .append("Content-MD5", checksum_value);
        }
    }
}

impl Intercept for LegacyMD5Interceptor {
    fn name(&self) -> &'static str {
        "LegacyMD5Interceptor"
    }

    fn modify_before_signing(
        &self,
        ctx: &mut BeforeTransmitInterceptorContextMut<'_>,
        _runtime_components: &RuntimeComponents,
        cfg: &mut ConfigBag,
    ) -> Result<(), BoxError> {
        if let Some(metadata) = cfg.load::<Metadata>()
            && metadata.service().eq("S3")
            && is_checksum_required(metadata.name())
        {
            Self::calculate_md5_checksum(ctx.request_mut());
        }

        Ok(())
    }
}

/// Check if a checksum is required for the given S3 operation.
/// The list of operations requiring a checksum is based on the AWS S3 model definition,
/// see `https://github.com/smithy-lang/smithy-rs/blob/main/aws/sdk/aws-models/s3.json`
pub(crate) fn is_checksum_required(operation: &str) -> bool {
    matches!(
        operation,
        "CreateBucketMetadataTableConfiguration"
            | "DeleteObjects"
            | "PutBucketAcl"
            | "PutBucketCors"
            | "PutBucketEncryption"
            | "PutBucketLifecycleConfiguration"
            | "PutBucketLogging"
            | "PutBucketOwnershipControls"
            | "PutBucketPolicy"
            | "PutBucketReplication"
            | "PutBucketRequestPayment"
            | "PutBucketTagging"
            | "PutBucketVersioning"
            | "PutBucketWebsite"
            | "PutObjectAcl"
            | "PutObjectLegalHold"
            | "PutObjectLockConfiguration"
            | "PutObjectRetention"
            | "PutObjectTagging"
            | "PutPublicAccessBlock"
            | "UpdateBucketMetadataInventoryTableConfiguration"
            | "UpdateBucketMetadataJournalTableConfiguration"
    )
}

/// The URL the SDK sends a request with these parameters to. `None` if the SDK cannot build an
/// endpoint from them.
fn resolve_endpoint(params: ParamsBuilder) -> Option<url::Url> {
    let params = params.build().ok()?;
    // The default resolver answers without waiting.
    let endpoint = DefaultResolver::new()
        .resolve_endpoint(&params)
        .now_or_never()?
        .ok()?;
    url::Url::parse(endpoint.url()).ok()
}

/// Validate the S3 region.
///
/// # Errors
/// If the region is longer than 128 characters, an error is returned.
pub fn validate_region(region: &str) -> Result<(), String> {
    if region.len() > 128 {
        return Err("`region` must be less than 128 characters.".to_string());
    }

    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;

    fn settings(endpoint: &str, path_style_access: Option<bool>) -> S3Settings {
        S3Settings::builder()
            .endpoint(Some(endpoint.parse().unwrap()))
            .region("local".to_string())
            .path_style_access(path_style_access)
            .build()
    }

    #[test]
    fn bucket_host_follows_the_addressing_style() {
        let domain = |host: &str| Some(url::Host::Domain(host.to_string()));
        assert_eq!(
            settings("https://minio.example.com", None).bucket_host("bucket"),
            domain("bucket.minio.example.com")
        );
        assert_eq!(
            settings("https://minio.example.com", Some(true)).bucket_host("bucket"),
            domain("minio.example.com")
        );
        // Over https, a bucket name with dots cannot be a subdomain.
        assert_eq!(
            settings("https://minio.example.com", None).bucket_host("lake.data.prod"),
            domain("minio.example.com")
        );
        assert_eq!(
            settings("https://10.1.2.3:9000", None).bucket_host("bucket"),
            Some(url::Host::Ipv4([10, 1, 2, 3].into()))
        );
    }

    #[test]
    fn bucket_urls_list_the_endpoints_of_the_bucket() {
        let urls = |settings: &S3Settings, bucket: &str, style: S3UrlStyle| {
            settings
                .bucket_urls(bucket, style)
                .iter()
                .map(ToString::to_string)
                .collect::<Vec<_>>()
        };
        let aws = S3Settings::builder()
            .region("us-east-1".to_string())
            .build();
        assert_eq!(
            urls(&aws, "bucket", S3UrlStyle::VirtualHost),
            [
                "https://bucket.s3-accelerate.amazonaws.com/",
                "https://bucket.s3-accelerate.dualstack.amazonaws.com/",
                "https://bucket.s3-fips.dualstack.us-east-1.amazonaws.com/",
                "https://bucket.s3-fips.us-east-1.amazonaws.com/",
                "https://bucket.s3.amazonaws.com/",
                "https://bucket.s3.dualstack.us-east-1.amazonaws.com/",
                "https://bucket.s3.us-east-1.amazonaws.com/",
            ]
        );
        assert_eq!(
            urls(&aws, "bucket", S3UrlStyle::Path),
            [
                "https://s3-fips.dualstack.us-east-1.amazonaws.com/bucket",
                "https://s3-fips.us-east-1.amazonaws.com/bucket",
                "https://s3.amazonaws.com/bucket",
                "https://s3.dualstack.us-east-1.amazonaws.com/bucket",
                "https://s3.us-east-1.amazonaws.com/bucket",
            ]
        );
        // Over https, a bucket name with dots cannot be a subdomain.
        assert!(urls(&aws, "lake.data.prod", S3UrlStyle::VirtualHost).is_empty());

        let minio = settings("http://minio.example.com:9000", None);
        assert_eq!(
            urls(&minio, "bucket", S3UrlStyle::VirtualHost),
            ["http://bucket.minio.example.com:9000/"]
        );
        assert_eq!(
            urls(&minio, "bucket", S3UrlStyle::Path),
            ["http://minio.example.com:9000/bucket"]
        );

        let ip = settings("http://192.168.1.5:9000", None);
        assert!(urls(&ip, "192", S3UrlStyle::VirtualHost).is_empty());
        assert_eq!(
            urls(&ip, "192", S3UrlStyle::Path),
            ["http://192.168.1.5:9000/192"]
        );
    }

    /// The cache partition of the credentials provider in the SDK config. The SDK caches
    /// credentials per provider, so a new provider would load them again.
    async fn partition(
        settings: &S3Settings,
        auth: &S3Auth,
    ) -> Option<aws_smithy_runtime_api::client::identity::IdentityCachePartition> {
        use aws_smithy_runtime_api::client::identity::ResolveIdentity as _;

        settings
            .get_sdk_config(Some(auth))
            .await
            .credentials_provider()
            .unwrap()
            .cache_partition()
    }

    #[tokio::test]
    async fn sdk_configs_are_shared_per_settings_and_credential() {
        let system_identity = |external_id: &str| {
            S3Auth::AwsSystemIdentity(S3AwsSystemIdentityAuth {
                external_id: Some(external_id.to_string()),
            })
        };
        let access_key = |secret: &str| {
            S3Auth::AccessKey(
                S3AccessKeyAuth::builder()
                    .aws_access_key_id("AKIAEXAMPLE".to_string())
                    .aws_secret_access_key(secret.to_string())
                    .external_id(Some("lakekeeper".to_string()))
                    .build(),
            )
        };
        let direct = settings("https://s3.example.com", None);
        let mut assume_role = direct.clone();
        assume_role.assume_role_arn = Some("arn:aws:iam::123456789012:role/lakekeeper".to_string());

        let direct_identity = partition(&direct, &system_identity("a")).await;
        let assumed_by_identity = partition(&assume_role, &system_identity("a")).await;
        let assumed_by_key = partition(&assume_role, &access_key("secret-a")).await;
        assert_eq!(
            partition(&direct, &system_identity("a")).await,
            direct_identity
        );
        assert_eq!(
            partition(&assume_role, &system_identity("a")).await,
            assumed_by_identity
        );
        assert_eq!(
            partition(&assume_role, &access_key("secret-a")).await,
            assumed_by_key
        );

        // A config is shared only with callers of the same settings and the same credential.
        assert_ne!(direct_identity, assumed_by_identity);
        assert_ne!(
            partition(&assume_role, &system_identity("b")).await,
            assumed_by_identity
        );
        assert_ne!(
            partition(&assume_role, &access_key("secret-b")).await,
            assumed_by_key
        );
    }
}
