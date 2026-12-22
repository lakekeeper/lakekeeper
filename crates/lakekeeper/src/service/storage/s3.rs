#![allow(clippy::module_name_repetitions)]

use std::{
    collections::{BTreeMap, HashMap},
    hash::Hash,
    sync::LazyLock,
    time::{Duration, Instant, SystemTime},
};

use aws_config::SdkConfig;
use aws_sdk_sts::{config::ProvideCredentials as _, types::Tag};
use aws_smithy_runtime_api::client::identity::Identity;
use iceberg_ext::{
    catalog::rest::{ErrorModel, RemoteSigningConfig},
    configs::{
        ConfigProperty as _,
        table::{TableProperties, client, creds, custom, s3, signer},
    },
};
#[cfg(feature = "s3-signer")]
use lakekeeper_io::s3::S3UrlStyle;
use lakekeeper_io::{
    InvalidLocationError, Location, S3_CUSTOM_SCHEMES,
    s3::{
        S3AccessKeyAuth, S3Auth, S3AwsSystemIdentityAuth, S3Location, S3Settings, S3Storage,
        validate_bucket_name,
    },
};
use serde::{Deserialize, Serialize};
use serde_json::json;
use veil::Redact;

use super::ShortTermCredentialsRequest;
use crate::{
    CONFIG, WarehouseId,
    api::{
        CatalogConfig,
        iceberg::{
            supported_endpoints, supported_endpoints_with_signing,
            v1::{DataAccess, tables::DataAccessMode},
        },
        management::v1::warehouse::TabularDeleteProfile,
    },
    request_metadata::RequestMetadata,
    service::{
        BasicTabularInfo,
        storage::{
            CredentialType, StoragePermissions, TableConfig, VendSource,
            cache::{
                CachedStc, CredentialCacheType, S3_SIGNING_IDENTITY_CACHE, S3_STC_CACHE,
                STCCacheKey, StorageContextKey, get_or_load_stc,
            },
            error::{
                CredentialsError, InvalidProfileError, StsRejection, TableConfigError, UpdateError,
                ValidationError,
            },
            storage_layout::StorageLayout,
        },
    },
};

/// The commercial AWS partition. Also the fallback whenever we cannot establish a partition,
/// and the partition that S3-compatible stores expect in policy ARNs.
const AWS_COMMERCIAL_PARTITION: &str = "aws";

/// Object actions that `allow-object-tagging` grants to writing credentials. Setting tags on
/// upload needs `PutObjectTagging`. Iceberg reads the existing tags before it adds delete tags.
const S3_OBJECT_TAGGING_ACTIONS: [&str; 2] = ["s3:GetObjectTagging", "s3:PutObjectTagging"];
/// The Alibaba Cloud OSS actions matching [`S3_OBJECT_TAGGING_ACTIONS`].
const OSS_OBJECT_TAGGING_ACTIONS: [&str; 2] = ["oss:GetObjectTagging", "oss:PutObjectTagging"];

static S3_HTTP_CLIENT: LazyLock<reqwest::Client> = LazyLock::new(|| {
    reqwest::Client::builder()
        .connect_timeout(lakekeeper_io::CONNECT_TIMEOUT)
        .timeout(CREDENTIALS_REQUEST_TIMEOUT)
        // Serves the Alibaba Cloud STS and Cloudflare R2 credential calls. Both carry
        // credentials and the STS endpoint can be user-configured, so a redirect is not
        // followed: it would send them to a host nobody configured.
        .redirect(reqwest::redirect::Policy::none())
        .build()
        // Only fails if the TLS backend or system DNS config can't be
        // initialized — `reqwest::Client::new()` panics on the same condition.
        .expect("Failed to build S3 credential HTTP client")
});

#[derive(
    Hash, Debug, Eq, Clone, PartialEq, Serialize, Deserialize, typed_builder::TypedBuilder,
)]
#[cfg_attr(feature = "open-api", derive(utoipa::ToSchema))]
#[serde(rename_all = "kebab-case")]
pub struct S3Profile {
    #[serde(flatten)]
    pub connection: S3Connection,
    // These two fields belong to the profile, not to `connection` or `settings`. Changing them
    // needs the credential, and a storage client built from the connection does not read them.
    // `sts-role-arn` decides which identity vended credentials carry.
    // `remote-signing-url-style` decides how the remote signer reads the bucket and key from a
    // request URL, which selects the table and location the request is checked against.
    /// Optional role ARN to assume for sts vended-credentials.
    /// If not provided, `assume_role_arn` is used.
    /// Either `assume_role_arn` or `sts_role_arn` must be provided if `sts_enabled` is true.
    #[builder(default, setter(strip_option))]
    pub sts_role_arn: Option<String>,
    /// S3 URL style detection mode for remote signing: how Lakekeeper reads the bucket from the
    /// URL of a request to sign. One of `auto`, `path` or `virtual_host`. Default: `auto`.
    /// `path` uses the first path segment as the bucket name. `virtual_host` uses the first part
    /// of the host name. `auto` uses the part of the host name before `.s3.` or `.s3-` (or the
    /// first part for Cloudflare R2), and otherwise the first path segment.
    ///
    /// Examples
    ///
    /// Virtual host:
    ///   - <https://bucket.s3.endpoint.com/bar/a/key>
    ///   - <https://bucket.s3.eu-central-1.amazonaws.com/file>
    ///
    /// Path style:
    ///   - <https://s3.endpoint.com/bucket/bar/a/key>
    ///   - <https://s3.us-east-1.amazonaws.com/bucket/file>
    #[serde(default, alias = "s3-url-detection-mode")]
    #[builder(default)]
    pub remote_signing_url_style: S3UrlStyleDetectionMode,
    #[serde(flatten)]
    pub settings: S3StorageSettings,
}

/// The S3 bucket of a warehouse and how Lakekeeper connects to it.
#[derive(
    Hash, Debug, Eq, Clone, PartialEq, Serialize, Deserialize, typed_builder::TypedBuilder,
)]
#[cfg_attr(feature = "open-api", derive(utoipa::ToSchema))]
#[serde(rename_all = "kebab-case")]
pub struct S3Connection {
    /// Name of the S3 bucket
    pub bucket: String,
    /// Subpath in the bucket to use.
    #[builder(default, setter(strip_option))]
    pub key_prefix: Option<String>,
    /// Region to use for S3 requests.
    pub region: String,
    /// Optional endpoint to use for S3 requests, if not provided
    /// the region will be used to determine the endpoint.
    /// If both region and endpoint are provided, the endpoint will be used.
    /// Example: `http://s3-de.my-domain.com:9000`
    #[serde(default)]
    #[builder(default, setter(strip_option))]
    pub endpoint: Option<url::Url>,
    /// S3 flavor to use.
    /// Defaults to AWS
    #[serde(default)]
    pub flavor: S3Flavor,
    /// Path style access for S3 requests.
    /// If the underlying S3 supports both, we recommend to not set `path_style_access`.
    #[serde(default)]
    #[builder(default, setter(strip_option))]
    pub path_style_access: Option<bool>,
    /// Legacy MD5 behavior for S3 operations requiring checksums.
    /// When enabled, Lakekeeper will use the legacy MD5 checksum for operations like `DeleteObjects`.
    #[serde(default)]
    #[builder(default, setter(strip_option))]
    pub legacy_md5_behavior: Option<bool>,
    #[serde(default)]
    /// Optional ARN to assume when accessing the bucket from Lakekeeper.
    #[builder(default, setter(strip_option))]
    pub assume_role_arn: Option<String>,
    /// Optional endpoint to use for STS requests.
    /// Use this when the STS endpoint differs from the S3 endpoint,
    /// which is common with S3-compatible storage systems.
    /// If not provided, the S3 `endpoint` is used for STS requests as well.
    #[serde(default)]
    #[builder(default, setter(strip_option))]
    pub sts_endpoint: Option<url::Url>,
    /// Optional session tags for STS assume role operations.
    #[serde(default)]
    #[builder(default)]
    pub sts_session_tags: BTreeMap<String, String>, // HashMap is not Hash
    /// ARN of the KMS key used to encrypt the S3 bucket, if any.
    #[serde(default)]
    #[builder(default, setter(strip_option))]
    pub aws_kms_key_arn: Option<String>,
}

/// Settings of an S3 warehouse that control how Lakekeeper and clients use the bucket.
#[derive(
    Hash, Debug, Eq, Clone, PartialEq, Serialize, Deserialize, typed_builder::TypedBuilder,
)]
#[cfg_attr(feature = "open-api", derive(utoipa::ToSchema))]
#[serde(rename_all = "kebab-case")]
pub struct S3StorageSettings {
    /// Vend temporary credentials to clients.
    /// A storage profile created or replaced without this field uses `false`.
    #[serde(default)]
    #[builder(default)]
    pub sts_enabled: bool,
    /// The validity of the sts tokens in seconds.
    /// A storage profile created or replaced without this field uses 3600.
    #[builder(default = 3600)]
    #[serde(default = "fn_3600")]
    pub sts_token_validity_seconds: u64,
    /// Add `"Principal": "*"` to every statement of the STS session policy.
    /// Some S3-compatible STS implementations, such as Yandex Object Storage, reject
    /// session policies without a principal, while AWS and MinIO reject policies that
    /// have one.
    /// A storage profile created or replaced without this field uses `false`.
    #[serde(default)]
    #[builder(default, setter(strip_option))]
    pub sts_session_policy_principal: Option<bool>,
    /// Enable remote signing for S3 requests.
    /// When disabled, clients cannot use remote signing even if STS is disabled.
    /// A storage profile created or replaced without this field uses `true`.
    #[serde(default = "fn_true")]
    #[builder(default = true)]
    pub remote_signing_enabled: bool,
    /// Let clients that can write to a table also read and set the tags of its objects, with
    /// vended credentials and with remote signing. Iceberg needs this for `s3.write.tags.*`
    /// and `s3.delete.tags.*`. The identities that Lakekeeper uses for the bucket must allow
    /// tagging too. Cloudflare R2 does not support object tags.
    /// A storage profile created or replaced without this field uses `false`.
    #[serde(default)]
    #[builder(default, setter(strip_option))]
    pub allow_object_tagging: Option<bool>,
    /// Allow `s3a://` and `s3n://` in locations.
    /// We do not recommend to use this setting except for migration of old hadoop-based
    /// tables via the register endpoint.
    /// Tables with `s3a` paths are not accessible outside the Java ecosystem.
    /// A storage profile created without this field uses `false`. A replace without this
    /// field keeps the stored value.
    #[serde(default)]
    #[builder(default, setter(strip_option))]
    pub allow_alternative_protocols: Option<bool>,
    /// Controls whether the `s3.delete-enabled=false` flag is sent to clients.
    ///
    /// In all Iceberg 1.x versions, when Spark executes `DROP TABLE xxx PURGE`, it directly
    /// deletes files from S3, bypassing the catalog's soft-deletion mechanism.
    /// Other query engines properly delegate this operation to the catalog.
    /// This Spark behavior is expected to change in Iceberg 2.0.
    ///
    /// Setting this to `true` pushes the `s3.delete-enabled=false` flag to clients,
    /// which discourages Spark from directly deleting files during `DROP TABLE xxx PURGE` operations.
    /// Note that clients may override this setting, and it affects other Spark operations
    /// that require file deletion, such as removing snapshots.
    ///
    /// For more details, refer to Lakekeeper's
    /// [Soft-Deletion documentation](https://docs.lakekeeper.io/docs/nightly/concepts/#soft-deletion).
    /// This flag has no effect if Soft-Deletion is disabled for the warehouse.
    /// A storage profile created or replaced without this field uses `true`.
    #[serde(default = "fn_true")]
    #[builder(default = true)]
    pub push_s3_delete_disabled: bool,
    /// Storage layout for namespace and tabular paths.
    /// A storage profile created without this field uses the default layout. A replace without
    /// this field keeps the stored layout.
    #[serde(default)]
    #[builder(default, setter(strip_option))]
    pub storage_layout: Option<StorageLayout>,
}

#[derive(Debug, Hash, Clone, Copy, Serialize, Deserialize, PartialEq, Eq, Default)]
#[cfg_attr(feature = "open-api", derive(utoipa::ToSchema))]
#[serde(rename_all = "snake_case")]
pub enum S3UrlStyleDetectionMode {
    /// Use the path style for all requests.
    Path,
    /// Use the virtual host style for all requests.
    VirtualHost,
    /// Automatically detect the style based on the request.
    #[default]
    Auto,
}

#[derive(Debug, Hash, Clone, Copy, Eq, PartialEq, Serialize, Deserialize)]
#[cfg_attr(feature = "open-api", derive(utoipa::ToSchema))]
#[serde(rename_all = "kebab-case")]
#[derive(Default)]
pub enum S3Flavor {
    #[default]
    Aws,
    #[serde(alias = "minio")]
    S3Compat,
    // CloudflareR2,
}

#[derive(Debug, Hash, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[cfg_attr(feature = "open-api", derive(utoipa::ToSchema))]
#[serde(tag = "credential-type", rename_all = "kebab-case")]
pub enum S3Credential {
    /// Authenticate to AWS using access-key and secret-key.
    AccessKey(S3AccessKeyCredential),
    /// Authenticate to AWS using the identity configured on the system
    ///  that runs lakekeeper. The AWS SDK is used to load the credentials.
    AwsSystemIdentity(S3AwsSystemIdentityCredential),
    CloudflareR2(S3CloudflareR2Credential),
    /// **Beta:** Alibaba Cloud OSS support is in beta. The API and behavior may change in a
    /// future release.
    ///
    /// Authenticate to Alibaba Cloud OSS using access-key and secret-key.
    /// Temporary credentials are vended via the Alibaba Cloud STS `AssumeRole` API.
    AliyunOss(S3AccessKeyCredential),
}

#[derive(Redact, Hash, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[cfg_attr(feature = "open-api", derive(utoipa::ToSchema))]
#[serde(rename_all = "kebab-case")]
#[cfg_attr(feature = "open-api", schema(title = "S3CredentialAccessKey"))]
pub struct S3AccessKeyCredential {
    #[serde(alias = "aws-access-key-id")]
    pub access_key_id: String,
    #[redact(partial)]
    #[serde(alias = "aws-secret-access-key")]
    pub secret_access_key: String,
    #[redact(partial)]
    pub external_id: Option<String>,
}

#[derive(Redact, Hash, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[cfg_attr(feature = "open-api", derive(utoipa::ToSchema))]
#[serde(rename_all = "kebab-case")]
#[cfg_attr(feature = "open-api", schema(title = "S3CredentialSystemIdentity"))]
pub struct S3AwsSystemIdentityCredential {
    #[redact(partial)]
    pub external_id: Option<String>,
}

#[derive(Redact, Hash, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[cfg_attr(feature = "open-api", derive(utoipa::ToSchema))]
#[serde(rename_all = "kebab-case")]
#[cfg_attr(feature = "open-api", schema(title = "CloudflareR2Credential"))]
pub struct S3CloudflareR2Credential {
    /// Access key ID used for IO operations of Lakekeeper
    #[serde(alias = "aws-access-key-id")]
    pub access_key_id: String,
    #[redact(partial)]
    /// Secret key associated with the access key ID.
    #[serde(alias = "aws-secret-access-key")]
    pub secret_access_key: String,
    #[redact(partial)]
    /// Token associated with the access key ID.
    /// This is used to fetch downscoped temporary credentials for vended credentials.
    pub token: String,
    /// Cloudflare account ID, used to determine the temporary credentials endpoint.
    pub account_id: String,
}

impl S3Profile {
    /// Allow alternate schemes for S3 locations.
    /// This is disabled by default.
    #[must_use]
    pub fn allow_alternate_schemes(&self) -> bool {
        self.settings
            .allow_alternative_protocols
            .unwrap_or_default()
    }

    /// Whether clients that can write to a table may read and set the tags of its objects.
    #[must_use]
    pub fn allows_object_tagging(&self) -> bool {
        self.settings.allow_object_tagging.unwrap_or_default()
    }

    /// Check if a s3 variant is allowed.
    /// By default, only `s3` is allowed.
    /// If `allow_variant_schemes` is set, `s3a` and `s3n` are also allowed.
    #[must_use]
    pub fn is_allowed_schema(&self, schema: &str) -> bool {
        schema == "s3" || (self.allow_alternate_schemes() && S3_CUSTOM_SCHEMES.contains(&schema))
    }

    #[must_use]
    /// Check whether the location of this storage profile is overlapping
    /// with the given storage profile.
    pub fn is_overlapping_location(&self, other: &Self) -> bool {
        self.connection.is_overlapping_location(&other.connection)
    }

    /// Create a new S3 client with the provided authentication method.
    ///
    /// # Errors
    /// - If system identity is requested but disabled in the configuration
    /// - If the client cannot be initialized
    pub async fn lakekeeper_io(
        &self,
        credential: Option<&S3Credential>,
    ) -> Result<S3Storage, CredentialsError> {
        self.check_credential(credential)?;
        self.connection.lakekeeper_io(credential).await
    }

    /// Validate the S3 profile and canonicalize it. Normalizes the connection first, see
    /// [`S3Connection::normalize`]. Then trims `sts-role-arn` and unsets it if it is blank. A
    /// Cloudflare R2 credential then clears `sts-role-arn`, and a Cloudflare R2 or Alibaba Cloud
    /// OSS credential turns STS on.
    ///
    /// # Errors
    /// - Fails if the connection is invalid, see [`S3Connection::normalize`].
    /// - Fails if an AWS system identity assumes `sts-role-arn` without an external id that the
    ///   server requires.
    /// - Fails if `sts-session-policy-principal` is set for the AWS flavor or with a Cloudflare
    ///   R2 or Alibaba Cloud OSS credential.
    /// - Fails if an Alibaba Cloud OSS credential comes with neither `sts-role-arn` nor
    ///   `assume-role-arn`.
    /// - Fails if STS is on for the AWS flavor and neither `sts-role-arn` nor `assume-role-arn`
    ///   is set.
    pub(super) fn normalize(
        &mut self,
        s3_credential: Option<&S3Credential>,
    ) -> Result<(), ValidationError> {
        self.connection.normalize(s3_credential)?;
        self.normalize_sts_role_arn();
        self.check_sts_role_external_id(s3_credential, SystemIdentityRules::from(&*CONFIG))?;
        self.validate_sts_session_policy_principal(s3_credential)?;

        if let Some(S3Credential::CloudflareR2(_)) = s3_credential {
            self.normalize_r2();
        }

        if let Some(S3Credential::AliyunOss(_)) = s3_credential {
            self.normalize_oss()?;
        }

        if self.settings.sts_enabled
            && matches!(self.connection.flavor, S3Flavor::Aws)
            && self.sts_role_arn.is_none()
            && self.connection.assume_role_arn.is_none()
        {
            return Err(InvalidProfileError {
                source: None,
                reason: "Either `sts-role-arn` or `assume-role-arn` is required for Storage Profiles with AWS flavor if STS is enabled.".to_string(),
                entity: "sts-role-arn".to_string(),
            }.into());
        }

        Ok(())
    }

    /// `sts-session-policy-principal` applies to the session policy sent to an S3-compatible
    /// STS. AWS rejects a session policy with a principal, and Cloudflare R2 and Alibaba Cloud
    /// OSS vend credentials through their own APIs, so the flag is rejected for them.
    fn validate_sts_session_policy_principal(
        &self,
        s3_credential: Option<&S3Credential>,
    ) -> Result<(), ValidationError> {
        if !self
            .settings
            .sts_session_policy_principal
            .unwrap_or_default()
        {
            return Ok(());
        }
        let unsupported = match s3_credential {
            Some(S3Credential::CloudflareR2(_)) => Some("Cloudflare R2 credentials"),
            Some(S3Credential::AliyunOss(_)) => Some("Alibaba Cloud OSS credentials"),
            _ if matches!(self.connection.flavor, S3Flavor::Aws) => Some("the AWS flavor"),
            _ => None,
        };
        if let Some(unsupported) = unsupported {
            return Err(InvalidProfileError {
                source: None,
                reason: format!(
                    "`sts-session-policy-principal` is only supported for the S3-compatible flavor and cannot be used with {unsupported}."
                ),
                entity: "sts-session-policy-principal".to_string(),
            }
            .into());
        }
        Ok(())
    }

    /// Whether vended credentials with `storage_permissions` may read and set object tags.
    fn grants_object_tagging(&self, storage_permissions: StoragePermissions) -> bool {
        self.allows_object_tagging() && storage_permissions != StoragePermissions::Read
    }

    /// Check if the profile can be updated with the other profile, and return the updated
    /// profile. The connection must allow the update, see [`S3Connection::update_with`].
    /// `allow_alternative_protocols` stays `true` if the other profile leaves it unset,
    /// and `storage_layout` stays as it is if the other profile leaves it unset.
    ///
    /// # Errors
    /// Fails if the connection cannot be updated, see [`S3Connection::update_with`].
    pub fn update_with(self, mut other: Self) -> Result<Self, UpdateError> {
        let allow_alternate_schemes = self.allow_alternate_schemes();
        other.connection = self.connection.update_with(other.connection)?;

        if allow_alternate_schemes && other.settings.allow_alternative_protocols.is_none() {
            // Keep previous true value if not specified explicitly in update
            other.settings.allow_alternative_protocols = Some(true);
        }

        if other.settings.storage_layout.is_none() {
            other.settings.storage_layout = self.settings.storage_layout;
        }

        Ok(other)
    }

    #[must_use]
    pub fn generate_catalog_config(
        &self,
        _warehouse_id: WarehouseId,
        _request_metadata: &RequestMetadata,
        delete_profile: TabularDeleteProfile,
    ) -> CatalogConfig {
        let mut defaults = HashMap::new();

        if self.settings.push_s3_delete_disabled
            && matches!(delete_profile, TabularDeleteProfile::Soft { .. })
        {
            defaults.insert("s3.delete-enabled".to_string(), "false".to_string());
        }

        // Advertise SSE-KMS catalog-wide so FileIO created from the catalog config (not just the
        // per-table load config) encrypts client-side writes with the configured key. Per-table
        // `generate_table_config` emits the same keys and takes precedence.
        if let Some(kms_key_arn) = self.connection.aws_kms_key_arn.as_ref() {
            defaults.insert(s3::SseType::KEY.to_string(), "kms".to_string());
            defaults.insert(s3::SseKey::KEY.to_string(), kms_key_arn.clone());
        }

        CatalogConfig {
            defaults,
            overrides: HashMap::new(),
            endpoints: if self.settings.remote_signing_enabled {
                supported_endpoints_with_signing().to_vec()
            } else {
                supported_endpoints().to_vec()
            },
            idempotency_key_lifetime: None,
        }
    }

    /// Base Location for this storage profile.
    ///
    /// # Errors
    /// Can fail for un-normalized profiles
    pub fn base_location(&self) -> Result<S3Location, InvalidLocationError> {
        self.connection.base_location()
    }

    /// Whether clients get remote signing and whether they get vended credentials for
    /// `data_access`, in this order, as far as this profile and `s3_credential` allow them.
    fn access_methods(
        &self,
        data_access: DataAccessMode,
        s3_credential: Option<&S3Credential>,
    ) -> (bool, bool) {
        match data_access {
            DataAccessMode::ServerDelegated(DataAccess {
                mut vended_credentials,
                mut remote_signing,
            }) => {
                if remote_signing && !self.settings.remote_signing_enabled {
                    tracing::debug!(
                        "Remote signing is explicitly requested but is disabled for this S3 warehouse."
                    );
                    remote_signing = false;
                }
                let can_use_vended_credentials = self.settings.sts_enabled
                    || matches!(
                        s3_credential,
                        Some(S3Credential::CloudflareR2(..) | S3Credential::AliyunOss(..))
                    );
                if vended_credentials && !(can_use_vended_credentials) {
                    tracing::debug!(
                        "vended_credentials is explicitly requested but STS is disabled for this S3 warehouse and the credential type is not Cloudflare R2 or Alibaba Cloud OSS."
                    );
                    vended_credentials = false;
                }

                // If neither method was explicitly requested or both were disabled,
                // prefer vended credentials for wider compatibility, then fall back to remote signing
                if !vended_credentials && !remote_signing {
                    match (
                        can_use_vended_credentials,
                        self.settings.remote_signing_enabled,
                    ) {
                        (true, _) => vended_credentials = true,
                        (false, true) => remote_signing = true,
                        (false, false) => tracing::debug!(
                            "Both vended_credentials and remote_signing are disabled for this S3 warehouse. Cannot return credentials."
                        ),
                    }
                }
                (remote_signing, vended_credentials)
            }
            DataAccessMode::ClientManaged => {
                tracing::debug!(
                    "Client requested client-managed access, not providing credentials"
                );
                (false, false)
            }
        }
    }

    /// Generate the table configuration for S3.
    ///
    /// # Errors
    /// Fails if vended credentials are used - currently not supported.
    pub(in crate::service::storage) async fn generate_table_config(
        &self,
        data_access: DataAccessMode,
        s3_credential: Option<&S3Credential>,
        stc_request: super::ShortTermCredentialsRequest,
        tabular_info: &impl BasicTabularInfo,
        request_metadata: &RequestMetadata,
    ) -> Result<TableConfig, TableConfigError> {
        let (remote_signing, vended_credentials) = self.access_methods(data_access, s3_credential);

        let mut config = TableProperties::default();
        // Properties that qualify a credential — which endpoint, region and encryption it is for.
        // Always emitted into `config`; they reach the client as `storage-credentials` only
        // alongside an actual credential, which is why they are accumulated separately.
        let mut credential_qualifiers = TableProperties::default();
        let mut credentials_expiration_ms: Option<i64> = None;

        if let Some(true) = self.connection.path_style_access {
            config.insert(&s3::PathStyleAccess(true));
            credential_qualifiers.insert(&s3::PathStyleAccess(true));
        }

        config.insert(&s3::Region(self.connection.region.clone()));
        credential_qualifiers.insert(&s3::Region(self.connection.region.clone()));
        config.insert(&custom::CustomConfig {
            key: "region".to_string(),
            value: self.connection.region.clone(),
        });
        config.insert(&client::Region(self.connection.region.clone()));
        credential_qualifiers.insert(&client::Region(self.connection.region.clone()));

        if let Some(endpoint) = &self.connection.endpoint {
            config.insert(&s3::Endpoint(endpoint.clone()));
            credential_qualifiers.insert(&s3::Endpoint(endpoint.clone()));
        }

        // When the warehouse is configured with a KMS key, advertise SSE-KMS to clients so
        // their own writes (vended credentials or remote signing) encrypt with the same key,
        // independent of any S3 bucket-default-encryption configuration. Lakekeeper's own writes
        // already set this header via lakekeeper-io.
        if let Some(kms_key_arn) = self.connection.aws_kms_key_arn.as_ref() {
            config.insert(&s3::SseType("kms".to_string()));
            config.insert(&s3::SseKey(kms_key_arn.clone()));
            credential_qualifiers.insert(&s3::SseType("kms".to_string()));
            credential_qualifiers.insert(&s3::SseKey(kms_key_arn.clone()));
        }

        // Only a vended credential may populate `creds`: callers turn a non-empty `creds` into a
        // `storage-credentials` entry scoped to the table prefix, and a client honouring an entry
        // that holds no credential builds a key-less secret for that prefix and then sends
        // unsigned requests for every file below it, which the storage rejects with 403.
        let (creds, vend_source) = if vended_credentials {
            let mut creds = credential_qualifiers;
            let (temporary_credential, vend_source) = self
                .get_or_fetch_temporary_credentials(&stc_request, s3_credential)
                .await?;

            let aws_sdk_sts::types::Credentials {
                access_key_id,
                secret_access_key,
                session_token,
                expiration,
                ..
            } = temporary_credential;
            let expiration_ms_since_epoch = expiration
                .to_millis()
                .inspect_err(|e| {
                    tracing::error!(
                        "Failed to convert expiration time to milliseconds since epoch: {e}"
                    );
                })
                .ok();

            config.insert(&s3::AccessKeyId(access_key_id.clone()));
            config.insert(&s3::SecretAccessKey(secret_access_key.clone()));
            config.insert(&s3::SessionToken(session_token.clone()));
            creds.insert(&s3::AccessKeyId(access_key_id));
            creds.insert(&s3::SecretAccessKey(secret_access_key));
            creds.insert(&s3::SessionToken(session_token));
            if let Some(expiration) = expiration_ms_since_epoch {
                creds.insert(&s3::SesionTokenExpiresAtMs(expiration));
                creds.insert(&creds::ExpirationTimeMs(expiration));
                credentials_expiration_ms = Some(expiration);
            }
            if tabular_info.tabular_id().is_table() {
                creds.insert(&client::RefreshClientCredentialsEndpoint(
                    request_metadata.refresh_client_credentials_endpoint_for_table(
                        tabular_info.warehouse_id(),
                        tabular_info.requested_tabular_ident(),
                    ),
                ));
            }
            (creds, Some(vend_source))
        } else {
            (TableProperties::default(), None)
        };

        let remote_signing_config = if remote_signing {
            let warehouse_id = stc_request.warehouse_id;
            let tabular_id = stc_request.tabular_id;
            push_fsspec_fileio_with_s3v4restsigner(&mut config);
            config.insert(&s3::RemoteSigningEnabled(true));
            let signer_uri = request_metadata.s3_signer_uri(warehouse_id);
            let signer_endpoint =
                request_metadata.s3_signer_endpoint_for_table(warehouse_id, tabular_id);
            // Iceberg 1.11.0 renamed the client-side `s3.signer.*` properties to `signer.*`. Emit
            // both so clients >=1.11 read the new keys (no deprecation warning) and older clients
            // keep using the old ones. The spec deprecates `signer.uri`/`signer.endpoint` in
            // favour of `remote-signing-config` below, but no released client reads that yet, and
            // a client following the spec's resolution order picks these up first anyway.
            config.insert(&signer::Uri(signer_uri.clone()));
            config.insert(&signer::Endpoint(signer_endpoint.clone()));
            config.insert(&s3::SignerUri(signer_uri));
            config.insert(&s3::SignerEndpoint(signer_endpoint));

            // Empty on purpose. The field carries no endpoint — a client that
            // uses it calls the table's standard `/sign` route, which the
            // `endpoints` capability list advertises — and we need nothing
            // echoed back: the signer resolves the table from the path, falling
            // back to the request location, which already survives a rename.
            Some(RemoteSigningConfig::default())
        } else {
            None
        };

        Ok(TableConfig {
            creds,
            config,
            credentials_expiration_ms,
            remote_signing: remote_signing_config,
            vend_source,
        })
    }

    /// The temporary credential for `sts_request`, and what was vended.
    async fn get_or_fetch_temporary_credentials(
        &self,
        sts_request: &ShortTermCredentialsRequest,
        s3_credential: Option<&S3Credential>,
    ) -> Result<(aws_sdk_sts::types::Credentials, VendSource), TableConfigError> {
        let cache_key = STCCacheKey::new(
            sts_request.clone(),
            self.into(),
            s3_credential.map(Into::into),
        );
        // Single-flight read-through: concurrent identical requests coalesce onto
        // one STS fetch (the most expensive miss in the system) per cache key. The
        // typed cache returns the S3 credential directly — no variant check.
        let (temporary_credential, from_cache) = get_or_load_stc(
            &S3_STC_CACHE,
            CredentialCacheType::ShortTermCredentials,
            cache_key,
            || async {
                tracing::debug!("Fetching new STS credentials for request: {sts_request}");
                let temporary_credential = self
                    .get_temporary_credentials(sts_request, s3_credential)
                    .await?;
                let valid_until = Instant::now().checked_add(Duration::from_secs(
                    self.settings.sts_token_validity_seconds,
                ));
                Ok::<_, TableConfigError>(CachedStc::new(temporary_credential, valid_until))
            },
        )
        .await?;
        let vend_source = VendSource {
            credential_type: credential_type(s3_credential),
            from_cache,
        };
        Ok((temporary_credential, vend_source))
    }

    async fn get_temporary_credentials(
        &self,
        sts_request: &ShortTermCredentialsRequest,
        s3_credential: Option<&S3Credential>,
    ) -> Result<aws_sdk_sts::types::Credentials, TableConfigError> {
        match s3_credential.cloned() {
            Some(S3Credential::CloudflareR2(c)) => self
                .get_cloudflare_r2_temporary_credentials(sts_request, c)
                .await
                .map_err(Into::into),
            Some(S3Credential::AliyunOss(c)) => self
                .get_aliyun_oss_temporary_credentials(sts_request, c)
                .await
                .map_err(Into::into),
            c
            @ (Some(S3Credential::AccessKey(..) | S3Credential::AwsSystemIdentity(..)) | None) => {
                let sts_arn = self
                    .sts_role_arn
                    .as_ref()
                    .or(self.connection.assume_role_arn.as_ref())
                    .map(String::as_str);

                if sts_arn.is_none() && S3Flavor::Aws == self.connection.flavor {
                    return Err(TableConfigError::Misconfiguration(
                        "Either `sts-role-arn` or `assume-role-arn` is required for Storage Profiles with AWS flavor if STS is enabled.".to_string(),
                    ));
                }

                self.get_sts_token(sts_request, c.as_ref(), sts_arn)
                    .await
                    .map_err(Into::into)
            }
        }
    }

    async fn get_cloudflare_r2_temporary_credentials(
        &self,
        sts_request: &ShortTermCredentialsRequest,
        cred: S3CloudflareR2Credential,
    ) -> Result<aws_sdk_sts::types::Credentials, CredentialsError> {
        let table_location = &sts_request.table_location;
        let storage_permissions = sts_request.storage_permissions;

        let table_location = S3Location::try_from_location(table_location, true).map_err(|e| {
            CredentialsError::ShortTermCredential {
                source: None,
                reason: format!("Could not generate downscoped policy for temporary credentials as location is no valid S3 location: {e}").to_string(),
            }
        })?;

        let bucket_name = table_location.bucket_name();
        let key = format!("{}/", table_location.key().join("/"));

        // Prepare the request payload for Cloudflare R2 API
        let permission = match storage_permissions {
            StoragePermissions::Read => "object-read-only",
            StoragePermissions::ReadWrite | StoragePermissions::ReadWriteDelete => {
                "object-read-write"
            }
        };

        let ttl_seconds = self.settings.sts_token_validity_seconds;
        let payload = serde_json::json!({
            "bucket": bucket_name,
            "prefixes": [key],
            "permission": permission,
            "ttlSeconds": ttl_seconds,
            "parentAccessKeyId": cred.access_key_id,
        });

        // Make the API request to Cloudflare R2
        let client = S3_HTTP_CLIENT.clone();
        let response = client
            .post(format!(
                "https://api.cloudflare.com/client/v4/accounts/{}/r2/temp-access-credentials",
                cred.account_id
            ))
            .header("Authorization", format!("Bearer {}", cred.token))
            .json(&payload)
            .send()
            .await
            .map_err(|e| CredentialsError::ShortTermCredential {
                source: Some(Box::new(e)),
                reason: "Failed to request temporary credentials from Cloudflare R2 temp-access-credentials Endpoint".to_string(),
            })?;

        // Parse the response
        if !response.status().is_success() {
            let status_code = response.status();
            let body = read_error_body(response, CLOUDFLARE_R2).await;
            let rejection = cloudflare_r2_rejection(status_code, &body);
            tracing::debug!(
                http_status = rejection.http_status(),
                code = rejection.code(),
                api_message = rejection.message(),
                "Failed to get temporary credentials from Cloudflare R2",
            );
            return Err(CredentialsError::ShortTermCredential {
                source: None,
                reason: credentials_failure_reason(CLOUDFLARE_R2, &rejection),
            });
        }

        let body = read_body_capped(response, CREDENTIALS_BODY_LIMIT)
            .await
            .map_err(|e| CredentialsError::ShortTermCredential {
                source: Some(Box::new(e)),
                reason: "Failed to read temporary credentials response from Cloudflare R2."
                    .to_string(),
            })?;
        let tmp_credentials: R2TemporaryCredentialsResponse =
            parse_json_body(&body).map_err(|e| CredentialsError::ShortTermCredential {
                source: Some(e),
                reason: "Failed to parse temporary credentials response from Cloudflare R2."
                    .to_string(),
            })?;

        // Return the credentials
        Ok(aws_sdk_sts::types::Credentials::builder()
            .access_key_id(tmp_credentials.result.access_key_id)
            .secret_access_key(tmp_credentials.result.secret_access_key)
            .session_token(tmp_credentials.result.session_token)
            .expiration(
                (std::time::SystemTime::now() + std::time::Duration::from_secs(ttl_seconds)).into(),
            )
            .build()
            .unwrap())
    }

    /// Fetch downscoped temporary credentials from the Alibaba Cloud STS `AssumeRole` API.
    ///
    /// Alibaba Cloud OSS is S3-compatible for data-plane operations, but its STS uses the
    /// Alibaba Cloud RPC signing scheme (HMAC-SHA1 over a canonicalized query string) rather than
    /// AWS `SigV4`, so we cannot reuse the AWS SDK STS client. The role to assume is taken from the
    /// storage profile (`sts_role_arn`, falling back to `assume_role_arn`), and access is scoped to
    /// the table location via a RAM policy.
    async fn get_aliyun_oss_temporary_credentials(
        &self,
        sts_request: &ShortTermCredentialsRequest,
        cred: S3AccessKeyCredential,
    ) -> Result<aws_sdk_sts::types::Credentials, CredentialsError> {
        let role_arn = self
            .sts_role_arn
            .as_ref()
            .or(self.connection.assume_role_arn.as_ref())
            .ok_or_else(|| {
                CredentialsError::Misconfiguration(
                    "Either `sts-role-arn` or `assume-role-arn` (an Alibaba Cloud RAM role ARN) is \
                     required for Storage Profiles using the `aliyun-oss` credential type."
                        .to_string(),
                )
            })?;

        let policy = self.get_aliyun_oss_sts_policy_string(
            &sts_request.table_location,
            sts_request.storage_permissions,
        )?;

        let ttl_seconds = self.settings.sts_token_validity_seconds;
        let endpoint = self.connection.aliyun_sts_endpoint();

        // Build the parameters for the `AssumeRole` RPC action. Signing requires all business and
        // system parameters (except `Signature`) to participate in the canonicalized query string.
        let nonce = uuid::Uuid::new_v4().to_string();
        let timestamp = format_aliyun_iso8601(std::time::SystemTime::now());
        let duration_seconds = i32::try_from(ttl_seconds).unwrap_or(3600).to_string();

        let params = aliyun_assume_role_params(
            role_arn,
            &policy,
            &duration_seconds,
            &cred.access_key_id,
            cred.external_id.as_deref(),
            &nonce,
            &timestamp,
        );

        let signature = sign_aliyun_rpc_request("POST", &params, &cred.secret_access_key);

        // The signed request is sent as an `application/x-www-form-urlencoded` POST body.
        let mut form: Vec<(String, String)> = params
            .into_iter()
            .map(|(k, v)| (k.to_string(), v))
            .collect();
        form.push(("Signature".to_string(), signature));

        let client = S3_HTTP_CLIENT.clone();
        let response = client
            .post(endpoint)
            .form(&form)
            .send()
            .await
            .map_err(|e| CredentialsError::ShortTermCredential {
                source: Some(Box::new(e)),
                reason: "Failed to request temporary credentials from the Alibaba Cloud STS \
                         AssumeRole endpoint"
                    .to_string(),
            })?;

        if !response.status().is_success() {
            let status_code = response.status();
            let body = read_error_body(response, ALIBABA_CLOUD_STS).await;
            let rejection = aliyun_sts_rejection(status_code, &body);
            tracing::debug!(
                http_status = rejection.http_status(),
                code = rejection.code(),
                sts_message = rejection.message(),
                request_id = rejection.request_id(),
                "Failed to get temporary credentials from Alibaba Cloud STS",
            );
            return Err(CredentialsError::ShortTermCredential {
                source: None,
                reason: credentials_failure_reason(ALIBABA_CLOUD_STS, &rejection),
            });
        }

        let body = read_body_capped(response, CREDENTIALS_BODY_LIMIT)
            .await
            .map_err(|e| CredentialsError::ShortTermCredential {
                source: Some(Box::new(e)),
                reason: "Failed to read AssumeRole response from Alibaba Cloud STS.".to_string(),
            })?;
        let tmp_credentials: AliyunAssumeRoleResponse =
            parse_json_body(&body).map_err(|e| CredentialsError::ShortTermCredential {
                source: Some(e),
                reason: "Failed to parse AssumeRole response from Alibaba Cloud STS as json."
                    .to_string(),
            })?;
        let creds = tmp_credentials.credentials;

        // Use the expiration STS actually granted rather than recomputing `now + DurationSeconds`:
        // STS may cap the lifetime below the requested duration, and honouring its value keeps the
        // cached credential from being served past its real validity.
        let expiration = aws_sdk_sts::primitives::DateTime::from_str(
            &creds.expiration,
            aws_sdk_sts::primitives::DateTimeFormat::DateTime,
        )
        .map_err(|e| CredentialsError::ShortTermCredential {
            source: Some(Box::new(e)),
            reason: format!(
                "Failed to parse the `Expiration` returned by Alibaba Cloud STS ({:?}) as an \
                 RFC-3339 timestamp.",
                creds.expiration
            ),
        })?;

        Ok(aws_sdk_sts::types::Credentials::builder()
            .access_key_id(creds.access_key_id)
            .secret_access_key(creds.access_key_secret)
            .session_token(creds.security_token)
            .expiration(expiration)
            .build()
            .unwrap())
    }

    /// Build the RAM policy string used to downscope Alibaba Cloud STS credentials to the table
    /// location. Mirrors [`Self::get_sts_policy_string`] but emits Alibaba Cloud `acs:oss`
    /// resource names and OSS actions instead of AWS S3 ones.
    fn get_aliyun_oss_sts_policy_string(
        &self,
        table_location: &Location,
        storage_permissions: StoragePermissions,
    ) -> Result<String, CredentialsError> {
        let table_location = S3Location::try_from_location(table_location, true).map_err(|e| {
            CredentialsError::ShortTermCredential {
                source: None,
                reason: format!("Could not generate downscoped policy for temporary credentials as location is no valid S3 location: {e}"),
            }
        })?;
        let bucket = table_location.bucket_name().trim_end_matches('/');
        let key = format!("{}/", table_location.key().join("/"));

        // Alibaba Cloud RAM treats `*` and `?` as wildcards in `Resource` / `oss:Prefix` and, unlike
        // AWS IAM, offers no escape sequence for a literal occurrence. A location containing either
        // character would silently broaden the granted scope, so reject it instead of emitting a
        // policy that grants more than the intended prefix.
        if let Some(bad) = bucket
            .chars()
            .chain(key.chars())
            .find(|c| *c == '*' || *c == '?')
        {
            return Err(CredentialsError::ShortTermCredential {
                source: None,
                reason: format!(
                    "Could not generate downscoped Alibaba Cloud RAM policy: table location \
                     contains the wildcard character `{bad}`, which cannot be escaped in an \
                     `acs:oss` resource and would broaden the granted scope.",
                ),
            });
        }

        let key_wildcard = format!("{key}*");

        // Object-scoped actions. `oss:ListParts` lists the parts of a single upload
        // (`GET /{object}?uploadId=`) and is therefore object-scoped. Mirrors the AWS policy
        // (`permission_to_actions`), which grants the object-scoped `s3:ListMultipartUploadParts`
        // and never the bucket-wide multipart listing.
        let mut object_actions = match storage_permissions {
            StoragePermissions::Read => vec!["oss:GetObject", "oss:GetObjectVersion"],
            StoragePermissions::ReadWrite => vec![
                "oss:GetObject",
                "oss:GetObjectVersion",
                "oss:PutObject",
                "oss:AbortMultipartUpload",
                "oss:ListParts",
            ],
            StoragePermissions::ReadWriteDelete => vec![
                "oss:GetObject",
                "oss:GetObjectVersion",
                "oss:PutObject",
                "oss:AbortMultipartUpload",
                "oss:ListParts",
                "oss:DeleteObject",
            ],
        };
        if self.grants_object_tagging(storage_permissions) {
            object_actions.extend(OSS_OBJECT_TAGGING_ACTIONS);
        }

        let policy = json!({
            "Version": "1",
            "Statement": [
                {
                    "Effect": "Allow",
                    "Action": object_actions,
                    "Resource": format!("acs:oss:*:*:{bucket}/{key_wildcard}"),
                },
                {
                    // `oss:Prefix` only constrains `oss:ListObjects`, so the prefix-conditioned
                    // statement lists only that action.
                    "Effect": "Allow",
                    "Action": ["oss:ListObjects"],
                    "Resource": format!("acs:oss:*:*:{bucket}"),
                    "Condition": {
                        "StringLike": {
                            "oss:Prefix": key_wildcard,
                        },
                    },
                },
                {
                    // Bucket-scoped, prefix-independent action granted unconditionally on the
                    // bucket — a prefix condition would never match this prefix-less request and
                    // would effectively deny it. An S3-SDK client (Lakekeeper vends OSS through the
                    // S3-compatible data plane) calls `GetBucketLocation` to discover the bucket
                    // region before issuing data-plane requests, mirroring the AWS policy's
                    // `s3:GetBucketLocation` statement. We deliberately do NOT grant
                    // `oss:ListMultipartUploads` here: it is bucket-wide (`GET /?uploads`) and
                    // would let the credential enumerate in-progress uploads across every prefix in
                    // the bucket. AWS grants no equivalent, and an Iceberg client only needs the
                    // object-scoped `oss:ListParts` (granted above) to complete its own uploads.
                    "Effect": "Allow",
                    "Action": ["oss:GetBucketLocation"],
                    "Resource": format!("acs:oss:*:*:{bucket}"),
                },
            ],
        });

        serde_json::to_string(&policy).map_err(|e| CredentialsError::ShortTermCredential {
            source: Some(Box::new(e)),
            reason: "Failed to serialize Alibaba Cloud STS downscoped policy".to_string(),
        })
    }

    async fn get_sts_token(
        &self,
        sts_request: &ShortTermCredentialsRequest,
        s3_credential: Option<&S3Credential>,
        role_arn: Option<&str>,
    ) -> Result<aws_sdk_sts::types::Credentials, CredentialsError> {
        let policy = self
            .get_sts_policy_string(&sts_request.table_location, sts_request.storage_permissions)?;
        self.assume_role_with_sts(s3_credential, role_arn, Some(policy))
            .await
    }

    async fn assume_role_with_sts(
        &self,
        s3_credential: Option<&S3Credential>,
        role_arn: Option<&str>,
        policy: Option<String>,
    ) -> Result<aws_sdk_sts::types::Credentials, CredentialsError> {
        // We expect that we are able to assume the STS role directly, without needing to assume
        // the `assume-role-arn` role first.
        let (sdk_config, auth) = self.aws_sdk_config(s3_credential, None).await?;
        let external_id = auth
            .as_ref()
            .and_then(|c| c.external_id().map(ToString::to_string));

        // Build the STS client, optionally overriding the endpoint if a separate
        // STS endpoint is configured (common with S3-compatible storage).
        let sts_conf = if let Some(sts_endpoint) = &self.connection.sts_endpoint {
            aws_sdk_sts::config::Config::from(&sdk_config)
                .to_builder()
                .endpoint_url(sts_endpoint.to_string())
                .build()
        } else {
            aws_sdk_sts::config::Config::from(&sdk_config)
        };
        let sts_client = aws_sdk_sts::Client::from_conf(sts_conf);

        let assume_role_builder = sts_client
            .assume_role()
            .role_session_name("lakekeeper-sts")
            .duration_seconds(
                i32::try_from(self.settings.sts_token_validity_seconds).unwrap_or(3600),
            );

        // Attach policy if provided
        let assume_role_builder = if let Some(policy) = policy {
            assume_role_builder.policy(policy)
        } else {
            assume_role_builder
        };

        // Attach ARN if provided.
        // Some non AWS S3 implementations (e.g. MinIO) don't require an arn.
        let assume_role_builder = if let Some(role_arn) = role_arn {
            assume_role_builder.role_arn(role_arn)
        } else {
            assume_role_builder
        };

        let assume_role_builder = if let Some(external_id) = external_id {
            assume_role_builder.external_id(external_id)
        } else {
            assume_role_builder
        };

        let assume_role_builder = if self.connection.sts_session_tags.is_empty() {
            assume_role_builder
        } else {
            let tags: Vec<Tag> = self
                .connection
                .sts_session_tags
                .iter()
                .map(|(key, value)| {
                    Tag::builder().key(key).value(value).build().map_err(|e| {
                        CredentialsError::ShortTermCredential {
                            reason: format!("Failed to build STS tag: {e}"),
                            source: Some(Box::new(e)),
                        }
                    })
                })
                .collect::<Result<_, _>>()?;
            assume_role_builder.set_tags(Some(tags))
        };

        let v = assume_role_builder.send().await.map_err(|e| {
            tracing::warn!(
                "Failed to assume role via STS with partition `{}`: {e:?}",
                self.sts_policy_partition()
            );
            CredentialsError::StsRejected {
                rejection: sts_rejection(&e),
                source: Box::new(e),
            }
        })?;

        v.credentials.ok_or_else(|| {
            tracing::warn!("No credentials returned from STS");
            CredentialsError::ShortTermCredential {
                source: None,
                reason: "No credentials returned from STS".to_string(),
            }
        })
    }

    /// Checks the server's rules for AWS system identities against this profile and
    /// `credential`: first those of the connection, then the rule for `sts-role-arn`.
    fn check_aws_system_identity(
        &self,
        credential: Option<&S3Credential>,
        rules: SystemIdentityRules,
    ) -> Result<(), CredentialsError> {
        self.connection
            .check_aws_system_identity(credential, rules)?;
        self.check_sts_role_external_id(credential, rules)
    }

    /// A system identity that assumes `sts-role-arn` for vended credentials must name an
    /// external id if the server requires one.
    fn check_sts_role_external_id(
        &self,
        credential: Option<&S3Credential>,
        rules: SystemIdentityRules,
    ) -> Result<(), CredentialsError> {
        let Some(S3Credential::AwsSystemIdentity(identity)) = credential else {
            return Ok(());
        };
        if self.settings.sts_enabled
            && non_blank(self.sts_role_arn.as_deref()).is_some()
            && rules.require_external_id
            && non_blank(identity.external_id.as_deref()).is_none()
        {
            return Err(CredentialsError::Misconfiguration(
                EXTERNAL_ID_REQUIRED.to_string(),
            ));
        }
        Ok(())
    }

    /// Checks the server's rules for AWS system identities against this profile and
    /// `credential`, without contacting storage.
    pub(super) fn check_credential(
        &self,
        credential: Option<&S3Credential>,
    ) -> Result<(), CredentialsError> {
        self.check_aws_system_identity(credential, SystemIdentityRules::from(&*CONFIG))
    }

    /// The AWS SDK config for this profile with `credential`, assuming `assume_role_arn` if
    /// given, and the auth it was built from. Every signing identity and STS call of a profile
    /// starts here, once the server's rules for AWS system identities pass.
    async fn aws_sdk_config(
        &self,
        credential: Option<&S3Credential>,
        assume_role_arn: Option<&str>,
    ) -> Result<(SdkConfig, Option<S3Auth>), CredentialsError> {
        self.check_credential(credential)?;
        let (mut s3_settings, auth) = self.connection.sdk_inputs(credential)?;
        s3_settings.assume_role_arn = assume_role_arn.map(String::from);
        let sdk_config = s3_settings.get_sdk_config(auth.as_ref()).await;
        Ok((sdk_config, auth))
    }

    /// Get the signing identity for the S3 credentials.
    ///
    /// # Errors
    /// - Returns an error if the credentials are misconfigured or if the signing identity cannot be obtained.
    pub async fn get_signing_identity(
        &self,
        s3_credential: Option<&S3Credential>,
    ) -> Result<Identity, ErrorModel> {
        // Static keys sign without a network call. Assuming a role or loading the system
        // identity calls a service, so the identity is cached. An entry is cached only after
        // `aws_sdk_config` checked the server's rules for this profile and credential.
        if self.connection.assume_role_arn.is_none()
            && !matches!(s3_credential, Some(S3Credential::AwsSystemIdentity(_)))
        {
            return self.load_signing_identity(s3_credential).await;
        }
        let key = StorageContextKey::new(self.into(), s3_credential.map(Into::into));
        get_or_load_stc(
            &S3_SIGNING_IDENTITY_CACHE,
            CredentialCacheType::S3SigningIdentity,
            key,
            || async {
                let identity = self.load_signing_identity(s3_credential).await?;
                let valid_until = signing_identity_valid_until(
                    identity.expiration(),
                    SystemTime::now(),
                    Instant::now(),
                );
                Ok::<_, ErrorModel>(CachedStc::new(identity, valid_until))
            },
        )
        .await
        .map(|(identity, _from_cache)| identity)
    }

    async fn load_signing_identity(
        &self,
        s3_credential: Option<&S3Credential>,
    ) -> Result<Identity, ErrorModel> {
        let (sdk, _) = self
            .aws_sdk_config(s3_credential, self.connection.assume_role_arn.as_deref())
            .await?;
        let token_provider = sdk.credentials_provider().ok_or_else(|| {
            ErrorModel::precondition_failed(
                "Cannot sign requests for Warehouses without S3 credentials",
                "SignWithoutCredentials",
                None,
            )
        })?;

        let identity = token_provider
            .provide_credentials()
            .await
            .map_err(|e| {
                ErrorModel::precondition_failed(
                    "Failed to obtain signing identity from S3 credentials",
                    "SigningIdentityError",
                    Some(Box::new(e)),
                )
            })?
            .into();

        Ok(identity)
    }

    fn permission_to_actions(storage_permissions: StoragePermissions) -> &'static [&'static str] {
        match storage_permissions {
            StoragePermissions::Read => &["s3:GetObject", "s3:GetObjectVersion"],
            StoragePermissions::ReadWrite => &[
                "s3:GetObject",
                "s3:GetObjectVersion",
                "s3:PutObject",
                "s3:AbortMultipartUpload",
                "s3:ListMultipartUploadParts",
            ],
            StoragePermissions::ReadWriteDelete => &[
                "s3:GetObject",
                "s3:GetObjectVersion",
                "s3:PutObject",
                "s3:DeleteObject",
                "s3:AbortMultipartUpload",
                "s3:ListMultipartUploadParts",
            ],
        }
    }

    /// The AWS partition to write into the ARNs of a vended-credential policy.
    ///
    /// Lakekeeper derives the partition; no setting names it. Only AWS itself has partitions:
    /// the `region` and role ARN of an S3-compatible store are free-form and would produce
    /// false positives, so those keep the commercial partition that every S3-compatible store
    /// expects.
    ///
    /// A profile without an `endpoint` is the only one we know reaches AWS itself, because the
    /// SDK resolves the endpoint from the region; there a region whose partition is known
    /// decides. Every other profile — an explicit endpoint, a commercial region, a
    /// pseudo-region such as `aws-us-gov-global`, or a region of a partition AWS adds after
    /// this release — takes the partition of the role ARN, which is mandatory on the AWS STS
    /// path.
    fn sts_policy_partition(&self) -> &str {
        if !matches!(self.connection.flavor, S3Flavor::Aws) {
            return AWS_COMMERCIAL_PARTITION;
        }

        self.connection
            .endpoint
            .is_none()
            .then(|| partition_from_region(&self.connection.region))
            .flatten()
            .or_else(|| {
                [
                    self.sts_role_arn.as_deref(),
                    self.connection.assume_role_arn.as_deref(),
                ]
                .into_iter()
                .flatten()
                .find_map(partition_from_arn)
            })
            .unwrap_or(AWS_COMMERCIAL_PARTITION)
    }

    fn get_sts_policy_string(
        &self,
        table_location: &Location,
        storage_permissions: StoragePermissions,
    ) -> Result<String, CredentialsError> {
        let table_location = S3Location::try_from_location(table_location, true).map_err(|e| {
            CredentialsError::ShortTermCredential {
                source: None,
                reason: format!("Could not generate downscoped policy for temporary credentials as location is no valid S3 location: {e}").to_string(),
            }
        })?;
        let bucket_arn = format!(
            "arn:{}:s3:::{}",
            self.sts_policy_partition(),
            table_location.bucket_name().trim_end_matches('/')
        );
        let key = escape_iam_glob_literal(&format!("{}/", table_location.key().join("/")));
        let key_wildcard = format!("{key}*");

        let mut actions = Self::permission_to_actions(storage_permissions).to_vec();
        if self.grants_object_tagging(storage_permissions) {
            actions.extend(S3_OBJECT_TAGGING_ACTIONS);
        }
        let mut statements = vec![
            json!({
                "Sid": "TableAccess",
                "Effect": "Allow",
                "Action": actions,
                // `{key}*` already matches the exact key `{key}` (IAM `*` is
                // zero-or-more chars), so a single wildcard ARN is sufficient.
                // Keeping it to one entry also keeps the policy smaller, which
                // matters because AWS STS enforces a (small, undocumented)
                // limit on the *packed* size of the session policy.
                "Resource": format!("{bucket_arn}/{key_wildcard}"),
            }),
            json!({
                "Sid": "ListBucketForFolder",
                "Effect": "Allow",
                "Action": "s3:ListBucket",
                "Resource": bucket_arn,
                "Condition": {
                    "StringLike": {
                        "s3:prefix": key_wildcard,
                    },
                },
            }),
            // Some AWS clients call GetBucketLocation to discover the bucket's
            // region before issuing data-plane requests. Without it, requests
            // can fail with `IllegalLocationConstraintException`.
            json!({
                "Sid": "GetBucketLocation",
                "Effect": "Allow",
                "Action": "s3:GetBucketLocation",
                "Resource": bucket_arn,
            }),
        ];

        if let Some(kms_key_arn) = self.connection.aws_kms_key_arn.as_ref() {
            statements.push(json!({
                "Sid": "KmsAccess",
                "Effect": "Allow",
                "Action": ["kms:Decrypt", "kms:GenerateDataKey"],
                "Resource": kms_key_arn,
            }));
        }

        if self
            .settings
            .sts_session_policy_principal
            .unwrap_or_default()
        {
            for statement in &mut statements {
                statement["Principal"] = json!("*");
            }
        }

        let policy = json!({
            "Version": "2012-10-17",
            "Statement": statements,
        });

        serde_json::to_string(&policy).map_err(|e| CredentialsError::ShortTermCredential {
            source: Some(Box::new(e)),
            reason: "Failed to serialize STS downscoped policy".to_string(),
        })
    }

    fn normalize_sts_role_arn(&mut self) {
        if let Some(sts_role_arn) = self.sts_role_arn.as_ref() {
            if sts_role_arn.trim().is_empty() {
                self.sts_role_arn = None;
            } else {
                self.sts_role_arn = Some(sts_role_arn.trim().to_string());
            }
        }
    }

    /// Cloudflare R2 vends credentials through its own API, so STS is on and no role is
    /// assumed.
    fn normalize_r2(&mut self) {
        self.sts_role_arn = None;
        self.settings.sts_enabled = true;
    }

    /// Normalize a profile that authenticates to Alibaba Cloud OSS.
    ///
    /// Its temporary credentials are vended via the Alibaba Cloud STS `AssumeRole` API, hence
    /// `sts_enabled` is forced on, and a RAM role ARN (`sts_role_arn` or `assume_role_arn`) must
    /// be present because `AssumeRole` cannot be called without one.
    fn normalize_oss(&mut self) -> Result<(), InvalidProfileError> {
        self.settings.sts_enabled = true;

        if self.sts_role_arn.is_none() && self.connection.assume_role_arn.is_none() {
            return Err(InvalidProfileError {
                source: None,
                reason: "Either `sts-role-arn` or `assume-role-arn` (an Alibaba Cloud RAM role \
                         ARN) is required for Storage Profiles using the `aliyun-oss` credential \
                         type."
                    .to_string(),
                entity: "sts-role-arn".to_string(),
            });
        }

        Ok(())
    }
}

impl S3Connection {
    /// The hosts that `endpoint` and `sts-endpoint` make Lakekeeper connect to: the bucket's
    /// host, which the S3 client derives from the endpoint and the addressing style, the
    /// endpoint's host and the STS host. Empty if neither is set.
    pub(crate) fn endpoint_hosts(&self) -> Vec<url::Host> {
        let host_of = |url: &url::Url| url.host().map(|host| host.to_owned());
        let bucket_host = self
            .endpoint
            .as_ref()
            .and_then(|_| connection_to_s3_settings(self).bucket_host(&self.bucket));
        bucket_host
            .into_iter()
            .chain(self.endpoint.as_ref().and_then(host_of))
            .chain(self.sts_endpoint.as_ref().and_then(host_of))
            .collect()
    }

    /// The URLs at which the storage serves the bucket of this connection in `style`, see
    /// [`S3Settings::bucket_urls`].
    ///
    /// With a custom endpoint and `path-style-access`, there are no virtual-host URLs: such a
    /// store may serve buckets only by path and ignore the bucket in the host. Without
    /// `path-style-access`, Lakekeeper's own client uses virtual-host style, so a store that
    /// works with Lakekeeper takes the bucket from the host.
    #[cfg(feature = "s3-signer")]
    pub(crate) fn bucket_urls(&self, style: S3UrlStyle) -> Vec<url::Url> {
        if style == S3UrlStyle::VirtualHost
            && self.endpoint.is_some()
            && self.path_style_access == Some(true)
        {
            return Vec::new();
        }
        connection_to_s3_settings(self).bucket_urls(&self.bucket, style)
    }

    #[must_use]
    /// Check whether the location of this connection is overlapping
    /// with the given connection.
    pub fn is_overlapping_location(&self, other: &Self) -> bool {
        // Different bucket or endpoint means no overlap. Without an endpoint the region picks
        // the endpoint, so a different region means no overlap too.
        if self.bucket != other.bucket
            || self.endpoint != other.endpoint
            || (self.endpoint.is_none() && self.region != other.region)
        {
            return false;
        }

        // If key prefixes are identical, they overlap
        if self.key_prefix == other.key_prefix {
            return true;
        }

        match (&self.key_prefix, &other.key_prefix) {
            // both have Some key_prefix values - check if one is a prefix of the other
            (Some(key_prefix), Some(other_key_prefix)) => {
                let kp1 = format!("{key_prefix}/");
                let kp2 = format!("{other_key_prefix}/");
                kp1.starts_with(&kp2) || kp2.starts_with(&kp1)
            }
            // If either has no key prefix, it can access the entire bucket
            (None, _) | (_, None) => true,
        }
    }

    /// Create a new S3 client with the provided authentication method.
    ///
    /// # Errors
    /// - If system identity is requested but disabled in the configuration
    /// - If the client cannot be initialized
    pub async fn lakekeeper_io(
        &self,
        credential: Option<&S3Credential>,
    ) -> Result<S3Storage, CredentialsError> {
        let (mut s3_settings, auth) = self.sdk_inputs(credential)?;
        // Alibaba Cloud OSS does not implement chunked encoding, so we need the fallback
        // to "strict s3 compatibility behavious"; see `S3Settings`
        s3_settings.s3_compat_checksums = matches!(credential, Some(S3Credential::AliyunOss(_)));
        Ok(s3_settings.get_storage_client(auth.as_ref()).await)
    }

    /// Validate the S3 connection and canonicalize it. A Cloudflare R2 or Alibaba Cloud OSS
    /// credential sets the S3-compatible flavor and requires an `endpoint`.
    ///
    /// # Errors
    /// - Fails if the bucket name is invalid.
    /// - Fails if the region is too long.
    /// - Fails if the key prefix is too long.
    /// - Fails if the region or endpoint is missing.
    /// - Fails if the endpoint is not a valid URL.
    pub(super) fn normalize(
        &mut self,
        credential: Option<&S3Credential>,
    ) -> Result<(), ValidationError> {
        validate_bucket_name(&self.bucket).map_err(|e| InvalidProfileError {
            source: None,
            reason: e.to_string(),
            entity: "bucket".to_string(),
        })?;
        validate_region(&self.region)?;
        self.validate_session_tags()?;
        self.normalize_key_prefix()?;
        self.normalize_endpoint()?;
        self.normalize_sts_endpoint()?;
        self.normalize_assume_role_arn();
        self.check_credential(credential)?;
        self.normalize_kms_key_arn();

        if let Some(S3Credential::CloudflareR2(_)) = credential {
            self.normalize_r2()?;
        }

        if let Some(S3Credential::AliyunOss(_)) = credential {
            self.normalize_oss()?;
        }

        Ok(())
    }

    /// Check if the connection can be updated with the other connection.
    /// `key_prefix` and `bucket` must be the same.
    /// `region` must be the same unless an `endpoint` is set in the new connection,
    /// in which case the region does not determine the S3 endpoint.
    /// We enforce this to avoid issues by accidentally changing the bucket or region
    /// of a warehouse, after which all tables would not be accessible anymore.
    /// Changing an endpoint might still result in an invalid connection, but we allow it.
    ///
    /// # Errors
    /// Fails if the `bucket` or `key_prefix` is different, or if `region` is different
    /// and no `endpoint` is set.
    pub fn update_with(self, other: Self) -> Result<Self, UpdateError> {
        if self.bucket != other.bucket {
            return Err(UpdateError::ImmutableField("bucket".to_string()));
        }

        if self.region != other.region && other.endpoint.is_none() {
            return Err(UpdateError::ImmutableField("region".to_string()));
        }

        if self.key_prefix != other.key_prefix {
            return Err(UpdateError::ImmutableField("key_prefix".to_string()));
        }

        Ok(other)
    }

    /// Base Location for this connection.
    ///
    /// # Errors
    /// Can fail for un-normalized connections
    pub fn base_location(&self) -> Result<S3Location, InvalidLocationError> {
        let prefix = self
            .key_prefix
            .as_ref()
            .map(|s| s.split('/').collect::<Vec<_>>())
            .unwrap_or_default();
        S3Location::new(&self.bucket, &prefix, None)
    }

    /// Determine the Alibaba Cloud STS endpoint. Honours an explicit `sts_endpoint` override,
    /// otherwise derives the regional endpoint from the `region`
    /// (e.g. `https://sts.cn-hangzhou.aliyuncs.com`).
    fn aliyun_sts_endpoint(&self) -> String {
        if let Some(sts_endpoint) = &self.sts_endpoint {
            sts_endpoint.to_string()
        } else {
            format!("https://sts.{}.aliyuncs.com", self.region)
        }
    }

    /// Checks the server's rules for AWS system identities against this connection and
    /// `credential`: whether system identities may be used at all, whether they may be used
    /// without `assume-role-arn`, and whether assuming `assume-role-arn` needs an external id.
    fn check_aws_system_identity(
        &self,
        credential: Option<&S3Credential>,
        rules: SystemIdentityRules,
    ) -> Result<(), CredentialsError> {
        let Some(S3Credential::AwsSystemIdentity(identity)) = credential else {
            return Ok(());
        };
        let misconfiguration =
            |reason: &str| Err(CredentialsError::Misconfiguration(reason.to_string()));
        if !rules.enabled {
            return misconfiguration(SYSTEM_IDENTITY_DISABLED);
        }
        let assume_role_arn = non_blank(self.assume_role_arn.as_deref());
        if assume_role_arn.is_none() && !rules.allow_direct {
            return misconfiguration(ASSUME_ROLE_ARN_REQUIRED);
        }
        if assume_role_arn.is_some()
            && rules.require_external_id
            && non_blank(identity.external_id.as_deref()).is_none()
        {
            return misconfiguration(EXTERNAL_ID_REQUIRED);
        }
        Ok(())
    }

    /// Checks the server's rules for AWS system identities against this connection and
    /// `credential`, without contacting storage.
    pub(super) fn check_credential(
        &self,
        credential: Option<&S3Credential>,
    ) -> Result<(), CredentialsError> {
        self.check_aws_system_identity(credential, SystemIdentityRules::from(&*CONFIG))
    }

    /// The settings and the auth for the storage of this connection with `credential`, once the
    /// server's rules for AWS system identities pass for the connection. Every storage client,
    /// signing identity and STS call starts here.
    fn sdk_inputs(
        &self,
        credential: Option<&S3Credential>,
    ) -> Result<(S3Settings, Option<S3Auth>), CredentialsError> {
        self.check_credential(credential)?;
        Ok((connection_to_s3_settings(self), credential.map(s3_auth)))
    }

    fn validate_session_tags(&self) -> Result<(), ValidationError> {
        self.sts_session_tags
            .iter()
            .map(|(key, value)| {
                Tag::builder().key(key).value(value).build().map_err(|e| {
                    let msg = e.to_string();
                    ValidationError::InvalidProfile(Box::new(InvalidProfileError {
                        source: Some(Box::new(e)),
                        reason: format!(
                            "Invalid STS session tag `{key}` with value {value}. {msg}"
                        ),
                        entity: "sts_session_tags".to_string(),
                    }))
                })
            })
            .collect::<Result<Vec<_>, _>>()?;

        Ok(())
    }

    fn normalize_key_prefix(&mut self) -> Result<(), ValidationError> {
        if let Some(key_prefix) = self.key_prefix.as_mut() {
            *key_prefix = key_prefix.trim().trim_matches('/').to_string();
        }

        if let Some(key_prefix) = self.key_prefix.as_ref()
            && key_prefix.is_empty()
        {
            self.key_prefix = None;
        }

        // Aws supports a max of 1024 chars and we need some buffer for tables.
        if let Some(key_prefix) = self.key_prefix.as_ref()
            && key_prefix.len() > 896
        {
            return Err(InvalidProfileError {
                source: None,
                reason: "Storage Profile `key_prefix` must be less than 896 characters."
                    .to_string(),
                entity: "key_prefix".to_string(),
            }
            .into());
        }
        Ok(())
    }

    fn normalize_endpoint(&mut self) -> Result<(), ValidationError> {
        if let Some(endpoint) = self.endpoint.as_mut() {
            if endpoint.scheme() != "http" && endpoint.scheme() != "https" {
                return Err(InvalidProfileError {
                    source: None,
                    reason: "Storage Profile `endpoint` must have http or https protocol."
                        .to_string(),
                    entity: "S3Endpoint".to_string(),
                }
                .into());
            }

            // If the storage endpoint path is equal to the bucket name, remove it.
            // This is common as in the UI, cloudflare shows the S3 API with the bucket name at the end.
            if endpoint.path().ends_with(&self.bucket) {
                // Remove the bucket from the end of the path
                let path = endpoint.path();
                let new_path = path
                    .strip_suffix(&self.bucket)
                    .unwrap_or(path)
                    .trim_end_matches('/')
                    .to_string();
                endpoint.set_path(&new_path);
            }

            // If a non-empty path is provided, it must be a single slash which we remove.
            if !endpoint.path().is_empty() {
                if endpoint.path() != "/" {
                    return Err(InvalidProfileError {
                        source: None,
                        reason: "Storage Profile `endpoint` must not have a path.".to_string(),
                        entity: "S3Endpoint".to_string(),
                    }
                    .into());
                }

                endpoint.set_path("/");
            }
        }

        Ok(())
    }

    fn normalize_sts_endpoint(&mut self) -> Result<(), ValidationError> {
        if let Some(endpoint) = self.sts_endpoint.as_ref()
            && endpoint.scheme() != "http"
            && endpoint.scheme() != "https"
        {
            return Err(InvalidProfileError {
                source: None,
                reason: "Storage Profile `sts-endpoint` must have http or https protocol."
                    .to_string(),
                entity: "StsEndpoint".to_string(),
            }
            .into());
        }

        Ok(())
    }

    fn normalize_assume_role_arn(&mut self) {
        if let Some(assume_role_arn) = self.assume_role_arn.as_ref() {
            if assume_role_arn.trim().is_empty() {
                self.assume_role_arn = None;
            } else {
                self.assume_role_arn = Some(assume_role_arn.trim().to_string());
            }
        }
    }

    fn normalize_kms_key_arn(&mut self) {
        if let Some(aws_kms_key_arn) = self.aws_kms_key_arn.as_ref() {
            if aws_kms_key_arn.trim().is_empty() {
                self.aws_kms_key_arn = None;
            } else {
                self.aws_kms_key_arn = Some(aws_kms_key_arn.trim().to_string());
            }
        }
    }

    /// Cloudflare R2 needs the S3-compatible flavor and an `endpoint`, and assumes no role.
    fn normalize_r2(&mut self) -> Result<(), InvalidProfileError> {
        self.assume_role_arn = None;
        self.flavor = S3Flavor::S3Compat;

        if self.endpoint.is_none() {
            return Err(InvalidProfileError {
                source: None,
                reason: "Parameter `endpoint` is required for Cloudflare R2.".to_string(),
                entity: "endpoint".to_string(),
            });
        }

        Ok(())
    }

    /// Normalize a connection that authenticates to Alibaba Cloud OSS.
    ///
    /// OSS is S3-compatible for the data plane, so it is always driven with the `S3Compat` flavor.
    /// An explicit `endpoint` is required (otherwise the AWS endpoint template would be used for
    /// IO and requests would fail against OSS).
    fn normalize_oss(&mut self) -> Result<(), InvalidProfileError> {
        self.flavor = S3Flavor::S3Compat;

        // OSS does not support path-style-access
        // See https://www.alibabacloud.com/help/en/oss/developer-reference/use-amazon-s3-sdks-to-access-oss
        if self.path_style_access == Some(true) {
            return Err(InvalidProfileError {
                source: None,
                reason: "`path-style-access` must not be enabled for Alibaba Cloud OSS; OSS \
                         supports only virtual-hosted-style addressing."
                    .to_string(),
                entity: "path-style-access".to_string(),
            });
        }

        if self.endpoint.is_none() {
            return Err(InvalidProfileError {
                source: None,
                reason: "Parameter `endpoint` is required for Alibaba Cloud OSS.".to_string(),
                entity: "endpoint".to_string(),
            });
        }

        Ok(())
    }
}

/// The kind of temporary credential `get_temporary_credentials` fetches with `s3_credential`.
fn credential_type(s3_credential: Option<&S3Credential>) -> CredentialType {
    match s3_credential {
        Some(S3Credential::CloudflareR2(_)) => CredentialType::R2TemporaryCredentials,
        Some(S3Credential::AliyunOss(_)) => CredentialType::AliyunSts,
        Some(S3Credential::AccessKey(_) | S3Credential::AwsSystemIdentity(_)) | None => {
            CredentialType::S3Sts
        }
    }
}

/// Escape characters that IAM policy strings treat as pattern metacharacters
/// so the input is matched literally inside `Resource` ARNs and `StringLike`
/// condition values.
fn escape_iam_glob_literal(value: &str) -> String {
    let mut out = String::with_capacity(value.len());
    for c in value.chars() {
        match c {
            '*' => out.push_str("${*}"),
            '?' => out.push_str("${?}"),
            '$' => out.push_str("${$}"),
            other => out.push(other),
        }
    }
    out
}

/// Until when the cache treats a signing identity as valid. Static keys of the system identity,
/// for example from the environment, carry no expiry and count as valid for
/// [`STATIC_SIGNING_IDENTITY_VALIDITY`], so the cache serves them for half of it.
/// [`S3Settings::get_sdk_config`] reuses the config they come from for up to 5 minutes, so a key
/// changed in the AWS profile files is used within 10 minutes.
fn signing_identity_valid_until(
    expiration: Option<SystemTime>,
    system_now: SystemTime,
    now: Instant,
) -> Option<Instant> {
    match expiration {
        Some(expiration) => expiration
            .duration_since(system_now)
            .ok()
            .and_then(|valid_for| now.checked_add(valid_for)),
        None => now.checked_add(STATIC_SIGNING_IDENTITY_VALIDITY),
    }
}

/// Validity the cache assumes for a signing identity without an expiry.
const STATIC_SIGNING_IDENTITY_VALIDITY: Duration = Duration::from_mins(10);

fn connection_to_s3_settings(connection: &S3Connection) -> S3Settings {
    S3Settings {
        region: connection.region.clone(),
        endpoint: connection.endpoint.clone(),
        sts_endpoint: connection.sts_endpoint.clone(),
        path_style_access: connection.path_style_access,
        assume_role_arn: connection.assume_role_arn.clone(),
        aws_kms_key_arn: connection.aws_kms_key_arn.clone(),
        sts_session_tags: connection.sts_session_tags.clone(),
        legacy_md5_behavior: connection.legacy_md5_behavior,
        // Set to true if S3 compatible storage does not support chunked encoding for transfers.
        // Currently set per-credential by `lakekeeper_io` for Alibaba OSS; see `S3Settings`.
        s3_compat_checksums: false,
    }
}

#[derive(Debug, Clone, PartialEq, Deserialize)]
#[serde(rename_all = "camelCase")]
struct R2TemporaryCredentialsResponse {
    result: R2TemporaryCredentialsResult,
}

#[derive(Debug, Clone, PartialEq, Deserialize)]
#[serde(rename_all = "camelCase")]
struct R2TemporaryCredentialsResult {
    access_key_id: String,
    secret_access_key: String,
    session_token: String,
}

/// Successful `AssumeRole` response from the Alibaba Cloud STS API (`Format=JSON`).
#[derive(Debug, Clone, PartialEq, Deserialize)]
#[serde(rename_all = "PascalCase")]
struct AliyunAssumeRoleResponse {
    credentials: AliyunStsCredentials,
}

#[derive(Debug, Clone, PartialEq, Deserialize)]
#[serde(rename_all = "PascalCase")]
struct AliyunStsCredentials {
    access_key_id: String,
    access_key_secret: String,
    security_token: String,
    /// RFC-3339 UTC expiration returned by STS, e.g. `2015-04-09T11:52:19Z`. This is the
    /// authoritative validity horizon (it reflects the shorter of the requested `DurationSeconds`
    /// and any cap imposed by the role/policy), so we surface it to clients instead of recomputing
    /// `now + DurationSeconds`.
    expiration: String,
}

/// Longest a credentials request may take, including reading the response.
const CREDENTIALS_REQUEST_TIMEOUT: std::time::Duration = std::time::Duration::from_secs(30);

/// How much of a failed credentials response is read. The errors these endpoints return are
/// far smaller.
const CREDENTIALS_ERROR_BODY_LIMIT: usize = 64 * 1024;

/// How much of a successful credentials response is read. The credentials these endpoints
/// return are far smaller.
const CREDENTIALS_BODY_LIMIT: usize = 1024 * 1024;

const ALIBABA_CLOUD_STS: &str = "Alibaba Cloud STS";
const CLOUDFLARE_R2: &str = "Cloudflare R2";

/// Up to `limit` bytes of the response body, read chunk by chunk; the rest is not read.
async fn read_body_capped(
    mut response: reqwest::Response,
    limit: usize,
) -> Result<Vec<u8>, reqwest::Error> {
    let mut body = Vec::new();
    while body.len() < limit {
        let Some(chunk) = response.chunk().await? else {
            break;
        };
        let take = chunk.len().min(limit - body.len());
        body.extend_from_slice(&chunk[..take]);
    }
    Ok(body)
}

/// `body` as JSON. It must be UTF-8 throughout, including values that are not read.
fn parse_json_body<T: serde::de::DeserializeOwned>(
    body: &[u8],
) -> Result<T, Box<dyn std::error::Error + Send + Sync + 'static>> {
    Ok(serde_json::from_str(std::str::from_utf8(body)?)?)
}

/// The body of a failed credentials call from `endpoint`, for parsing its error; empty when
/// it cannot be read.
async fn read_error_body(response: reqwest::Response, endpoint: &str) -> Vec<u8> {
    read_body_capped(response, CREDENTIALS_ERROR_BODY_LIMIT)
        .await
        .unwrap_or_else(|e| {
            tracing::debug!(
                error = %e.without_url(),
                "Failed to read the error response from {endpoint}"
            );
            Vec::new()
        })
}

/// Error response from the Alibaba Cloud STS API (`Format=JSON`).
#[derive(Debug, Deserialize)]
#[serde(rename_all = "PascalCase")]
struct AliyunStsErrorResponse {
    code: Option<String>,
    message: Option<String>,
    request_id: Option<String>,
}

/// The status plus the code, message and request id parsed from an Alibaba Cloud STS JSON
/// error.
fn aliyun_sts_rejection(status: reqwest::StatusCode, body: &[u8]) -> StsRejection {
    let error = serde_json::from_slice::<AliyunStsErrorResponse>(body).ok();
    let (code, message, request_id) = error
        .map(|e| (e.code, e.message, e.request_id))
        .unwrap_or_default();
    StsRejection::new(Some(status.as_u16()), code, message, request_id)
}

/// Error response from the Cloudflare API, e.g.
/// `{"success": false, "errors": [{"code": 10000, "message": "Authentication error"}]}`.
#[derive(Debug, Deserialize)]
struct CloudflareErrorResponse {
    #[serde(default)]
    errors: Vec<CloudflareError>,
}

#[derive(Debug, Deserialize)]
struct CloudflareError {
    code: Option<serde_json::Value>,
    message: Option<String>,
}

/// The status plus the code and message of the first error parsed from a Cloudflare API
/// error.
fn cloudflare_r2_rejection(status: reqwest::StatusCode, body: &[u8]) -> StsRejection {
    let error = serde_json::from_slice::<CloudflareErrorResponse>(body)
        .ok()
        .and_then(|e| e.errors.into_iter().next());
    let (code, message) = error
        .map(|e| {
            let code = match e.code {
                Some(serde_json::Value::Number(n)) => Some(n.to_string()),
                Some(serde_json::Value::String(s)) => Some(s),
                _ => None,
            };
            (code, e.message)
        })
        .unwrap_or_default();
    StsRejection::new(Some(status.as_u16()), code, message, None)
}

/// What a failed credentials call to `endpoint` returned, for the caller. The raw body is
/// never included.
fn credentials_failure_reason(endpoint: &str, rejection: &StsRejection) -> String {
    let request_id = rejection
        .request_id()
        .map(|id| format!(" (request ID: {id})"))
        .unwrap_or_default();
    format!(
        "Failed to get temporary credentials from {endpoint}: {}{request_id}",
        rejection.summary()
    )
}

/// Format a timestamp as the ISO 8601 UTC string Alibaba Cloud RPC APIs expect,
/// e.g. `2015-04-01T12:00:00Z`. Built manually so it does not depend on the `time` crate's
/// optional `formatting` feature.
fn format_aliyun_iso8601(time: std::time::SystemTime) -> String {
    let dt: time::OffsetDateTime = time.into();
    let dt = dt.to_offset(time::UtcOffset::UTC);
    format!(
        "{:04}-{:02}-{:02}T{:02}:{:02}:{:02}Z",
        dt.year(),
        u8::from(dt.month()),
        dt.day(),
        dt.hour(),
        dt.minute(),
        dt.second(),
    )
}

/// Build the business + system parameters for an Alibaba Cloud STS `AssumeRole` RPC call
/// (everything except `Signature`, which is derived from these).
///
/// `external_id`, when present and non-empty, is forwarded as `ExternalId` so Alibaba Cloud RAM can
/// enforce the `sts:ExternalId` trust-policy condition and prevent the confused-deputy problem.
/// All parameters must be assembled here (before signing) because the RPC signature is computed
/// over the full, sorted parameter set.
fn aliyun_assume_role_params<'a>(
    role_arn: &'a str,
    policy: &'a str,
    duration_seconds: &'a str,
    access_key_id: &'a str,
    external_id: Option<&'a str>,
    nonce: &'a str,
    timestamp: &'a str,
) -> BTreeMap<&'a str, String> {
    let mut params: BTreeMap<&str, String> = BTreeMap::new();
    params.insert("Action", "AssumeRole".to_string());
    params.insert("RoleArn", role_arn.to_string());
    params.insert("RoleSessionName", "lakekeeper-sts".to_string());
    params.insert("Policy", policy.to_string());
    params.insert("DurationSeconds", duration_seconds.to_string());
    params.insert("Format", "JSON".to_string());
    params.insert("Version", "2015-04-01".to_string());
    params.insert("AccessKeyId", access_key_id.to_string());
    params.insert("SignatureMethod", "HMAC-SHA1".to_string());
    params.insert("SignatureVersion", "1.0".to_string());
    params.insert("SignatureNonce", nonce.to_string());
    params.insert("Timestamp", timestamp.to_string());
    if let Some(external_id) = external_id.filter(|id| !id.is_empty()) {
        params.insert("ExternalId", external_id.to_string());
    }
    params
}

/// Sign an Alibaba Cloud RPC request using the HMAC-SHA1 scheme (`SignatureVersion=1.0`).
///
/// Reference: <https://www.alibabacloud.com/help/en/sdk/product-overview/rpc-mechanism>
/// The string-to-sign is `HTTP-Method&percent-encode("/")&percent-encode(canonicalized-query)`,
/// where the canonicalized query is the percent-encoded, alphabetically sorted `key=value` pairs
/// joined by `&`. The signing key is the access-key secret with a trailing `&`.
fn sign_aliyun_rpc_request(
    http_method: &str,
    params: &BTreeMap<&str, String>,
    access_key_secret: &str,
) -> String {
    use base64::Engine as _;
    use hmac::{Hmac, Mac as _};
    use sha1::Sha1;

    // BTreeMap iterates keys in sorted order, which is exactly what the canonicalization requires.
    let canonicalized_query = params
        .iter()
        .map(|(k, v)| format!("{}={}", aliyun_percent_encode(k), aliyun_percent_encode(v)))
        .collect::<Vec<_>>()
        .join("&");

    let string_to_sign = format!(
        "{}&{}&{}",
        http_method,
        aliyun_percent_encode("/"),
        aliyun_percent_encode(&canonicalized_query),
    );

    let signing_key = format!("{access_key_secret}&");
    let mut mac = Hmac::<Sha1>::new_from_slice(signing_key.as_bytes())
        .expect("HMAC can take a key of any size");
    mac.update(string_to_sign.as_bytes());
    base64::engine::general_purpose::STANDARD.encode(mac.finalize().into_bytes())
}

/// Percent-encode a string per Alibaba Cloud's RPC signing rules (RFC 3986 with `+`, `*`, and `%7E`
/// adjustments). Alibaba Cloud requires uppercase hex, spaces as `%20`, and `~` left un-encoded.
fn aliyun_percent_encode(input: &str) -> String {
    const UNRESERVED: &percent_encoding::AsciiSet = &percent_encoding::NON_ALPHANUMERIC
        .remove(b'-')
        .remove(b'_')
        .remove(b'.')
        .remove(b'~');
    percent_encoding::utf8_percent_encode(input, UNRESERVED).to_string()
}

/// Build an `S3Storage` client from vended-credentials properties.
///
/// Reads region, endpoint, path-style-access, the temporary credentials
/// (access key id, secret access key, session token) and the SSE-KMS key from the
/// iceberg-format `TableProperties` previously produced by `generate_table_config`.
///
/// When the config advertises `s3.sse.type = kms`, the client sets SSE-KMS with `s3.sse.key`
/// on every write, the way a client honouring the vended config does. The downscoped
/// session policy vended with the credentials grants KMS on that one key only, so a write
/// that names no key is encrypted with the bucket's default key and is refused by the
/// session policy wherever the bucket default differs from the warehouse key; naming the
/// key keeps the credential validation write inside the policy it was vended with.
pub(super) async fn lakekeeper_io_from_vended_table_config(
    config: &TableProperties,
) -> Result<S3Storage, CredentialsError> {
    let region = config.get_prop_opt::<s3::Region>().unwrap_or_default();
    let endpoint = config.get_prop_opt::<s3::Endpoint>();
    let path_style_access = config.get_prop_opt::<s3::PathStyleAccess>();
    let aws_kms_key_arn = match config.get_prop_opt::<s3::SseType>().as_deref() {
        Some("kms") => config.get_prop_opt::<s3::SseKey>(),
        _ => None,
    };

    let auth = match (
        config.get_prop_opt::<s3::AccessKeyId>(),
        config.get_prop_opt::<s3::SecretAccessKey>(),
    ) {
        (Some(aws_access_key_id), Some(aws_secret_access_key)) => {
            Some(S3Auth::AccessKey(S3AccessKeyAuth {
                aws_access_key_id,
                aws_secret_access_key,
                aws_session_token: config.get_prop_opt::<s3::SessionToken>(),
                external_id: None,
            }))
        }
        (None, None) => None,
        (Some(_), None) => {
            return Err(CredentialsError::MissingCredential(
                "Vended S3 credentials missing s3.secret-access-key".to_string(),
            ));
        }
        (None, Some(_)) => {
            return Err(CredentialsError::MissingCredential(
                "Vended S3 credentials missing s3.access-key-id".to_string(),
            ));
        }
    };

    let settings = S3Settings::builder()
        .region(region)
        .endpoint(endpoint)
        .path_style_access(path_style_access)
        .aws_kms_key_arn(aws_kms_key_arn)
        .build();
    Ok(settings.get_storage_client(auth.as_ref()).await)
}

fn validate_region(region: &str) -> Result<(), InvalidProfileError> {
    lakekeeper_io::s3::validate_region(region).map_err(|e| InvalidProfileError {
        source: None,
        reason: e,
        entity: "region".to_string(),
    })
}

/// Extract the AWS partition from `arn:<partition>:<service>:...`.
///
/// Returns `None` for anything that is not an ARN naming an AWS partition, leaving the caller
/// with its own default.
fn partition_from_arn(arn: &str) -> Option<&str> {
    let mut parts = arn.split(':');
    if parts.next()? != "arn" {
        return None;
    }
    let partition = parts.next()?;
    // A partition is always followed by a non-empty service, for example `iam`.
    if parts.next()?.is_empty() {
        return None;
    }

    if !partition
        .chars()
        .all(|c| c.is_ascii_lowercase() || c.is_ascii_digit() || c == '-')
    {
        return None;
    }

    // Every AWS partition is named `aws` or `aws-<something>`. Other ARN namespaces exist and
    // must not reach a policy: MinIO issues roles as `arn:minio:iam:::role/<id>`, and an
    // `arn:minio:s3:::bucket` resource matches nothing in its policy engine.
    if partition != AWS_COMMERCIAL_PARTITION && !partition.starts_with("aws-") {
        return None;
    }

    Some(partition)
}

/// Map an AWS region to its partition, or `None` if no partition claims the region.
///
/// The prefixes are reduced from the `regionRegex` entries of the `partitions.json` that AWS
/// publishes and that the AWS SDKs embed. They are mutually exclusive, so the order does not
/// matter. Two deliberate inexactnesses: a string like `us-gov-1` is claimed here although AWS
/// resolves it to the commercial partition, and `eusc-de-` is narrower than its regex group so
/// that a future `eusc-fr-` region falls through rather than being guessed at. Regions of the
/// commercial partition are not listed — the caller decides what `None` means.
///
/// If AWS adds a partition, add its prefix here.
fn partition_from_region(region: &str) -> Option<&'static str> {
    const PARTITION_PREFIXES: &[(&str, &str)] = &[
        ("cn-", "aws-cn"),
        ("us-gov-", "aws-us-gov"),
        ("us-iso-", "aws-iso"),
        ("us-isob-", "aws-iso-b"),
        ("us-isof-", "aws-iso-f"),
        ("eu-isoe-", "aws-iso-e"),
        ("eusc-de-", "aws-eusc"),
    ];

    PARTITION_PREFIXES
        .iter()
        .find_map(|(prefix, partition)| region.starts_with(prefix).then_some(*partition))
}

fn push_fsspec_fileio_with_s3v4restsigner(config: &mut TableProperties) {
    config.insert(&s3::Signer("S3V4RestSigner".to_string()));
    config.insert(&custom::CustomConfig {
        key: "py-io-impl".to_string(),
        value: "pyiceberg.io.fsspec.FsspecFileIO".to_string(),
    });
}

fn fn_true() -> bool {
    true
}

fn fn_3600() -> u64 {
    3600
}

impl From<S3CloudflareR2Credential> for S3Credential {
    fn from(cloudflare_credential: S3CloudflareR2Credential) -> Self {
        S3Credential::CloudflareR2(cloudflare_credential)
    }
}

impl From<S3AccessKeyCredential> for S3AccessKeyAuth {
    fn from(access_key_credential: S3AccessKeyCredential) -> Self {
        S3AccessKeyAuth {
            aws_access_key_id: access_key_credential.access_key_id,
            aws_secret_access_key: access_key_credential.secret_access_key,
            aws_session_token: None,
            external_id: access_key_credential.external_id,
        }
    }
}

impl From<S3AwsSystemIdentityCredential> for S3AwsSystemIdentityAuth {
    fn from(system_identity_credential: S3AwsSystemIdentityCredential) -> Self {
        S3AwsSystemIdentityAuth {
            external_id: system_identity_credential.external_id,
        }
    }
}

/// The server's rules for AWS system identities as warehouse storage credentials.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
struct SystemIdentityRules {
    /// System identities may be used at all.
    enabled: bool,
    /// Lakekeeper may use the system identity's own permissions, without assuming
    /// `assume-role-arn`.
    allow_direct: bool,
    /// A system identity that assumes a role must name an `external-id`.
    require_external_id: bool,
}

impl From<&crate::config::DynAppConfig> for SystemIdentityRules {
    fn from(config: &crate::config::DynAppConfig) -> Self {
        Self {
            enabled: config.enable_aws_system_credentials,
            allow_direct: config.s3_enable_direct_system_credentials,
            require_external_id: config.s3_require_external_id_for_system_credentials,
        }
    }
}

const SYSTEM_IDENTITY_DISABLED: &str =
    "System identity credentials are disabled in this Lakekeeper deployment.";
const ASSUME_ROLE_ARN_REQUIRED: &str = "This Lakekeeper deployment requires an `assume-role-arn` in the storage profile to use system identity credentials.";
const EXTERNAL_ID_REQUIRED: &str = "This Lakekeeper deployment requires an `external-id` in the storage credential when system identity credentials assume a role.";

/// `value` unless it is blank.
fn non_blank(value: Option<&str>) -> Option<&str> {
    value.filter(|value| !value.trim().is_empty())
}

/// The auth the AWS SDK uses for `credential`. Only [`S3Connection::sdk_inputs`] calls it, after
/// the server's rules for AWS system identities pass for the connection.
fn s3_auth(credential: &S3Credential) -> S3Auth {
    match credential.clone() {
        S3Credential::AccessKey(c) | S3Credential::AliyunOss(c) => S3Auth::AccessKey(c.into()),
        S3Credential::AwsSystemIdentity(c) => S3Auth::AwsSystemIdentity(c.into()),
        S3Credential::CloudflareR2(S3CloudflareR2Credential {
            access_key_id,
            secret_access_key,
            token: _,
            account_id: _,
        }) => S3Auth::AccessKey(S3AccessKeyAuth {
            aws_access_key_id: access_key_id,
            aws_secret_access_key: secret_access_key,
            aws_session_token: None,
            external_id: None, // Cloudflare R2 does not use external ID
        }),
    }
}

/// What STS answered to a failed `AssumeRole`, without the raw response.
fn sts_rejection(
    error: &aws_sdk_sts::error::SdkError<aws_sdk_sts::operation::assume_role::AssumeRoleError>,
) -> StsRejection {
    use aws_sdk_sts::{error::ProvideErrorMetadata as _, operation::RequestId as _};

    let message = error
        .message()
        .map(ToString::to_string)
        .or_else(|| failure_kind(error).map(ToString::to_string));
    StsRejection::new(
        error.raw_response().map(|r| r.status().as_u16()),
        error.code().map(ToString::to_string),
        message,
        error.request_id().map(ToString::to_string),
    )
}

/// A fixed description of a failure that carries no service error. The error
/// itself stays out: its text can include the raw response.
fn failure_kind(
    error: &aws_sdk_sts::error::SdkError<aws_sdk_sts::operation::assume_role::AssumeRoleError>,
) -> Option<&'static str> {
    use aws_sdk_sts::error::SdkError;

    match error {
        SdkError::ServiceError(_) => None,
        SdkError::TimeoutError(_) => Some("STS did not answer in time"),
        SdkError::DispatchFailure(failure) if failure.is_timeout() => {
            Some("STS did not answer in time")
        }
        SdkError::DispatchFailure(_) => Some("Could not connect to STS"),
        SdkError::ResponseError(_) => Some("STS sent an answer that could not be read"),
        SdkError::ConstructionFailure(_) => Some("The STS request could not be built"),
        _ => Some("The STS request failed"),
    }
}

#[cfg(test)]
mod sts_rejection_tests {
    use aws_sdk_sts::{error::ErrorMetadata, operation::assume_role::AssumeRoleError};
    use aws_smithy_runtime_api::http::{Response, StatusCode};
    use aws_smithy_types::body::SdkBody;

    use super::*;

    type AssumeRoleSdkError = aws_sdk_sts::error::SdkError<AssumeRoleError>;

    fn service_error(status: u16, code: Option<&str>, message: Option<&str>) -> AssumeRoleSdkError {
        let mut meta = ErrorMetadata::builder();
        if let Some(code) = code {
            meta = meta.code(code);
        }
        if let Some(message) = message {
            meta = meta.message(message);
        }
        let mut response = Response::new(
            StatusCode::try_from(status).unwrap(),
            SdkBody::from("<ErrorResponse><Error>raw body</Error></ErrorResponse>"),
        );
        response
            .headers_mut()
            .insert("x-amz-request-id", "1234567890123456");
        AssumeRoleSdkError::service_error(AssumeRoleError::generic(meta.build()), response)
    }

    #[test]
    fn a_service_error_keeps_status_code_message_and_request_id() {
        let rejection = sts_rejection(&service_error(
            403,
            Some("AccessDenied"),
            Some(
                "User: urn:sgws:identity::12345678901234567890:user/credentials-group-a1b2c3 is not authorized",
            ),
        ));
        assert_eq!(rejection.http_status(), Some(403));
        assert_eq!(rejection.code(), Some("AccessDenied"));
        assert_eq!(rejection.request_id(), Some("1234567890123456"));
        assert_eq!(
            rejection.summary(),
            "AccessDenied (HTTP 403): User: urn:sgws:identity::12345678901234567890:user/credentials-group-a1b2c3 is not authorized"
        );
    }

    #[test]
    fn an_unparsable_error_body_keeps_the_status() {
        // An endpoint without STS answers with an S3 error document the STS
        // parser cannot read.
        let rejection = sts_rejection(&service_error(405, None, None));
        assert_eq!(rejection.http_status(), Some(405));
        assert_eq!(rejection.summary(), "HTTP 405");
    }

    fn raw_response(status: u16) -> Response {
        let mut response = Response::new(
            StatusCode::try_from(status).unwrap(),
            SdkBody::from("<Error>raw body</Error>"),
        );
        response
            .headers_mut()
            .insert("x-leaky-header", "raw header");
        response
    }

    #[test]
    fn failures_without_a_service_error_are_named_without_the_raw_error() {
        use aws_smithy_runtime_api::client::result::ConnectorError;

        let cases = [
            (
                AssumeRoleSdkError::timeout_error("raw timeout"),
                "STS did not answer in time",
            ),
            (
                AssumeRoleSdkError::dispatch_failure(ConnectorError::io("raw io".into())),
                "Could not connect to STS",
            ),
            (
                AssumeRoleSdkError::dispatch_failure(ConnectorError::timeout("raw io".into())),
                "STS did not answer in time",
            ),
            (
                AssumeRoleSdkError::response_error("raw parse", raw_response(502)),
                "STS sent an answer that could not be read",
            ),
            (
                AssumeRoleSdkError::construction_failure("raw construction"),
                "The STS request could not be built",
            ),
        ];
        for (error, expected) in cases {
            let rejection = sts_rejection(&error);
            assert_eq!(rejection.message(), Some(expected), "{error:?}");
            assert!(rejection.code().is_none());
            let summary = rejection.summary();
            if rejection.http_status().is_none() {
                assert_eq!(summary, expected);
            }
            for raw in ["raw ", "SdkBody", "Headers", "x-leaky-header"] {
                assert!(!summary.contains(raw), "{summary}");
            }
        }
    }

    #[test]
    fn an_unreadable_answer_keeps_its_status() {
        let rejection = sts_rejection(&AssumeRoleSdkError::response_error(
            "raw parse",
            raw_response(405),
        ));
        assert_eq!(rejection.http_status(), Some(405));
    }

    #[test]
    fn an_unreadable_answer_reaches_the_error_model_without_its_raw_response() {
        let error = AssumeRoleSdkError::response_error("raw parse", raw_response(405));
        let model = ErrorModel::from(CredentialsError::StsRejected {
            rejection: sts_rejection(&error),
            source: Box::new(error),
        });
        assert_eq!(
            model.message,
            "Failed to create short-term credential: STS request failed: HTTP 405: STS sent an \
             answer that could not be read"
        );
        let shown = format!("{} {:?}", model.message, model.stack);
        for raw in ["raw ", "SdkBody", "Headers", "x-leaky-header"] {
            assert!(!shown.contains(raw), "{shown}");
        }
    }

    #[test]
    fn the_error_message_holds_no_raw_response() {
        let error = CredentialsError::StsRejected {
            rejection: sts_rejection(&service_error(403, Some("AccessDenied"), Some("denied"))),
            source: Box::new(std::io::Error::other("sdk error")),
        };
        let model = ErrorModel::from(error);
        assert_eq!(
            model.message,
            "Failed to create short-term credential: STS request failed: AccessDenied (HTTP 403): \
             denied"
        );
        assert_eq!(
            model.stack,
            vec!["STS request ID: 1234567890123456".to_string()]
        );
        for raw in ["ErrorMetadata", "SdkBody", "Headers", "raw body"] {
            assert!(!model.message.contains(raw), "{}", model.message);
        }
    }
}

#[cfg(test)]
pub(crate) mod test {
    use std::{future::Future, str::FromStr as _, sync::LazyLock};

    use tokio::runtime::Runtime;

    use super::*;
    use crate::{
        audit::RecordTime,
        service::storage::{
            StorageCredential, StorageProfile, VendRecordDraft,
            storage_layout::{NamespaceNameContext, NamespacePath, TabularNameContext},
        },
    };

    static COMMON_RUNTIME: LazyLock<Runtime> = LazyLock::new(|| {
        tokio::runtime::Builder::new_multi_thread()
            .enable_all()
            .build()
            .expect("failed to start Tokio runtime")
    });

    const STRICT_RULES: SystemIdentityRules = SystemIdentityRules {
        enabled: true,
        allow_direct: false,
        require_external_id: true,
    };

    fn system_identity(external_id: Option<&str>) -> S3Credential {
        S3Credential::AwsSystemIdentity(S3AwsSystemIdentityCredential {
            external_id: external_id.map(String::from),
        })
    }

    fn system_identity_profile(
        assume_role_arn: Option<&str>,
        sts_role_arn: Option<&str>,
        sts_enabled: bool,
    ) -> S3Profile {
        let mut profile = S3Profile::builder()
            .connection(
                S3Connection::builder()
                    .bucket("test-bucket".to_string())
                    .region("us-east-1".to_string())
                    .flavor(S3Flavor::Aws)
                    .build(),
            )
            .settings(
                S3StorageSettings::builder()
                    .sts_enabled(sts_enabled)
                    .build(),
            )
            .build();
        profile.connection.assume_role_arn = assume_role_arn.map(String::from);
        profile.sts_role_arn = sts_role_arn.map(String::from);
        profile
    }

    /// The rule a profile and credential break under `rules`, or `None`. Checks the connection
    /// and the profile as [`S3Profile::check_credential`] does.
    fn broken_rule(
        profile: &S3Profile,
        credential: &S3Credential,
        rules: SystemIdentityRules,
    ) -> Option<String> {
        match profile.check_aws_system_identity(Some(credential), rules) {
            Ok(()) => None,
            Err(CredentialsError::Misconfiguration(reason)) => Some(reason),
            Err(e) => panic!("unexpected error: {e}"),
        }
    }

    const ROLE: &str = "arn:aws:iam::123456789012:role/warehouse";

    #[test]
    fn system_identities_follow_the_server_rules() {
        let with_id = system_identity(Some("external-id"));
        let without_id = system_identity(None);
        let blank_id = system_identity(Some("  "));
        let direct = SystemIdentityRules {
            allow_direct: true,
            ..STRICT_RULES
        };
        let no_external_id = SystemIdentityRules {
            require_external_id: false,
            ..STRICT_RULES
        };
        let disabled = SystemIdentityRules {
            enabled: false,
            ..STRICT_RULES
        };
        let assumes = system_identity_profile(Some(ROLE), None, false);
        let no_role = system_identity_profile(None, None, false);
        let blank_role = system_identity_profile(Some(""), None, false);
        let vending_role_only = system_identity_profile(None, Some(ROLE), true);
        let unused_vending_role = system_identity_profile(None, Some(ROLE), false);

        let cases: [(&S3Profile, &S3Credential, SystemIdentityRules, Option<&str>); 12] = [
            (&assumes, &with_id, STRICT_RULES, None),
            (&assumes, &with_id, disabled, Some(SYSTEM_IDENTITY_DISABLED)),
            (
                &no_role,
                &with_id,
                STRICT_RULES,
                Some(ASSUME_ROLE_ARN_REQUIRED),
            ),
            (
                &blank_role,
                &with_id,
                STRICT_RULES,
                Some(ASSUME_ROLE_ARN_REQUIRED),
            ),
            (
                &vending_role_only,
                &with_id,
                STRICT_RULES,
                Some(ASSUME_ROLE_ARN_REQUIRED),
            ),
            (&no_role, &without_id, direct, None),
            (
                &assumes,
                &without_id,
                STRICT_RULES,
                Some(EXTERNAL_ID_REQUIRED),
            ),
            (
                &assumes,
                &blank_id,
                STRICT_RULES,
                Some(EXTERNAL_ID_REQUIRED),
            ),
            (&assumes, &without_id, no_external_id, None),
            (
                &vending_role_only,
                &without_id,
                direct,
                Some(EXTERNAL_ID_REQUIRED),
            ),
            (&unused_vending_role, &without_id, direct, None),
            (&vending_role_only, &with_id, direct, None),
        ];
        for (index, (profile, credential, rules, expected)) in cases.into_iter().enumerate() {
            assert_eq!(
                broken_rule(profile, credential, rules).as_deref(),
                expected,
                "case {index}"
            );
        }
    }

    #[test]
    fn other_credentials_pass_every_rule() {
        let disabled = SystemIdentityRules {
            enabled: false,
            ..STRICT_RULES
        };
        let profile = system_identity_profile(None, None, false);
        let access_key = S3Credential::AccessKey(S3AccessKeyCredential {
            access_key_id: "AKIAEXAMPLE".to_string(),
            secret_access_key: "secret".to_string(),
            external_id: None,
        });
        assert!(
            profile
                .check_aws_system_identity(Some(&access_key), disabled)
                .is_ok()
        );
        assert!(profile.check_aws_system_identity(None, disabled).is_ok());
    }

    #[test]
    fn system_identity_rules_come_from_the_server_settings() {
        let mut config = crate::config::DynAppConfig::default();
        assert_eq!(
            SystemIdentityRules::from(&config),
            SystemIdentityRules {
                enabled: false,
                allow_direct: false,
                require_external_id: true,
            }
        );
        config.enable_aws_system_credentials = true;
        config.s3_enable_direct_system_credentials = true;
        config.s3_require_external_id_for_system_credentials = false;
        assert_eq!(
            SystemIdentityRules::from(&config),
            SystemIdentityRules {
                enabled: true,
                allow_direct: true,
                require_external_id: false,
            }
        );
    }

    /// A profile and a system identity credential that this server's settings refuse, and the
    /// reason; `None` when the settings refuse no system identity.
    fn refused_system_identity(
        sts_enabled: bool,
    ) -> Option<(S3Profile, S3Credential, &'static str)> {
        let rules = SystemIdentityRules::from(&*CONFIG);
        let assumes = system_identity_profile(Some(ROLE), Some(ROLE), sts_enabled);
        if !rules.enabled {
            Some((
                assumes,
                system_identity(Some("id")),
                SYSTEM_IDENTITY_DISABLED,
            ))
        } else if !rules.allow_direct {
            let direct = system_identity_profile(None, Some(ROLE), sts_enabled);
            Some((
                direct,
                system_identity(Some("id")),
                ASSUME_ROLE_ARN_REQUIRED,
            ))
        } else if rules.require_external_id {
            Some((assumes, system_identity(None), EXTERNAL_ID_REQUIRED))
        } else {
            None
        }
    }

    fn refusal<T>(result: Result<T, impl std::fmt::Display>) -> String {
        match result {
            Ok(_) => panic!("a system identity was accepted that the server settings refuse"),
            Err(e) => e.to_string(),
        }
    }

    // Each path that turns a profile and credential into AWS credentials refuses what the
    // settings refuse.

    #[test]
    fn creating_a_warehouse_checks_the_system_identity_rules() {
        let Some((mut profile, credential, reason)) = refused_system_identity(false) else {
            return;
        };
        let error = refusal(profile.normalize(Some(&credential)));
        assert!(error.contains(reason), "{error}");
    }

    #[test]
    fn updating_a_credential_checks_the_system_identity_rules() {
        let Some((profile, credential, reason)) = refused_system_identity(false) else {
            return;
        };
        let profile = StorageProfile::S3(profile);
        let error = refusal(profile.check_credential(Some(&StorageCredential::S3(credential))));
        assert!(error.contains(reason), "{error}");
    }

    #[tokio::test]
    async fn storage_client_checks_the_system_identity_rules() {
        let Some((profile, credential, reason)) = refused_system_identity(false) else {
            return;
        };
        let error = refusal(profile.lakekeeper_io(Some(&credential)).await);
        assert!(error.contains(reason), "{error}");
    }

    #[tokio::test]
    async fn signing_checks_the_system_identity_rules() {
        let Some((profile, credential, reason)) = refused_system_identity(false) else {
            return;
        };
        let error = profile
            .get_signing_identity(Some(&credential))
            .await
            .unwrap_err();
        assert!(error.message.contains(reason), "{}", error.message);
    }

    #[tokio::test]
    async fn vending_checks_the_system_identity_rules() {
        let Some((profile, credential, reason)) = refused_system_identity(true) else {
            return;
        };
        let request = ShortTermCredentialsRequest {
            table_location: Location::from_str("s3://test-bucket/wh/table").unwrap(),
            storage_permissions: StoragePermissions::Read,
            warehouse_id: crate::WarehouseId::new_random(),
            tabular_id: crate::service::TabularId::Table(crate::service::TableId::new_random()),
        };
        let error = refusal(
            profile
                .get_temporary_credentials(&request, Some(&credential))
                .await,
        );
        assert!(error.contains(reason), "{error}");
    }

    #[track_caller]
    pub(crate) fn test_block_on<F: Future>(f: F, common_runtime: bool) -> F::Output {
        if common_runtime {
            COMMON_RUNTIME.block_on(f)
        } else {
            tokio::runtime::Builder::new_current_thread()
                .enable_all()
                .build()
                .expect("failed to start Tokio runtime")
                .block_on(f)
        }
    }

    /// The client the credential validation writes with names the warehouse KMS key the
    /// vended config advertises; without an SSE-KMS advertisement, or with another SSE
    /// type, it names none and S3 applies the bucket default.
    #[tokio::test]
    async fn test_vended_io_names_the_advertised_sse_kms_key() {
        let key_arn = "arn:aws:kms:us-east-2:123456789012:key/00000000-0000-4000-8000-000000000000";
        let creds = |config: &mut TableProperties| {
            config.insert(&s3::Region("us-east-2".to_string()));
            config.insert(&s3::AccessKeyId("AKIAEXAMPLE".to_string()));
            config.insert(&s3::SecretAccessKey("secret".to_string()));
            config.insert(&s3::SessionToken("token".to_string()));
        };

        let mut with_kms = TableProperties::default();
        creds(&mut with_kms);
        with_kms.insert(&s3::SseType("kms".to_string()));
        with_kms.insert(&s3::SseKey(key_arn.to_string()));
        let io = lakekeeper_io_from_vended_table_config(&with_kms)
            .await
            .expect("vended config with SSE-KMS builds a client");
        assert_eq!(io.aws_kms_key_arn().map(String::as_str), Some(key_arn));

        let mut without_sse = TableProperties::default();
        creds(&mut without_sse);
        let io = lakekeeper_io_from_vended_table_config(&without_sse)
            .await
            .expect("vended config without SSE builds a client");
        assert_eq!(io.aws_kms_key_arn(), None);

        let mut other_sse = TableProperties::default();
        creds(&mut other_sse);
        other_sse.insert(&s3::SseType("AES256".to_string()));
        other_sse.insert(&s3::SseKey(key_arn.to_string()));
        let io = lakekeeper_io_from_vended_table_config(&other_sse)
            .await
            .expect("vended config with another SSE type builds a client");
        assert_eq!(io.aws_kms_key_arn(), None);
    }

    #[test]
    fn test_deserialize_flavor() {
        let flavor: S3Flavor = serde_json::from_value(serde_json::json!("aws")).unwrap();
        assert_eq!(flavor, S3Flavor::Aws);

        let flavor: S3Flavor = serde_json::from_value(serde_json::json!("s3-compat")).unwrap();
        assert_eq!(flavor, S3Flavor::S3Compat);
    }

    #[test]
    fn s3_profile_without_sts_enabled_has_sts_off() {
        let profile: StorageProfile =
            serde_json::from_value(serde_json::json!({"type": "s3", "bucket": "b", "region": "r"}))
                .unwrap();
        let StorageProfile::S3(profile) = profile else {
            unreachable!("an S3 profile");
        };
        assert!(!profile.settings.sts_enabled);
    }

    #[test]
    fn test_deserialize_r2_temporary_credentials_response() {
        let response = serde_json::json!({
          "errors": [
            {
              "code": 1000,
              "message": "message",
              "documentation_url": "documentation_url",
              "source": {
                "pointer": "pointer"
              }
            }
          ],
          "messages": [
            "string"
          ],
          "result": {
            "accessKeyId": "example-access-key-id",
            "secretAccessKey": "example-secret-key",
            "sessionToken": "example-session-token"
          },
          "success": true
        });
        let response: R2TemporaryCredentialsResponse = serde_json::from_value(response).unwrap();
        let expected = R2TemporaryCredentialsResponse {
            result: R2TemporaryCredentialsResult {
                access_key_id: "example-access-key-id".to_string(),
                secret_access_key: "example-secret-key".to_string(),
                session_token: "example-session-token".to_string(),
            },
        };
        assert_eq!(response, expected);
    }

    #[test]
    fn test_deserialize_aliyun_assume_role_response() {
        // Shape of a successful Alibaba Cloud STS `AssumeRole` response (`Format=JSON`).
        let response = serde_json::json!({
            "RequestId": "6894B13B-6D71-4EF5-88FA-F32781734A7F",
            "AssumedRoleUser": {
                "AssumedRoleId": "34158XXXXX2653686:lakekeeper-sts",
                "Arn": "acs:ram::123456789012:role/oss-role/lakekeeper-sts"
            },
            "Credentials": {
                "AccessKeyId": "STS.NUgYrLnoC37mZZCNnAbez",
                "AccessKeySecret": "CVwjCkNzTMupZ8NbTCxCBSDoFwbz",
                "SecurityToken": "CAESrAIIARKAAShQquMnLI==",
                "Expiration": "2015-04-09T11:52:19Z"
            }
        });
        let parsed: AliyunAssumeRoleResponse = serde_json::from_value(response).unwrap();
        assert_eq!(
            parsed.credentials,
            AliyunStsCredentials {
                access_key_id: "STS.NUgYrLnoC37mZZCNnAbez".to_string(),
                access_key_secret: "CVwjCkNzTMupZ8NbTCxCBSDoFwbz".to_string(),
                security_token: "CAESrAIIARKAAShQquMnLI==".to_string(),
                expiration: "2015-04-09T11:52:19Z".to_string(),
            }
        );
    }

    #[test]
    fn test_aliyun_percent_encode() {
        // Alibaba Cloud requires spaces as %20 (not '+'), '~' left unescaped, and '/' escaped.
        assert_eq!(aliyun_percent_encode("a b"), "a%20b");
        assert_eq!(aliyun_percent_encode("~"), "~");
        assert_eq!(aliyun_percent_encode("/"), "%2F");
        assert_eq!(aliyun_percent_encode("a=b&c"), "a%3Db%26c");
        assert_eq!(aliyun_percent_encode("-_.~"), "-_.~");
    }

    #[test]
    fn test_format_aliyun_iso8601() {
        // 2015-04-09T11:52:19Z == 1428580339 seconds since the Unix epoch.
        let time = std::time::UNIX_EPOCH + std::time::Duration::from_secs(1_428_580_339);
        assert_eq!(format_aliyun_iso8601(time), "2015-04-09T11:52:19Z");
    }

    #[test]
    fn test_sign_aliyun_rpc_request() {
        // Canonical example from the Alibaba Cloud RPC signing documentation.
        // With AccessKeySecret "testsecret" and the parameters below, the documented signature
        // (before URL-encoding) is `OLeaidS1JvxuMvnyHOwuJ+uX5qY=`.
        let mut params: BTreeMap<&str, String> = BTreeMap::new();
        params.insert("AccessKeyId", "testid".to_string());
        params.insert("Action", "DescribeRegions".to_string());
        params.insert("Format", "XML".to_string());
        params.insert("SignatureMethod", "HMAC-SHA1".to_string());
        params.insert(
            "SignatureNonce",
            "3ee8c1b8-83d3-44af-a94f-4e0ad82fd6cf".to_string(),
        );
        params.insert("SignatureVersion", "1.0".to_string());
        params.insert("Timestamp", "2016-02-23T12:46:24Z".to_string());
        params.insert("Version", "2014-05-26".to_string());

        let signature = sign_aliyun_rpc_request("GET", &params, "testsecret");
        assert_eq!(signature, "OLeaidS1JvxuMvnyHOwuJ+uX5qY=");
    }

    #[test]
    fn test_aliyun_assume_role_params_include_external_id() {
        // A non-empty external ID must be forwarded as `ExternalId` so it participates in the
        // signature and Alibaba Cloud can enforce the `sts:ExternalId` trust-policy condition.
        let params = aliyun_assume_role_params(
            "acs:ram::123456789012:role/oss-role",
            "{}",
            "3600",
            "test-ak",
            Some("my-external-id"),
            "nonce-1",
            "2016-02-23T12:46:24Z",
        );
        assert_eq!(
            params.get("ExternalId").map(String::as_str),
            Some("my-external-id")
        );
    }

    #[test]
    fn test_aliyun_assume_role_params_omit_absent_or_empty_external_id() {
        // Absent external ID: no `ExternalId` param.
        let params = aliyun_assume_role_params(
            "acs:ram::123456789012:role/oss-role",
            "{}",
            "3600",
            "test-ak",
            None,
            "nonce-1",
            "2016-02-23T12:46:24Z",
        );
        assert!(!params.contains_key("ExternalId"));

        // Empty external ID must be treated the same as absent (Alibaba rejects an empty value).
        let params_empty = aliyun_assume_role_params(
            "acs:ram::123456789012:role/oss-role",
            "{}",
            "3600",
            "test-ak",
            Some(""),
            "nonce-1",
            "2016-02-23T12:46:24Z",
        );
        assert!(!params_empty.contains_key("ExternalId"));
    }

    /// An Alibaba Cloud OSS profile. Its policy takes the bucket from the table location.
    fn oss_profile() -> S3Profile {
        S3Profile::builder()
            .connection(
                S3Connection::builder()
                    .bucket("bucket-name".to_string())
                    .region("cn-hangzhou".to_string())
                    .endpoint("https://oss-cn-hangzhou.aliyuncs.com".parse().unwrap())
                    .flavor(S3Flavor::S3Compat)
                    .build(),
            )
            .sts_role_arn("acs:ram::123456789012:role/oss-role".to_string())
            .settings(S3StorageSettings::builder().sts_enabled(true).build())
            .build()
    }

    #[test]
    fn test_aliyun_oss_policy_grants_object_tagging_to_writing_credentials_if_allowed() {
        let object_actions = |object_tagging: Option<bool>, permissions| {
            let mut profile = oss_profile();
            profile.settings.allow_object_tagging = object_tagging;
            let policy = profile
                .get_aliyun_oss_sts_policy_string(
                    &"s3://bucket-name/wh/db/table".parse().unwrap(),
                    permissions,
                )
                .unwrap();
            serde_json::from_str::<serde_json::Value>(&policy).unwrap()["Statement"][0]["Action"]
                .clone()
        };
        let read = vec!["oss:GetObject", "oss:GetObjectVersion"];
        let write = vec![
            "oss:GetObject",
            "oss:GetObjectVersion",
            "oss:PutObject",
            "oss:AbortMultipartUpload",
            "oss:ListParts",
        ];
        let write_delete = [write.as_slice(), &["oss:DeleteObject"]].concat();
        let tagging = ["oss:GetObjectTagging", "oss:PutObjectTagging"];

        assert_eq!(
            object_actions(None, StoragePermissions::ReadWriteDelete),
            json!(write_delete)
        );
        assert_eq!(
            object_actions(Some(true), StoragePermissions::Read),
            json!(read)
        );
        assert_eq!(
            object_actions(Some(true), StoragePermissions::ReadWrite),
            json!([write.as_slice(), &tagging].concat())
        );
        assert_eq!(
            object_actions(Some(true), StoragePermissions::ReadWriteDelete),
            json!([write_delete.as_slice(), &tagging].concat())
        );
    }

    #[test]
    fn test_aliyun_oss_policy_scopes_to_table_prefix() {
        let table_location: Location = "s3://bucket-name/wh/db/table".parse().unwrap();
        let policy = oss_profile()
            .get_aliyun_oss_sts_policy_string(&table_location, StoragePermissions::ReadWriteDelete)
            .unwrap();
        let parsed: serde_json::Value = serde_json::from_str(&policy).unwrap();
        assert_eq!(
            parsed["Statement"][0]["Resource"],
            "acs:oss:*:*:bucket-name/wh/db/table/*"
        );
        // `oss:ListParts` is object-scoped (parts of a single upload) and belongs on the object
        // statement. The bucket-wide `oss:ListMultipartUploads` must never appear anywhere in the
        // policy — it would let the credential enumerate uploads across the whole bucket.
        let object_actions = parsed["Statement"][0]["Action"].as_array().unwrap();
        assert!(object_actions.contains(&json!("oss:ListParts")));
        // ReadWriteDelete is the only arm that grants delete.
        assert!(object_actions.contains(&json!("oss:DeleteObject")));
        assert!(!policy.contains("oss:ListMultipartUploads"));

        // The prefix-conditioned statement constrains only `oss:ListObjects`.
        assert_eq!(parsed["Statement"][1]["Action"], json!(["oss:ListObjects"]));
        assert_eq!(
            parsed["Statement"][1]["Condition"]["StringLike"]["oss:Prefix"],
            "wh/db/table/*"
        );
        // The bucket statement grants only region discovery (`oss:GetBucketLocation`),
        // unconditionally on the bucket — a prefix condition would never match this prefix-less
        // call and would deny it. It mirrors the AWS policy's `s3:GetBucketLocation`.
        assert_eq!(
            parsed["Statement"][2]["Action"],
            json!(["oss:GetBucketLocation"])
        );
        assert_eq!(
            parsed["Statement"][2]["Resource"],
            "acs:oss:*:*:bucket-name"
        );
        assert!(parsed["Statement"][2]["Condition"].is_null());
    }

    #[test]
    fn test_aliyun_oss_read_only_policy_omits_multipart_listing() {
        // The bucket statement never grants multipart listing, regardless of permission level; a
        // read-only credential's bucket statement is exactly `oss:GetBucketLocation`.
        let table_location: Location = "s3://bucket-name/wh/db/table".parse().unwrap();
        let policy = oss_profile()
            .get_aliyun_oss_sts_policy_string(&table_location, StoragePermissions::Read)
            .unwrap();
        let parsed: serde_json::Value = serde_json::from_str(&policy).unwrap();
        assert_eq!(
            parsed["Statement"][2]["Action"],
            json!(["oss:GetBucketLocation"])
        );
        assert!(!policy.contains("oss:ListMultipartUploads"));
    }

    #[test]
    fn test_aliyun_oss_read_write_policy_grants_writes_but_not_delete() {
        let table_location: Location = "s3://bucket-name/wh/db/table".parse().unwrap();
        let policy = oss_profile()
            .get_aliyun_oss_sts_policy_string(&table_location, StoragePermissions::ReadWrite)
            .unwrap();
        let parsed: serde_json::Value = serde_json::from_str(&policy).unwrap();
        let object_actions = parsed["Statement"][0]["Action"].as_array().unwrap();
        assert!(object_actions.contains(&json!("oss:GetObject")));
        assert!(object_actions.contains(&json!("oss:PutObject")));
        assert!(object_actions.contains(&json!("oss:AbortMultipartUpload")));
        assert!(object_actions.contains(&json!("oss:ListParts")));
        assert!(!object_actions.contains(&json!("oss:DeleteObject")));
        assert_eq!(
            parsed["Statement"][2]["Action"],
            json!(["oss:GetBucketLocation"])
        );
        assert!(!policy.contains("oss:ListMultipartUploads"));
    }

    #[test]
    fn test_aliyun_sts_endpoint_derives_from_region() {
        let profile = S3Profile::builder()
            .connection(
                S3Connection::builder()
                    .bucket("test-bucket".to_string())
                    .region("cn-hangzhou".to_string())
                    .flavor(S3Flavor::S3Compat)
                    .build(),
            )
            .settings(S3StorageSettings::builder().sts_enabled(true).build())
            .build();
        assert_eq!(
            profile.connection.aliyun_sts_endpoint(),
            "https://sts.cn-hangzhou.aliyuncs.com"
        );
    }

    #[test]
    fn test_aliyun_sts_endpoint_honours_explicit_override() {
        let profile = S3Profile::builder()
            .connection(
                S3Connection::builder()
                    .bucket("test-bucket".to_string())
                    .region("cn-hangzhou".to_string())
                    .flavor(S3Flavor::S3Compat)
                    .sts_endpoint("https://sts-vpc.cn-shanghai.aliyuncs.com".parse().unwrap())
                    .build(),
            )
            .settings(S3StorageSettings::builder().sts_enabled(true).build())
            .build();
        assert_eq!(
            profile.connection.aliyun_sts_endpoint(),
            "https://sts-vpc.cn-shanghai.aliyuncs.com/"
        );
    }

    #[test]
    fn test_normalize_oss_forces_flavor_and_sts_and_requires_endpoint_and_role() {
        let cred = S3Credential::AliyunOss(S3AccessKeyCredential {
            access_key_id: "ak".to_string(),
            secret_access_key: "sk".to_string(),
            external_id: None,
        });

        // Missing endpoint is rejected.
        let mut profile = S3Profile::builder()
            .connection(
                S3Connection::builder()
                    .bucket("test-bucket".to_string())
                    .region("cn-hangzhou".to_string())
                    .flavor(S3Flavor::Aws)
                    .build(),
            )
            .sts_role_arn("acs:ram::123456789012:role/oss-role".to_string())
            .settings(S3StorageSettings::builder().sts_enabled(false).build())
            .build();
        assert!(profile.normalize(Some(&cred)).is_err());

        // Missing role ARN is rejected.
        let mut profile = S3Profile::builder()
            .connection(
                S3Connection::builder()
                    .bucket("test-bucket".to_string())
                    .region("cn-hangzhou".to_string())
                    .endpoint("https://oss-cn-hangzhou.aliyuncs.com".parse().unwrap())
                    .flavor(S3Flavor::Aws)
                    .build(),
            )
            .settings(S3StorageSettings::builder().sts_enabled(false).build())
            .build();
        assert!(profile.normalize(Some(&cred)).is_err());

        // Valid profile: flavor is forced to S3Compat and STS is forced on even though the input
        // set `flavor = Aws` and `sts_enabled = false`.
        let mut profile = S3Profile::builder()
            .connection(
                S3Connection::builder()
                    .bucket("test-bucket".to_string())
                    .region("cn-hangzhou".to_string())
                    .endpoint("https://oss-cn-hangzhou.aliyuncs.com".parse().unwrap())
                    .assume_role_arn("acs:ram::123456789012:role/oss-role".to_string())
                    .flavor(S3Flavor::Aws)
                    .build(),
            )
            .settings(S3StorageSettings::builder().sts_enabled(false).build())
            .build();
        profile.normalize(Some(&cred)).unwrap();
        assert_eq!(profile.connection.flavor, S3Flavor::S3Compat);
        assert!(profile.settings.sts_enabled);

        let mut profile = S3Profile::builder()
            .connection(
                S3Connection::builder()
                    .bucket("test-bucket".to_string())
                    .region("cn-hangzhou".to_string())
                    .endpoint("https://oss-cn-hangzhou.aliyuncs.com".parse().unwrap())
                    .assume_role_arn("acs:ram::123456789012:role/oss-role".to_string())
                    .path_style_access(true)
                    .flavor(S3Flavor::Aws)
                    .build(),
            )
            .settings(S3StorageSettings::builder().sts_enabled(false).build())
            .build();
        assert!(profile.normalize(Some(&cred)).is_err());
    }

    fn invalid_profile(result: Result<(), ValidationError>) -> (String, String) {
        match result {
            Err(ValidationError::InvalidProfile(e)) => (e.entity, e.reason),
            other => panic!("expected an invalid profile error, got {other:?}"),
        }
    }

    #[test]
    fn normalize_with_r2_credential_clears_roles_and_forces_sts() {
        let cred = S3Credential::CloudflareR2(S3CloudflareR2Credential {
            access_key_id: "ak".to_string(),
            secret_access_key: "sk".to_string(),
            token: "token".to_string(),
            account_id: "account".to_string(),
        });
        let mut profile = S3Profile::builder()
            .connection(
                S3Connection::builder()
                    .bucket("test-bucket".to_string())
                    .region("auto".to_string())
                    .endpoint("https://account.r2.cloudflarestorage.com".parse().unwrap())
                    .assume_role_arn("arn:aws:iam::123456789012:role/assume".to_string())
                    .flavor(S3Flavor::Aws)
                    .build(),
            )
            .sts_role_arn("arn:aws:iam::123456789012:role/sts".to_string())
            .settings(S3StorageSettings::builder().sts_enabled(false).build())
            .build();
        profile.normalize(Some(&cred)).unwrap();
        let expected = S3Profile::builder()
            .connection(
                S3Connection::builder()
                    .bucket("test-bucket".to_string())
                    .region("auto".to_string())
                    .endpoint("https://account.r2.cloudflarestorage.com".parse().unwrap())
                    .flavor(S3Flavor::S3Compat)
                    .build(),
            )
            .settings(S3StorageSettings::builder().sts_enabled(true).build())
            .build();
        assert_eq!(profile, expected);
    }

    #[test]
    fn normalize_with_oss_credential_has_exact_outcomes() {
        let cred = S3Credential::AliyunOss(S3AccessKeyCredential {
            access_key_id: "ak".to_string(),
            secret_access_key: "sk".to_string(),
            external_id: None,
        });
        let endpoint: url::Url = "https://oss-cn-hangzhou.aliyuncs.com".parse().unwrap();
        let ram_role = "acs:ram::123456789012:role/oss-role";

        let mut profile = S3Profile::builder()
            .connection(
                S3Connection::builder()
                    .bucket("test-bucket".to_string())
                    .region("cn-hangzhou".to_string())
                    .endpoint(endpoint.clone())
                    .assume_role_arn(ram_role.to_string())
                    .flavor(S3Flavor::Aws)
                    .build(),
            )
            .settings(S3StorageSettings::builder().sts_enabled(false).build())
            .build();
        profile.normalize(Some(&cred)).unwrap();
        let expected = S3Profile::builder()
            .connection(
                S3Connection::builder()
                    .bucket("test-bucket".to_string())
                    .region("cn-hangzhou".to_string())
                    .endpoint(endpoint.clone())
                    .assume_role_arn(ram_role.to_string())
                    .flavor(S3Flavor::S3Compat)
                    .build(),
            )
            .settings(S3StorageSettings::builder().sts_enabled(true).build())
            .build();
        assert_eq!(profile, expected);

        let mut no_endpoint = S3Profile::builder()
            .connection(
                S3Connection::builder()
                    .bucket("test-bucket".to_string())
                    .region("cn-hangzhou".to_string())
                    .flavor(S3Flavor::Aws)
                    .build(),
            )
            .sts_role_arn(ram_role.to_string())
            .settings(S3StorageSettings::builder().sts_enabled(false).build())
            .build();
        assert_eq!(
            invalid_profile(no_endpoint.normalize(Some(&cred))),
            (
                "endpoint".to_string(),
                "Parameter `endpoint` is required for Alibaba Cloud OSS.".to_string()
            )
        );

        let mut no_role = S3Profile::builder()
            .connection(
                S3Connection::builder()
                    .bucket("test-bucket".to_string())
                    .region("cn-hangzhou".to_string())
                    .endpoint(endpoint.clone())
                    .flavor(S3Flavor::Aws)
                    .build(),
            )
            .settings(S3StorageSettings::builder().sts_enabled(false).build())
            .build();
        assert_eq!(
            invalid_profile(no_role.normalize(Some(&cred))),
            (
                "sts-role-arn".to_string(),
                "Either `sts-role-arn` or `assume-role-arn` (an Alibaba Cloud RAM role ARN) is \
                 required for Storage Profiles using the `aliyun-oss` credential type."
                    .to_string()
            )
        );

        let mut path_style = S3Profile::builder()
            .connection(
                S3Connection::builder()
                    .bucket("test-bucket".to_string())
                    .region("cn-hangzhou".to_string())
                    .endpoint(endpoint)
                    .assume_role_arn(ram_role.to_string())
                    .path_style_access(true)
                    .flavor(S3Flavor::Aws)
                    .build(),
            )
            .settings(S3StorageSettings::builder().sts_enabled(false).build())
            .build();
        assert_eq!(
            invalid_profile(path_style.normalize(Some(&cred))),
            (
                "path-style-access".to_string(),
                "`path-style-access` must not be enabled for Alibaba Cloud OSS; OSS supports only \
                 virtual-hosted-style addressing."
                    .to_string()
            )
        );
    }

    #[test]
    fn test_aliyun_oss_policy_rejects_wildcard_in_table_path() {
        // Alibaba Cloud RAM has no escape for a literal `*`, so a location containing one must be
        // rejected rather than emitted as a policy that broadens the granted scope.
        let table_location: Location = "s3://bucket-name/wh/evil*/table".parse().unwrap();
        let err = oss_profile()
            .get_aliyun_oss_sts_policy_string(&table_location, StoragePermissions::ReadWriteDelete)
            .unwrap_err();
        assert!(
            matches!(err, CredentialsError::ShortTermCredential { .. }),
            "expected ShortTermCredential error, got: {err:?}"
        );
    }

    #[test]
    fn test_aliyun_oss_policy_rejects_question_mark_in_table_path() {
        // `Location::from_str` rejects a raw `?`, so build via `extend()` (which does not re-parse)
        // to check the policy path itself guards against the RAM wildcard.
        let mut table_location: Location = "s3://bucket-name/wh".parse().unwrap();
        table_location.extend(["ev?l", "table"]);
        let err = oss_profile()
            .get_aliyun_oss_sts_policy_string(&table_location, StoragePermissions::ReadWriteDelete)
            .unwrap_err();
        assert!(
            matches!(err, CredentialsError::ShortTermCredential { .. }),
            "expected ShortTermCredential error, got: {err:?}"
        );
    }

    #[test]
    fn test_aliyun_sts_failure_keeps_only_the_parsed_error() {
        let body = serde_json::json!({
            "RequestId": "6894B13B-6D71-4EF5-88FA-F32781734A7F",
            "HostId": "sts.aliyuncs.com",
            "Code": "NoPermission",
            "Message": "You are not authorized to do this action.",
            "Recommend": "https://api.aliyun.com/troubleshoot?q=NoPermission"
        })
        .to_string();
        assert_eq!(
            credentials_failure_reason(
                ALIBABA_CLOUD_STS,
                &aliyun_sts_rejection(reqwest::StatusCode::FORBIDDEN, body.as_bytes())
            ),
            "Failed to get temporary credentials from Alibaba Cloud STS: NoPermission (HTTP 403): \
             You are not authorized to do this action. (request ID: \
             6894B13B-6D71-4EF5-88FA-F32781734A7F)"
        );
    }

    #[test]
    fn test_aliyun_sts_failure_omits_an_unstructured_body() {
        assert_eq!(
            credentials_failure_reason(
                ALIBABA_CLOUD_STS,
                &aliyun_sts_rejection(
                    reqwest::StatusCode::BAD_GATEWAY,
                    b"<html>internal page</html>"
                )
            ),
            "Failed to get temporary credentials from Alibaba Cloud STS: HTTP 502"
        );
    }

    #[test]
    fn test_cloudflare_r2_failure_keeps_only_the_parsed_error() {
        let body = serde_json::json!({
            "success": false,
            "errors": [
                {"code": 10000, "message": "Authentication error"},
                {"code": 10001, "message": "Second error"}
            ],
            "messages": [],
            "result": null
        })
        .to_string();
        let rejection = cloudflare_r2_rejection(reqwest::StatusCode::FORBIDDEN, body.as_bytes());
        assert_eq!(rejection.code(), Some("10000"));
        assert_eq!(rejection.message(), Some("Authentication error"));
        assert_eq!(rejection.request_id(), None);
        assert_eq!(
            credentials_failure_reason(CLOUDFLARE_R2, &rejection),
            "Failed to get temporary credentials from Cloudflare R2: 10000 (HTTP 403): \
             Authentication error"
        );
    }

    #[test]
    fn test_cloudflare_r2_failure_omits_an_unstructured_body() {
        assert_eq!(
            credentials_failure_reason(
                CLOUDFLARE_R2,
                &cloudflare_r2_rejection(
                    reqwest::StatusCode::BAD_GATEWAY,
                    b"<html>internal page</html>"
                )
            ),
            "Failed to get temporary credentials from Cloudflare R2: HTTP 502"
        );
        assert_eq!(
            credentials_failure_reason(
                CLOUDFLARE_R2,
                &cloudflare_r2_rejection(
                    reqwest::StatusCode::BAD_REQUEST,
                    br#"{"success": false, "errors": []}"#
                )
            ),
            "Failed to get temporary credentials from Cloudflare R2: HTTP 400"
        );
    }

    #[test]
    fn test_sts_rejection_caps_and_cleans_its_fields() {
        let rejection = StsRejection::new(
            Some(403),
            Some(format!("Access\nDenied{}", "x".repeat(300))),
            Some(format!(
                "a\u{202E}b\u{2028}c\u{200B}d\u{FEFF}e{}",
                "ä".repeat(3000)
            )),
            Some("id\u{1b}[31m".to_string()),
        );
        assert_eq!(
            rejection.code(),
            Some(format!("Access Denied{}…", "x".repeat(243)).as_str())
        );
        assert_eq!(
            rejection.message(),
            Some(format!("a b c d e{}…", "ä".repeat(2039)).as_str())
        );
        assert_eq!(rejection.request_id(), Some("id [31m"));
    }

    #[test]
    fn test_sts_rejection_keeps_fields_at_the_limit() {
        let rejection = StsRejection::new(
            None,
            Some("c".repeat(StsRejection::MAX_FIELD_CHARS)),
            Some("m".repeat(StsRejection::MAX_MESSAGE_CHARS)),
            Some("Ünïcode-id".to_string()),
        );
        assert_eq!(
            rejection.code(),
            Some("c".repeat(StsRejection::MAX_FIELD_CHARS).as_str())
        );
        assert_eq!(
            rejection.message(),
            Some("m".repeat(StsRejection::MAX_MESSAGE_CHARS).as_str())
        );
        assert_eq!(rejection.request_id(), Some("Ünïcode-id"));
    }

    const ASSUME_ROLE_RESPONSE: &str = r#"<AssumeRoleResponse xmlns="https://sts.amazonaws.com/doc/2011-06-15/"><AssumeRoleResult><Credentials><AccessKeyId>test-access-key</AccessKeyId><SecretAccessKey>test-secret-key</SecretAccessKey><SessionToken>test-session-token</SessionToken><Expiration>2099-01-01T00:00:00Z</Expiration></Credentials><AssumedRoleUser><Arn>arn:aws:sts::000000000000:assumed-role/test-role/test-session</Arn><AssumedRoleId>TESTROLEID:test-session</AssumedRoleId></AssumedRoleUser></AssumeRoleResult></AssumeRoleResponse>"#;

    /// A local STS that answers every `AssumeRole`, and the number of calls it received.
    async fn counting_sts() -> (url::Url, std::sync::Arc<std::sync::atomic::AtomicUsize>) {
        use std::sync::{
            Arc,
            atomic::{AtomicUsize, Ordering},
        };

        let calls = Arc::new(AtomicUsize::new(0));
        let router = axum::Router::new().fallback({
            let calls = calls.clone();
            move || {
                calls.fetch_add(1, Ordering::SeqCst);
                std::future::ready(ASSUME_ROLE_RESPONSE)
            }
        });
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();
        tokio::spawn(async move { axum::serve(listener, router).await.unwrap() });
        (format!("http://{addr}/").parse().unwrap(), calls)
    }

    /// A profile that signs with a role assumed through `sts`. The role is unique, so no
    /// process-wide cache holds anything for it yet.
    fn assume_role_profile(sts: url::Url) -> S3Profile {
        S3Profile::builder()
            .connection(
                S3Connection::builder()
                    .bucket("test-bucket".to_string())
                    .region("us-east-1".to_string())
                    .flavor(S3Flavor::Aws)
                    .sts_endpoint(sts)
                    .assume_role_arn(format!(
                        "arn:aws:iam::000000000000:role/signing-{}",
                        uuid::Uuid::now_v7()
                    ))
                    .build(),
            )
            .settings(S3StorageSettings::builder().sts_enabled(false).build())
            .build()
    }

    fn access_key(external_id: &str) -> S3Credential {
        S3Credential::AccessKey(S3AccessKeyCredential {
            access_key_id: "AKIAEXAMPLE".to_string(),
            secret_access_key: "secret".to_string(),
            external_id: Some(external_id.to_string()),
        })
    }

    #[tokio::test]
    async fn signing_requests_assume_the_role_once() {
        let (sts, calls) = counting_sts().await;
        let profile = assume_role_profile(sts);
        let credential = access_key("external-id-1");

        for _ in 0..3 {
            let identity = profile
                .get_signing_identity(Some(&credential))
                .await
                .unwrap();
            let credentials = identity
                .data::<aws_credential_types::Credentials>()
                .unwrap();
            assert_eq!(credentials.access_key_id(), "test-access-key");
        }

        assert_eq!(calls.load(std::sync::atomic::Ordering::SeqCst), 1);
    }

    #[test]
    fn signing_identities_are_cached_until_their_expiry() {
        let now = Instant::now();
        let system_now = SystemTime::now();
        assert_eq!(
            signing_identity_valid_until(
                Some(system_now + Duration::from_hours(1)),
                system_now,
                now
            ),
            Some(now + Duration::from_hours(1))
        );
        assert_eq!(
            signing_identity_valid_until(
                Some(system_now - Duration::from_secs(1)),
                system_now,
                now
            ),
            None
        );
    }

    #[test]
    fn static_signing_identities_are_cached_for_ten_minutes() {
        let now = Instant::now();
        assert_eq!(
            signing_identity_valid_until(None, SystemTime::now(), now),
            Some(now + Duration::from_mins(10))
        );
    }

    #[tokio::test]
    async fn signing_with_another_external_id_assumes_the_role_again() {
        let (sts, calls) = counting_sts().await;
        let profile = assume_role_profile(sts);

        profile
            .get_signing_identity(Some(&access_key("external-id-1")))
            .await
            .unwrap();
        profile
            .get_signing_identity(Some(&access_key("external-id-2")))
            .await
            .unwrap();

        assert_eq!(calls.load(std::sync::atomic::Ordering::SeqCst), 2);
    }

    /// Only the first `limit` bytes of a large body are read.
    #[tokio::test]
    async fn test_read_body_capped_stops_at_the_limit() {
        use axum::{Router, routing::any};

        let router = Router::new().route("/", any(|| async { "y".repeat(200 * 1024) }));
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();
        tokio::spawn(async move { axum::serve(listener, router).await.unwrap() });

        let response = S3_HTTP_CLIENT
            .get(format!("http://{addr}/"))
            .send()
            .await
            .unwrap();
        let body = read_body_capped(response, CREDENTIALS_ERROR_BODY_LIMIT)
            .await
            .unwrap();
        assert_eq!(body, vec![b'y'; CREDENTIALS_ERROR_BODY_LIMIT]);
    }

    /// Requests Alibaba Cloud STS credentials from a local server running `router`.
    async fn aliyun_sts_credentials_from(
        router: axum::Router,
    ) -> Result<aws_sdk_sts::types::Credentials, CredentialsError> {
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();
        tokio::spawn(async move { axum::serve(listener, router).await.unwrap() });

        let profile = S3Profile::builder()
            .connection(
                S3Connection::builder()
                    .bucket("test-bucket".to_string())
                    .region("cn-hangzhou".to_string())
                    .flavor(S3Flavor::S3Compat)
                    .sts_endpoint(format!("http://{addr}/").parse().unwrap())
                    .build(),
            )
            .sts_role_arn("acs:ram::123456789012:role/lakekeeper".to_string())
            .settings(S3StorageSettings::builder().sts_enabled(true).build())
            .build();
        let request = ShortTermCredentialsRequest {
            table_location: Location::from_str("s3://test-bucket/wh/table").unwrap(),
            storage_permissions: StoragePermissions::Read,
            warehouse_id: crate::WarehouseId::new_random(),
            tabular_id: crate::service::TabularId::Table(crate::service::TableId::new_random()),
        };
        profile
            .get_aliyun_oss_temporary_credentials(
                &request,
                S3AccessKeyCredential {
                    access_key_id: "ak".to_string(),
                    secret_access_key: "sk".to_string(),
                    external_id: None,
                },
            )
            .await
    }

    fn aliyun_sts_credentials_body(padding: &str) -> serde_json::Value {
        serde_json::json!({
            "Padding": padding,
            "Credentials": {
                "AccessKeyId": "STS.id",
                "AccessKeySecret": "secret",
                "SecurityToken": "token",
                "Expiration": "2099-01-01T00:00:00Z"
            }
        })
    }

    #[tokio::test]
    async fn test_aliyun_sts_reads_credentials() {
        use axum::{Router, routing::any};

        let router = Router::new().route(
            "/",
            any(|| async { axum::Json(aliyun_sts_credentials_body("")) }),
        );
        let credentials = aliyun_sts_credentials_from(router).await.unwrap();
        assert_eq!(credentials.access_key_id(), "STS.id");
        assert_eq!(credentials.secret_access_key(), "secret");
        assert_eq!(credentials.session_token(), "token");
    }

    /// A success body that is not valid UTF-8 does not parse.
    #[tokio::test]
    async fn test_aliyun_sts_refuses_a_body_that_is_not_utf8() {
        use axum::{Router, routing::any};

        let router = Router::new().route(
            "/",
            any(|| async {
                let mut body = br#"{"Padding": ""#.to_vec();
                body.push(0xff);
                body.extend_from_slice(
                    br#"", "Credentials": {"AccessKeyId": "STS.id", "AccessKeySecret": "secret", "SecurityToken": "token", "Expiration": "2099-01-01T00:00:00Z"}}"#,
                );
                body
            }),
        );
        let err = aliyun_sts_credentials_from(router).await.unwrap_err();
        let CredentialsError::ShortTermCredential { reason, .. } = err else {
            panic!("expected ShortTermCredential error, got: {err:?}");
        };
        assert_eq!(
            reason,
            "Failed to parse AssumeRole response from Alibaba Cloud STS as json."
        );
    }

    /// A success body larger than the limit is cut, so it does not parse.
    #[tokio::test]
    async fn test_aliyun_sts_refuses_an_oversized_body() {
        use axum::{Router, routing::any};

        let router = Router::new().route(
            "/",
            any(|| async {
                axum::Json(aliyun_sts_credentials_body(
                    &"y".repeat(CREDENTIALS_BODY_LIMIT),
                ))
            }),
        );
        let err = aliyun_sts_credentials_from(router).await.unwrap_err();
        let CredentialsError::ShortTermCredential { reason, .. } = err else {
            panic!("expected ShortTermCredential error, got: {err:?}");
        };
        assert_eq!(
            reason,
            "Failed to parse AssumeRole response from Alibaba Cloud STS as json."
        );
    }

    /// A redirect from the STS endpoint is a failure, not followed, and its body is not shown.
    #[tokio::test]
    async fn test_aliyun_sts_does_not_follow_redirects() {
        use axum::{Router, http::header::LOCATION, response::IntoResponse, routing::any};

        let router = Router::new()
            .route(
                "/",
                any(|| async {
                    (
                        axum::http::StatusCode::FOUND,
                        [(LOCATION, "/elsewhere")],
                        "redirect body",
                    )
                        .into_response()
                }),
            )
            .route(
                "/elsewhere",
                any(|| async { axum::Json(aliyun_sts_credentials_body("")) }),
            );
        let err = aliyun_sts_credentials_from(router).await.unwrap_err();
        let CredentialsError::ShortTermCredential { reason, .. } = err else {
            panic!("expected ShortTermCredential error, got: {err:?}");
        };
        assert_eq!(
            reason,
            "Failed to get temporary credentials from Alibaba Cloud STS: HTTP 302"
        );
    }

    #[test]
    fn test_aliyun_assume_role_response_carries_returned_expiration() {
        // Deserialize a full STS response and verify the `Expiration` STS returned survives onto
        // the parsed credential and converts to the same instant the vended credential would carry
        // — rather than a locally recomputed `now + DurationSeconds`.
        let response = serde_json::json!({
            "RequestId": "6894B13B-6D71-4EF5-88FA-F32781734A7F",
            "Credentials": {
                "AccessKeyId": "STS.NUgYrLnoC37mZZCNnAbez",
                "AccessKeySecret": "CVwjCkNzTMupZ8NbTCxCBSDoFwbz",
                "SecurityToken": "CAESrAIIARKAAShQquMnLI==",
                "Expiration": "2015-04-09T11:52:19Z"
            }
        });
        let parsed: AliyunAssumeRoleResponse = serde_json::from_value(response).unwrap();
        let expiration = aws_sdk_sts::primitives::DateTime::from_str(
            &parsed.credentials.expiration,
            aws_sdk_sts::primitives::DateTimeFormat::DateTime,
        )
        .unwrap();
        // 2015-04-09T11:52:19Z == 1428580339 seconds since the Unix epoch.
        assert_eq!(expiration.secs(), 1_428_580_339);
    }

    #[test]
    fn test_storage_secret_deserialization_access_key_1() {
        let secret = serde_json::json!(
            {
                "credential-type": "access-key",
                "aws-access-key-id": "foo",
                "aws-secret-access-key": "bar",
            }
        );
        let credential: S3Credential = serde_json::from_value(secret).unwrap();
        let expected = S3Credential::AccessKey(S3AccessKeyCredential {
            access_key_id: "foo".to_string(),
            secret_access_key: "bar".to_string(),
            external_id: None,
        });
        assert_eq!(credential, expected);
    }

    #[test]
    fn test_storage_secret_deserialization_access_key_2() {
        let secret = serde_json::json!(
            {
                "credential-type": "access-key",
                "aws-access-key-id": "foo",
                "aws-secret-access-key": "bar",
                "external-id": "baz",
            }
        );
        let credential: S3Credential = serde_json::from_value(secret).unwrap();
        let expected = S3Credential::AccessKey(S3AccessKeyCredential {
            access_key_id: "foo".to_string(),
            secret_access_key: "bar".to_string(),
            external_id: Some("baz".to_string()),
        });
        assert_eq!(credential, expected);
    }

    #[test]
    fn test_storage_secret_deserialization_access_key_new_field_names() {
        let secret = serde_json::json!(
            {
                "credential-type": "access-key",
                "access-key-id": "foo",
                "secret-access-key": "bar",
            }
        );
        let credential: S3Credential = serde_json::from_value(secret).unwrap();
        let expected = S3Credential::AccessKey(S3AccessKeyCredential {
            access_key_id: "foo".to_string(),
            secret_access_key: "bar".to_string(),
            external_id: None,
        });
        assert_eq!(credential, expected);
    }

    #[test]
    fn test_storage_secret_deserialization_access_key_legacy_and_new_produce_same_result() {
        let legacy = serde_json::json!(
            {
                "credential-type": "access-key",
                "aws-access-key-id": "foo",
                "aws-secret-access-key": "bar",
                "external-id": "baz",
            }
        );
        let new = serde_json::json!(
            {
                "credential-type": "access-key",
                "access-key-id": "foo",
                "secret-access-key": "bar",
                "external-id": "baz",
            }
        );
        let legacy_cred: S3Credential = serde_json::from_value(legacy).unwrap();
        let new_cred: S3Credential = serde_json::from_value(new).unwrap();
        assert_eq!(legacy_cred, new_cred);
    }

    #[test]
    fn test_storage_secret_deserialization_r2_legacy_field_names() {
        let legacy = serde_json::json!(
            {
                "credential-type": "cloudflare-r2",
                "aws-access-key-id": "key",
                "aws-secret-access-key": "secret",
                "token": "tok",
                "account-id": "acc",
            }
        );
        let new = serde_json::json!(
            {
                "credential-type": "cloudflare-r2",
                "access-key-id": "key",
                "secret-access-key": "secret",
                "token": "tok",
                "account-id": "acc",
            }
        );
        let legacy_cred: S3Credential = serde_json::from_value(legacy).unwrap();
        let new_cred: S3Credential = serde_json::from_value(new).unwrap();
        assert_eq!(legacy_cred, new_cred);
    }

    #[test]
    fn test_storage_secret_deserialization_system_identity_1() {
        let secret = serde_json::json!(
            {
                "credential-type": "aws-system-identity",
            }
        );
        let credential: S3Credential = serde_json::from_value(secret).unwrap();
        let expected =
            S3Credential::AwsSystemIdentity(S3AwsSystemIdentityCredential { external_id: None });
        assert_eq!(credential, expected);
    }

    #[test]
    fn test_storage_secret_deserialization_system_identity_2() {
        let secret = serde_json::json!(
            {
                "credential-type": "aws-system-identity",
                "external-id": "baz",
            }
        );
        let credential: S3Credential = serde_json::from_value(secret).unwrap();
        let expected = S3Credential::AwsSystemIdentity(S3AwsSystemIdentityCredential {
            external_id: Some("baz".to_string()),
        });
        assert_eq!(credential, expected);
    }

    #[test]
    fn test_storage_secret_deserialization_r2() {
        let secret = serde_json::json!(
            {
                "credential-type": "cloudflare-r2",
                "account-id": "foo",
                "access-key-id": "bar",
                "secret-access-key": "baz",
                "token": "qux",
            }
        );
        let credential: S3Credential = serde_json::from_value(secret).unwrap();
        let expected = S3Credential::CloudflareR2(S3CloudflareR2Credential {
            account_id: "foo".to_string(),
            access_key_id: "bar".to_string(),
            secret_access_key: "baz".to_string(),
            token: "qux".to_string(),
        });
        assert_eq!(credential, expected);
    }

    #[test]
    fn test_default_s3_locations() {
        let profile = S3Profile::builder()
            .connection(
                S3Connection::builder()
                    .bucket("test-bucket".to_string())
                    .key_prefix("test_prefix".to_string())
                    .region("dummy".to_string())
                    .path_style_access(true)
                    .flavor(S3Flavor::Aws)
                    .legacy_md5_behavior(false)
                    .build(),
            )
            .settings(
                S3StorageSettings::builder()
                    .sts_enabled(false)
                    .remote_signing_enabled(true)
                    .allow_alternative_protocols(false)
                    .push_s3_delete_disabled(false)
                    .build(),
            )
            .build();
        let sp: StorageProfile = profile.clone().into();

        let namespace_uuid = uuid::Uuid::now_v7();
        let tabular_uuid = uuid::Uuid::now_v7();
        let namespace_path = NamespacePath::new(vec![NamespaceNameContext {
            name: "test_ns".to_string(),
            uuid: namespace_uuid,
        }]);
        let tabular_name_context = TabularNameContext {
            name: "test_tabular".to_string(),
            uuid: tabular_uuid,
        };
        let namespace_location = sp.default_namespace_location(&namespace_path).unwrap();

        let location = sp.default_tabular_location(&namespace_location, &tabular_name_context);
        // Default layout is flat: no namespace directory under the base location.
        assert_eq!(
            location.to_string(),
            format!("s3://test-bucket/test_prefix/{tabular_uuid}")
        );

        let mut profile = profile.clone();
        profile.connection.key_prefix = None;
        let sp: StorageProfile = profile.into();

        let namespace_location = sp.default_namespace_location(&namespace_path).unwrap();
        let location = sp.default_tabular_location(&namespace_location, &tabular_name_context);
        assert_eq!(
            location.to_string(),
            format!("s3://test-bucket/{tabular_uuid}")
        );
    }

    #[test]
    /// Tests that the tabular location is correctly generated when the namespace location
    /// independent of a trailing slash in the namespace location.
    fn test_tabular_location_trailing_slash() {
        let profile = S3Profile::builder()
            .connection(
                S3Connection::builder()
                    .bucket("test-bucket".to_string())
                    .key_prefix("test_prefix".to_string())
                    .region("dummy".to_string())
                    .path_style_access(true)
                    .flavor(S3Flavor::Aws)
                    .legacy_md5_behavior(false)
                    .build(),
            )
            .settings(
                S3StorageSettings::builder()
                    .sts_enabled(false)
                    .remote_signing_enabled(true)
                    .allow_alternative_protocols(false)
                    .push_s3_delete_disabled(false)
                    .build(),
            )
            .build();
        let profile = StorageProfile::from(profile);

        let namespace_location = Location::from_str("s3://test-bucket/foo/").unwrap();
        let tabular_uuid = uuid::Uuid::now_v7();
        let tabular_name_context = TabularNameContext {
            name: "test_tabular".to_string(),
            uuid: tabular_uuid,
        };
        // Prefix should be ignored as we specify the namespace_location explicitly.
        // Tabular locations should not have a trailing slash, otherwise pyiceberg fails.
        let expected = format!("s3://test-bucket/foo/{tabular_uuid}");

        let location = profile.default_tabular_location(&namespace_location, &tabular_name_context);

        assert_eq!(location.to_string(), expected);

        let namespace_location = Location::from_str("s3://test-bucket/foo").unwrap();
        let location = profile.default_tabular_location(&namespace_location, &tabular_name_context);
        assert_eq!(location.to_string(), expected);
    }

    /// Tests against the S3-compatible store configured via `LAKEKEEPER_TEST__S3_*`
    /// (Silo in the Unittests workflow, SeaweedFS in the SeaweedFS workflow).
    pub(crate) mod s3_compat_integration_tests {
        use std::sync::LazyLock;

        use super::test_block_on;
        use crate::{
            api::RequestMetadata,
            service::storage::{
                S3Connection, S3Credential, S3Flavor, S3Profile, S3StorageSettings,
                StorageCredential, StorageProfile, s3::S3AccessKeyCredential,
            },
        };

        static TEST_BUCKET: LazyLock<String> =
            LazyLock::new(|| std::env::var("LAKEKEEPER_TEST__S3_BUCKET").unwrap());
        static TEST_REGION: LazyLock<String> =
            LazyLock::new(|| std::env::var("LAKEKEEPER_TEST__S3_REGION").unwrap_or("local".into()));
        static TEST_ACCESS_KEY: LazyLock<String> =
            LazyLock::new(|| std::env::var("LAKEKEEPER_TEST__S3_ACCESS_KEY").unwrap());
        static TEST_SECRET_KEY: LazyLock<String> =
            LazyLock::new(|| std::env::var("LAKEKEEPER_TEST__S3_SECRET_KEY").unwrap());
        static TEST_ENDPOINT: LazyLock<String> =
            LazyLock::new(|| std::env::var("LAKEKEEPER_TEST__S3_ENDPOINT").unwrap());

        pub(crate) fn storage_profile(prefix: &str) -> (S3Profile, S3Credential) {
            let profile = S3Profile::builder()
                .connection(
                    S3Connection::builder()
                        .bucket(TEST_BUCKET.clone())
                        .key_prefix(prefix.to_string())
                        .endpoint(TEST_ENDPOINT.clone().parse().unwrap())
                        .region(TEST_REGION.clone())
                        .path_style_access(true)
                        .flavor(S3Flavor::S3Compat)
                        .legacy_md5_behavior(false)
                        .build(),
                )
                .settings(
                    S3StorageSettings::builder()
                        .sts_enabled(true)
                        .remote_signing_enabled(true)
                        .allow_alternative_protocols(false)
                        .push_s3_delete_disabled(false)
                        .build(),
                )
                .build();
            let cred = S3Credential::AccessKey(S3AccessKeyCredential {
                access_key_id: TEST_ACCESS_KEY.clone(),
                secret_access_key: TEST_SECRET_KEY.clone(),
                external_id: None,
            });

            (profile, cred)
        }

        #[test]
        fn test_cors_preflight_against_the_test_storage() {
            use crate::service::storage::validation::{ValidationCheckName, ValidationCheckStatus};

            test_block_on(
                async {
                    let (profile, cred) =
                        storage_profile(&format!("cors-{}", uuid::Uuid::now_v7()));
                    let profile = StorageProfile::S3(profile);
                    let report = profile
                        .validate_access_report(
                            Some(&StorageCredential::S3(cred)),
                            None,
                            &RequestMetadata::new_unauthenticated(),
                        )
                        .await;
                    let check = report
                        .checks
                        .iter()
                        .find(|c| c.name == ValidationCheckName::CorsOriginAllowed)
                        .expect("report has a CORS check");
                    // Silo allows every origin by default; other test stores may not.
                    if std::env::var("LAKEKEEPER_TEST__S3_CORS_ALLOW_ALL").as_deref() == Ok("1") {
                        assert_eq!(check.status, ValidationCheckStatus::Passed, "{check:?}");
                    } else {
                        assert_ne!(check.status, ValidationCheckStatus::Failed, "{check:?}");
                    }
                },
                true,
            );
        }

        #[test]
        fn test_can_validate() {
            // we need to use a shared runtime since the static client is shared between tests here
            // and tokio::test creates a new runtime for each test. For now, we only encounter the
            // issue here, eventually, we may want to move this to a proc macro like tokio::test or
            // sqlx::test
            test_block_on(
                async {
                    let key_prefix = format!("test_prefix-{}", uuid::Uuid::now_v7());
                    let (profile, cred) = storage_profile(&key_prefix);
                    let mut profile: StorageProfile = profile.into();
                    let cred: StorageCredential = cred.into();

                    profile.normalize(Some(&cred)).unwrap();
                    Box::pin(profile.validate_access(
                        Some(&cred),
                        None,
                        &RequestMetadata::new_unauthenticated(),
                    ))
                    .await
                    .unwrap();
                },
                true,
            );
        }
    }

    pub(crate) mod aws_integration_tests {
        use super::{super::*, test_block_on};
        use crate::service::storage::{StorageCredential, StorageProfile};

        pub(crate) fn get_storage_profile() -> (S3Profile, S3Credential) {
            let profile = S3Profile::builder()
                .connection(
                    S3Connection::builder()
                        .bucket(std::env::var("LAKEKEEPER_TEST__AWS_S3_BUCKET").unwrap())
                        .key_prefix(uuid::Uuid::now_v7().to_string())
                        .region(std::env::var("LAKEKEEPER_TEST__AWS_S3_REGION").unwrap())
                        .path_style_access(true)
                        .flavor(S3Flavor::Aws)
                        .legacy_md5_behavior(false)
                        .build(),
                )
                .sts_role_arn(std::env::var("LAKEKEEPER_TEST__AWS_S3_STS_ROLE_ARN").unwrap())
                .settings(
                    S3StorageSettings::builder()
                        .sts_enabled(true)
                        .remote_signing_enabled(true)
                        .allow_alternative_protocols(false)
                        .push_s3_delete_disabled(false)
                        .build(),
                )
                .build();
            let cred = S3Credential::AccessKey(S3AccessKeyCredential {
                access_key_id: std::env::var("LAKEKEEPER_TEST__AWS_S3_ACCESS_KEY_ID").unwrap(),
                secret_access_key: std::env::var("LAKEKEEPER_TEST__AWS_S3_SECRET_ACCESS_KEY")
                    .unwrap(),
                external_id: None,
            });

            (profile, cred)
        }

        #[test]
        #[tracing_test::traced_test]
        fn test_signing_identity() {
            // we need to use a shared runtime since the static client is shared between tests here
            // and tokio::test creates a new runtime for each test. For now, we only encounter the
            // issue here, eventually, we may want to move this to a proc macro like tokio::test or
            // sqlx::test
            test_block_on(
                async {
                    let (profile, cred) = get_storage_profile();
                    let mut profile = profile;
                    profile.normalize(Some(&cred)).unwrap();
                    let _identity = profile.get_signing_identity(Some(&cred)).await.unwrap();
                },
                true,
            );
        }

        #[test]
        #[tracing_test::traced_test]
        fn test_signing_identity_with_assumed_role() {
            // we need to use a shared runtime since the static client is shared between tests here
            // and tokio::test creates a new runtime for each test. For now, we only encounter the
            // issue here, eventually, we may want to move this to a proc macro like tokio::test or
            // sqlx::test
            test_block_on(
                async {
                    let (profile, cred) = get_storage_profile();
                    let mut profile = profile;
                    profile.normalize(Some(&cred)).unwrap();
                    profile.connection.assume_role_arn = profile.sts_role_arn.clone();
                    let _identity = profile.get_signing_identity(Some(&cred)).await.unwrap();
                },
                true,
            );
        }

        #[test]
        fn test_can_validate() {
            // we need to use a shared runtime since the static client is shared between tests here
            // and tokio::test creates a new runtime for each test. For now, we only encounter the
            // issue here, eventually, we may want to move this to a proc macro like tokio::test or
            // sqlx::test
            test_block_on(
                async {
                    let (profile, cred) = get_storage_profile();
                    let cred: StorageCredential = cred.into();
                    let mut profile: StorageProfile = profile.into();

                    profile.normalize(Some(&cred)).unwrap();
                    Box::pin(profile.validate_access(
                        Some(&cred),
                        None,
                        &RequestMetadata::new_unauthenticated(),
                    ))
                    .await
                    .unwrap();
                },
                true,
            );
        }
        /// An S3 client with credentials that AWS STS vends for `profile` under `policy`.
        async fn vended_s3_client(
            profile: &S3Profile,
            cred: &S3Credential,
            policy: String,
        ) -> aws_sdk_s3::Client {
            let sts_creds = profile
                .assume_role_with_sts(Some(cred), profile.sts_role_arn.as_deref(), Some(policy))
                .await
                .unwrap();
            let s3_creds = aws_credential_types::Credentials::new(
                sts_creds.access_key_id(),
                sts_creds.secret_access_key(),
                Some(sts_creds.session_token().to_string()),
                None,
                "lakekeeper-test",
            );
            let sdk_config = aws_config::defaults(aws_config::BehaviorVersion::latest())
                .region(aws_config::Region::new(profile.connection.region.clone()))
                .credentials_provider(s3_creds)
                .load()
                .await;

            let mut s3_builder = aws_sdk_s3::config::Config::from(&sdk_config).to_builder();
            if profile.connection.path_style_access.unwrap_or(false) {
                s3_builder.set_force_path_style(Some(true));
            }
            if let Some(ref endpoint) = profile.connection.endpoint {
                s3_builder = s3_builder.endpoint_url(endpoint.to_string());
            }
            aws_sdk_s3::Client::from_conf(s3_builder.build())
        }

        fn table_location(profile: &S3Profile) -> lakekeeper_io::Location {
            format!(
                "s3://{}/{}",
                profile.connection.bucket,
                profile.connection.key_prefix.as_deref().unwrap_or("test")
            )
            .parse()
            .unwrap()
        }

        /// Iceberg sends the tags of `s3.write.tags.*` with the upload, and for
        /// `s3.delete.tags.*` reads the existing tags and writes them back with the delete tags.
        #[test]
        fn test_object_tagging_with_vended_credentials() {
            use aws_sdk_s3::{
                error::ProvideErrorMetadata,
                primitives::ByteStream,
                types::{Tag, Tagging},
            };

            test_block_on(
                async {
                    let (mut profile, cred) = get_storage_profile();
                    profile.normalize(Some(&cred)).unwrap();
                    let table_location = table_location(&profile);
                    let key = format!(
                        "{}/tagging-test-{}",
                        profile.connection.key_prefix.as_deref().unwrap_or("test"),
                        uuid::Uuid::now_v7()
                    );
                    let tag = |key: &str, value: &str| {
                        Tag::builder().key(key).value(value).build().unwrap()
                    };

                    let policy = profile
                        .get_sts_policy_string(&table_location, StoragePermissions::ReadWriteDelete)
                        .unwrap();
                    let s3_client = vended_s3_client(&profile, &cred, policy).await;
                    let error = s3_client
                        .put_object()
                        .bucket(&profile.connection.bucket)
                        .key(&key)
                        .tagging("written-by=lakekeeper-test")
                        .body(ByteStream::from_static(b"x"))
                        .send()
                        .await
                        .expect_err("a tagged write must be denied without object tagging");
                    assert_eq!(
                        error
                            .as_service_error()
                            .and_then(ProvideErrorMetadata::code),
                        Some("AccessDenied")
                    );

                    profile.settings.allow_object_tagging = Some(true);
                    let policy = profile
                        .get_sts_policy_string(&table_location, StoragePermissions::ReadWriteDelete)
                        .unwrap();
                    let s3_client = vended_s3_client(&profile, &cred, policy).await;
                    s3_client
                        .put_object()
                        .bucket(&profile.connection.bucket)
                        .key(&key)
                        .tagging("written-by=lakekeeper-test")
                        .body(ByteStream::from_static(b"x"))
                        .send()
                        .await
                        .expect("a tagged write must succeed with object tagging");
                    s3_client
                        .put_object_tagging()
                        .bucket(&profile.connection.bucket)
                        .key(&key)
                        .tagging(
                            Tagging::builder()
                                .tag_set(tag("written-by", "lakekeeper-test"))
                                .tag_set(tag("deleted", "true"))
                                .build()
                                .unwrap(),
                        )
                        .send()
                        .await
                        .expect("replacing tags must succeed with object tagging");
                    let tagging = s3_client
                        .get_object_tagging()
                        .bucket(&profile.connection.bucket)
                        .key(&key)
                        .send()
                        .await
                        .expect("reading tags must succeed with object tagging");
                    let mut tags = tagging
                        .tag_set()
                        .iter()
                        .map(|t| (t.key(), t.value()))
                        .collect::<Vec<_>>();
                    tags.sort_unstable();
                    assert_eq!(
                        tags,
                        vec![("deleted", "true"), ("written-by", "lakekeeper-test")]
                    );

                    s3_client
                        .delete_object()
                        .bucket(&profile.connection.bucket)
                        .key(&key)
                        .send()
                        .await
                        .unwrap();
                },
                true,
            );
        }

        #[test]
        fn test_multipart_upload_with_vended_credentials() {
            test_block_on(
                async {
                    let (profile, cred) = get_storage_profile();
                    let mut profile = profile;
                    profile.normalize(Some(&cred)).unwrap();
                    let table_location = table_location(&profile);

                    // Get the downscoped STS policy that Lakekeeper generates
                    let policy = profile
                        .get_sts_policy_string(&table_location, StoragePermissions::ReadWriteDelete)
                        .unwrap();

                    // Verify the policy includes the multipart-specific actions
                    assert!(
                        policy.contains("s3:AbortMultipartUpload"),
                        "STS policy must include s3:AbortMultipartUpload"
                    );
                    assert!(
                        policy.contains("s3:ListMultipartUploadParts"),
                        "STS policy must include s3:ListMultipartUploadParts"
                    );

                    let s3_client = vended_s3_client(&profile, &cred, policy).await;

                    // Perform a multipart upload
                    let key = format!(
                        "{}/multipart-test-{}",
                        profile.connection.key_prefix.as_deref().unwrap_or("test"),
                        uuid::Uuid::now_v7()
                    );
                    let create_resp = s3_client
                        .create_multipart_upload()
                        .bucket(&profile.connection.bucket)
                        .key(&key)
                        .send()
                        .await
                        .expect("create_multipart_upload must succeed with vended credentials");

                    let upload_id = create_resp.upload_id().unwrap();

                    s3_client
                        .upload_part()
                        .bucket(&profile.connection.bucket)
                        .key(&key)
                        .upload_id(upload_id)
                        .part_number(1)
                        .body(aws_sdk_s3::primitives::ByteStream::from(vec![
                            b'x';
                            5 * 1024
                                * 1024
                        ]))
                        .send()
                        .await
                        .expect("upload_part must succeed with vended credentials");

                    // Exercise s3:ListMultipartUploadParts
                    let list_resp = s3_client
                        .list_parts()
                        .bucket(&profile.connection.bucket)
                        .key(&key)
                        .upload_id(upload_id)
                        .send()
                        .await
                        .expect("list_parts must succeed with vended credentials");
                    assert_eq!(
                        list_resp.parts().len(),
                        1,
                        "list_parts should return the uploaded part"
                    );

                    // Exercise s3:AbortMultipartUpload
                    s3_client
                        .abort_multipart_upload()
                        .bucket(&profile.connection.bucket)
                        .key(&key)
                        .upload_id(upload_id)
                        .send()
                        .await
                        .expect("abort_multipart_upload must succeed with vended credentials");
                },
                true,
            );
        }
    }

    pub(crate) mod aws_kms_integration_tests {
        use super::{super::*, test_block_on};
        use crate::service::storage::{StorageCredential, StorageProfile};

        pub(crate) fn get_storage_profile() -> (S3Profile, S3Credential) {
            let profile = S3Profile::builder()
                .connection(
                    S3Connection::builder()
                        .bucket(std::env::var("LAKEKEEPER_TEST__AWS_KMS_S3_BUCKET").unwrap())
                        .key_prefix(uuid::Uuid::now_v7().to_string())
                        .assume_role_arn(
                            std::env::var("LAKEKEEPER_TEST__AWS_S3_STS_ROLE_ARN").unwrap(),
                        )
                        .region(std::env::var("LAKEKEEPER_TEST__AWS_S3_REGION").unwrap())
                        .path_style_access(true)
                        .flavor(S3Flavor::Aws)
                        .aws_kms_key_arn(std::env::var("LAKEKEEPER_TEST__AWS_S3_KMS_ARN").unwrap())
                        .legacy_md5_behavior(false)
                        .build(),
                )
                .settings(
                    S3StorageSettings::builder()
                        .sts_enabled(true)
                        .remote_signing_enabled(true)
                        .allow_alternative_protocols(false)
                        .push_s3_delete_disabled(false)
                        .build(),
                )
                .build();
            let cred = S3Credential::AccessKey(S3AccessKeyCredential {
                access_key_id: std::env::var("LAKEKEEPER_TEST__AWS_S3_ACCESS_KEY_ID").unwrap(),
                secret_access_key: std::env::var("LAKEKEEPER_TEST__AWS_S3_SECRET_ACCESS_KEY")
                    .unwrap(),
                external_id: None,
            });

            (profile, cred)
        }

        #[test]
        fn test_can_validate() {
            // we need to use a shared runtime since the static client is shared between tests here
            // and tokio::test creates a new runtime for each test. For now, we only encounter the
            // issue here, eventually, we may want to move this to a proc macro like tokio::test or
            // sqlx::test
            test_block_on(
                async {
                    let (profile, cred) = get_storage_profile();
                    let cred: StorageCredential = cred.into();
                    let mut profile: StorageProfile = profile.into();

                    profile.normalize(Some(&cred)).unwrap();
                    Box::pin(profile.validate_access(
                        Some(&cred),
                        None,
                        &RequestMetadata::new_unauthenticated(),
                    ))
                    .await
                    .unwrap();
                },
                true,
            );
        }
    }

    pub(crate) mod r2_integration_tests {
        use super::{super::*, test_block_on};
        use crate::service::storage::{StorageCredential, StorageProfile};

        pub(crate) fn get_storage_profile() -> (S3Profile, S3Credential) {
            let profile = S3Profile::builder()
                .connection(
                    S3Connection::builder()
                        .bucket(std::env::var("LAKEKEEPER_TEST__R2_BUCKET").unwrap())
                        .key_prefix(uuid::Uuid::now_v7().to_string())
                        .endpoint(
                            std::env::var("LAKEKEEPER_TEST__R2_ENDPOINT")
                                .unwrap()
                                .parse()
                                .unwrap(),
                        )
                        .region("auto".to_string())
                        .path_style_access(true)
                        .flavor(S3Flavor::S3Compat)
                        .legacy_md5_behavior(false)
                        .build(),
                )
                .settings(
                    S3StorageSettings::builder()
                        .sts_enabled(true)
                        .remote_signing_enabled(true)
                        .allow_alternative_protocols(false)
                        .push_s3_delete_disabled(false)
                        .build(),
                )
                .build();
            let cred = S3Credential::CloudflareR2(S3CloudflareR2Credential {
                access_key_id: std::env::var("LAKEKEEPER_TEST__R2_ACCESS_KEY_ID").unwrap(),
                secret_access_key: std::env::var("LAKEKEEPER_TEST__R2_SECRET_ACCESS_KEY").unwrap(),
                token: std::env::var("LAKEKEEPER_TEST__R2_TOKEN").unwrap(),
                account_id: std::env::var("LAKEKEEPER_TEST__R2_ACCOUNT_ID").unwrap(),
            });

            (profile, cred)
        }

        #[test]
        fn test_can_validate() {
            // we need to use a shared runtime since the static client is shared between tests here
            // and tokio::test creates a new runtime for each test. For now, we only encounter the
            // issue here, eventually, we may want to move this to a proc macro like tokio::test or
            // sqlx::test
            test_block_on(
                async {
                    let (profile, cred) = get_storage_profile();
                    let cred: StorageCredential = cred.into();
                    let mut profile: StorageProfile = profile.into();

                    profile.normalize(Some(&cred)).unwrap();
                    Box::pin(profile.validate_access(
                        Some(&cred),
                        None,
                        &RequestMetadata::new_unauthenticated(),
                    ))
                    .await
                    .unwrap();
                },
                true,
            );
        }
    }

    pub(crate) mod oss_integration_tests {
        use super::{super::*, test_block_on};
        use crate::service::storage::{StorageCredential, StorageProfile};

        pub(crate) fn get_storage_profile() -> (S3Profile, S3Credential) {
            let profile = S3Profile::builder()
                .connection(
                    S3Connection::builder()
                        .bucket(std::env::var("LAKEKEEPER_TEST__OSS_BUCKET").unwrap())
                        .key_prefix(uuid::Uuid::now_v7().to_string())
                        .endpoint(
                            std::env::var("LAKEKEEPER_TEST__OSS_ENDPOINT")
                                .unwrap()
                                .parse()
                                .unwrap(),
                        )
                        .region(std::env::var("LAKEKEEPER_TEST__OSS_REGION").unwrap())
                        // `normalize_oss` forces flavor=S3Compat and sts_enabled=true; set them for clarity.
                        .flavor(S3Flavor::S3Compat)
                        .legacy_md5_behavior(false)
                        .build(),
                )
                .sts_role_arn(std::env::var("LAKEKEEPER_TEST__OSS_STS_ROLE_ARN").unwrap())
                .settings(
                    S3StorageSettings::builder()
                        .sts_enabled(true)
                        .remote_signing_enabled(true)
                        .allow_alternative_protocols(false)
                        .push_s3_delete_disabled(false)
                        .build(),
                )
                .build();
            let cred = S3Credential::AliyunOss(S3AccessKeyCredential {
                access_key_id: std::env::var("LAKEKEEPER_TEST__OSS_ACCESS_KEY_ID").unwrap(),
                secret_access_key: std::env::var("LAKEKEEPER_TEST__OSS_SECRET_ACCESS_KEY").unwrap(),
                external_id: std::env::var("LAKEKEEPER_TEST__OSS_EXTERNAL_ID").ok(),
            });

            (profile, cred)
        }

        #[test]
        fn test_can_validate() {
            // we need to use a shared runtime since the static client is shared between tests here
            // and tokio::test creates a new runtime for each test. For now, we only encounter the
            // issue here, eventually, we may want to move this to a proc macro like tokio::test or
            // sqlx::test
            test_block_on(
                async {
                    let (profile, cred) = get_storage_profile();
                    let cred: StorageCredential = cred.into();
                    let mut profile: StorageProfile = profile.into();

                    profile.normalize(Some(&cred)).unwrap();
                    Box::pin(profile.validate_access(
                        Some(&cred),
                        None,
                        &RequestMetadata::new_unauthenticated(),
                    ))
                    .await
                    .unwrap();
                },
                true,
            );
        }

        #[test]
        #[allow(clippy::too_many_lines)]
        fn test_multipart_upload_with_vended_credentials() {
            test_block_on(
                async {
                    let (profile, cred) = get_storage_profile();
                    let mut profile = profile;
                    profile.normalize(Some(&cred)).unwrap();

                    let table_location: lakekeeper_io::Location = format!(
                        "s3://{}/{}",
                        profile.connection.bucket,
                        profile.connection.key_prefix.as_deref().unwrap_or("test")
                    )
                    .parse()
                    .unwrap();

                    // The downscoped policy must cover multipart writes but never the bucket-wide
                    // `oss:ListMultipartUploads`.
                    let policy = profile
                        .get_aliyun_oss_sts_policy_string(
                            &table_location,
                            StoragePermissions::ReadWriteDelete,
                        )
                        .unwrap();
                    assert!(policy.contains("oss:AbortMultipartUpload"));
                    assert!(policy.contains("oss:ListParts"));
                    assert!(!policy.contains("oss:ListMultipartUploads"));

                    let warehouse_id = WarehouseId::new_random();
                    let tabular_info = crate::service::TableInfo::new_random(warehouse_id);
                    let sts_request = ShortTermCredentialsRequest {
                        table_location: table_location.clone(),
                        storage_permissions: StoragePermissions::ReadWriteDelete,
                        warehouse_id,
                        tabular_id: tabular_info.tabular_id(),
                    };
                    let sts_creds = profile
                        .get_temporary_credentials(&sts_request, Some(&cred))
                        .await
                        .unwrap();

                    let s3_creds = aws_credential_types::Credentials::new(
                        sts_creds.access_key_id(),
                        sts_creds.secret_access_key(),
                        Some(sts_creds.session_token().to_string()),
                        None,
                        "lakekeeper-test",
                    );
                    let sdk_config = aws_config::defaults(aws_config::BehaviorVersion::latest())
                        .region(aws_config::Region::new(profile.connection.region.clone()))
                        .credentials_provider(s3_creds)
                        .load()
                        .await;
                    let mut s3_builder = aws_sdk_s3::config::Config::from(&sdk_config).to_builder();
                    if let Some(ref endpoint) = profile.connection.endpoint {
                        s3_builder = s3_builder.endpoint_url(endpoint.to_string());
                    }
                    s3_builder = s3_builder.request_checksum_calculation(
                        aws_sdk_s3::config::RequestChecksumCalculation::WhenRequired,
                    );
                    let s3_client = aws_sdk_s3::Client::from_conf(s3_builder.build());

                    let key = format!(
                        "{}/multipart-test-{}",
                        profile.connection.key_prefix.as_deref().unwrap_or("test"),
                        uuid::Uuid::now_v7()
                    );
                    let create_resp = s3_client
                        .create_multipart_upload()
                        .bucket(&profile.connection.bucket)
                        .key(&key)
                        .send()
                        .await
                        .expect("create_multipart_upload must succeed with vended credentials");
                    let upload_id = create_resp.upload_id().unwrap();

                    s3_client
                        .upload_part()
                        .bucket(&profile.connection.bucket)
                        .key(&key)
                        .upload_id(upload_id)
                        .part_number(1)
                        .body(aws_sdk_s3::primitives::ByteStream::from(vec![
                            b'x';
                            5 * 1024
                                * 1024
                        ]))
                        .send()
                        .await
                        .expect("upload_part must succeed with vended credentials");

                    let list_resp = s3_client
                        .list_parts()
                        .bucket(&profile.connection.bucket)
                        .key(&key)
                        .upload_id(upload_id)
                        .send()
                        .await
                        .expect("list_parts must succeed with vended credentials");
                    assert_eq!(
                        list_resp.parts().len(),
                        1,
                        "list_parts should return the uploaded part"
                    );

                    s3_client
                        .abort_multipart_upload()
                        .bucket(&profile.connection.bucket)
                        .key(&key)
                        .upload_id(upload_id)
                        .send()
                        .await
                        .expect("abort_multipart_upload must succeed with vended credentials");
                },
                true,
            );
        }
    }

    fn client_managed_table_config(profile: &S3Profile) -> TableConfig {
        table_config_for(profile, DataAccessMode::ClientManaged)
    }

    fn table_config_for(profile: &S3Profile, data_access: DataAccessMode) -> TableConfig {
        let warehouse_id = WarehouseId::new_random();
        let tabular_info = crate::service::TableInfo::new_random(warehouse_id);
        let table_location: Location = "s3://bucket-name/path/to/table".parse().unwrap();
        let stc_request = ShortTermCredentialsRequest {
            table_location: table_location.clone(),
            storage_permissions: StoragePermissions::ReadWriteDelete,
            warehouse_id,
            tabular_id: tabular_info.tabular_id(),
        };
        test_block_on(
            profile.generate_table_config(
                data_access,
                None,
                stc_request,
                &tabular_info,
                &RequestMetadata::new_unauthenticated(),
            ),
            false,
        )
        .expect("generate_table_config failed")
    }

    /// Without STS there is nothing to vend, so `creds` must stay empty — whatever the client
    /// asked for and whether or not remote signing takes over. A non-empty `creds` becomes a
    /// `storage-credentials` entry scoped to the table prefix, and one holding no actual
    /// credential makes clients stop signing requests for every file below that prefix.
    #[test]
    fn test_no_vendable_credential_yields_no_creds() {
        for remote_signing_enabled in [false, true] {
            let profile = S3Profile::builder()
                .connection(
                    S3Connection::builder()
                        .bucket("bucket-name".to_string())
                        .region("local".to_string())
                        .endpoint("http://s3-compatible:8333".parse().unwrap())
                        .path_style_access(true)
                        .aws_kms_key_arn("arn:aws:kms:local:0:key/abcd-1234".to_string())
                        .flavor(S3Flavor::S3Compat)
                        .build(),
                )
                .settings(
                    S3StorageSettings::builder()
                        .sts_enabled(false)
                        .remote_signing_enabled(remote_signing_enabled)
                        .build(),
                )
                .build();

            for data_access in [
                // What DuckDB sends by default: `ACCESS_DELEGATION_MODE 'vended_credentials'`.
                DataAccessMode::ServerDelegated(DataAccess {
                    vended_credentials: true,
                    remote_signing: false,
                }),
                DataAccessMode::ServerDelegated(DataAccess::not_specified()),
                DataAccessMode::ClientManaged,
            ] {
                let table_config = table_config_for(&profile, data_access);
                let context =
                    format!("remote_signing_enabled={remote_signing_enabled}, {data_access:?}");

                assert!(
                    table_config.creds.inner().is_empty(),
                    "creds must be empty when no credential is vended, got {:?} ({context})",
                    table_config.creds.inner()
                );
                assert!(
                    table_config
                        .storage_credentials(&"s3://bucket-name/path/to/table".parse().unwrap())
                        .is_none(),
                    "no storage-credentials entry may be emitted ({context})"
                );
                // The client still needs the qualifying properties to reach the storage itself and
                // to encrypt its writes with the warehouse's key — they only lose the `creds` copy.
                assert_eq!(
                    table_config.config.get_prop_opt::<s3::Region>().as_deref(),
                    Some("local"),
                    "({context})"
                );
                assert!(
                    table_config.config.get_prop_opt::<s3::Endpoint>().is_some(),
                    "({context})"
                );
                assert_eq!(
                    table_config.config.get_prop_opt::<s3::PathStyleAccess>(),
                    Some(true),
                    "({context})"
                );
                assert_eq!(
                    table_config.config.get_prop_opt::<s3::SseType>().as_deref(),
                    Some("kms"),
                    "({context})"
                );
                assert_eq!(
                    table_config.config.get_prop_opt::<s3::SseKey>().as_deref(),
                    Some("arn:aws:kms:local:0:key/abcd-1234"),
                    "({context})"
                );
                // Remote signing is unaffected: it needs no client-side credential.
                let signs_remotely = matches!(data_access, DataAccessMode::ServerDelegated(_))
                    && remote_signing_enabled;
                assert_eq!(
                    table_config
                        .config
                        .get_prop_opt::<s3::RemoteSigningEnabled>(),
                    signs_remotely.then_some(true),
                    "({context})"
                );
                // Advertised only when we actually sign: it points the client at the per-table
                // `/sign` route, which rejects requests for a table we do not sign for.
                assert_eq!(
                    table_config.remote_signing.is_some(),
                    signs_remotely,
                    "({context})"
                );
            }
        }
    }

    /// The counterpart: a vended credential must travel *with* the properties that qualify it.
    /// The credential-refresh response carries `creds` alone — no `config` — so a client that
    /// refreshes loses region, endpoint and the SSE-KMS key unless they are mirrored here.
    #[test]
    fn test_vended_credential_carries_qualifying_properties() {
        assert!(
            CONFIG.cache.stc.enabled,
            "test seeds the STC cache to keep STS out of a unit test"
        );
        let arn = "arn:aws:kms:us-east-1:123456789012:key/abcd-1234";
        let profile = S3Profile::builder()
            .connection(
                S3Connection::builder()
                    .bucket("bucket-name".to_string())
                    .region("us-east-1".to_string())
                    .endpoint("http://s3-compatible:8333".parse().unwrap())
                    .path_style_access(true)
                    .aws_kms_key_arn(arn.to_string())
                    .flavor(S3Flavor::S3Compat)
                    .build(),
            )
            .sts_role_arn("arn:aws:iam::123456789012:role/lakekeeper".to_string())
            .settings(
                S3StorageSettings::builder()
                    .sts_enabled(true)
                    .remote_signing_enabled(false)
                    .build(),
            )
            .build();

        let warehouse_id = WarehouseId::new_random();
        let tabular_info = crate::service::TableInfo::new_random(warehouse_id);
        let table_location: Location = "s3://bucket-name/path/to/table".parse().unwrap();
        let stc_request = ShortTermCredentialsRequest {
            table_location: table_location.clone(),
            storage_permissions: StoragePermissions::ReadWriteDelete,
            warehouse_id,
            tabular_id: tabular_info.tabular_id(),
        };
        let expires_at_ms = 1_900_000_000_000_i64;

        let table_config = test_block_on(
            async {
                // Seed the STC cache under this request's key: the read-through loader only runs
                // on a miss, so no STS call is made. Random ids keep the key unique in the
                // process-wide cache.
                S3_STC_CACHE
                    .insert(
                        STCCacheKey::new(stc_request.clone(), (&profile).into(), None),
                        CachedStc::new(
                            aws_sdk_sts::types::Credentials::builder()
                                .access_key_id("AKIAEXAMPLE")
                                .secret_access_key("secret")
                                .session_token("token")
                                .expiration(aws_sdk_sts::primitives::DateTime::from_millis(
                                    expires_at_ms,
                                ))
                                .build()
                                .unwrap(),
                            Instant::now().checked_add(Duration::from_hours(1)),
                        ),
                    )
                    .await;
                profile
                    .generate_table_config(
                        DataAccessMode::ServerDelegated(DataAccess {
                            vended_credentials: true,
                            remote_signing: false,
                        }),
                        None,
                        stc_request,
                        &tabular_info,
                        &RequestMetadata::new_unauthenticated(),
                    )
                    .await
                    .expect("generate_table_config failed")
            },
            false,
        );

        let creds = &table_config.creds;
        assert_eq!(
            creds.get_prop_opt::<s3::AccessKeyId>().as_deref(),
            Some("AKIAEXAMPLE")
        );
        assert_eq!(
            creds.get_prop_opt::<s3::Region>().as_deref(),
            Some("us-east-1")
        );
        assert!(creds.get_prop_opt::<s3::Endpoint>().is_some());
        assert_eq!(creds.get_prop_opt::<s3::PathStyleAccess>(), Some(true));
        assert_eq!(creds.get_prop_opt::<s3::SseType>().as_deref(), Some("kms"));
        assert_eq!(creds.get_prop_opt::<s3::SseKey>().as_deref(), Some(arn));
        assert_eq!(table_config.credentials_expiration_ms, Some(expires_at_ms));
        assert_eq!(
            table_config
                .storage_credentials(&table_location)
                .map(|c| c.len()),
            Some(1)
        );
    }

    /// The table config and the draft of a vend with `s3_credential` that the STC cache serves,
    /// seeded with a temporary credential `ASIASEEDEDKEY` expiring at `expires_at_ms`.
    fn vend_from_seeded_cache(
        profile: &S3Profile,
        s3_credential: Option<&S3Credential>,
        expires_at_ms: i64,
    ) -> (TableConfig, Option<VendRecordDraft>) {
        assert!(
            CONFIG.cache.stc.enabled,
            "test seeds the STC cache to keep STS out of a unit test"
        );
        let warehouse_id = WarehouseId::new_random();
        // A random table keeps the key unique in the process-wide cache.
        let tabular_info = crate::service::TableInfo::new_random(warehouse_id);
        let stc_request = ShortTermCredentialsRequest {
            table_location: tabular_info.location.clone(),
            storage_permissions: StoragePermissions::Read,
            warehouse_id,
            tabular_id: tabular_info.tabular_id(),
        };
        let request_metadata = RequestMetadata::new_unauthenticated();
        let seeded = aws_sdk_sts::types::Credentials::builder()
            .access_key_id("ASIASEEDEDKEY")
            .secret_access_key("secret")
            .session_token("token")
            .expiration(aws_sdk_sts::primitives::DateTime::from_millis(
                expires_at_ms,
            ))
            .build()
            .unwrap();

        let table_config = test_block_on(
            async {
                S3_STC_CACHE
                    .insert(
                        STCCacheKey::new(
                            stc_request.clone(),
                            profile.into(),
                            s3_credential.map(Into::into),
                        ),
                        CachedStc::new(seeded, Instant::now().checked_add(Duration::from_hours(1))),
                    )
                    .await;
                profile
                    .generate_table_config(
                        DataAccessMode::ServerDelegated(DataAccess {
                            vended_credentials: true,
                            remote_signing: false,
                        }),
                        s3_credential,
                        stc_request,
                        &tabular_info,
                        &request_metadata,
                    )
                    .await
                    .expect("generate_table_config failed")
            },
            false,
        );
        let draft = VendRecordDraft::build(
            true,
            &table_config,
            &tabular_info.location,
            StoragePermissions::Read,
            &request_metadata,
            &tabular_info,
        );
        (table_config, draft)
    }

    /// A vend served from the cache reports the credential type its secret selects and that it
    /// came from the cache. Its draft names the cached key ID where the type has one of its own,
    /// and the cached expiry.
    #[test]
    fn a_cached_vend_reports_its_source_for_each_s3_credential() {
        let profile = S3Profile::builder()
            .connection(
                S3Connection::builder()
                    .bucket("bucket-name".to_string())
                    .region("us-east-1".to_string())
                    .endpoint("http://s3-compatible:8333".parse().unwrap())
                    .flavor(S3Flavor::S3Compat)
                    .build(),
            )
            .sts_role_arn("arn:aws:iam::123456789012:role/lakekeeper".to_string())
            .settings(
                S3StorageSettings::builder()
                    .sts_enabled(true)
                    .remote_signing_enabled(false)
                    .build(),
            )
            .build();
        let aliyun = S3Credential::AliyunOss(S3AccessKeyCredential {
            access_key_id: "LTAIPARENTKEY".to_string(),
            secret_access_key: "parent-secret".to_string(),
            external_id: None,
        });
        let r2 = S3Credential::CloudflareR2(S3CloudflareR2Credential {
            access_key_id: "r2-parent-key".to_string(),
            secret_access_key: "r2-parent-secret".to_string(),
            token: "r2-token".to_string(),
            account_id: "r2-account".to_string(),
        });
        let expires_at_ms = 1_900_000_000_000_i64;

        for (s3_credential, credential_type, credential_id) in [
            (None, CredentialType::S3Sts, Some("ASIASEEDEDKEY")),
            (Some(&r2), CredentialType::R2TemporaryCredentials, None),
            (
                Some(&aliyun),
                CredentialType::AliyunSts,
                Some("ASIASEEDEDKEY"),
            ),
        ] {
            let (table_config, draft) =
                vend_from_seeded_cache(&profile, s3_credential, expires_at_ms);
            assert_eq!(
                table_config.vend_source,
                Some(VendSource {
                    credential_type,
                    from_cache: true,
                }),
                "({credential_type:?})"
            );
            let draft = draft.expect("a vended credential gives a draft");
            assert_eq!(
                draft.credential_id.as_deref(),
                credential_id,
                "({credential_type:?})"
            );
            assert_eq!(
                draft.expires_at,
                Some(RecordTime::from(
                    chrono::DateTime::from_timestamp_millis(expires_at_ms).unwrap()
                )),
                "({credential_type:?})"
            );
        }
    }

    #[test]
    fn table_config_emits_sse_kms_when_arn_set() {
        let arn = "arn:aws:kms:us-east-1:123456789012:key/abcd-1234";
        let profile = S3Profile::builder()
            .connection(
                S3Connection::builder()
                    .bucket("bucket-name".to_string())
                    .key_prefix("path/to/table".to_string())
                    .region("us-east-1".to_string())
                    .flavor(S3Flavor::S3Compat)
                    .aws_kms_key_arn(arn.to_string())
                    .build(),
            )
            .settings(S3StorageSettings::builder().sts_enabled(false).build())
            .build();
        let config = client_managed_table_config(&profile);
        assert_eq!(
            config.config.get_prop_opt::<s3::SseType>(),
            Some("kms".to_string())
        );
        assert_eq!(
            config.config.get_prop_opt::<s3::SseKey>(),
            Some(arn.to_string())
        );
        // This profile vends nothing, so the SSE properties get no `creds` copy.
        assert!(config.creds.inner().is_empty());
    }

    #[test]
    fn catalog_config_emits_sse_kms_when_arn_set() {
        let arn = "arn:aws:kms:us-east-1:123456789012:key/abcd-1234";
        let profile = S3Profile::builder()
            .connection(
                S3Connection::builder()
                    .bucket("bucket-name".to_string())
                    .region("us-east-1".to_string())
                    .flavor(S3Flavor::S3Compat)
                    .aws_kms_key_arn(arn.to_string())
                    .build(),
            )
            .settings(S3StorageSettings::builder().sts_enabled(false).build())
            .build();
        let config = profile.generate_catalog_config(
            WarehouseId::new_random(),
            &RequestMetadata::new_unauthenticated(),
            crate::api::management::v1::warehouse::TabularDeleteProfile::Hard {},
        );
        assert_eq!(config.defaults.get("s3.sse.type"), Some(&"kms".to_string()));
        assert_eq!(config.defaults.get("s3.sse.key"), Some(&arn.to_string()));
    }

    #[test]
    fn catalog_config_omits_sse_when_no_kms_arn() {
        let profile = S3Profile::builder()
            .connection(
                S3Connection::builder()
                    .bucket("bucket-name".to_string())
                    .region("us-east-1".to_string())
                    .flavor(S3Flavor::S3Compat)
                    .build(),
            )
            .settings(S3StorageSettings::builder().sts_enabled(false).build())
            .build();
        let config = profile.generate_catalog_config(
            WarehouseId::new_random(),
            &RequestMetadata::new_unauthenticated(),
            crate::api::management::v1::warehouse::TabularDeleteProfile::Hard {},
        );
        assert!(!config.defaults.contains_key("s3.sse.type"));
        assert!(!config.defaults.contains_key("s3.sse.key"));
    }

    /// `remote-signing-config` carries no endpoint, so the `endpoints` capability list is the
    /// only place a client learns that the per-table `/sign` route is served here.
    #[test]
    fn catalog_config_advertises_the_sign_route_only_when_signing_is_enabled() {
        let sign_route = "POST /v1/{prefix}/namespaces/{namespace}/tables/{table}/sign";
        for remote_signing_enabled in [false, true] {
            let profile = S3Profile::builder()
                .connection(
                    S3Connection::builder()
                        .bucket("bucket-name".to_string())
                        .region("us-east-1".to_string())
                        .flavor(S3Flavor::S3Compat)
                        .build(),
                )
                .settings(
                    S3StorageSettings::builder()
                        .sts_enabled(false)
                        .remote_signing_enabled(remote_signing_enabled)
                        .build(),
                )
                .build();
            let config = profile.generate_catalog_config(
                WarehouseId::new_random(),
                &RequestMetadata::new_unauthenticated(),
                crate::api::management::v1::warehouse::TabularDeleteProfile::Hard {},
            );
            assert_eq!(
                config.endpoints.iter().any(|e| e == sign_route),
                remote_signing_enabled,
                "remote_signing_enabled={remote_signing_enabled}"
            );
            // The rest of the list is unchanged either way.
            assert!(
                config.endpoints.contains(
                    &"GET /v1/{prefix}/namespaces/{namespace}/tables/{table}".to_string()
                )
            );
        }
    }

    #[test]
    fn table_config_omits_sse_when_no_kms_arn() {
        let profile = S3Profile::builder()
            .connection(
                S3Connection::builder()
                    .bucket("bucket-name".to_string())
                    .key_prefix("path/to/table".to_string())
                    .region("us-east-1".to_string())
                    .flavor(S3Flavor::S3Compat)
                    .build(),
            )
            .settings(S3StorageSettings::builder().sts_enabled(false).build())
            .build();
        let config = client_managed_table_config(&profile);
        assert_eq!(config.config.get_prop_opt::<s3::SseType>(), None);
        assert_eq!(config.config.get_prop_opt::<s3::SseKey>(), None);
    }

    #[test]
    fn policy_string_is_json() {
        let table_location = "s3://bucket-name/path/to/table";
        let profile = S3Profile::builder()
            .connection(
                S3Connection::builder()
                    .bucket("bucket-name".to_string())
                    .key_prefix("path/to/table".to_string())
                    .region("us-east-1".to_string())
                    .flavor(S3Flavor::S3Compat)
                    .build(),
            )
            .settings(S3StorageSettings::builder().sts_enabled(true).build())
            .build();
        let policy = profile
            .get_sts_policy_string(
                &table_location.parse().unwrap(),
                StoragePermissions::ReadWriteDelete,
            )
            .unwrap();
        let _ = serde_json::from_str::<serde_json::Value>(&policy).unwrap();
    }

    /// The statements of the vended-credential policy for a table.
    fn session_policy_statements(
        principal: Option<bool>,
        object_tagging: Option<bool>,
        storage_permissions: StoragePermissions,
    ) -> Vec<serde_json::Value> {
        let mut profile = S3Profile::builder()
            .connection(
                S3Connection::builder()
                    .bucket("bucket-name".to_string())
                    .key_prefix("path/to/table".to_string())
                    .region("us-east-1".to_string())
                    .flavor(S3Flavor::S3Compat)
                    .build(),
            )
            .settings(S3StorageSettings::builder().sts_enabled(true).build())
            .build();
        profile.settings.sts_session_policy_principal = principal;
        profile.settings.allow_object_tagging = object_tagging;
        let policy = profile
            .get_sts_policy_string(
                &"s3://bucket-name/path/to/table".parse().unwrap(),
                storage_permissions,
            )
            .unwrap();
        let policy = serde_json::from_str::<serde_json::Value>(&policy).unwrap();
        policy["Statement"].as_array().unwrap().clone()
    }

    #[test]
    fn session_policy_has_no_principal_by_default() {
        // AWS and MinIO reject a session policy that names a principal.
        let statements =
            session_policy_statements(Some(false), None, StoragePermissions::ReadWriteDelete);
        assert!(!statements.is_empty());
        assert!(statements.iter().all(|s| s.get("Principal").is_none()));
    }

    #[test]
    fn session_policy_principal_is_set_on_every_statement() {
        // Yandex Object Storage rejects requests made with temporary credentials
        // whose session policy statements carry no principal.
        let statements =
            session_policy_statements(Some(true), None, StoragePermissions::ReadWriteDelete);
        assert!(!statements.is_empty());
        for statement in &statements {
            assert_eq!(
                statement["Principal"],
                serde_json::json!("*"),
                "{statement}"
            );
        }
    }

    #[test]
    fn session_policy_principal_defaults_to_false_when_omitted() {
        let profile: S3Profile = serde_json::from_value(serde_json::json!({
            "bucket": "bucket-name",
            "region": "us-east-1",
            "sts-enabled": true,
        }))
        .unwrap();
        assert_eq!(profile.settings.sts_session_policy_principal, None);
        assert!(
            session_policy_statements(None, None, StoragePermissions::ReadWriteDelete)
                .iter()
                .all(|s| s.get("Principal").is_none())
        );
    }

    #[test]
    fn object_tagging_is_granted_to_writing_credentials_if_the_profile_allows_it() {
        let table_access_actions = |object_tagging, storage_permissions| {
            session_policy_statements(None, object_tagging, storage_permissions)[0]["Action"]
                .clone()
        };
        let read = vec!["s3:GetObject", "s3:GetObjectVersion"];
        let write = vec![
            "s3:GetObject",
            "s3:GetObjectVersion",
            "s3:PutObject",
            "s3:AbortMultipartUpload",
            "s3:ListMultipartUploadParts",
        ];
        let write_delete = vec![
            "s3:GetObject",
            "s3:GetObjectVersion",
            "s3:PutObject",
            "s3:DeleteObject",
            "s3:AbortMultipartUpload",
            "s3:ListMultipartUploadParts",
        ];
        let tagging = ["s3:GetObjectTagging", "s3:PutObjectTagging"];

        for object_tagging in [None, Some(false)] {
            for (permissions, expected) in [
                (StoragePermissions::Read, &read),
                (StoragePermissions::ReadWrite, &write),
                (StoragePermissions::ReadWriteDelete, &write_delete),
            ] {
                assert_eq!(
                    table_access_actions(object_tagging, permissions),
                    json!(expected),
                    "{object_tagging:?} {permissions}"
                );
            }
        }
        assert_eq!(
            table_access_actions(Some(true), StoragePermissions::Read),
            json!(read)
        );
        assert_eq!(
            table_access_actions(Some(true), StoragePermissions::ReadWrite),
            json!([write.as_slice(), &tagging].concat())
        );
        assert_eq!(
            table_access_actions(Some(true), StoragePermissions::ReadWriteDelete),
            json!([write_delete.as_slice(), &tagging].concat())
        );
    }

    fn principal_profile(flavor: S3Flavor) -> S3Profile {
        S3Profile::builder()
            .connection(
                S3Connection::builder()
                    .bucket("test-bucket".to_string())
                    .region("us-east-1".to_string())
                    .endpoint("https://storage.example.com".parse().unwrap())
                    .assume_role_arn("arn:aws:iam::123456789012:role/role".to_string())
                    .flavor(flavor)
                    .build(),
            )
            .settings(
                S3StorageSettings::builder()
                    .sts_enabled(true)
                    .sts_session_policy_principal(true)
                    .build(),
            )
            .build()
    }

    fn assert_principal_rejected(result: Result<(), ValidationError>) {
        match result {
            Err(ValidationError::InvalidProfile(e)) => {
                assert_eq!(e.entity, "sts-session-policy-principal");
            }
            other => panic!("expected an invalid profile error, got {other:?}"),
        }
    }

    #[test]
    fn normalize_accepts_session_policy_principal_for_s3_compat() {
        let mut profile = principal_profile(S3Flavor::S3Compat);
        profile.normalize(None).unwrap();
        assert_eq!(profile.settings.sts_session_policy_principal, Some(true));
    }

    #[test]
    fn normalize_rejects_session_policy_principal_for_aws_flavor() {
        let mut profile = principal_profile(S3Flavor::Aws);
        assert_principal_rejected(profile.normalize(None));
    }

    #[test]
    fn normalize_rejects_session_policy_principal_for_r2() {
        let cred = S3Credential::CloudflareR2(S3CloudflareR2Credential {
            access_key_id: "ak".to_string(),
            secret_access_key: "sk".to_string(),
            token: "token".to_string(),
            account_id: "account".to_string(),
        });
        let mut profile = principal_profile(S3Flavor::S3Compat);
        assert_principal_rejected(profile.normalize(Some(&cred)));
    }

    #[test]
    fn normalize_rejects_session_policy_principal_for_aliyun_oss() {
        let cred = S3Credential::AliyunOss(S3AccessKeyCredential {
            access_key_id: "ak".to_string(),
            secret_access_key: "sk".to_string(),
            external_id: None,
        });
        let mut profile = principal_profile(S3Flavor::S3Compat);
        assert_principal_rejected(profile.normalize(Some(&cred)));
    }

    #[test]
    fn escape_iam_glob_literal_escapes_pattern_chars() {
        assert_eq!(escape_iam_glob_literal("plain/key"), "plain/key");
        assert_eq!(escape_iam_glob_literal("with*star"), "with${*}star");
        assert_eq!(escape_iam_glob_literal("with?q"), "with${?}q");
        assert_eq!(escape_iam_glob_literal("with$dollar"), "with${$}dollar");
        // Adversarial: literal ${aws:username} must not become a live variable.
        // After escape the `${` opener is broken into `${$}{`, so IAM sees the
        // valid `${$}` escape (resolves to `$`) followed by literal `{aws:username}`.
        assert_eq!(
            escape_iam_glob_literal("${aws:username}"),
            "${$}{aws:username}"
        );
        // Adversarial: combining all metacharacters.
        assert_eq!(escape_iam_glob_literal("a*b?c$d"), "a${*}b${?}c${$}d");
    }

    #[test]
    fn policy_string_neutralizes_wildcard_in_table_path() {
        // A table location containing `*` must not turn into an IAM wildcard
        // in the issued credentials — that would broaden the scope to every
        // key matching the pattern, not just the one table.
        let table_location = "s3://bucket-name/wh/evil*/table";
        let profile = S3Profile::builder()
            .connection(
                S3Connection::builder()
                    .bucket("bucket-name".to_string())
                    .key_prefix("wh".to_string())
                    .region("us-east-1".to_string())
                    .flavor(S3Flavor::S3Compat)
                    .build(),
            )
            .settings(S3StorageSettings::builder().sts_enabled(true).build())
            .build();
        let policy = profile
            .get_sts_policy_string(
                &table_location.parse().unwrap(),
                StoragePermissions::ReadWriteDelete,
            )
            .unwrap();
        // The user-supplied `*` must be escaped; only the trailing `*` we
        // append ourselves may remain as a live wildcard.
        assert!(
            policy.contains("wh/evil${*}/table"),
            "expected escaped key in policy, got: {policy}"
        );
        assert!(
            !policy.contains("wh/evil*/table"),
            "raw user-supplied `*` leaked into policy: {policy}"
        );
        // Policy must still be valid JSON.
        let _ = serde_json::from_str::<serde_json::Value>(&policy).unwrap();
    }

    #[test]
    fn policy_string_handles_json_special_chars_in_path() {
        // url::Url::parse percent-encodes `"` and most JSON-breaking chars in
        // the path, but `\` survives unchanged. With raw format!() this would
        // produce invalid JSON or worse. With serde_json the value gets
        // escaped automatically. This test pins that behavior.
        let table_location = r"s3://bucket-name/wh/back\slash/table";
        let profile = S3Profile::builder()
            .connection(
                S3Connection::builder()
                    .bucket("bucket-name".to_string())
                    .key_prefix("wh".to_string())
                    .region("us-east-1".to_string())
                    .flavor(S3Flavor::S3Compat)
                    .build(),
            )
            .settings(S3StorageSettings::builder().sts_enabled(true).build())
            .build();
        let policy = profile
            .get_sts_policy_string(
                &table_location.parse().unwrap(),
                StoragePermissions::ReadWriteDelete,
            )
            .unwrap();
        // Must round-trip as valid JSON.
        let parsed: serde_json::Value = serde_json::from_str(&policy).unwrap();
        // The backslash must appear escaped in the serialized form.
        assert!(
            policy.contains(r"back\\slash"),
            "expected `\\\\` in serialized policy, got: {policy}"
        );
        // And the parsed JSON must contain a single literal backslash.
        let resource = parsed["Statement"][0]["Resource"].as_str().unwrap();
        assert!(
            resource.contains(r"back\slash"),
            "expected literal backslash in parsed Resource, got: {resource:?}"
        );
    }

    #[test]
    fn policy_string_neutralizes_question_mark_in_table_path() {
        // `Location::from_str` now rejects raw `?` at parse time, so this
        // state can't be reached via REST anymore. Build via `extend()`
        // (which doesn't re-parse) to defense-in-depth check that the
        // escape is wired up in the policy path even if some future code
        // bypasses the parser.
        let mut table_location: Location = "s3://bucket-name/wh".parse().unwrap();
        table_location.extend(["ev?l", "table"]);
        let profile = S3Profile::builder()
            .connection(
                S3Connection::builder()
                    .bucket("bucket-name".to_string())
                    .key_prefix("wh".to_string())
                    .region("us-east-1".to_string())
                    .flavor(S3Flavor::S3Compat)
                    .build(),
            )
            .settings(S3StorageSettings::builder().sts_enabled(true).build())
            .build();
        let policy = profile
            .get_sts_policy_string(&table_location, StoragePermissions::ReadWriteDelete)
            .unwrap();
        assert!(
            policy.contains("wh/ev${?}l/table"),
            "expected escaped `?` in policy, got: {policy}"
        );
        assert!(
            !policy.contains("wh/ev?l/table"),
            "raw `?` leaked into policy: {policy}"
        );
        let _ = serde_json::from_str::<serde_json::Value>(&policy).unwrap();
    }

    #[test]
    fn policy_string_table_access_is_single_wildcard_resource() {
        // The downscoped policy must grant object access via a single
        // `{key}*` wildcard ARN. IAM `*` matches zero-or-more characters, so
        // `{key}*` already covers the exact key `{key}` — a second exact-key
        // ARN would be redundant and only inflate the inline session policy.
        let table_location = "s3://bucket-name/wh/ns/table";
        let profile = S3Profile::builder()
            .connection(
                S3Connection::builder()
                    .bucket("bucket-name".to_string())
                    .key_prefix("wh".to_string())
                    .region("us-east-1".to_string())
                    .flavor(S3Flavor::S3Compat)
                    .build(),
            )
            .settings(S3StorageSettings::builder().sts_enabled(true).build())
            .build();
        let policy = profile
            .get_sts_policy_string(
                &table_location.parse().unwrap(),
                StoragePermissions::ReadWriteDelete,
            )
            .unwrap();
        let parsed: serde_json::Value = serde_json::from_str(&policy).unwrap();
        let resource = &parsed["Statement"][0]["Resource"];
        // Single scalar ARN (not an array), ending in the trailing wildcard.
        let resource = resource.as_str().unwrap_or_else(|| {
            panic!("TableAccess Resource must be a scalar string, got: {resource}")
        });
        assert_eq!(resource, "arn:aws:s3:::bucket-name/wh/ns/table/*");
    }

    fn govcloud_profile() -> S3Profile {
        S3Profile::builder()
            .connection(
                S3Connection::builder()
                    .bucket("bucket-name".to_string())
                    .region("us-gov-west-1".to_string())
                    .flavor(S3Flavor::Aws)
                    .build(),
            )
            .sts_role_arn("arn:aws-us-gov:iam::123456789012:role/lakekeeper-sts".to_string())
            .settings(S3StorageSettings::builder().sts_enabled(true).build())
            .build()
    }

    /// Every `Resource` of the vended-credential policy, keyed by `Sid`.
    fn policy_resources(profile: &S3Profile) -> HashMap<String, String> {
        let policy = profile
            .get_sts_policy_string(
                &"s3://bucket-name/wh/ns/table".parse().unwrap(),
                StoragePermissions::ReadWriteDelete,
            )
            .unwrap();
        let parsed: serde_json::Value = serde_json::from_str(&policy).unwrap();

        parsed["Statement"]
            .as_array()
            .unwrap()
            .iter()
            .map(|statement| {
                (
                    statement["Sid"].as_str().unwrap().to_string(),
                    statement["Resource"].as_str().unwrap().to_string(),
                )
            })
            .collect()
    }

    #[test]
    fn policy_string_partitions_every_bucket_arn() {
        // All three bucket ARNs have to carry the partition, not just the first one.
        let resources = policy_resources(&govcloud_profile());

        assert_eq!(
            resources,
            HashMap::from([
                (
                    "TableAccess".to_string(),
                    "arn:aws-us-gov:s3:::bucket-name/wh/ns/table/*".to_string()
                ),
                (
                    "ListBucketForFolder".to_string(),
                    "arn:aws-us-gov:s3:::bucket-name".to_string()
                ),
                (
                    "GetBucketLocation".to_string(),
                    "arn:aws-us-gov:s3:::bucket-name".to_string()
                ),
            ])
        );
    }

    /// The partition of an AWS profile whose endpoint the SDK resolves from the region.
    fn partition_for(
        region: &str,
        sts_role_arn: Option<&str>,
        assume_role_arn: Option<&str>,
    ) -> String {
        let mut profile = govcloud_profile();
        profile.connection.region = region.to_string();
        profile.sts_role_arn = sts_role_arn.map(ToString::to_string);
        profile.connection.assume_role_arn = assume_role_arn.map(ToString::to_string);

        profile.sts_policy_partition().to_string()
    }

    #[test]
    fn partition_precedence() {
        const GOV: &str = "arn:aws-us-gov:iam::123456789012:role/lakekeeper-sts";
        const COMMERCIAL: &str = "arn:aws:iam::123456789012:role/lakekeeper-sts";
        const CN: &str = "arn:aws-cn:iam::123456789012:role/lakekeeper";

        // A region whose partition is known decides, including against a role ARN that names
        // another partition - that is a typo, not a reason to downscope elsewhere.
        assert_eq!(
            partition_for("us-gov-west-1", Some(GOV), None),
            "aws-us-gov"
        );
        assert_eq!(
            partition_for("us-gov-west-1", Some(COMMERCIAL), None),
            "aws-us-gov"
        );

        // No prefix claims a commercial region, so there the role ARN decides - as it does for a
        // region of a partition that AWS adds after this release.
        assert_eq!(partition_for("us-east-1", Some(GOV), None), "aws-us-gov");
        assert_eq!(
            partition_for(
                "xx-1",
                Some("arn:aws-future:iam::123456789012:role/x"),
                None
            ),
            "aws-future"
        );

        // The assume-role ARN is read when the sts-role ARN is absent, and when it is not an ARN.
        assert_eq!(partition_for("xx-1", None, Some(CN)), "aws-cn");
        assert_eq!(
            partition_for("xx-1", Some("lakekeeper-sts"), Some(CN)),
            "aws-cn"
        );

        // Defensive: `normalize` rejects an AWS profile that has STS enabled and no role ARN.
        assert_eq!(partition_for("xx-1", None, None), "aws");
    }

    #[test]
    fn the_region_decides_only_for_an_sdk_resolved_aws_endpoint() {
        // An explicit endpoint can point anywhere, so an AWS-shaped region says nothing about the
        // partition. This is the S3-compatible store that never set `flavor`.
        let mut profile = govcloud_profile();
        profile.connection.endpoint =
            Some("https://obs.cn-north-4.myhuaweicloud.com".parse().unwrap());
        profile.connection.region = "cn-north-4".to_string();
        profile.sts_role_arn = None;

        assert_eq!(profile.sts_policy_partition(), "aws");

        // With an endpoint set, the role ARN is all that is left to go on, and it still counts.
        profile.sts_role_arn =
            Some("arn:aws-us-gov:iam::123456789012:role/lakekeeper-sts".to_string());

        assert_eq!(profile.sts_policy_partition(), "aws-us-gov");

        // Deliberately without an endpoint, so that only the flavor stops the region from being
        // believed. MinIO accepts nothing but `arn:aws:s3:::` resources in a session policy, and
        // issues its own roles as `arn:minio:iam:::role/<id>`.
        let mut minio = govcloud_profile();
        minio.connection.flavor = S3Flavor::S3Compat;
        minio.connection.region = "cn-north-1".to_string();
        minio.sts_role_arn = Some("arn:minio:iam:::role/lakekeeper".to_string());

        assert_eq!(minio.sts_policy_partition(), "aws");
    }

    #[test]
    fn partition_from_region_matches_the_aws_partition_data() {
        // Every partition of the `partitions.json` that AWS publishes.
        for (region, expected) in [
            ("us-east-1", None),
            ("eu-central-1", None),
            ("mx-central-1", None),
            ("cn-north-1", Some("aws-cn")),
            ("us-gov-west-1", Some("aws-us-gov")),
            ("us-iso-east-1", Some("aws-iso")),
            ("us-isob-east-1", Some("aws-iso-b")),
            ("us-isof-south-1", Some("aws-iso-f")),
            ("eu-isoe-west-1", Some("aws-iso-e")),
            ("eusc-de-east-1", Some("aws-eusc")),
            // S3-compatible stores use arbitrary region strings.
            ("local-01", None),
            ("", None),
        ] {
            assert_eq!(
                partition_from_region(region),
                expected,
                "unexpected partition for region `{region}`"
            );
        }
    }

    #[test]
    fn partition_from_arn_rejects_anything_but_an_arn() {
        assert_eq!(
            partition_from_arn("arn:aws:iam::123456789012:role/lakekeeper"),
            Some("aws")
        );
        assert_eq!(
            partition_from_arn("arn:aws-us-gov:iam::123456789012:role/lakekeeper"),
            Some("aws-us-gov")
        );

        // ARNs of other namespaces name no AWS partition.
        for not_an_arn in [
            "arn:minio:iam:::role/lakekeeper",
            "arn:sgws:identity::123:group/credentials-group-1",
            "arn:aws2:iam::123456789012:role/lakekeeper",
            // An `aws-` prefix does not excuse the rest of the segment.
            "arn:aws-US-GOV:iam::123456789012:role/lakekeeper",
            "arn:aws-cn_2:iam::123456789012:role/lakekeeper",
            "",
            "arn",
            "arn:aws",
            "arn:aws:",
            "arn::iam::123456789012:role/lakekeeper",
            "urn:aws:iam::123456789012:role/lakekeeper",
            "arn:AWS:iam::123456789012:role/lakekeeper",
            "lakekeeper-sts",
        ] {
            assert_eq!(
                partition_from_arn(not_an_arn),
                None,
                "expected `{not_an_arn}` to yield no partition"
            );
        }
    }

    #[test]
    fn policy_string_stays_within_aws_plaintext_policy_limit() {
        // AWS STS caps the *plaintext* inline session policy at 2048 chars.
        // (There is a second, tighter limit on the *packed* size that is not
        // publicly documented and also counts session tags / injected context;
        // that one cannot be asserted reliably here. We keep the policy minimal
        // — a single object ARN — and, for vended-credential storage layouts
        // that embed long paths, avoid pathological keys at the test/config
        // level rather than relying on this assertion.)
        //
        // Path below is a deliberately long key — a 4-level nested namespace +
        // tabular, each segment `{name}-{uuid}` (uuid = 36 chars), worst-case
        // special-character names percent-encoded, a maximal 63-char bucket,
        // and a long key-prefix — to guard against gross plaintext blowup.
        let bucket = "a-very-long-but-valid-integration-test-bucket-name-us-east-1-xy";
        assert_eq!(bucket.len(), 63, "bucket should be at AWS max length");
        let table_location = format!(
            "s3://{bucket}/\
             lakekeeper-integration-tests/0123456789abcdef0123456789abcdef/\
             namespace-11111111-1111-1111-1111-111111111111/\
             specialns%2C-1_%C3%A4-22222222-2222-2222-2222-222222222222/\
             nest_%E4%B8%AD%E6%96%87_2-33333333-3333-3333-3333-333333333333/\
             l%C3%ABvel_3_%F0%9F%9A%80-44444444-4444-4444-4444-444444444444/\
             t%C3%A5ble_%C3%A9moji_%F0%9F%8E%AF-55555555-5555-5555-5555-555555555555"
        );
        let profile = S3Profile::builder()
            .connection(
                S3Connection::builder()
                    .bucket(bucket.to_string())
                    .region("us-east-1".to_string())
                    .flavor(S3Flavor::Aws)
                    .build(),
            )
            .sts_role_arn("arn:aws:iam::123456789012:role/lakekeeper-sts".to_string())
            .settings(S3StorageSettings::builder().sts_enabled(true).build())
            .build();
        let policy = profile
            .get_sts_policy_string(
                &table_location.parse().unwrap(),
                StoragePermissions::ReadWriteDelete,
            )
            .unwrap();
        // Must be valid JSON and within the 2048-char plaintext AWS limit.
        let _ = serde_json::from_str::<serde_json::Value>(&policy).unwrap();
        assert!(
            policy.len() <= 2048,
            "downscoped policy exceeds AWS STS 2048-char plaintext limit ({} chars): {policy}",
            policy.len()
        );
    }

    #[test]
    fn test_update_region_allowed_when_endpoint_set() {
        let profile = S3Profile::builder()
            .connection(
                S3Connection::builder()
                    .bucket("test-bucket".to_string())
                    .region("us-east-1".to_string())
                    .endpoint("http://localhost:9000".parse().unwrap())
                    .flavor(S3Flavor::S3Compat)
                    .build(),
            )
            .settings(S3StorageSettings::builder().sts_enabled(false).build())
            .build();

        let updated = S3Profile::builder()
            .connection(
                S3Connection::builder()
                    .bucket("test-bucket".to_string())
                    .region("us-west-2".to_string())
                    .endpoint("http://localhost:9000".parse().unwrap())
                    .flavor(S3Flavor::S3Compat)
                    .build(),
            )
            .settings(S3StorageSettings::builder().sts_enabled(false).build())
            .build();

        let result = profile.update_with(updated);
        assert!(result.is_ok());
        assert_eq!(result.unwrap().connection.region, "us-west-2");
    }

    #[test]
    fn test_update_region_rejected_without_endpoint() {
        let profile = S3Profile::builder()
            .connection(
                S3Connection::builder()
                    .bucket("test-bucket".to_string())
                    .region("us-east-1".to_string())
                    .flavor(S3Flavor::Aws)
                    .build(),
            )
            .settings(S3StorageSettings::builder().sts_enabled(false).build())
            .build();

        let updated = S3Profile::builder()
            .connection(
                S3Connection::builder()
                    .bucket("test-bucket".to_string())
                    .region("us-west-2".to_string())
                    .flavor(S3Flavor::Aws)
                    .build(),
            )
            .settings(S3StorageSettings::builder().sts_enabled(false).build())
            .build();

        let result = profile.update_with(updated);
        assert!(result.is_err());
    }
}

#[cfg(test)]
mod is_overlapping_location_tests {
    use super::*;

    fn create_profile(
        bucket: &str,
        region: &str,
        endpoint: Option<&str>,
        key_prefix: Option<&str>,
    ) -> S3Profile {
        let mut profile = S3Profile::builder()
            .connection(
                S3Connection::builder()
                    .bucket(bucket.to_string())
                    .region(region.to_string())
                    .flavor(S3Flavor::Aws)
                    .legacy_md5_behavior(false)
                    .build(),
            )
            .settings(
                S3StorageSettings::builder()
                    .sts_enabled(false)
                    .remote_signing_enabled(true)
                    .build(),
            )
            .build();
        profile.connection.key_prefix = key_prefix.map(ToString::to_string);
        profile.connection.endpoint = endpoint.map(|e| e.parse().unwrap());
        profile
    }

    #[test]
    fn test_non_overlapping_different_bucket() {
        let profile1 = create_profile("bucket1", "us-east-1", None, Some("prefix"));
        let profile2 = create_profile("bucket2", "us-east-1", None, Some("prefix"));

        assert!(!profile1.is_overlapping_location(&profile2));
    }

    #[test]
    fn test_non_overlapping_different_region() {
        let profile1 = create_profile("bucket1", "us-east-1", None, Some("prefix"));
        let profile2 = create_profile("bucket1", "us-west-1", None, Some("prefix"));

        assert!(!profile1.is_overlapping_location(&profile2));
    }

    #[test]
    fn test_non_overlapping_different_endpoint() {
        let profile1 = create_profile(
            "bucket1",
            "us-east-1",
            Some("http://endpoint1.com"),
            Some("prefix"),
        );
        let profile2 = create_profile(
            "bucket1",
            "us-east-1",
            Some("http://endpoint2.com"),
            Some("prefix"),
        );

        assert!(!profile1.is_overlapping_location(&profile2));
    }

    #[test]
    fn test_overlapping_same_endpoint_different_region() {
        let profile1 = create_profile(
            "bucket1",
            "us-east-1",
            Some("http://endpoint1.com"),
            Some("prefix"),
        );
        let profile2 = create_profile(
            "bucket1",
            "local",
            Some("http://endpoint1.com"),
            Some("prefix/inner"),
        );

        assert!(profile1.is_overlapping_location(&profile2));
        assert!(profile2.is_overlapping_location(&profile1));
    }

    #[test]
    fn test_overlapping_identical_key_prefix() {
        let profile1 = create_profile("bucket1", "us-east-1", None, Some("prefix"));
        let profile2 = create_profile("bucket1", "us-east-1", None, Some("prefix"));

        assert!(profile1.is_overlapping_location(&profile2));
    }

    #[test]
    fn test_overlapping_one_prefix_of_other() {
        let profile1 = create_profile("bucket1", "us-east-1", None, Some("prefix"));
        let profile2 = create_profile("bucket1", "us-east-1", None, Some("prefix/subpath"));

        assert!(profile1.is_overlapping_location(&profile2));
        assert!(profile2.is_overlapping_location(&profile1)); // Test symmetry
    }

    #[test]
    fn test_overlapping_no_key_prefix() {
        let profile1 = create_profile("bucket1", "us-east-1", None, None);
        let profile2 = create_profile("bucket1", "us-east-1", None, Some("prefix"));

        assert!(profile1.is_overlapping_location(&profile2));
        assert!(profile2.is_overlapping_location(&profile1)); // Test symmetry
    }

    #[test]
    fn test_non_overlapping_unrelated_key_prefixes() {
        let profile1 = create_profile("bucket1", "us-east-1", None, Some("prefix1"));
        let profile2 = create_profile("bucket1", "us-east-1", None, Some("prefix2"));

        // These don't overlap as neither is a prefix of the other
        assert!(!profile1.is_overlapping_location(&profile2));
    }

    #[test]
    fn test_overlapping_both_no_key_prefix() {
        let profile1 = create_profile("bucket1", "us-east-1", None, None);
        let profile2 = create_profile("bucket1", "us-east-1", None, None);

        assert!(profile1.is_overlapping_location(&profile2));
    }

    #[test]
    fn test_complex_key_prefix_scenarios() {
        // Prefix with slash at the end should be handled the same
        let profile1 = create_profile("bucket1", "us-east-1", None, Some("prefix"));
        let profile2 = create_profile("bucket1", "us-east-1", None, Some("prefix-extra"));

        // Not overlapping since "prefix" is not a prefix of "prefix-extra"
        // (they share characters but one is not a prefix of the other)
        assert!(!profile1.is_overlapping_location(&profile2));

        // Actual prefix case
        let profile3 = create_profile("bucket1", "us-east-1", None, Some("prefix"));
        let profile4 = create_profile("bucket1", "us-east-1", None, Some("prefix/sub"));

        assert!(profile3.is_overlapping_location(&profile4));
    }
}
