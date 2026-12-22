//! STACKIT Object Storage.
//!
//! STACKIT serves S3 over `NetApp` `StorageGRID`, so every wire operation — signing,
//! downscoped policies, STS — is the S3 implementation's. This module is a
//! narrow public surface over it: it exposes only the knobs STACKIT customers
//! can actually act on, derives the rest, and translates `StorageGRID`'s errors
//! into advice a STACKIT customer can follow.
//!
//! The profile is persisted in its own shape so it round-trips as STACKIT, and
//! converts to an [`S3Profile`] on demand via [`StackitProfile::to_s3`].

use std::collections::BTreeMap;

use lakekeeper_io::{
    InvalidLocationError, Location,
    s3::{S3Location, S3Storage, validate_bucket_name},
};
use serde::{Deserialize, Serialize};
use url::Url;
use veil::Redact;

use super::{
    S3Connection, S3Credential, S3Flavor, S3Profile, S3StorageSettings,
    ShortTermCredentialsRequest, TableConfig,
    error::{
        CredentialsError, InvalidProfileError, StsRejection, TableConfigError, UpdateError,
        ValidationError,
    },
    s3::{S3AccessKeyCredential, S3UrlStyleDetectionMode},
    storage_layout::StorageLayout,
};
use crate::{
    WarehouseId,
    api::{
        CatalogConfig, iceberg::v1::tables::DataAccessMode,
        management::v1::warehouse::TabularDeleteProfile,
    },
    request_metadata::RequestMetadata,
    service::BasicTabularInfo,
};

const DEFAULT_STS_TOKEN_VALIDITY_SECONDS: u64 = 3600;

fn fn_true() -> bool {
    true
}

fn fn_sts_validity() -> u64 {
    DEFAULT_STS_TOKEN_VALIDITY_SECONDS
}

/// Storage profile for STACKIT Object Storage.
#[derive(
    Hash, Debug, Eq, Clone, PartialEq, Serialize, Deserialize, typed_builder::TypedBuilder,
)]
#[cfg_attr(feature = "open-api", derive(utoipa::ToSchema))]
#[serde(rename_all = "kebab-case")]
pub struct StackitProfile {
    #[serde(flatten)]
    pub connection: StackitConnection,
    // The URN names the group that Lakekeeper assumes with the credential to vend
    // credentials, so it is not a setting. A storage client built from the connection
    // does not use it.
    /// URN of the STACKIT credentials group to assume when vending credentials,
    /// e.g. `urn:sgws:identity::12345678901234567890:group/credentials-group-a1b2c3`.
    ///
    /// Copy it verbatim from the credentials group; it is not derivable.
    /// Required when `sts-enabled` is true, optional otherwise — but validated
    /// whenever it is present.
    #[serde(default)]
    #[builder(default, setter(strip_option))]
    pub credentials_group_urn: Option<String>,
    #[serde(flatten)]
    pub settings: StackitStorageSettings,
}

/// The STACKIT bucket of a warehouse and how Lakekeeper connects to it.
#[derive(
    Hash, Debug, Eq, Clone, PartialEq, Serialize, Deserialize, typed_builder::TypedBuilder,
)]
#[cfg_attr(feature = "open-api", derive(utoipa::ToSchema))]
#[serde(rename_all = "kebab-case")]
pub struct StackitConnection {
    /// Name of the STACKIT bucket.
    ///
    /// Must not contain `.`: STACKIT addresses buckets as a subdomain of the
    /// endpoint, and its wildcard certificate covers only a single label.
    pub bucket: String,
    /// Subpath within the bucket to use.
    #[serde(default)]
    #[builder(default, setter(strip_option))]
    pub key_prefix: Option<String>,
    /// STACKIT region, e.g. `eu01`.
    pub region: String,
    /// STACKIT storage service that holds the bucket. Defaults to
    /// `object-storage`. Ignored when `endpoint` is set.
    ///
    /// Each service is a distinct storage tenant, so the resolved endpoint is
    /// immutable once the warehouse exists. An update may switch between
    /// `storage-service` and `endpoint` if both resolve to the same endpoint.
    #[serde(default)]
    #[builder(default)]
    pub storage_service: StackitStorageService,
    /// Endpoint override. Normally omitted — the endpoint is derived from
    /// `region` and `storage-service`. Takes precedence over `storage-service`
    /// when set.
    ///
    /// Set this only for a STACKIT endpoint outside the public naming scheme,
    /// which STACKIT hands out per customer. Such an endpoint is a distinct
    /// storage tenant, not another route to the same bucket, so the resolved
    /// endpoint is immutable once the warehouse exists. An update may switch
    /// between `endpoint` and `storage-service` if both resolve to the same
    /// endpoint.
    #[serde(default)]
    #[builder(default, setter(strip_option))]
    pub endpoint: Option<Url>,
}

/// How Lakekeeper vends credentials and lays out the data of a STACKIT warehouse.
/// None of these settings changes which storage the warehouse uses.
#[derive(
    Hash, Debug, Eq, Clone, PartialEq, Serialize, Deserialize, typed_builder::TypedBuilder,
)]
#[cfg_attr(feature = "open-api", derive(utoipa::ToSchema))]
#[serde(rename_all = "kebab-case")]
pub struct StackitStorageSettings {
    /// Vend temporary downscoped credentials via STS.
    ///
    /// Requires `credentials-group-urn`, and a trust policy on that group
    /// allowing `sts:AssumeRole`. Disable it to fall back to remote signing on
    /// STACKIT storage without STS.
    /// A storage profile created or replaced without this field uses `true`.
    #[serde(default = "fn_true")]
    #[builder(default = true)]
    pub sts_enabled: bool,
    /// Validity of vended credentials in seconds.
    /// A storage profile created or replaced without this field uses 3600.
    #[serde(default = "fn_sts_validity")]
    #[builder(default = DEFAULT_STS_TOKEN_VALIDITY_SECONDS)]
    pub sts_token_validity_seconds: u64,
    /// Allow clients to have Lakekeeper sign their S3 requests. It is the only
    /// client path when `sts-enabled` is false.
    /// A storage profile created or replaced without this field uses `true`.
    #[serde(default = "fn_true")]
    #[builder(default = true)]
    pub remote_signing_enabled: bool,
    /// Push `s3.delete-enabled=false` to clients, discouraging Spark from
    /// deleting files directly and bypassing soft-deletion.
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

/// STACKIT storage service that holds a bucket.
///
/// - `object-storage`: STACKIT Object Storage, `object.storage.<region>.onstackit.cloud`.
/// - `data-platform`: STACKIT data platform storage,
///   `dataplatform.storage.<region>.onstackit.cloud`. Available in `eu01` only.
#[derive(Debug, Hash, Clone, Copy, Eq, PartialEq, Default, Serialize, Deserialize)]
#[cfg_attr(feature = "open-api", derive(utoipa::ToSchema))]
#[serde(rename_all = "kebab-case")]
pub enum StackitStorageService {
    /// STACKIT Object Storage, `object.storage.<region>.onstackit.cloud`.
    #[default]
    ObjectStorage,
    /// STACKIT data platform storage, `dataplatform.storage.<region>.onstackit.cloud`.
    /// Available in `eu01` only.
    DataPlatform,
}

impl StackitStorageService {
    fn as_str(self) -> &'static str {
        match self {
            Self::ObjectStorage => "object-storage",
            Self::DataPlatform => "data-platform",
        }
    }

    fn host_label(self) -> &'static str {
        match self {
            Self::ObjectStorage => "object",
            Self::DataPlatform => "dataplatform",
        }
    }

    fn is_offered_in(self, region: &str) -> bool {
        match self {
            Self::ObjectStorage => true,
            Self::DataPlatform => region == "eu01",
        }
    }
}

impl StackitConnection {
    /// Endpoint this connection talks to — the override if set, else derived from
    /// `region` and `storage_service`.
    ///
    /// The region is re-validated here rather than trusted from
    /// [`Self::normalize`]: it is interpolated into a hostname, so a value
    /// containing `@`, `#` or `/` could otherwise redirect the derived URL to
    /// another host entirely.
    ///
    /// # Errors
    /// Fails if the derived host is not a valid URL, which requires a `region`
    /// that survived [`Self::normalize`].
    pub fn endpoint(&self) -> Result<Url, ValidationError> {
        if let Some(endpoint) = &self.endpoint {
            return Ok(endpoint.clone());
        }
        validate_region(&self.region)?;
        derived_endpoint(self.storage_service, &self.region)
    }

    /// The equivalent [`S3Connection`], which builds Lakekeeper's storage client.
    ///
    /// STACKIT is `StorageGRID`, so: S3-compatible flavor, virtual-host
    /// addressing (its wildcard certificate covers exactly one label, which
    /// [`Self::normalize`] enforces by rejecting dotted bucket names), and no
    /// legacy MD5 — `DeleteObjects` accepts the default checksum.
    ///
    /// # Errors
    /// Fails if the endpoint cannot be derived.
    pub fn to_s3(&self) -> Result<S3Connection, ValidationError> {
        Ok(S3Connection {
            bucket: self.bucket.clone(),
            key_prefix: self.key_prefix.clone(),
            region: self.region.clone(),
            endpoint: Some(self.endpoint()?),

            // Pinned for STACKIT, as measured against StorageGRID 12.0.0.7;
            // see the module docs.
            flavor: S3Flavor::S3Compat,
            // Virtual-host addressing: STACKIT publishes wildcard DNS and a
            // `*.<endpoint>` certificate. `normalize` rejects dotted bucket
            // names, which that certificate cannot cover.
            path_style_access: Some(false),
            // `DeleteObjects` accepts the default checksum.
            legacy_md5_behavior: Some(false),
            // STS shares the S3 host.
            sts_endpoint: None,

            // AWS-only, and deliberately not exposed on the STACKIT profile.
            assume_role_arn: None,
            sts_session_tags: BTreeMap::new(),
            aws_kms_key_arn: None,
        })
    }

    /// Validate the STACKIT connection and canonicalize it.
    ///
    /// # Errors
    /// - `bucket` is not a valid S3 bucket name, or contains a `.`
    /// - `region` is empty
    /// - `storage_service` is not offered in `region` and no `endpoint` is set
    /// - the equivalent [`S3Connection`] is invalid, see [`Self::to_s3`]
    pub(super) fn normalize(
        &mut self,
        credential: Option<&StackitCredential>,
    ) -> Result<(), ValidationError> {
        self.normalize_fields()?;

        // Cross-check against the S3 implementation that actually talks to
        // STACKIT, so a shape it would reject cannot pass validation here.
        let s3_credential = credential.map(|c| S3Credential::from(c.clone()));
        self.to_s3()?.normalize(s3_credential.as_ref())?;
        Ok(())
    }

    /// The STACKIT rules for bucket, region, storage service and key prefix.
    fn normalize_fields(&mut self) -> Result<(), ValidationError> {
        validate_bucket_name(&self.bucket).map_err(|e| InvalidProfileError {
            source: None,
            reason: e.to_string(),
            entity: "bucket".to_string(),
        })?;
        if self.bucket.contains('.') {
            return Err(InvalidProfileError {
                source: None,
                reason: format!(
                    "STACKIT bucket names must not contain `.`: buckets are addressed as a \
                     subdomain of the endpoint, and STACKIT's wildcard certificate matches \
                     only a single label. Got `{}`.",
                    self.bucket
                ),
                entity: "bucket".to_string(),
            }
            .into());
        }

        self.region = self.region.trim().to_string();
        validate_region(&self.region)?;
        self.validate_storage_service()?;

        if let Some(key_prefix) = self.key_prefix.as_mut() {
            *key_prefix = key_prefix.trim().trim_matches('/').to_string();
        }
        if self.key_prefix.as_ref().is_some_and(String::is_empty) {
            self.key_prefix = None;
        }
        Ok(())
    }

    /// Check the storage service is offered in the region. Skipped when
    /// `endpoint` is set, since the service then plays no part.
    fn validate_storage_service(&self) -> Result<(), ValidationError> {
        if self.endpoint.is_some() || self.storage_service.is_offered_in(&self.region) {
            return Ok(());
        }
        Err(InvalidProfileError {
            source: None,
            reason: format!(
                "STACKIT `storage-service` `{}` is not offered in region `{}`.",
                self.storage_service.as_str(),
                self.region
            ),
            entity: "storage-service".to_string(),
        }
        .into())
    }

    /// Check that `other` is a permitted evolution of this connection.
    ///
    /// # Errors
    /// Fails if a field is changed that would move the warehouse's data.
    pub fn update_with(self, other: Self) -> Result<Self, UpdateError> {
        if self.bucket != other.bucket {
            return Err(UpdateError::ImmutableField("bucket".to_string()));
        }
        if self.key_prefix != other.key_prefix {
            return Err(UpdateError::ImmutableField("key_prefix".to_string()));
        }
        if self.region != other.region {
            return Err(UpdateError::ImmutableField("region".to_string()));
        }
        // A different STACKIT endpoint is a different storage tenant, so moving
        // it would silently repoint the warehouse at other data. Unlike plain
        // S3, where an endpoint change is usually just another route. Compared
        // resolved, so re-expressing the same endpoint as a `storage_service`
        // is not a move.
        let same_endpoint = matches!(
            (self.endpoint(), other.endpoint()),
            (Ok(this), Ok(that)) if this == that
        );
        if !same_endpoint {
            let field = if self.storage_service == other.storage_service {
                "endpoint"
            } else {
                "storage_service"
            };
            return Err(UpdateError::ImmutableField(field.to_string()));
        }
        Ok(other)
    }

    /// Whether this connection's data location overlaps `other`'s.
    #[must_use]
    pub fn is_overlapping_location(&self, other: &Self) -> bool {
        match (self.to_s3(), other.to_s3()) {
            (Ok(this), Ok(that)) => this.is_overlapping_location(&that),
            // An un-normalized connection cannot be proven disjoint, so treat it
            // as overlapping rather than waving it through.
            _ => true,
        }
    }

    /// Root location of this warehouse's data.
    ///
    /// # Errors
    /// Fails for un-normalized connections.
    pub fn base_location(&self) -> Result<S3Location, InvalidLocationError> {
        self.to_s3()
            .map_err(|e| {
                InvalidLocationError::new(
                    self.bucket.clone(),
                    format!("Invalid STACKIT profile: {e}"),
                )
            })?
            .base_location()
    }

    /// Storage client for Lakekeeper's own IO.
    ///
    /// # Errors
    /// Fails if the client cannot be built.
    pub async fn lakekeeper_io(
        &self,
        credential: Option<&StackitCredential>,
    ) -> Result<S3Storage, CredentialsError> {
        let s3_credential = credential.map(|c| S3Credential::from(c.clone()));
        self.to_s3()
            .map_err(|e| CredentialsError::Misconfiguration(e.to_string()))?
            .lakekeeper_io(s3_credential.as_ref())
            .await
    }
}

impl StackitProfile {
    /// The equivalent [`S3Profile`], which owns all wire behaviour.
    ///
    /// The connection maps as in [`StackitConnection::to_s3`]. The credentials-group
    /// URN travels in `sts_role_arn`: `StorageGRID`'s `AssumeRole` takes it in the
    /// `RoleArn` field even though it names a group rather than a role.
    ///
    /// # Errors
    /// Fails if the endpoint cannot be derived.
    pub fn to_s3(&self) -> Result<S3Profile, ValidationError> {
        Ok(S3Profile {
            connection: self.connection.to_s3()?,
            // StorageGRID takes the credentials-group URN in `RoleArn`.
            sts_role_arn: self.credentials_group_urn.clone(),
            remote_signing_url_style: S3UrlStyleDetectionMode::VirtualHost,
            settings: S3StorageSettings {
                sts_enabled: self.settings.sts_enabled,
                sts_token_validity_seconds: self.settings.sts_token_validity_seconds,
                remote_signing_enabled: self.settings.remote_signing_enabled,
                push_s3_delete_disabled: self.settings.push_s3_delete_disabled,
                storage_layout: self.settings.storage_layout.clone(),
                allow_object_tagging: None,
                // AWS-only, and deliberately not exposed on the STACKIT profile.
                sts_session_policy_principal: None,
                // `s3a://` / `s3n://` are for migrating Hadoop tables; not a
                // STACKIT concern.
                allow_alternative_protocols: None,
            },
        })
    }

    /// Validate the STACKIT profile and canonicalize it. The connection's own rules run
    /// first; the equivalent [`S3Profile`] then checks the connection and the profile once.
    ///
    /// # Errors
    /// - `bucket` is not a valid S3 bucket name, or contains a `.`
    /// - `region` is empty
    /// - `storage_service` is not offered in `region` and no `endpoint` is set
    /// - `sts_enabled` without a `credentials_group_urn`
    /// - `credentials_group_urn` is present but is not a STACKIT
    ///   credentials-group URN, whether or not `sts_enabled` is set
    /// - both `sts_enabled` and `remote_signing_enabled` are false, leaving
    ///   clients no way to reach the data
    pub(crate) fn normalize(
        &mut self,
        credential: Option<&StackitCredential>,
    ) -> Result<(), ValidationError> {
        self.connection.normalize_fields()?;

        // Treat blank as absent, so `"credentials-group-urn": ""` is a missing
        // value rather than a stored empty string.
        if let Some(urn) = self.credentials_group_urn.as_mut() {
            *urn = urn.trim().to_string();
        }
        if self
            .credentials_group_urn
            .as_ref()
            .is_some_and(String::is_empty)
        {
            self.credentials_group_urn = None;
        }

        match self.credentials_group_urn.as_ref() {
            // Validated whenever supplied, not only when STS is on: otherwise a
            // typo persists silently and only surfaces when someone enables STS
            // later, far from the change that introduced it.
            Some(urn) => validate_credentials_group_urn(urn)?,
            None if self.settings.sts_enabled => {
                return Err(InvalidProfileError {
                    source: None,
                    reason: "`credentials-group-urn` is required when `sts-enabled` is true. \
                             Copy it from the STACKIT credentials group, or set \
                             `sts-enabled` to false to use remote signing instead."
                        .to_string(),
                    entity: "credentials-group-urn".to_string(),
                }
                .into());
            }
            None => {}
        }

        if !self.settings.sts_enabled && !self.settings.remote_signing_enabled {
            return Err(InvalidProfileError {
                source: None,
                reason: "`sts-enabled` and `remote-signing-enabled` are both false, so clients \
                         would have no way to read or write data. Enable at least one."
                    .to_string(),
                entity: "remote-signing-enabled".to_string(),
            }
            .into());
        }

        // Cross-check against the S3 implementation that actually talks to
        // STACKIT, so a shape it would reject cannot pass validation here.
        let s3_credential = credential.map(|c| S3Credential::from(c.clone()));
        self.to_s3()?.normalize(s3_credential.as_ref())?;
        Ok(())
    }

    /// Check that `other` is a permitted evolution of this profile. The connection must
    /// allow the update, see [`StackitConnection::update_with`].
    ///
    /// # Errors
    /// Fails if a field is changed that would move the warehouse's data.
    pub fn update_with(self, mut other: Self) -> Result<Self, UpdateError> {
        other.connection = self.connection.update_with(other.connection)?;
        // An update that omits the layout keeps the current one; resetting it
        // would change where new tables are written. Matches `S3Profile`.
        if other.settings.storage_layout.is_none() {
            other.settings.storage_layout = self.settings.storage_layout;
        }
        Ok(other)
    }

    /// Whether this profile's data location overlaps `other`'s.
    #[must_use]
    pub fn is_overlapping_location(&self, other: &Self) -> bool {
        self.connection.is_overlapping_location(&other.connection)
    }

    /// Root location of this warehouse's data.
    ///
    /// # Errors
    /// Fails for un-normalized profiles.
    pub fn base_location(&self) -> Result<Location, InvalidLocationError> {
        self.connection
            .base_location()
            .map(S3Location::into_location)
    }

    /// Catalog-level config handed to clients.
    ///
    /// # Errors
    /// Fails for un-normalized profiles.
    pub fn generate_catalog_config(
        &self,
        warehouse_id: WarehouseId,
        request_metadata: &RequestMetadata,
        delete_profile: TabularDeleteProfile,
    ) -> Result<CatalogConfig, ValidationError> {
        Ok(self
            .to_s3()?
            .generate_catalog_config(warehouse_id, request_metadata, delete_profile))
    }

    /// Storage client for Lakekeeper's own IO.
    ///
    /// # Errors
    /// Fails if the client cannot be built.
    pub async fn lakekeeper_io(
        &self,
        credential: Option<&StackitCredential>,
    ) -> Result<S3Storage, CredentialsError> {
        self.connection.lakekeeper_io(credential).await
    }

    /// Per-table config handed to clients, including vended credentials.
    ///
    /// # Errors
    /// Fails if credentials cannot be vended. `StorageGRID`'s own errors are
    /// translated into STACKIT-specific advice by `explain_sts_failure`.
    pub(in crate::service::storage) async fn generate_table_config(
        &self,
        data_access: DataAccessMode,
        credential: Option<&StackitCredential>,
        stc_request: ShortTermCredentialsRequest,
        tabular_info: &impl BasicTabularInfo,
        request_metadata: &RequestMetadata,
    ) -> Result<TableConfig, TableConfigError> {
        let s3_credential = credential.map(|c| S3Credential::from(c.clone()));
        self.to_s3()
            .map_err(|e| TableConfigError::Misconfiguration(e.to_string()))?
            .generate_table_config(
                data_access,
                s3_credential.as_ref(),
                stc_request,
                tabular_info,
                request_metadata,
            )
            .await
            .map_err(|e| self.explain_sts_failure(e))
    }

    /// Rewrite a `StorageGRID` STS failure into advice a STACKIT customer can act on.
    ///
    /// The raw errors name `StorageGRID` concepts a STACKIT customer never sees,
    /// and the trust-policy prerequisite is invisible in them. What STS answered
    /// moves to the error's details.
    fn explain_sts_failure(&self, error: TableConfigError) -> TableConfigError {
        let TableConfigError::Credentials(CredentialsError::StsRejected { rejection, .. }) = &error
        else {
            return error;
        };
        let Some((error_type, message)) = self.sts_advice(rejection) else {
            return error;
        };
        let details = rejection.details();
        TableConfigError::ExplainedMisconfiguration {
            message,
            error_type,
            details,
            source: Some(Box::new(error)),
        }
    }

    /// The error type and advice for an STS answer STACKIT is known to give.
    fn sts_advice(&self, rejection: &StsRejection) -> Option<(&'static str, String)> {
        let urn = self.credentials_group_urn.as_deref().unwrap_or("<unset>");
        let message = rejection.message().unwrap_or_default();
        let code = rejection.code();
        // Every branch keeps the one fact needed to act: engines show only the
        // message, not the details.
        if rejection.http_status() == Some(405) || code == Some("MethodNotAllowed") {
            let storage = self.connection.endpoint().map_or_else(
                |_| format!("in region `{}`", self.connection.region),
                |e| format!("at `{e}`"),
            );
            // A bucket on the data platform storage, reached through the object
            // storage endpoint, fails the same way.
            let data_platform_hint = self.connection.endpoint.is_none()
                && self.connection.storage_service != StackitStorageService::DataPlatform
                && StackitStorageService::DataPlatform.is_offered_in(&self.connection.region);
            let fix = if data_platform_hint {
                "If the bucket is on the STACKIT data platform storage, create the warehouse with \
                 `storage-service` set to `data-platform`: an existing warehouse cannot change its \
                 storage service. Otherwise set `sts-enabled` to false to use remote signing."
            } else {
                "Set `sts-enabled` to false to use remote signing."
            };
            Some((
                "StackitStsUnavailable",
                format!("The STACKIT storage {storage} does not offer STS. {fix}"),
            ))
        } else if message.contains("cannot be found") {
            Some((
                "StackitCredentialsGroupNotFound",
                format!(
                    "STACKIT could not find the credentials group `{urn}`. Check \
                     `credentials-group-urn`: it uses the group's ID \
                     (`credentials-group-<id>`), not its display name, and the account of \
                     the project that holds the bucket."
                ),
            ))
        } else if message.contains("Failed to parse RoleArn") {
            Some((
                "StackitCredentialsGroupUrnInvalid",
                format!(
                    "`credentials-group-urn` `{urn}` is not a STACKIT credentials-group URN. \
                     It must look like `urn:sgws:identity::<account>:group/credentials-group-<id>`."
                ),
            ))
        } else if code == Some("AccessDenied")
            && message.contains("not authorized to perform: sts:AssumeRole")
        {
            let principal = assuming_principal(message)
                .map_or_else(|| urn.replace(":group/", ":user/"), ToString::to_string);
            Some((
                "StackitTrustPolicyMissing",
                format!(
                    "STACKIT refused to let `{principal}` assume the credentials group \
                     `{urn}`. Add this trust policy to the credentials group: {}",
                    trust_policy(&principal)
                ),
            ))
        } else {
            None
        }
    }
}

/// The principal STACKIT names in `User: <principal> is not authorized ...`.
fn assuming_principal(message: &str) -> Option<&str> {
    message
        .strip_prefix("User: ")?
        .split_once(" is not authorized")
        .map(|(principal, _)| principal)
}

/// A trust policy allowing `principal` to assume a STACKIT credentials group.
///
/// A group's own access keys act as the group's URN with `:group/` replaced
/// by `:user/`.
fn trust_policy(principal: &str) -> String {
    format!(
        r#"{{"Statement":[{{"Action":"sts:AssumeRole","Effect":"Allow","Principal":{{"AWS":"{principal}"}}}}]}}"#
    )
}

/// Validate a STACKIT region.
///
/// The region is interpolated into the derived hostname, so the character set
/// is restricted to what cannot alter the URL's authority. Lowercase
/// alphanumerics and `-` cover every STACKIT region (`eu01`) and leave room for
/// AWS-style names without admitting `@`, `#`, `/`, `:` or `.`.
fn validate_region(region: &str) -> Result<(), ValidationError> {
    let valid = !region.is_empty()
        && region
            .chars()
            .all(|c| c.is_ascii_lowercase() || c.is_ascii_digit() || c == '-');
    if valid {
        return Ok(());
    }
    Err(InvalidProfileError {
        source: None,
        reason: format!(
            "STACKIT `region` must be non-empty and contain only lowercase letters, digits \
             and `-`, e.g. `eu01`. Got `{region}`."
        ),
        entity: "region".to_string(),
    }
    .into())
}

/// Public endpoint of `service` in `region`. Expects a validated `region`.
fn derived_endpoint(service: StackitStorageService, region: &str) -> Result<Url, ValidationError> {
    let host = format!(
        "https://{}.storage.{region}.onstackit.cloud",
        service.host_label()
    );
    Url::parse(&host).map_err(|e| {
        InvalidProfileError {
            source: Some(Box::new(e)),
            reason: format!("Could not derive a STACKIT endpoint from region `{region}`"),
            entity: "region".to_string(),
        }
        .into()
    })
}

/// Validate a STACKIT credentials-group URN.
///
/// Shape: `urn:sgws:identity::<account>:group/<name>`. Checked up-front because
/// the alternative is a `StorageGRID` parse error at first table load.
fn validate_credentials_group_urn(urn: &str) -> Result<(), ValidationError> {
    let invalid = |reason: String| -> ValidationError {
        InvalidProfileError {
            source: None,
            reason,
            entity: "credentials-group-urn".to_string(),
        }
        .into()
    };

    if urn.starts_with("arn:") {
        return Err(invalid(format!(
            "`{urn}` is an AWS ARN. STACKIT expects a credentials-group URN of the form \
             `urn:sgws:identity::<account>:group/credentials-group-<id>`."
        )));
    }

    // urn : sgws : identity : <empty> : <account> : group/<name>
    let parts: Vec<&str> = urn.splitn(6, ':').collect();
    let shape_ok = parts.len() == 6
        && parts[0] == "urn"
        && parts[1] == "sgws"
        && parts[2] == "identity"
        && parts[3].is_empty()
        && !parts[4].is_empty()
        && parts[4].chars().all(|c| c.is_ascii_digit())
        && parts[5].starts_with("group/")
        && parts[5].len() > "group/".len();

    if !shape_ok {
        return Err(invalid(format!(
            "`{urn}` is not a STACKIT credentials-group URN. Expected \
             `urn:sgws:identity::<account>:group/<group-id>`, copied verbatim from the \
             credentials group."
        )));
    }
    Ok(())
}

/// Credentials for STACKIT Object Storage.
///
/// Its own enum rather than a reuse of `S3Credential`, so STACKIT can gain
/// authentication methods without inheriting AWS-only ones.
#[derive(Debug, Hash, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[cfg_attr(feature = "open-api", derive(utoipa::ToSchema))]
#[serde(tag = "credential-type", rename_all = "kebab-case")]
pub enum StackitCredential {
    /// Access key and secret, created inside a STACKIT credentials group.
    // Unique across all `StorageCredential` variants (see the note there).
    // `access-key` is still accepted from 0.14 clients and stored secrets.
    #[serde(rename = "stackit-access-key", alias = "access-key")]
    #[cfg_attr(feature = "open-api", schema(title = "StackitCredentialAccessKey"))]
    AccessKey(StackitAccessKeyCredential),
}

#[derive(Redact, Hash, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[cfg_attr(feature = "open-api", derive(utoipa::ToSchema))]
#[cfg_attr(feature = "open-api", schema(title = "StackitCredentialAccessKey"))]
#[serde(rename_all = "kebab-case")]
pub struct StackitAccessKeyCredential {
    /// Access key ID of a key created in the STACKIT credentials group.
    #[serde(alias = "aws-access-key-id")]
    pub access_key_id: String,
    /// Secret shown once when the access key was created.
    #[redact(partial)]
    #[serde(alias = "aws-secret-access-key")]
    pub secret_access_key: String,
}

impl From<StackitCredential> for S3Credential {
    fn from(value: StackitCredential) -> Self {
        match value {
            StackitCredential::AccessKey(c) => S3Credential::AccessKey(S3AccessKeyCredential {
                access_key_id: c.access_key_id,
                secret_access_key: c.secret_access_key,
                external_id: None,
            }),
        }
    }
}

#[allow(clippy::unwrap_used)]
#[cfg(test)]
pub(super) mod tests {
    use super::*;

    /// Live tests against STACKIT. Skipped unless `LAKEKEEPER_TEST__STACKIT_*`
    /// is set; `unwrap` on the variables so a half-configured environment fails
    /// loudly instead of passing without testing anything.
    pub(crate) mod stackit_integration_tests {
        use super::{
            super::super::{
                StorageCredential,
                validation::{ValidationCheckName, ValidationCheckStatus},
            },
            *,
        };
        use crate::{
            request_metadata::RequestMetadata,
            service::storage::{StorageProfile, s3::test::test_block_on},
        };

        pub(crate) fn storage_profile(key_prefix: &str) -> (StackitProfile, StackitCredential) {
            let mut profile = StackitProfile::builder()
                .connection(
                    StackitConnection::builder()
                        .bucket(std::env::var("LAKEKEEPER_TEST__STACKIT_BUCKET").unwrap())
                        .region(std::env::var("LAKEKEEPER_TEST__STACKIT_REGION").unwrap())
                        .key_prefix(key_prefix.to_string())
                        .build(),
                )
                .credentials_group_urn(
                    std::env::var("LAKEKEEPER_TEST__STACKIT_CREDENTIALS_GROUP_URN").unwrap(),
                )
                .settings(StackitStorageSettings::builder().build())
                .build();
            // Optional: the endpoint is normally derived. Set while STACKIT's
            // regular object storage predates the STS endpoint.
            if let Ok(endpoint) = std::env::var("LAKEKEEPER_TEST__STACKIT_ENDPOINT") {
                profile.connection.endpoint = Some(endpoint.parse().unwrap());
            }
            let credential = StackitCredential::AccessKey(StackitAccessKeyCredential {
                access_key_id: std::env::var("LAKEKEEPER_TEST__STACKIT_ACCESS_KEY_ID").unwrap(),
                secret_access_key: std::env::var("LAKEKEEPER_TEST__STACKIT_SECRET_ACCESS_KEY")
                    .unwrap(),
            });
            (profile, credential)
        }

        /// Every storage check must actually *pass*, not merely not-fail.
        ///
        /// Asserted against the report rather than `validate_access`, which
        /// collapses skipped into success — so a configuration that silently
        /// skipped credential vending would otherwise look green here.
        #[test]
        fn test_can_validate() {
            // Shared runtime: the S3 client behind this profile is a static.
            test_block_on(
                async {
                    let (profile, credential) =
                        storage_profile(&format!("validate-{}", uuid::Uuid::now_v7()));
                    let credential: StorageCredential = StorageCredential::Stackit(credential);
                    let mut profile: StorageProfile = StorageProfile::Stackit(profile);

                    profile.normalize(Some(&credential)).unwrap();
                    let report = Box::pin(profile.validate_access_report(
                        Some(&credential),
                        None,
                        &RequestMetadata::new_unauthenticated(),
                    ))
                    .await;
                    assert!(report.valid, "{:?}", report.checks);

                    for name in [
                        ValidationCheckName::StorageClientInitialized,
                        ValidationCheckName::LakekeeperReadWrite,
                        ValidationCheckName::VendedCredentialsIssued,
                        ValidationCheckName::VendedCredentialsReadWrite,
                        ValidationCheckName::VendedCredentialsScopeEnforced,
                        ValidationCheckName::Cleanup,
                    ] {
                        let check = report
                            .checks
                            .iter()
                            .find(|c| c.name == name)
                            .unwrap_or_else(|| panic!("report is missing {name}"));
                        assert_eq!(
                            check.status,
                            ValidationCheckStatus::Passed,
                            "{name} did not pass: {check:?}"
                        );
                    }
                    // Whether the test bucket has a policy is outside this test.
                    let bucket_access = report
                        .checks
                        .iter()
                        .find(|c| c.name == ValidationCheckName::BucketAccessRestricted)
                        .expect("report has the bucket-access check");
                    assert_ne!(
                        bucket_access.status,
                        ValidationCheckStatus::Failed,
                        "{bucket_access:?}"
                    );
                },
                true,
            );
        }

        /// Vending must be refused when no credentials group is configured,
        /// rather than falling back to the un-downscoped parent credentials.
        #[test]
        fn test_vending_without_a_credentials_group_is_refused() {
            test_block_on(
                async {
                    let (mut profile, credential) =
                        storage_profile(&format!("nogroup-{}", uuid::Uuid::now_v7()));
                    profile.credentials_group_urn = None;
                    let credential: StorageCredential = StorageCredential::Stackit(credential);
                    let mut profile: StorageProfile = StorageProfile::Stackit(profile);

                    let err = profile
                        .normalize(Some(&credential))
                        .unwrap_err()
                        .to_string();
                    assert!(err.contains("credentials-group-urn"), "{err}");
                },
                true,
            );
        }
    }

    fn profile() -> StackitProfile {
        StackitProfile::builder()
            .connection(
                StackitConnection::builder()
                    .bucket("my-warehouse".to_string())
                    .region("eu01".to_string())
                    .build(),
            )
            .credentials_group_urn(
                "urn:sgws:identity::12345678901234567890:group/credentials-group-a1b2c3"
                    .to_string(),
            )
            .settings(StackitStorageSettings::builder().build())
            .build()
    }

    #[test]
    fn endpoint_is_derived_from_the_region() {
        assert_eq!(
            profile().connection.endpoint().unwrap().as_str(),
            "https://object.storage.eu01.onstackit.cloud/"
        );
    }

    #[test]
    fn explicit_endpoint_wins_over_derivation() {
        let mut p = profile();
        p.connection.endpoint = Some(Url::parse("https://private.example.com").unwrap());
        assert_eq!(
            p.connection.endpoint().unwrap().as_str(),
            "https://private.example.com/"
        );
    }

    #[test]
    fn sts_is_enabled_by_default() {
        assert!(profile().settings.sts_enabled);
    }

    #[test]
    fn the_urn_travels_as_the_sts_role_arn() {
        let s3 = profile().to_s3().unwrap();
        assert_eq!(
            s3.sts_role_arn.as_deref(),
            Some("urn:sgws:identity::12345678901234567890:group/credentials-group-a1b2c3")
        );
        assert_eq!(s3.connection.flavor, S3Flavor::S3Compat);
        assert_eq!(s3.connection.legacy_md5_behavior, Some(false));
    }

    #[test]
    fn dotted_bucket_names_are_rejected_because_virtual_host_tls_would_fail() {
        let mut p = profile();
        p.connection.bucket = "my.warehouse".to_string();
        let err = p.normalize(None).unwrap_err().to_string();
        assert!(err.contains("must not contain"), "{err}");
    }

    #[test]
    fn sts_without_a_group_urn_is_rejected() {
        let mut p = profile();
        p.credentials_group_urn = None;
        let err = p.normalize(None).unwrap_err().to_string();
        assert!(err.contains("credentials-group-urn"), "{err}");
    }

    #[test]
    fn disabling_sts_makes_the_group_urn_optional() {
        let mut p = profile();
        p.credentials_group_urn = None;
        p.settings.sts_enabled = false;
        p.normalize(None).unwrap();
    }

    #[test]
    fn a_blank_group_urn_counts_as_absent() {
        let mut p = profile();
        p.credentials_group_urn = Some("   ".to_string());
        // With STS on, blank is reported as missing rather than as malformed.
        let err = p.clone().normalize(None).unwrap_err().to_string();
        assert!(err.contains("is required when"), "{err}");

        // With STS off it is simply cleared, not stored as an empty string.
        p.settings.sts_enabled = false;
        p.normalize(None).unwrap();
        assert_eq!(p.credentials_group_urn, None);
    }

    #[test]
    fn a_supplied_urn_is_validated_even_when_sts_is_disabled() {
        let mut p = profile();
        p.settings.sts_enabled = false;
        p.credentials_group_urn = Some("credentials-group-d4e5f6".to_string());
        let err = p.normalize(None).unwrap_err().to_string();
        assert!(err.contains("not a STACKIT credentials-group URN"), "{err}");
    }

    #[test]
    fn a_group_urn_is_trimmed() {
        let mut p = profile();
        p.credentials_group_urn = Some(
            "  urn:sgws:identity::12345678901234567890:group/credentials-group-d4e5f6  "
                .to_string(),
        );
        p.normalize(None).unwrap();
        assert_eq!(
            p.credentials_group_urn.as_deref(),
            Some("urn:sgws:identity::12345678901234567890:group/credentials-group-d4e5f6")
        );
    }

    #[test]
    fn a_region_cannot_inject_a_different_host_into_the_derived_endpoint() {
        // The region is interpolated into the hostname, so `@` (userinfo) and
        // `#` (fragment) would otherwise move the authority off onstackit.cloud.
        for region in [
            "eu01@evil.example",
            "eu01#.onstackit.cloud",
            "eu01/x",
            "eu01.evil",
            "EU01",
            "",
        ] {
            let mut p = profile();
            p.connection.region = region.to_string();
            assert!(
                p.clone().normalize(None).is_err(),
                "expected region `{region}` to be rejected"
            );
            assert!(
                p.connection.endpoint().is_err(),
                "endpoint() accepted region `{region}`"
            );
        }
        // Hyphens stay valid, so an AWS-style region is not rejected.
        let mut p = profile();
        p.connection.region = "eu-central-1".to_string();
        p.normalize(None).unwrap();
    }

    #[test]
    fn an_update_that_omits_the_layout_keeps_the_current_one() {
        let mut before = profile();
        before.settings.storage_layout = Some(StorageLayout::default());
        let mut after = before.clone();
        after.settings.storage_layout = None;

        let merged = before.clone().update_with(after).unwrap();
        assert_eq!(
            merged.settings.storage_layout, before.settings.storage_layout,
            "omitting storage-layout must not reset it"
        );
    }

    #[test]
    fn disabling_both_client_paths_is_rejected() {
        let mut p = profile();
        p.settings.sts_enabled = false;
        p.settings.remote_signing_enabled = false;
        let err = p.normalize(None).unwrap_err().to_string();
        assert!(err.contains("no way to read or write"), "{err}");
    }

    #[test]
    fn an_aws_arn_is_rejected_with_the_expected_shape() {
        let err = validate_credentials_group_urn("arn:aws:iam::123456789012:role/x")
            .unwrap_err()
            .to_string();
        assert!(err.contains("AWS ARN"), "{err}");
        assert!(err.contains("urn:sgws:identity"), "{err}");
    }

    #[test]
    fn malformed_urns_are_rejected() {
        for urn in [
            "urn:sgws:identity::12345678901234567890:role/x",
            "urn:sgws:iam::12345678901234567890:group/x",
            "urn:sgws:identity::notdigits:group/x",
            "urn:sgws:identity::12345678901234567890:group/",
            "credentials-group-a1b2c3",
        ] {
            assert!(
                validate_credentials_group_urn(urn).is_err(),
                "expected `{urn}` to be rejected"
            );
        }
    }

    const GROUP: &str = "urn:sgws:identity::12345678901234567890:group/credentials-group-a1b2c3";

    /// The table-config error STS produces for `rejection`.
    fn sts_failure(status: u16, code: Option<&str>, message: Option<&str>) -> TableConfigError {
        TableConfigError::Credentials(CredentialsError::StsRejected {
            rejection: StsRejection::new(
                Some(status),
                code.map(ToString::to_string),
                message.map(ToString::to_string),
                Some("1234567890123456".to_string()),
            ),
            source: Box::new(std::io::Error::other("sdk error")),
        })
    }

    fn explained(error: TableConfigError) -> iceberg_ext::catalog::rest::ErrorModel {
        let explained = profile().explain_sts_failure(error);
        assert!(
            matches!(
                explained,
                TableConfigError::ExplainedMisconfiguration { .. }
            ),
            "{explained:?}"
        );
        explained.into()
    }

    #[test]
    fn a_missing_trust_policy_names_the_principal_that_was_refused() {
        // The access key belongs to another group than the one assumed.
        let model = explained(sts_failure(
            403,
            Some("AccessDenied"),
            Some(
                "User: urn:sgws:identity::12345678901234567890:user/credentials-group-d4e5f6 is \
                 not authorized to perform: sts:AssumeRole on resource: \
                 urn:sgws:identity::12345678901234567890:group/credentials-group-a1b2c3.",
            ),
        ));
        assert_eq!(model.r#type, "StackitTrustPolicyMissing");
        assert_eq!(model.code, 400);
        assert!(
            model.message.contains(
                r#""AWS":"urn:sgws:identity::12345678901234567890:user/credentials-group-d4e5f6""#
            ),
            "{}",
            model.message
        );
        assert!(model.message.contains(GROUP), "{}", model.message);
        assert_eq!(
            model.stack,
            vec![
                "STS answered AccessDenied (HTTP 403): User: \
                 urn:sgws:identity::12345678901234567890:user/credentials-group-d4e5f6 is not \
                 authorized to perform: sts:AssumeRole on resource: \
                 urn:sgws:identity::12345678901234567890:group/credentials-group-a1b2c3."
                    .to_string(),
                "STS request ID: 1234567890123456".to_string(),
            ]
        );
    }

    #[test]
    fn a_trust_policy_hint_falls_back_to_the_user_form_of_the_group() {
        let model = explained(sts_failure(
            403,
            Some("AccessDenied"),
            Some(&format!(
                "Principal is not authorized to perform: sts:AssumeRole on resource: {GROUP}."
            )),
        ));
        assert!(
            model.message.contains(
                r#""AWS":"urn:sgws:identity::12345678901234567890:user/credentials-group-a1b2c3""#
            ),
            "{}",
            model.message
        );
    }

    #[test]
    fn other_access_denied_answers_are_passed_through() {
        for message in [None, Some("Access Denied")] {
            let error =
                profile().explain_sts_failure(sts_failure(403, Some("AccessDenied"), message));
            assert!(
                matches!(
                    error,
                    TableConfigError::Credentials(CredentialsError::StsRejected { .. })
                ),
                "{message:?}: {error:?}"
            );
        }
    }

    #[test]
    fn an_unknown_group_is_not_mistaken_for_a_missing_trust_policy() {
        // STACKIT answers `AccessDenied` for an unknown group too.
        let model = explained(sts_failure(
            403,
            Some("AccessDenied"),
            Some(
                "Group: urn:sgws:identity::12345678901234567890:group/credentials-group-a1b2c3 \
                 cannot be found.",
            ),
        ));
        assert_eq!(model.r#type, "StackitCredentialsGroupNotFound");
        assert!(
            model.message.contains("not its display name"),
            "{}",
            model.message
        );
    }

    #[test]
    fn a_malformed_urn_is_explained() {
        for message in [
            "Failed to parse RoleArn: Invalid resource type in IAM ARN (or identity URN): \
             urn:sgws:identity::12345678901234567890:role/lakekeeper",
            "Failed to parse RoleArn: Invalid ARN/URN format: not-a-urn",
        ] {
            let model = explained(sts_failure(400, Some("ValidationError"), Some(message)));
            assert_eq!(model.r#type, "StackitCredentialsGroupUrnInvalid");
        }
    }

    #[test]
    fn storage_without_sts_points_to_the_data_platform_storage() {
        let model = explained(sts_failure(405, None, None));
        assert!(
            model
                .message
                .contains("`https://object.storage.eu01.onstackit.cloud/`"),
            "{}",
            model.message
        );
        assert!(
            model
                .message
                .contains("create the warehouse with `storage-service` set to `data-platform`"),
            "{}",
            model.message
        );

        let mut data_platform = profile();
        data_platform.connection.storage_service = StackitStorageService::DataPlatform;
        let error = data_platform.explain_sts_failure(sts_failure(405, None, None));
        let model = iceberg_ext::catalog::rest::ErrorModel::from(error);
        assert!(
            !model.message.contains("`storage-service`"),
            "{}",
            model.message
        );
        assert!(
            model.message.contains("`sts-enabled` to false"),
            "{}",
            model.message
        );
    }

    #[test]
    fn storage_without_sts_is_explained_without_naming_internals() {
        // The endpoint answers with an S3 error document STS cannot parse.
        let model = explained(sts_failure(405, None, None));
        assert_eq!(model.r#type, "StackitStsUnavailable");
        assert!(
            model.message.contains("`sts-enabled` to false"),
            "{}",
            model.message
        );
        assert!(!model.message.contains("StorageGRID"), "{}", model.message);
    }

    #[test]
    fn an_unknown_sts_answer_is_passed_through() {
        let error = profile().explain_sts_failure(sts_failure(500, Some("InternalError"), None));
        assert!(
            matches!(
                error,
                TableConfigError::Credentials(CredentialsError::StsRejected { .. })
            ),
            "{error:?}"
        );
    }

    #[test]
    fn validation_and_table_loads_report_the_same_explained_error() {
        let failure = || {
            profile().explain_sts_failure(sts_failure(403, Some("AccessDenied"), Some(&format!(
                "User: urn:sgws:identity::12345678901234567890:user/credentials-group-a1b2c3 is \
                 not authorized to perform: sts:AssumeRole on resource: {GROUP}."
            ))))
        };
        let from_validation =
            iceberg_ext::catalog::rest::ErrorModel::from(ValidationError::from(failure()));
        let from_table_load =
            iceberg_ext::catalog::rest::IcebergErrorResponse::from(failure()).error;
        for model in [&from_validation, &from_table_load] {
            assert_eq!(model.r#type, "StackitTrustPolicyMissing");
            assert_eq!(model.code, 400);
            assert!(
                model
                    .message
                    .starts_with("Misconfiguration: STACKIT refused"),
                "{}",
                model.message
            );
            assert_eq!(model.stack.len(), 2, "{:?}", model.stack);
        }
        assert_eq!(from_validation.message, from_table_load.message);
    }

    #[test]
    fn explained_messages_hold_no_raw_response() {
        let model = explained(sts_failure(
            403,
            Some("AccessDenied"),
            Some(&format!(
                "User: urn:sgws:identity::12345678901234567890:user/credentials-group-a1b2c3 is \
                 not authorized to perform: sts:AssumeRole on resource: {GROUP}."
            )),
        ));
        for raw in ["ErrorMetadata", "SdkBody", "Headers", "ServiceError"] {
            assert!(!model.message.contains(raw), "{}", model.message);
        }
    }

    #[test]
    fn relocating_fields_are_immutable() {
        let base = profile();
        for mutate in [
            (|mut p: StackitProfile| {
                p.connection.bucket = "other".to_string();
                p
            }) as fn(StackitProfile) -> StackitProfile,
            |mut p: StackitProfile| {
                p.connection.region = "eu02".to_string();
                p
            },
            |mut p: StackitProfile| {
                p.connection.endpoint =
                    Some(Url::parse("https://dataplatform.storage.eu01.onstackit.cloud").unwrap());
                p
            },
            |mut p: StackitProfile| {
                p.connection.storage_service = StackitStorageService::DataPlatform;
                p
            },
            |mut p: StackitProfile| {
                p.connection.key_prefix = Some("elsewhere".to_string());
                p
            },
        ] {
            assert!(base.clone().update_with(mutate(base.clone())).is_err());
        }
        // Rotating a credentials group is not a relocation.
        let mut ok = base.clone();
        ok.credentials_group_urn =
            Some("urn:sgws:identity::12345678901234567890:group/credentials-group-zzz".to_string());
        assert!(base.clone().update_with(ok).is_ok());
    }

    #[test]
    fn a_minimal_profile_deserializes_with_the_documented_defaults() {
        let p: StackitProfile = serde_json::from_str(
            r#"{"bucket":"b","region":"eu01","credentials-group-urn":"urn:sgws:identity::1:group/g"}"#,
        )
        .unwrap();
        assert!(p.settings.sts_enabled);
        assert!(p.settings.remote_signing_enabled);
        assert!(p.settings.push_s3_delete_disabled);
        assert_eq!(p.settings.sts_token_validity_seconds, 3600);
        assert_eq!(p.connection.endpoint, None);
        assert_eq!(
            p.connection.storage_service,
            StackitStorageService::ObjectStorage
        );
    }

    #[test]
    fn the_data_platform_service_derives_its_endpoint() {
        let p: StackitProfile = serde_json::from_str(
            r#"{"bucket":"b","region":"eu01","storage-service":"data-platform","sts-enabled":false}"#,
        )
        .unwrap();
        assert_eq!(
            p.connection.storage_service,
            StackitStorageService::DataPlatform
        );
        assert_eq!(
            p.connection.endpoint().unwrap().as_str(),
            "https://dataplatform.storage.eu01.onstackit.cloud/"
        );
    }

    #[test]
    fn the_data_platform_service_is_rejected_outside_eu01() {
        let mut p = profile();
        p.connection.region = "eu02".to_string();
        p.connection.storage_service = StackitStorageService::DataPlatform;
        let err = p.normalize(None).unwrap_err().to_string();
        assert!(err.contains("not offered in region `eu02`"), "{err}");
    }

    #[test]
    fn an_endpoint_takes_precedence_over_the_storage_service() {
        let private = Url::parse("https://private.storage.eu01.onstackit.cloud").unwrap();
        let mut p = profile();
        p.connection.storage_service = StackitStorageService::DataPlatform;
        p.connection.endpoint = Some(private.clone());
        p.normalize(None).unwrap();
        assert_eq!(p.connection.endpoint, Some(private.clone()));
        assert_eq!(
            p.to_s3().unwrap().connection.endpoint,
            Some(private.clone())
        );

        // The service plays no part, so its region is not checked either.
        p.connection.region = "eu02".to_string();
        p.normalize(None).unwrap();
    }

    #[test]
    fn a_public_endpoint_is_stored_as_sent() {
        let url = Url::parse("https://dataplatform.storage.eu01.onstackit.cloud").unwrap();
        let mut p = profile();
        p.connection.endpoint = Some(url.clone());
        p.normalize(None).unwrap();
        assert_eq!(p.connection.endpoint, Some(url));
        assert_eq!(
            p.connection.storage_service,
            StackitStorageService::ObjectStorage
        );
    }

    #[test]
    fn re_expressing_the_endpoint_as_a_service_is_not_a_relocation() {
        let mut before = profile();
        before.connection.endpoint =
            Some(Url::parse("https://dataplatform.storage.eu01.onstackit.cloud").unwrap());
        let mut after = profile();
        after.connection.storage_service = StackitStorageService::DataPlatform;
        let merged = before.clone().update_with(after.clone()).unwrap();
        assert_eq!(
            merged.connection.storage_service,
            StackitStorageService::DataPlatform
        );
        assert_eq!(merged.connection.endpoint, None);
        // And back again.
        assert!(after.update_with(before).is_ok());
    }

    #[test]
    fn changing_the_storage_service_is_reported_as_such() {
        let mut after = profile();
        after.connection.storage_service = StackitStorageService::DataPlatform;
        let err = profile().update_with(after).unwrap_err();
        assert!(
            matches!(&err, UpdateError::ImmutableField(f) if f == "storage_service"),
            "{err:?}"
        );
    }

    #[test]
    fn a_custom_endpoint_is_honoured() {
        let private = Url::parse("https://private.storage.eu01.onstackit.cloud").unwrap();
        let mut p = profile();
        p.connection.endpoint = Some(private.clone());
        p.normalize(None).unwrap();
        assert_eq!(p.connection.endpoint, Some(private.clone()));
        assert_eq!(p.to_s3().unwrap().connection.endpoint, Some(private));
    }

    #[test]
    fn the_access_key_credential_accepts_the_0_14_tag_and_writes_its_own() {
        use crate::service::storage::StorageCredential;

        let expected =
            StorageCredential::Stackit(StackitCredential::AccessKey(StackitAccessKeyCredential {
                access_key_id: "id".to_string(),
                secret_access_key: "secret".to_string(),
            }));
        for tag in ["stackit-access-key", "access-key"] {
            let credential: StorageCredential = serde_json::from_value(serde_json::json!({
                "type": "stackit",
                "credential-type": tag,
                "access-key-id": "id",
                "secret-access-key": "secret",
            }))
            .unwrap();
            assert_eq!(credential, expected, "{tag}");
        }
        assert_eq!(
            serde_json::to_value(&expected).unwrap(),
            serde_json::json!({
                "type": "stackit",
                "credential-type": "stackit-access-key",
                "access-key-id": "id",
                "secret-access-key": "secret",
            })
        );
        assert_eq!(
            serde_json::to_value(expected.credential_type()).unwrap(),
            serde_json::json!({"type": "stackit", "credential-type": "stackit-access-key"})
        );
    }
}
