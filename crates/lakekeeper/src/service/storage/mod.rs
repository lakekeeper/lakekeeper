#![allow(clippy::match_wildcard_for_single_variants)]

pub(crate) mod az;
mod bucket_policy;
mod cache;
mod connection;
mod cors;
pub mod error;
pub(crate) mod gcs;
pub mod s3;
mod settings;
pub mod stackit;
pub mod storage_layout;
pub mod validation;
mod vend_record;
#[cfg(test)]
mod wire_format_tests;

use std::{
    collections::HashMap,
    str::FromStr as _,
    time::{Duration, Instant, SystemTime, UNIX_EPOCH},
};

pub use az::{
    AdlsConnection, AdlsStorageSettings, AzCredential, EndpointMode, GenericAdlsProfile,
    OneLakeConnection, OneLakeProfile, OneLakeStorageSettings, TopLevelFolder,
};
pub use connection::StorageConnection;
use connection::StorageConnectionBorrowed;
pub(crate) use error::ValidationError;
use error::{CredentialsError, TableConfigError, UpdateError};
pub use gcs::{GcsConnection, GcsCredential, GcsProfile, GcsServiceKey, GcsStorageSettings};
use iceberg::{NamespaceIdent, TableIdent};
// `rest::StorageCredential` is the `storage-credentials` entry of a response; `StorageCredential`
// in this module is the warehouse's stored secret. Aliased to keep the two apart.
use iceberg_ext::{
    catalog::rest::{ErrorModel, RemoteSigningConfig, StorageCredential as RestStorageCredential},
    configs::table::TableProperties,
};
use lakekeeper_io::{
    InvalidLocationError, LakekeeperStorage, Location, LocationParseError, StorageBackend,
    adls::AdlsLocation,
};
pub use s3::{S3Connection, S3Credential, S3Flavor, S3Profile, S3StorageSettings};
use serde::{Deserialize, Serialize};
pub use settings::{StorageSettings, StorageSettingsPatch};
pub use stackit::{
    StackitAccessKeyCredential, StackitConnection, StackitCredential, StackitProfile,
    StackitStorageService, StackitStorageSettings,
};
use uuid::Uuid;
use vend_record::VendRecordDraft;
pub(crate) use vend_record::{VendEndpoint, VendSource, VendedCredentialType};

use super::{NamespaceId, TableId, secrets::SecretInStorage};
use crate::{
    CONFIG, WarehouseId,
    api::{
        CatalogConfig,
        iceberg::v1::{DataAccess, tables::DataAccessMode},
        management::v1::warehouse::TabularDeleteProfile,
    },
    request_metadata::RequestMetadata,
    server::{compression_codec::CompressionCodec, io::IOErrorExt},
    service::{
        BasicTabularInfo, NamespaceVersion, TabularId, TabularInfo, WarehouseVersion,
        events::{EventDispatcher, backends::audit::parts::vend_records_enabled},
        storage::{
            error::UnexpectedStorageType,
            storage_layout::{
                DEFAULT_LAYOUT, NamespaceNameContext, NamespacePath, StorageLayout,
                TabularNameContext,
            },
            validation::{
                ProbeDeadlines, ReportBuilder, SKIPPED_BY_CONFIG, SKIPPED_PREREQUISITE,
                STORAGE_CHECKS, ValidationCheck, ValidationCheckName, ValidationReport, elapsed_ms,
                explain_unanswered_checks,
            },
        },
    },
};

/// Storage profile for a warehouse.
#[derive(Debug, Hash, Clone, Eq, PartialEq, Serialize, Deserialize, derive_more::From)]
#[cfg_attr(feature = "open-api", derive(utoipa::ToSchema))]
#[serde(tag = "type", rename_all = "kebab-case")]
#[allow(clippy::unsafe_derive_deserialize)]
// tokio::join! uses unsafe code internally.
// This is no problem since our constructor does not enforce any invariants relevant to the unsafe code. Deserialize is even the primary way of constructing `StorageProfile` since it is received via REST.
pub enum StorageProfile {
    /// Generic Azure Data Lake Storage Gen2 profile. Speaks ADLS Gen2 against
    /// any storage account.
    #[serde(rename = "adls", alias = "azdls")]
    #[cfg_attr(feature = "open-api", schema(title = "StorageProfileAdls"))]
    Adls(GenericAdlsProfile),
    /// `OneLake` (Microsoft Fabric) profile. Knows how to construct `OneLake`
    /// URLs from workspace + lakehouse IDs and how to derive the
    /// workspace-private-link endpoint host.
    #[serde(rename = "onelake")]
    #[cfg_attr(feature = "open-api", schema(title = "StorageProfileOneLake"))]
    OneLake(OneLakeProfile),
    /// S3 storage profile
    #[serde(rename = "s3")]
    #[cfg_attr(feature = "open-api", schema(title = "StorageProfileS3"))]
    S3(S3Profile),
    /// STACKIT Object Storage. S3 over `NetApp` `StorageGRID`, with a reduced knob
    /// set and STACKIT's own endpoint derivation and credentials-group STS.
    #[serde(rename = "stackit")]
    #[cfg_attr(feature = "open-api", schema(title = "StorageProfileStackit"))]
    Stackit(StackitProfile),
    #[serde(rename = "gcs")]
    #[cfg_attr(feature = "open-api", schema(title = "StorageProfileGcs"))]
    Gcs(GcsProfile),
    #[cfg(feature = "test-utils")]
    Memory(MemoryProfile),
}

/// Storage profile for a warehouse.
#[derive(Debug, Hash, Copy, Clone, Eq, PartialEq, derive_more::From)]
enum StorageProfileBorrowed<'a> {
    Adls(&'a GenericAdlsProfile),
    OneLake(&'a OneLakeProfile),
    S3(&'a S3Profile),
    Stackit(&'a StackitProfile),
    Gcs(&'a GcsProfile),
    #[cfg(feature = "test-utils")]
    Memory(&'a MemoryProfile),
}

#[cfg(feature = "test-utils")]
#[derive(
    Debug, Hash, Clone, PartialEq, Eq, Serialize, Deserialize, typed_builder::TypedBuilder,
)]
#[cfg_attr(feature = "open-api", derive(utoipa::ToSchema))]
#[serde(rename_all = "kebab-case")]
pub struct MemoryProfile {
    #[serde(flatten)]
    pub connection: MemoryConnection,
    #[serde(flatten)]
    pub settings: MemoryStorageSettings,
}

/// The location of an in-memory test warehouse.
#[cfg(feature = "test-utils")]
#[derive(
    Debug, Hash, Clone, PartialEq, Eq, Serialize, Deserialize, typed_builder::TypedBuilder,
)]
#[cfg_attr(feature = "open-api", derive(utoipa::ToSchema))]
#[serde(rename_all = "kebab-case")]
pub struct MemoryConnection {
    /// Base location for the local profile
    base_location: String,
}

#[cfg(feature = "test-utils")]
impl MemoryConnection {
    fn base_location(&self) -> Result<Location, InvalidLocationError> {
        Location::from_str(&self.base_location).map_err(|_| {
            InvalidLocationError::new(
                self.base_location.clone(),
                "Invalid base location for memory profile".to_string(),
            )
        })
    }
}

/// Settings of an in-memory test warehouse.
#[cfg(feature = "test-utils")]
#[derive(
    Debug, Hash, Clone, PartialEq, Eq, Serialize, Deserialize, typed_builder::TypedBuilder,
)]
#[cfg_attr(feature = "open-api", derive(utoipa::ToSchema))]
#[serde(rename_all = "kebab-case")]
pub struct MemoryStorageSettings {
    /// Storage layout for namespace and tabular paths.
    #[serde(default)]
    #[builder(default, setter(strip_option))]
    pub storage_layout: Option<StorageLayout>,
}

/// Access to the objects below a table's location.
#[crate::audit::audit_part(field = "storage_permissions")]
#[derive(Debug, Clone, Hash, PartialEq, Eq, Copy, strum_macros::Display)]
pub enum StoragePermissions {
    /// Read objects.
    Read,
    /// Read and write objects.
    ReadWrite,
    /// Read, write and delete objects.
    ReadWriteDelete,
}

impl StoragePermissions {
    /// What a caller may receive for a tabular from its data privileges on it.
    /// Write credentials can also read, so they need read as well.
    #[must_use]
    pub(crate) fn from_data_privileges(can_read: bool, can_write: bool) -> Option<Self> {
        match (can_read, can_write) {
            (true, true) => Some(Self::ReadWriteDelete),
            (true, false) => Some(Self::Read),
            (false, _) => None,
        }
    }
}

#[derive(Debug)]
pub struct TableConfig {
    /// The credential the backend vended, or `None` when it vended none.
    vended_credential: Option<VendedCredential>,
    /// The table config without secrets. A response sends [`Self::into_response_config`].
    config: TableProperties,
    /// Signer settings to advertise, or `None` when the backend does not use
    /// remote signing. Emitting it tells the client to sign against the table's
    /// standard `/sign` path rather than the deprecated `signer.*` config keys.
    pub(crate) remote_signing: Option<RemoteSigningConfig>,
}

/// A storage credential a backend vended for a table.
#[derive(Debug)]
pub(crate) struct VendedCredential {
    /// The credential plus the properties qualifying it (region, endpoint, refresh
    /// endpoint, ...). The client receives them as the storage credential.
    properties: TableProperties,
    /// The entries of `properties` that the response repeats in `config`, for clients that
    /// read credentials only from there.
    repeated_in_config: TableProperties,
    /// Actual expiry (epoch ms) of the credential, or `None` when its expiry is not known.
    expiration_ms: Option<i64>,
    /// What the backend reports about the credential.
    source: VendSource,
}

#[cfg(test)]
impl VendedCredential {
    /// A credential built from its parts, for tests outside this module.
    pub(super) fn new(
        properties: TableProperties,
        repeated_in_config: TableProperties,
        expiration_ms: Option<i64>,
        source: VendSource,
    ) -> Self {
        Self {
            properties,
            repeated_in_config,
            expiration_ms,
            source,
        }
    }
}

impl TableConfig {
    /// The `config` a response sends: the table config plus the entries of the vended credential
    /// it repeats.
    pub(crate) fn into_response_config(self) -> TableProperties {
        let mut config = self.config;
        if let Some(vended) = self.vended_credential {
            config.extend(vended.repeated_in_config);
        }
        config
    }

    /// The `storage-credentials` entry to return for a tabular at `prefix`, or
    /// `None` if no credential was vended.
    ///
    /// A credential-less entry is never emitted: clients honouring it scope a
    /// key-less secret to `prefix` and then send unsigned requests for every file
    /// below it, which the storage rejects — while the credentials the client
    /// already had would have worked.
    pub(crate) fn storage_credentials(
        &self,
        prefix: &Location,
    ) -> Option<Vec<RestStorageCredential>> {
        self.vended_credential.as_ref().map(|vended| {
            vec![RestStorageCredential {
                prefix: prefix.to_string(),
                config: vended.properties.clone().into(),
            }]
        })
    }

    /// Actual expiry (epoch ms) of the vended credential, or `None` if none was vended or its
    /// expiry is not known. The source for the `loadTable` `ETag`'s revalidation point.
    pub(crate) fn credentials_expiration_ms(&self) -> Option<i64> {
        self.vended_credential
            .as_ref()
            .and_then(|vended| vended.expiration_ms)
    }
}

#[cfg(test)]
impl TableConfig {
    /// A config that holds `vended_credential` and nothing else.
    pub(crate) fn with_vended_credential(vended_credential: VendedCredential) -> Self {
        Self {
            vended_credential: Some(vended_credential),
            config: TableProperties::default(),
            remote_signing: None,
        }
    }
}

/// What [`StorageProfile::generate_table_config`] returns: a [`TableConfig`] that reaches a
/// response only through `release`.
#[must_use = "credentials reach a response only through `release`"]
pub struct TableConfigHandoff {
    table_config: TableConfig,
    /// The vend record, built only while [`vend_records_enabled`] holds and a credential was
    /// vended.
    vend: Option<VendRecordDraft>,
}

/// Prints no field, so the vended credentials inside never reach a log or a formatted string.
impl std::fmt::Debug for TableConfigHandoff {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("TableConfigHandoff").finish_non_exhaustive()
    }
}

impl TableConfigHandoff {
    /// The handoff of `table_config`, with the vend record of its vended credential when it
    /// holds one.
    pub(super) fn with_vend_record(
        table_config: TableConfig,
        location: &Location,
        storage_permissions: StoragePermissions,
        request_metadata: &RequestMetadata,
        tabular_info: &impl BasicTabularInfo,
    ) -> Self {
        let vend = table_config.vended_credential.as_ref().map(|vended| {
            VendRecordDraft::build(
                vended,
                location,
                storage_permissions,
                request_metadata,
                tabular_info,
            )
        });
        Self { table_config, vend }
    }

    /// The config and credentials for the response of `endpoint`, once that response is final.
    /// Dispatches the vend record to `events` first, when there is one.
    pub(crate) fn release(self, endpoint: VendEndpoint, events: &EventDispatcher) -> TableConfig {
        if let Some(vend) = self.vend {
            vend.dispatch(endpoint, events);
        }
        self.table_config
    }
}

/// Half of a credential's remaining lifetime, capped at 1h — the window during
/// which the STC cache keeps serving it ([`cache`]) and during which a
/// conditional `loadTable` may still answer `304`.
pub(crate) fn credential_serve_window(remaining: Duration) -> Duration {
    (remaining / 2).min(Duration::from_hours(1))
}

/// Current time in epoch ms. Fails closed to `i64::MAX` for an unknowable clock
/// (pre-1970 / overflow): as a "now" this makes freshness checks reload rather
/// than serve a possibly-stale `304`.
pub(crate) fn now_epoch_ms() -> i64 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .ok()
        .and_then(|d| i64::try_from(d.as_millis()).ok())
        .unwrap_or(i64::MAX)
}

/// Absolute time (epoch ms) until which a conditional `loadTable` may answer
/// `304` for a credential expiring at `expiry_ms`: `now + credential_serve_window`,
/// clamped to never exceed `expiry_ms` so a bogus clock can't push it past the
/// real expiry. Always reflects the credential the client actually holds.
#[must_use]
pub(crate) fn credential_revalidate_after_ms(expiry_ms: i64) -> i64 {
    revalidate_after_at(expiry_ms, now_epoch_ms())
}

pub(crate) fn revalidate_after_at(expiry_ms: i64, now_ms: i64) -> i64 {
    let remaining =
        Duration::from_millis(u64::try_from(expiry_ms.saturating_sub(now_ms)).unwrap_or(0));
    let window = credential_serve_window(remaining);
    let revalidate_after = now_ms
        .saturating_add(i64::try_from(window.as_millis()).unwrap_or(i64::MAX))
        .min(expiry_ms);
    // Load-bearing safety invariant: a 304 is served only while `now <
    // revalidate_after`, so this must never reach `expiry_ms` or a 304 could hand
    // back an expired credential. Enforced by the `.min(expiry_ms)` clamp above.
    debug_assert!(revalidate_after <= expiry_ms);
    revalidate_after
}

#[derive(Debug, Hash, Clone, Eq, PartialEq)]
pub struct ShortTermCredentialsRequest {
    pub table_location: Location,
    pub storage_permissions: StoragePermissions,
    pub warehouse_id: WarehouseId,
    pub tabular_id: TabularId,
}

impl std::fmt::Display for ShortTermCredentialsRequest {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(
            f,
            "Short Term Credentials Request for table {} at location `{}` with permissions {} in warehouse {}",
            self.tabular_id, self.table_location, self.storage_permissions, self.warehouse_id,
        )
    }
}

/// The checks that exercise credentials vended to clients.
const VENDED_CHECKS: [ValidationCheckName; 3] = [
    ValidationCheckName::VendedCredentialsIssued,
    ValidationCheckName::VendedCredentialsReadWrite,
    ValidationCheckName::VendedCredentialsScopeEnforced,
];

impl StorageProfile {
    #[must_use]
    pub fn generate_catalog_config(
        &self,
        warehouse_id: WarehouseId,
        request_metadata: &RequestMetadata,
        delete_profile: TabularDeleteProfile,
    ) -> CatalogConfig {
        match self {
            StorageProfile::S3(profile) => {
                profile.generate_catalog_config(warehouse_id, request_metadata, delete_profile)
            }
            StorageProfile::Stackit(profile) => profile
                .generate_catalog_config(warehouse_id, request_metadata, delete_profile)
                .unwrap_or_else(|e| {
                    // Only fails for an un-normalized profile, which cannot be
                    // persisted. Still keep `endpoints` populated: clients read
                    // it to discover what the server supports, and an empty list
                    // reads as "nothing supported" rather than as a fault.
                    tracing::warn!("Could not build a catalog config for the STACKIT profile: {e}");
                    CatalogConfig {
                        endpoints: crate::api::iceberg::supported_endpoints().to_vec(),
                        ..CatalogConfig::default()
                    }
                }),
            StorageProfile::Adls(prof) => prof.generate_catalog_config(warehouse_id),
            StorageProfile::OneLake(prof) => prof.generate_catalog_config(warehouse_id),
            StorageProfile::Gcs(prof) => prof.generate_catalog_config(warehouse_id),
            #[cfg(feature = "test-utils")]
            StorageProfile::Memory(_) => CatalogConfig {
                overrides: std::collections::HashMap::new(),
                defaults: std::collections::HashMap::new(),
                endpoints: crate::api::iceberg::supported_endpoints().to_vec(),
                idempotency_key_lifetime: None,
            },
        }
    }

    /// The connection part of this profile: where the warehouse stores its data and how
    /// Lakekeeper connects to that storage.
    #[must_use]
    pub fn connection(&self) -> StorageConnection {
        self.borrowed_connection().into()
    }

    /// The connection of the profile, borrowed.
    fn borrowed_connection(&self) -> StorageConnectionBorrowed<'_> {
        match self {
            StorageProfile::S3(profile) => StorageConnectionBorrowed::S3(&profile.connection),
            StorageProfile::Stackit(profile) => {
                StorageConnectionBorrowed::Stackit(&profile.connection)
            }
            StorageProfile::Adls(profile) => StorageConnectionBorrowed::Adls(&profile.connection),
            StorageProfile::OneLake(profile) => {
                StorageConnectionBorrowed::OneLake(&profile.connection)
            }
            StorageProfile::Gcs(profile) => StorageConnectionBorrowed::Gcs(&profile.connection),
            #[cfg(feature = "test-utils")]
            StorageProfile::Memory(profile) => {
                StorageConnectionBorrowed::Memory(&profile.connection)
            }
        }
    }

    /// Update this profile with the other profile.
    /// Fails if this is an incompatible update, such as changing the location.
    ///
    /// # Errors
    /// Fails if the profiles are not compatible, typically because the location changed
    pub fn update_with(self, other: Self) -> Result<Self, UpdateError> {
        match (self, other) {
            (StorageProfile::S3(this_profile), StorageProfile::S3(other_profile)) => {
                this_profile.update_with(other_profile).map(Into::into)
            }
            (StorageProfile::Stackit(this_profile), StorageProfile::Stackit(other_profile)) => {
                this_profile.update_with(other_profile).map(Into::into)
            }
            (StorageProfile::Adls(this_profile), StorageProfile::Adls(other_profile)) => {
                this_profile.update_with(other_profile).map(Into::into)
            }
            (StorageProfile::OneLake(this_profile), StorageProfile::OneLake(other_profile)) => {
                this_profile.update_with(other_profile).map(Into::into)
            }
            (StorageProfile::Gcs(this_profile), StorageProfile::Gcs(other_profile)) => {
                this_profile.update_with(other_profile).map(Into::into)
            }
            #[cfg(feature = "test-utils")]
            (StorageProfile::Memory(_this_profile), StorageProfile::Memory(other_profile)) => {
                Ok(other_profile.into())
            }
            (this_profile, other_profile) => Err(UpdateError::IncompatibleProfiles(
                this_profile.storage_type().to_string(),
                other_profile.storage_type().to_string(),
            )),
        }
    }

    /// Create a new file IO instance for the storage profile.
    ///
    /// # Errors
    /// Fails if the underlying storage profile's file IO creation fails.
    pub async fn file_io(
        &self,
        secret: Option<&StorageCredential>,
    ) -> Result<StorageBackend, CredentialsError> {
        match self {
            // An S3 profile adds the rule for `sts-role-arn` to the rules of its connection.
            StorageProfile::S3(profile) => profile
                .lakekeeper_io(credential_as(secret, StorageCredential::try_to_s3)?)
                .await
                .map(Into::into),
            _ => self.borrowed_connection().file_io(secret).await,
        }
    }

    /// Get the base location of this Storage Profiles
    ///
    /// # Errors
    /// Can fail for un-normalized profiles.
    pub fn base_location(&self) -> Result<Location, InvalidLocationError> {
        self.borrowed_connection().base_location()
    }

    /// Get the default location for the namespace.
    ///
    /// # Errors
    /// Fails if the `key_prefix` is not valid for S3 URLs, or if an ADLS or
    /// `OneLake` location fails the ADLS path checks, such as a segment that
    /// ends with a dot.
    pub fn default_namespace_location(
        &self,
        namespace_path: &NamespacePath,
    ) -> Result<Location, ValidationError> {
        let mut base_location: Location = self.base_location()?;
        base_location.without_trailing_slash();
        let layout = self.layout().unwrap_or_else(|| &DEFAULT_LAYOUT);

        let segments = layout.render_namespace_path(namespace_path);
        base_location.extend(segments);
        if matches!(self, StorageProfile::Adls(_) | StorageProfile::OneLake(_)) {
            AdlsLocation::try_from_location(&base_location, true)?;
        }
        Ok(base_location)
    }

    #[must_use]
    pub fn storage_type(&self) -> &'static str {
        self.borrowed_connection().storage_type()
    }

    /// Whether [`Self::generate_table_config`] for `data_access` may vend
    /// credentials that expire. Gates the conditional-`loadTable` 304 path for
    /// the cases where the client's echoed `ETag` carries no revalidation point
    /// (metadata-only / wildcard).
    ///
    /// Conservative: may return `true` when the concrete response ends up without
    /// credentials (only forgoes the 304 fast-path); never `false` while expiring
    /// credentials are vended.
    #[must_use]
    pub fn vends_expiring_credentials(&self, data_access: DataAccessMode) -> bool {
        if !data_access.provide_credentials() {
            return false;
        }
        match self {
            // Real backends vend expiring credentials — a new one should land here.
            StorageProfile::S3(_)
            | StorageProfile::Stackit(_)
            | StorageProfile::Adls(_)
            | StorageProfile::OneLake(_)
            | StorageProfile::Gcs(_) => true,
            // The in-memory test profile never vends credentials.
            #[cfg(feature = "test-utils")]
            StorageProfile::Memory(_) => false,
        }
    }

    /// Generate the table config for the storage profile.
    ///
    /// # Errors
    /// Fails if the underlying storage profile's generation fails.
    pub async fn generate_table_config(
        &self,
        data_access: DataAccessMode,
        secret: Option<&StorageCredential>,
        table_location: &Location,
        storage_permissions: StoragePermissions,
        request_metadata: &RequestMetadata,
        tabular_info: &impl BasicTabularInfo,
    ) -> Result<TableConfigHandoff, TableConfigError> {
        let table_config = self
            .generate_backend_table_config(
                data_access,
                secret,
                table_location,
                storage_permissions,
                request_metadata,
                tabular_info,
            )
            .await?;
        Ok(if vend_records_enabled() {
            TableConfigHandoff::with_vend_record(
                table_config,
                table_location,
                storage_permissions,
                request_metadata,
                tabular_info,
            )
        } else {
            TableConfigHandoff {
                table_config,
                vend: None,
            }
        })
    }

    /// The table config of the profile's backend, with the credential it vended.
    async fn generate_backend_table_config(
        &self,
        data_access: DataAccessMode,
        secret: Option<&StorageCredential>,
        table_location: &Location,
        storage_permissions: StoragePermissions,
        request_metadata: &RequestMetadata,
        tabular_info: &impl BasicTabularInfo,
    ) -> Result<TableConfig, TableConfigError> {
        let stc_request = ShortTermCredentialsRequest {
            table_location: table_location.clone(),
            storage_permissions,
            warehouse_id: tabular_info.warehouse_id(),
            tabular_id: tabular_info.tabular_id(),
        };
        match self {
            StorageProfile::Stackit(profile) => {
                profile
                    .generate_table_config(
                        data_access,
                        credential_as(secret, StorageCredential::try_to_stackit)?,
                        stc_request,
                        tabular_info,
                        request_metadata,
                    )
                    .await
            }
            StorageProfile::S3(profile) => {
                profile
                    .generate_table_config(
                        data_access,
                        credential_as(secret, StorageCredential::try_to_s3)?,
                        stc_request,
                        tabular_info,
                        request_metadata,
                    )
                    .await
            }
            StorageProfile::Adls(profile) => {
                profile
                    .generate_table_config(
                        data_access,
                        required_credential_as(secret, "adls", StorageCredential::try_to_az)?,
                        stc_request,
                        tabular_info,
                        request_metadata,
                    )
                    .await
            }
            StorageProfile::OneLake(profile) => {
                profile
                    .generate_table_config(
                        data_access,
                        required_credential_as(secret, "onelake", StorageCredential::try_to_az)?,
                        stc_request,
                        tabular_info,
                        request_metadata,
                    )
                    .await
            }
            StorageProfile::Gcs(profile) => {
                profile
                    .generate_table_config(
                        data_access,
                        required_credential_as(secret, "gcs", StorageCredential::try_to_gcs)?,
                        &stc_request,
                        tabular_info,
                        request_metadata,
                    )
                    .await
            }
            #[cfg(feature = "test-utils")]
            StorageProfile::Memory(_) => Ok(TableConfig {
                vended_credential: None,
                config: TableProperties::default(),
                remote_signing: None,
            }),
        }
    }

    /// Try to normalize the storage profile.
    /// Fails if some validation fails. This does not check physical filesystem access.
    ///
    /// # Errors
    /// Fails if the underlying storage profile's normalization fails.
    pub fn normalize(
        &mut self,
        credential: Option<&StorageCredential>,
    ) -> Result<(), ValidationError> {
        // ------------- Profile specific validations -------------
        match self {
            StorageProfile::S3(profile) => {
                profile.normalize(credential_as(credential, StorageCredential::try_to_s3)?)
            }
            StorageProfile::Stackit(prof) => prof.normalize(credential_as(
                credential,
                StorageCredential::try_to_stackit,
            )?),
            StorageProfile::Adls(prof) => {
                credential_as(credential, StorageCredential::try_to_az)?;
                prof.normalize()
            }
            StorageProfile::OneLake(prof) => {
                prof.normalize(credential_as(credential, StorageCredential::try_to_az)?)
            }
            StorageProfile::Gcs(profile) => {
                credential_as(credential, StorageCredential::try_to_gcs)?;
                profile.normalize()
            }
            #[cfg(feature = "test-utils")]
            StorageProfile::Memory(_) => Ok(()),
        }?;

        // ------------- Common validations -------------
        // Test if we can generate a default namespace and tabular location from
        // the normalized profile
        let namespace_path = NamespacePath::new(vec![NamespaceNameContext {
            name: "test_namespace".to_string(),
            uuid: Uuid::now_v7(),
        }]);
        let ns_location = self.default_namespace_location(&namespace_path)?;
        let tabular_name_context = TabularNameContext {
            name: "test_tabular".to_string(),
            uuid: Uuid::now_v7(),
        };
        let tabular_location = self.default_tabular_location(&ns_location, &tabular_name_context);
        if matches!(self, StorageProfile::Adls(_) | StorageProfile::OneLake(_)) {
            AdlsLocation::try_from_location(&tabular_location, true)?;
        }
        Ok(())
    }

    /// Checks the server's rules for `credential` with this profile, without contacting storage.
    /// A credential update changes no profile, so it runs this check, not [`Self::normalize`].
    ///
    /// # Errors
    /// Fails if `credential` does not fit this profile or breaks a server rule.
    pub fn check_credential(
        &self,
        credential: Option<&StorageCredential>,
    ) -> Result<(), ValidationError> {
        // An S3 profile adds the rule for `sts-role-arn` to the rules of its connection.
        if let StorageProfile::S3(profile) = self {
            profile.check_credential(credential_as(credential, StorageCredential::try_to_s3)?)?;
        }
        self.borrowed_connection().check_credential(credential)
    }

    /// Validate physical access.
    ///
    /// If location is not provided, a dummy table location is used.
    ///
    /// The first failure among the checks of [`Self::validate_access_report`].
    /// Prefer the report when the outcome is shown to a human. The CORS and
    /// bucket-access checks are not run: they can only warn, and warnings do not
    /// fail this call.
    ///
    /// # Errors
    /// Fails if a file cannot be written and deleted.
    pub async fn validate_access(
        &self,
        credential: Option<&StorageCredential>,
        location: Option<&Location>,
        request_metadata: &RequestMetadata,
    ) -> Result<(), ErrorModel> {
        if CONFIG.skip_storage_validation {
            return Ok(());
        }
        let deadlines = ProbeDeadlines::from_request_limit(
            request_metadata.received_at(),
            CONFIG.max_request_time,
        );
        let mut report =
            Box::pin(self.access_probes(credential, location, request_metadata, deadlines)).await;
        explain_unanswered_checks(&mut report.checks, &self.configured_hosts(), deadlines).await;
        report.into_result()
    }

    /// Validate physical access, reporting the outcome of every individual probe.
    ///
    /// Never returns an error: a configuration that cannot be reached produces a
    /// report with failed checks, not an `Err`. Checks that cannot run because a
    /// prerequisite failed are recorded as skipped, so the report always accounts
    /// for every probe.
    ///
    /// If location is not provided, a dummy table location is used.
    pub async fn validate_access_report(
        &self,
        credential: Option<&StorageCredential>,
        location: Option<&Location>,
        request_metadata: &RequestMetadata,
    ) -> ValidationReport {
        if CONFIG.skip_storage_validation {
            tracing::debug!("Storage validation is disabled, skipping validation of credentials.");
            let mut report = ReportBuilder::new();
            for name in STORAGE_CHECKS {
                report.skip(name, SKIPPED_BY_CONFIG);
            }
            return report.build();
        }

        let deadlines = ProbeDeadlines::from_request_limit(
            request_metadata.received_at(),
            CONFIG.max_request_time,
        );
        // The CORS preflight and the bucket-policy read are independent of the
        // access probes, so they run alongside them and are reported even when
        // the probes stop early.
        let (access, cors, bucket_policy) = tokio::join!(
            Box::pin(self.access_probes(credential, location, request_metadata, deadlines)),
            Box::pin(cors::cors_check(
                self,
                request_metadata.base_url(),
                deadlines
            )),
            Box::pin(bucket_policy::bucket_access_check(
                self, credential, deadlines
            )),
        );
        let mut checks = access.checks;
        checks.push(cors);
        checks.push(bucket_policy);
        explain_unanswered_checks(&mut checks, &self.configured_hosts(), deadlines).await;
        ValidationReport::new(checks)
    }

    /// The probes that exercise storage with Lakekeeper's own and vended
    /// credentials. Always accounts for each of them, as passed, failed or skipped.
    async fn access_probes(
        &self,
        credential: Option<&StorageCredential>,
        location: Option<&Location>,
        request_metadata: &RequestMetadata,
        deadlines: ProbeDeadlines,
    ) -> ValidationReport {
        let mut report = ReportBuilder::new();

        let started = Instant::now();
        let io = match deadlines
            .probe(async {
                self.file_io(credential)
                    .await
                    .map_err(ValidationError::from)
            })
            .await
        {
            Ok(io) => {
                report.push(ValidationCheck::passed(
                    ValidationCheckName::StorageClientInitialized,
                    elapsed_ms(started),
                ));
                io
            }
            Err(e) => {
                report.push(ValidationCheck::failed(
                    ValidationCheckName::StorageClientInitialized,
                    elapsed_ms(started),
                    e,
                ));
                report.skip(
                    ValidationCheckName::LakekeeperReadWrite,
                    SKIPPED_PREREQUISITE,
                );
                for name in VENDED_CHECKS {
                    report.skip(name, SKIPPED_PREREQUISITE);
                }
                report.skip(ValidationCheckName::Cleanup, SKIPPED_PREREQUISITE);
                return report.build();
            }
        };

        let test_location = match self.validation_test_location(location) {
            Ok(test_location) => test_location,
            // Reported against the read/write probe on purpose: this function owns
            // only the physical-access checks, and profile shape has already been
            // reported by the caller. Without a location there is nothing to write
            // to, so the probe is what failed.
            Err(e) => {
                report.push(ValidationCheck::failed(
                    ValidationCheckName::LakekeeperReadWrite,
                    0,
                    e,
                ));
                for name in VENDED_CHECKS {
                    report.skip(name, SKIPPED_PREREQUISITE);
                }
                report.skip(ValidationCheckName::Cleanup, SKIPPED_PREREQUISITE);
                return report.build();
            }
        };
        tracing::debug!("Validating direct read/write access to {test_location}");

        // Direct and vended access run in parallel. Each side reports its own
        // checks so that a failure on one does not mask the other.
        let (direct, vended) = tokio::join!(
            self.direct_read_write_check(&io, &test_location, deadlines),
            self.vended_credentials_checks(credential, &test_location, request_metadata, deadlines),
        );
        report.push(direct);
        report.extend(vended);

        report.push(
            deadlines
                .cleanup(self.validate_cleanup(&io, &test_location))
                .await,
        );
        tracing::debug!("Access validation finished");
        report.build()
    }

    /// The hosts this profile sets for Lakekeeper to connect to, see
    /// [`StorageConnection::configured_hosts`].
    fn configured_hosts(&self) -> Vec<url::Host> {
        self.borrowed_connection().configured_hosts()
    }

    /// Whether the profile vends temporary credentials to clients.
    fn credential_vending_enabled(&self) -> bool {
        match self {
            StorageProfile::S3(profile) => profile.settings.sts_enabled,
            StorageProfile::Stackit(profile) => profile.settings.sts_enabled,
            StorageProfile::Adls(profile) => profile.settings.sas_enabled,
            StorageProfile::OneLake(profile) => profile.settings.sas_enabled,
            StorageProfile::Gcs(profile) => profile.settings.sts_enabled,
            #[cfg(feature = "test-utils")]
            StorageProfile::Memory(_) => false,
        }
    }

    /// `location` if given, else a fresh table location below a fresh namespace.
    fn validation_test_location(
        &self,
        location: Option<&Location>,
    ) -> Result<Location, ValidationError> {
        if let Some(location) = location {
            return Ok(location.clone());
        }
        let namespace_path = NamespacePath::new(vec![NamespaceNameContext {
            name: "test_namespace".to_string(),
            uuid: Uuid::now_v7(),
        }]);
        let tabular_name_context = TabularNameContext {
            name: "test_tabular".to_string(),
            uuid: Uuid::now_v7(),
        };
        let ns_location = self.default_namespace_location(&namespace_path)?;
        Ok(self.default_tabular_location(&ns_location, &tabular_name_context))
    }

    /// The `lakekeeper-read-write` check, with the warehouse's own credential.
    async fn direct_read_write_check(
        &self,
        io: &StorageBackend,
        test_location: &Location,
        deadlines: ProbeDeadlines,
    ) -> ValidationCheck {
        // Timed here, not after the caller's join: otherwise this check would
        // report the slower concurrent branch's wall time.
        let started = Instant::now();
        let name = ValidationCheckName::LakekeeperReadWrite;
        match deadlines
            .probe(self.validate_read_write_lakekeeper(io, test_location))
            .await
        {
            Ok(()) => ValidationCheck::passed(name, elapsed_ms(started)),
            Err(e) => ValidationCheck::failed(name, elapsed_ms(started), e),
        }
    }

    /// The vended-credentials checks, skipped when the profile vends none.
    async fn vended_credentials_checks(
        &self,
        credential: Option<&StorageCredential>,
        test_location: &Location,
        request_metadata: &RequestMetadata,
        deadlines: ProbeDeadlines,
    ) -> Vec<ValidationCheck> {
        if !self.credential_vending_enabled() {
            return VENDED_CHECKS
                .into_iter()
                .map(|name| {
                    ValidationCheck::skipped(
                        name,
                        "Credential vending is not enabled for this storage profile.",
                    )
                })
                .collect();
        }
        self.validate_vended_credentials_access(
            credential,
            test_location,
            request_metadata,
            deadlines,
        )
        .await
    }

    /// Remove everything validation wrote and confirm the location is empty again.
    ///
    /// Reported as its own check: leftover probe files are a real finding on
    /// buckets with restrictive lifecycle or object-lock policies, where write
    /// succeeds but delete does not.
    async fn validate_cleanup(
        &self,
        io: &impl LakekeeperStorage,
        test_location: &Location,
    ) -> ValidationCheck {
        let started = Instant::now();
        tracing::debug!("Cleanup started");
        if let Err(e) = io.remove_all(test_location.as_str()).await {
            tracing::warn!("Cleanup failed after validation: {e}");
            return ValidationCheck::failed(
                ValidationCheckName::Cleanup,
                elapsed_ms(started),
                ValidationError::from(e),
            );
        }
        tracing::debug!("Cleanup finished");

        match is_empty(io, test_location).await {
            Ok(true) => {
                tracing::debug!("Location is empty");
                ValidationCheck::passed(ValidationCheckName::Cleanup, elapsed_ms(started))
            }
            Ok(false) => ValidationCheck::failed(
                ValidationCheckName::Cleanup,
                elapsed_ms(started),
                ValidationError::from(InvalidLocationError::new(
                    test_location.to_string(),
                    "Files are left after remove_all on test location".to_string(),
                )),
            ),
            Err(e) => {
                tracing::info!("Error while checking location is empty: {e}");
                ValidationCheck::failed(ValidationCheckName::Cleanup, elapsed_ms(started), e)
            }
        }
    }

    /// Validate access with vended credentials.
    ///
    /// Returns one check per probe; never fails as a whole.
    async fn validate_vended_credentials_access(
        &self,
        credential: Option<&StorageCredential>,
        test_location: &Location,
        request_metadata: &RequestMetadata,
        deadlines: ProbeDeadlines,
    ) -> Vec<ValidationCheck> {
        tracing::debug!("Validating vended credentials access to: {test_location}");

        // Create a sub-location for testing vended credentials access
        let mut sub_location = test_location.clone();
        sub_location.without_trailing_slash().push("vended-test");

        let tabular_info = TabularInfo {
            warehouse_id: WarehouseId::new_random(),
            namespace_id: NamespaceId::new_random(),
            namespace_version: NamespaceVersion::new(0),
            warehouse_version: WarehouseVersion::new(0),
            requested_ident: TableIdent::new(
                NamespaceIdent::new("vended-test".to_string()),
                "tbl".to_string(),
            ),
            canonical_ident: TableIdent::new(
                NamespaceIdent::new("vended-test".to_string()),
                "tbl".to_string(),
            ),
            tabular_id: TableId::new_random(),
            location: test_location.clone(),
            metadata_location: None,
            protected: false,
            properties: HashMap::new(),
            updated_at: None,
        };

        let issue_started = Instant::now();
        let sts_storage = deadlines
            .probe(self.issue_vended_credentials(
                credential,
                &sub_location,
                request_metadata,
                &tabular_info,
            ))
            .await;
        let sts_storage = match sts_storage {
            Ok(sts_storage) => sts_storage,
            Err(e) => {
                return vec![
                    ValidationCheck::failed(
                        ValidationCheckName::VendedCredentialsIssued,
                        elapsed_ms(issue_started),
                        e,
                    ),
                    ValidationCheck::skipped(
                        ValidationCheckName::VendedCredentialsReadWrite,
                        SKIPPED_PREREQUISITE,
                    ),
                    ValidationCheck::skipped(
                        ValidationCheckName::VendedCredentialsScopeEnforced,
                        SKIPPED_PREREQUISITE,
                    ),
                ];
            }
        };
        let issue_check = ValidationCheck::passed(
            ValidationCheckName::VendedCredentialsIssued,
            elapsed_ms(issue_started),
        );

        tracing::debug!(
            "Validating read/write access to sub-location: {sub_location} and forbidden access to parent location: {test_location} using vended credentials"
        );

        // Run both validations in parallel
        let read_write_validation = async {
            let started = Instant::now();
            // Explained before `probe` converts the error, which drops the
            // storage's HTTP status.
            let result = deadlines
                .probe(async {
                    self.validate_read_write_lakekeeper(&sts_storage, &sub_location)
                        .await
                        .map_err(|e| self.explain_vended_access_failure(e))
                })
                .await;
            (elapsed_ms(started), result)
        };
        let no_write_validation = async {
            let started = Instant::now();
            let result = deadlines
                .probe(self.validate_no_write_access_lakekeeper(&sts_storage, test_location))
                .await;
            (elapsed_ms(started), result)
        };

        let ((rw_ms, read_write_result), (nw_ms, no_write_result)) =
            tokio::join!(read_write_validation, no_write_validation);

        // Both are reported independently — the no-write failure means downscoped
        // credentials were over-permissive, which is a security signal that must
        // not be hidden by an unrelated read/write failure.
        if let (Err(rw), Err(nw)) = (&read_write_result, &no_write_result) {
            tracing::warn!(
                "Both vended-credentials validations failed. Read/write: {rw:?}. No-write: {nw:?}"
            );
        }

        let mut checks = ReportBuilder::new();
        checks.push(issue_check);
        checks.record_timed(
            ValidationCheckName::VendedCredentialsReadWrite,
            rw_ms,
            read_write_result,
        );
        checks.record_timed(
            ValidationCheckName::VendedCredentialsScopeEnforced,
            nw_ms,
            no_write_result,
        );
        checks.build().checks
    }

    /// Advice for a failed read/write probe with vended credentials, where the
    /// storage's answer has a known cause on this storage type.
    fn explain_vended_access_failure(&self, error: ValidationError) -> ValidationError {
        match self {
            StorageProfile::OneLake(profile) => profile.explain_vended_access_failure(error),
            _ => error,
        }
    }

    /// Issue downscoped credentials for `sub_location` and build a storage client from them.
    async fn issue_vended_credentials(
        &self,
        credential: Option<&StorageCredential>,
        sub_location: &Location,
        request_metadata: &RequestMetadata,
        tabular_info: &TabularInfo<TableId>,
    ) -> Result<StorageBackend, ValidationError> {
        let vended_config = self
            .generate_backend_table_config(
                DataAccess {
                    remote_signing: false,
                    vended_credentials: true,
                }
                .into(),
                credential,
                sub_location,
                StoragePermissions::ReadWriteDelete,
                // The following arguments are used only for generating the remote signing configuration
                // and are not used in the vended credentials case.
                request_metadata,
                tabular_info,
            )
            .await?
            .into_response_config();

        Ok(match &self {
            StorageProfile::S3(_) => {
                tracing::debug!("Building S3 storage from vended credentials.");
                s3::lakekeeper_io_from_vended_table_config(&vended_config)
                    .await?
                    .into()
            }
            StorageProfile::Adls(profile) => {
                tracing::debug!("Building ADLS storage from vended credentials.");
                profile
                    .connection
                    .lakekeeper_io_from_vended_table_config(&vended_config)
                    .await?
                    .into()
            }
            StorageProfile::Stackit(_) => {
                tracing::debug!("Building STACKIT storage from vended credentials.");
                s3::lakekeeper_io_from_vended_table_config(&vended_config)
                    .await?
                    .into()
            }
            StorageProfile::OneLake(profile) => {
                tracing::debug!("Building `OneLake` storage from vended credentials.");
                profile
                    .connection
                    .lakekeeper_io_from_vended_table_config(&vended_config)
                    .await?
                    .into()
            }
            StorageProfile::Gcs(_) => {
                tracing::debug!("Building GCS storage from vended credentials.");
                gcs::lakekeeper_io_from_vended_table_config(&vended_config)
                    .await?
                    .into()
            }
            #[cfg(feature = "test-utils")]
            StorageProfile::Memory(_) => {
                unreachable!("Local profile does not support vended credentials access validation")
            }
        })
    }

    async fn validate_read_write_lakekeeper(
        &self,
        io: &impl LakekeeperStorage,
        test_location: &Location,
    ) -> Result<(), ValidationError> {
        let compression_codec = CompressionCodec::Gzip;

        let metadata_location = self.default_metadata_location(
            test_location,
            &compression_codec,
            uuid::Uuid::now_v7(),
            0,
        );
        let mut test_file_write = metadata_location.parent();
        test_file_write.push("test");
        let mut test_file_write = test_file_write.parent();
        test_file_write.push("test");
        tracing::debug!("Validating access to: {}", test_file_write);

        // Test write
        crate::server::io::write_file(io, &test_file_write, "test", compression_codec)
            .await
            .map_err(|e| {
                tracing::info!("Error while writing file: {e:?}");
                ValidationError::from(e)
            })?;

        // Test read
        let _ = crate::server::io::read_file(io, &test_file_write, compression_codec)
            .await
            .map_err(|e| {
                tracing::info!("Error while reading file: {e:?}");
                ValidationError::from(e)
            })?;

        // Test delete
        crate::server::io::delete_file(io, &test_file_write)
            .await
            .map_err(|e| {
                tracing::info!("Error while deleting file: {e:?}");
                ValidationError::from(e)
            })?;

        tracing::debug!(
            "Successfully wrote, read and deleted file at: {}",
            test_file_write
        );

        Ok(())
    }

    /// Validate that we cannot write to a location with the given credentials.
    ///
    /// # Errors
    /// Fails if we can write to the location (which should not be allowed).
    async fn validate_no_write_access_lakekeeper(
        &self,
        io: &impl LakekeeperStorage,
        test_location: &Location,
    ) -> Result<(), ValidationError> {
        let compression_codec = CompressionCodec::Gzip;

        let mut test_file_write = self.default_metadata_location(
            test_location,
            &compression_codec,
            uuid::Uuid::now_v7(),
            0,
        );
        test_file_write.pop().push("forbidden-write-test");

        tracing::debug!(
            "Validating that write access is denied to: {}",
            test_file_write
        );

        match crate::server::io::write_file(
            io,
            &test_file_write,
            "forbidden-content",
            compression_codec,
        )
        .await
        {
            Ok(()) => {
                // Should not have been able to write — try to clean up the rogue file.
                if let Err(e) = crate::server::io::delete_file(io, &test_file_write).await {
                    tracing::warn!(
                        "Failed to delete rogue validation file at {test_file_write} (creds were over-permissive on write but cleanup failed): {e:?}"
                    );
                }
                return Err(CredentialsError::ShortTermCredential {
                    reason: "Downscoped credentials allow write access to parent location."
                        .to_string(),
                    source: None,
                }
                .into());
            }
            Err(e) => {
                tracing::debug!(
                    "Write correctly failed for forbidden location: {test_file_write} ({e:?})"
                );
            }
        }

        Ok(())
    }

    /// Try to convert the storage profile into an S3 profile.
    ///
    /// # Errors
    /// Fails if the profile is not an S3 profile.
    pub fn try_into_s3(self) -> Result<S3Profile, UnexpectedStorageType> {
        match self {
            Self::S3(profile) => Ok(profile),
            _ => Err(UnexpectedStorageType {
                is: self.storage_type(),
                to: "s3",
            }),
        }
    }

    /// Try to convert the storage profile into a generic ADLS profile.
    ///
    /// # Errors
    /// Fails if the profile is not a generic ADLS profile.
    pub fn try_into_generic_adls(self) -> Result<GenericAdlsProfile, UnexpectedStorageType> {
        match self {
            Self::Adls(profile) => Ok(profile),
            _ => Err(UnexpectedStorageType {
                is: self.storage_type(),
                to: "adls",
            }),
        }
    }

    /// Try to convert the storage profile into a `OneLake` profile.
    ///
    /// # Errors
    /// Fails if the profile is not a `OneLake` profile.
    pub fn try_into_onelake(self) -> Result<OneLakeProfile, UnexpectedStorageType> {
        match self {
            Self::OneLake(profile) => Ok(profile),
            _ => Err(UnexpectedStorageType {
                is: self.storage_type(),
                to: "onelake",
            }),
        }
    }

    #[must_use]
    /// Check whether the location of this storage profile is overlapping
    /// with the given storage profile.
    /// This check is only an indication and does not guarantee no overlap.
    pub fn is_overlapping_location(&self, other: &StorageProfile) -> bool {
        self.borrowed_connection()
            .is_overlapping_location(other.borrowed_connection())
    }

    #[must_use]
    /// Check whether the location is allowed for the storage profile.
    ///
    /// Allowed locations are sublocation of the base location.
    pub fn is_allowed_location(&self, other: &Location) -> bool {
        self.require_allowed_location(other).is_ok()
    }

    /// Require that the location is allowed for the storage profile: below its base location,
    /// with a scheme the profile accepts and a path its storage can address.
    ///
    /// # Errors
    /// Fails with `InvalidLocation`, naming the reason, if the location is not allowed.
    pub fn require_allowed_location(&self, other: &Location) -> Result<(), ErrorModel> {
        let invalid = |message: String| ErrorModel::bad_request(message, "InvalidLocation", None);
        let mut base_location = self
            .base_location()
            .map_err(|e| ErrorModel::from(ValidationError::from(e)))?;

        if let StorageProfile::S3(profile) = self {
            // For s3 locations we allow optionally in addition to s3:// prefixes
            // also s3a:// and other custom variants.
            let other_scheme = other.scheme();
            if !profile.is_allowed_schema(other_scheme) {
                return Err(invalid(format!(
                    "Location {other} uses the scheme `{other_scheme}`, which the S3 storage profile does not allow."
                )));
            }
            if other_scheme != base_location.scheme() {
                base_location.set_scheme_unchecked_mut(other_scheme);
            }
        }

        if let StorageProfile::Adls(profile) = self {
            let other_scheme = other.scheme();
            if !profile.is_allowed_schema(other_scheme) {
                return Err(invalid(format!(
                    "Location {other} uses the scheme `{other_scheme}`, which the ADLS storage profile does not allow."
                )));
            }
            if other_scheme != base_location.scheme() {
                base_location.set_scheme_unchecked_mut(other_scheme);
            }
        }

        if let StorageProfile::OneLake(profile) = self {
            let other_scheme = other.scheme();
            if !profile.is_allowed_schema(other_scheme) {
                return Err(invalid(format!(
                    "Location {other} uses the scheme `{other_scheme}`, which the `OneLake` storage profile does not allow."
                )));
            }
            // OneLake collapses any `%XX` escape in the blob path to its
            // decoded character somewhere in its request-handling pipeline.
            // The user-delegation-key-signed canonical never matches the
            // collapsed form, so vended SAS for such paths fails with
            // `401 Access token validation failed`. Reject up-front rather
            // than create unreachable tables.
            if let Some(segment) = other.path_segments().into_iter().find(|s| s.contains('%')) {
                return Err(invalid(format!(
                    "Location {other} has the path segment `{segment}` with a `%`: `OneLake` decodes `%XX` escapes, so vended credentials would not work for it."
                )));
            }
            // Base location is always `abfss://` for OneLake; no scheme rewrite needed.
        }

        if matches!(self, StorageProfile::Adls(_) | StorageProfile::OneLake(_)) {
            AdlsLocation::try_from_location(other, true)
                .map_err(|e| ErrorModel::from(ValidationError::from(e)))?;
        }

        base_location.with_trailing_slash();
        if other == &base_location || !other.is_sublocation_of(&base_location) {
            return Err(invalid(format!(
                "Location {other} is not a valid sublocation of the storage profile {base_location}."
            )));
        }
        Ok(())
    }

    #[must_use]
    /// Get the default metadata location for the storage profile.
    pub fn default_metadata_location(
        &self,
        table_location: &Location,
        compression_codec: &CompressionCodec,
        metadata_id: uuid::Uuid,
        metadata_count: usize,
    ) -> Location {
        let filename_extension_compression = compression_codec.as_file_extension();
        let filename = format!(
            "{metadata_count:05}-{metadata_id}{filename_extension_compression}.metadata.json",
        );
        let mut l = table_location.clone();

        l.without_trailing_slash().extend(&["metadata", &filename]);
        l
    }

    /// Get the default tabular location for the storage profile.
    #[must_use]
    pub fn default_tabular_location(
        &self,
        namespace_location: &Location,
        tabular_name_context: &TabularNameContext,
    ) -> Location {
        let mut location = namespace_location.clone();

        let layout = self.layout().unwrap_or_else(|| &DEFAULT_LAYOUT);

        let segment = layout.render_tabular_segment(tabular_name_context);
        location.without_trailing_slash().push(&segment);
        location
    }

    #[must_use]
    pub fn layout(&self) -> Option<&StorageLayout> {
        match self {
            StorageProfile::S3(profile) => profile.settings.storage_layout.as_ref(),
            StorageProfile::Stackit(profile) => profile.settings.storage_layout.as_ref(),
            StorageProfile::Adls(profile) => profile.settings.storage_layout.as_ref(),
            StorageProfile::OneLake(profile) => profile.settings.storage_layout.as_ref(),
            StorageProfile::Gcs(profile) => profile.settings.storage_layout.as_ref(),
            #[cfg(feature = "test-utils")]
            StorageProfile::Memory(profile) => profile.settings.storage_layout.as_ref(),
        }
    }
}

#[cfg(feature = "test-utils")]
impl Default for MemoryProfile {
    fn default() -> Self {
        Self {
            connection: MemoryConnection {
                base_location: <Location as std::str::FromStr>::from_str(
                    format!("memory://test-{}", uuid::Uuid::new_v4()).as_str(),
                )
                .expect("Failed to create temporary directory location")
                .to_string(),
            },
            settings: MemoryStorageSettings {
                storage_layout: None,
            },
        }
    }
}

/// Storage secret for a warehouse.
// This is a two-level union: `type` selects s3/stackit/az/gcs here, and
// `credential-type` then selects within `S3Credential` / `StackitCredential` /
// `AzCredential` / `GcsCredential`, which are unions in their own right. On the
// wire that is `{"type": "s3", "credential-type": "access-key", ...}`.
//
// Nested unions cannot survive into a generated client, so `api_doc()`
// multiplies the two levels out into ten flat leaves — see
// `expand_unions_composing_unions`. Adding a credential variant here needs no
// change there; the expansion is derived.
//
// One constraint to be aware of when adding variants: the expansion can only
// emit a usable union while a single property still identifies a leaf, and the
// only one that does is `credential-type` (`type` alone maps `s3` to four
// leaves). Reusing a `credential-type` value under a different `type` would
// leave no valid discriminator, and the pass then deliberately skips the union
// rather than emit something misleading — downstream generators would need
// their own preprocessing again.
#[derive(Debug, Hash, Clone, PartialEq, Eq, Serialize, Deserialize, derive_more::From)]
#[cfg_attr(feature = "open-api", derive(utoipa::ToSchema))]
#[serde(tag = "type")]
pub enum StorageCredential {
    /// Credentials for S3 storage
    ///
    /// Example payload in the code-snippet below:
    ///
    /// ```
    /// use lakekeeper::service::storage::StorageCredential;
    /// let cred: StorageCredential = serde_json::from_str(r#"{
    ///     "type": "s3",
    ///     "credential-type": "access-key",
    ///     "access-key-id": "minio-root-user",
    ///     "secret-access-key": "minio-root-password"
    ///   }"#).unwrap();
    /// ```
    #[serde(rename = "s3")]
    #[cfg_attr(feature = "open-api", schema(title = "StorageCredentialS3"))]
    S3(S3Credential),
    /// Credentials for STACKIT Object Storage.
    ///
    /// Example payload:
    ///
    /// ```
    /// use lakekeeper::service::storage::StorageCredential;
    /// let cred: StorageCredential = serde_json::from_str(r#"{
    ///     "type": "stackit",
    ///     "credential-type": "stackit-access-key",
    ///     "access-key-id": "...",
    ///     "secret-access-key": "..."
    ///   }"#).unwrap();
    /// ```
    #[serde(rename = "stackit")]
    #[cfg_attr(feature = "open-api", schema(title = "StorageCredentialStackit"))]
    Stackit(StackitCredential),
    /// Credentials for Az storage
    ///
    /// Example payload:
    ///
    /// ```
    /// use lakekeeper::service::storage::StorageCredential;
    /// let cred: StorageCredential = serde_json::from_str(r#"{
    ///     "type": "az",
    ///     "credential-type": "client-credentials",
    ///     "client-id": "...",
    ///     "client-secret": "...",
    ///     "tenant-id": "..."
    ///   }"#).unwrap();
    /// ```
    #[serde(rename = "az")]
    #[cfg_attr(feature = "open-api", schema(title = "StorageCredentialAz"))]
    Az(AzCredential),
    /// Credentials for GCS storage
    ///
    /// Example payload in the code-snippet below:
    ///
    /// ```
    /// use lakekeeper::service::storage::StorageCredential;
    /// let cred: StorageCredential = serde_json::from_str(r#"{
    ///     "type": "gcs",
    ///     "credential-type": "service-account-key",
    ///     "key": {
    ///       "type": "service_account",
    ///       "project_id": "example-project-1234",
    ///       "private_key_id": "....",
    ///       "private_key": "-----BEGIN PRIVATE KEY-----\n.....\n-----END PRIVATE KEY-----\n",
    ///       "client_email": "abc@example-project-1234.iam.gserviceaccount.com",
    ///       "client_id": "123456789012345678901",
    ///       "auth_uri": "https://accounts.google.com/o/oauth2/auth",
    ///       "token_uri": "https://oauth2.googleapis.com/token",
    ///       "auth_provider_x509_cert_url": "https://www.googleapis.com/oauth2/v1/certs",
    ///       "client_x509_cert_url": "https://www.googleapis.com/robot/v1/metadata/x509/abc%example-project-1234.iam.gserviceaccount.com",
    ///       "universe_domain": "googleapis.com"
    ///     }
    /// }"#).unwrap();
    /// ```
    ///
    #[serde(rename = "gcs")]
    #[cfg_attr(feature = "open-api", schema(title = "StorageCredentialGcs"))]
    Gcs(GcsCredential),
}

/// The type of storage credential configured for a warehouse, without secret values.
///
/// This is returned in API responses so clients know which credential type
/// was selected (e.g. to restore radio button state in the UI).
#[derive(Debug, Hash, Copy, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[cfg_attr(feature = "open-api", derive(utoipa::ToSchema))]
#[serde(tag = "type", content = "credential-type", rename_all = "kebab-case")]
pub enum StorageCredentialType {
    /// S3 credential type
    #[serde(rename = "s3")]
    S3(S3CredentialType),
    /// Azure credential type
    #[serde(rename = "az")]
    Az(AzCredentialType),
    /// GCS credential type
    #[serde(rename = "gcs")]
    Gcs(GcsCredentialType),
    /// STACKIT credential type
    #[serde(rename = "stackit")]
    Stackit(StackitCredentialType),
}

/// The type of STACKIT credential.
#[derive(Debug, Hash, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[cfg_attr(feature = "open-api", derive(utoipa::ToSchema))]
#[serde(rename_all = "kebab-case")]
pub enum StackitCredentialType {
    // Matches `StackitCredential::AccessKey`.
    #[serde(rename = "stackit-access-key", alias = "access-key")]
    AccessKey,
}

/// The type of S3 credential.
#[derive(Debug, Hash, Copy, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[cfg_attr(feature = "open-api", derive(utoipa::ToSchema))]
#[serde(rename_all = "kebab-case")]
pub enum S3CredentialType {
    AccessKey,
    AwsSystemIdentity,
    CloudflareR2,
    AliyunOss,
}

/// The type of Azure credential.
#[derive(Debug, Hash, Copy, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[cfg_attr(feature = "open-api", derive(utoipa::ToSchema))]
#[serde(rename_all = "kebab-case")]
pub enum AzCredentialType {
    ClientCredentials,
    SharedAccessKey,
    AzureSystemIdentity,
}

/// The type of GCS credential.
#[derive(Debug, Hash, Copy, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[cfg_attr(feature = "open-api", derive(utoipa::ToSchema))]
#[serde(rename_all = "kebab-case")]
pub enum GcsCredentialType {
    ServiceAccountKey,
    GcpSystemIdentity,
}

impl StorageCredential {
    /// Returns the credential type discriminant without secret values.
    #[must_use]
    pub fn credential_type(&self) -> StorageCredentialType {
        match self {
            StorageCredential::S3(s3) => StorageCredentialType::S3(match s3 {
                S3Credential::AccessKey(_) => S3CredentialType::AccessKey,
                S3Credential::AwsSystemIdentity(_) => S3CredentialType::AwsSystemIdentity,
                S3Credential::CloudflareR2(_) => S3CredentialType::CloudflareR2,
                S3Credential::AliyunOss(_) => S3CredentialType::AliyunOss,
            }),
            StorageCredential::Az(az) => StorageCredentialType::Az(match az {
                AzCredential::ClientCredentials { .. } => AzCredentialType::ClientCredentials,
                AzCredential::SharedAccessKey { .. } => AzCredentialType::SharedAccessKey,
                AzCredential::AzureSystemIdentity {} => AzCredentialType::AzureSystemIdentity,
            }),
            StorageCredential::Gcs(gcs) => StorageCredentialType::Gcs(match gcs {
                GcsCredential::ServiceAccountKey { .. } => GcsCredentialType::ServiceAccountKey,
                GcsCredential::GcpSystemIdentity {} => GcsCredentialType::GcpSystemIdentity,
            }),
            StorageCredential::Stackit(stackit) => StorageCredentialType::Stackit(match stackit {
                StackitCredential::AccessKey(_) => StackitCredentialType::AccessKey,
            }),
        }
    }
}

#[derive(Debug, Hash, Copy, Clone, PartialEq, derive_more::From)]
enum StorageCredentialBorrowed<'a> {
    S3(&'a S3Credential),
    Az(&'a AzCredential),
    Gcs(&'a GcsCredential),
}

impl SecretInStorage for StorageCredential {}

impl StorageCredential {
    #[must_use]
    pub fn storage_type(&self) -> &'static str {
        match self {
            StorageCredential::S3(_) => "s3",
            StorageCredential::Stackit(_) => "stackit",
            StorageCredential::Az(_) => "adls",
            StorageCredential::Gcs(_) => "gcs",
        }
    }

    /// Try to convert the credential into an S3 credential.
    ///
    /// # Errors
    /// Fails if the credential is not an S3 credential.
    pub fn try_to_s3(&self) -> Result<&S3Credential, UnexpectedStorageType> {
        match self {
            Self::S3(profile) => Ok(profile),
            _ => Err(UnexpectedStorageType {
                is: self.storage_type(),
                to: "s3",
            }),
        }
    }

    /// Try to convert the credential into a STACKIT credential.
    ///
    /// # Errors
    /// Fails if the credential is not a STACKIT credential.
    pub fn try_to_stackit(&self) -> Result<&StackitCredential, UnexpectedStorageType> {
        match self {
            Self::Stackit(credential) => Ok(credential),
            _ => Err(UnexpectedStorageType {
                is: self.storage_type(),
                to: "stackit",
            }),
        }
    }

    /// Try to convert the credential into an Az credential.
    ///
    /// # Errors
    /// Fails if the credential is not an Az credential.
    pub fn try_to_az(&self) -> Result<&AzCredential, UnexpectedStorageType> {
        match self {
            Self::Az(profile) => Ok(profile),
            _ => Err(UnexpectedStorageType {
                is: self.storage_type(),
                to: "adls",
            }),
        }
    }

    /// Try to convert the credential into an Gcs credential.
    ///
    ///  # Errors
    /// Fails if the credential is not an Gcs credential.
    pub fn try_to_gcs(&self) -> Result<&GcsCredential, UnexpectedStorageType> {
        match self {
            Self::Gcs(profile) => Ok(profile),
            _ => Err(UnexpectedStorageType {
                is: self.storage_type(),
                to: "gcs",
            }),
        }
    }
}

/// `credential` read with `as_type`, such as [`StorageCredential::try_to_s3`].
///
/// # Errors
/// Fails if `credential` belongs to another storage type.
fn credential_as<'a, T>(
    credential: Option<&'a StorageCredential>,
    as_type: fn(&'a StorageCredential) -> Result<&'a T, UnexpectedStorageType>,
) -> Result<Option<&'a T>, CredentialsError> {
    credential
        .map(as_type)
        .transpose()
        .map_err(CredentialsError::from)
}

/// [`credential_as`] for a storage type that needs a credential.
///
/// # Errors
/// Fails if `credential` is missing or belongs to another storage type.
fn required_credential_as<'a, T>(
    credential: Option<&'a StorageCredential>,
    storage_type: &str,
    as_type: fn(&'a StorageCredential) -> Result<&'a T, UnexpectedStorageType>,
) -> Result<&'a T, CredentialsError> {
    credential_as(credential, as_type)?
        .ok_or_else(|| CredentialsError::MissingCredential(storage_type.to_string()))
}

pub fn join_location(
    prefix: &str,
    path: &str,
) -> std::result::Result<Location, LocationParseError> {
    Location::from_str(&format!("{prefix}://{path}"))
}

pub(crate) async fn is_empty(
    io: &impl LakekeeperStorage,
    location: &Location,
) -> Result<bool, ValidationError> {
    tracing::debug!("Checking location is empty: {location}");

    let is_empty = io
        .is_directory_empty(location.as_str())
        .await
        .map_err(|e| {
            tracing::debug!("Checking location `{location}` failed: {e}");
            ValidationError::from(IOErrorExt::from(e))
        })?;
    if !is_empty {
        tracing::debug!("Location `{location}` is not empty");
    }
    Ok(is_empty)
}

#[cfg(test)]
mod validate_access_report_tests {
    use super::*;
    use crate::{
        request_metadata::RequestMetadata,
        service::storage::{
            AzCredential,
            s3::{S3AccessKeyCredential, S3Profile},
            validation::{ValidationCheckName, ValidationCheckStatus},
        },
    };

    /// A profile pointing at a port nothing listens on: the client builds fine,
    /// every request fails. Exercises the failure branch without a live backend.
    fn unreachable_s3_profile() -> (StorageProfile, StorageCredential) {
        let profile: StorageProfile = S3Profile::builder()
            .connection(
                S3Connection::builder()
                    .bucket("test-bucket".to_string())
                    .key_prefix("validation".to_string())
                    .region("local".to_string())
                    .endpoint("http://127.0.0.1:1".parse().expect("valid url"))
                    .path_style_access(true)
                    .flavor(S3Flavor::S3Compat)
                    .build(),
            )
            .settings(S3StorageSettings::builder().sts_enabled(false).build())
            .build()
            .into();
        let credential: StorageCredential = S3Credential::AccessKey(S3AccessKeyCredential {
            access_key_id: "minioadmin".to_string(),
            secret_access_key: "minioadmin".to_string(),
            external_id: None,
        })
        .into();
        (profile, credential)
    }

    fn status_of(report: &ValidationReport, name: ValidationCheckName) -> ValidationCheckStatus {
        report
            .checks
            .iter()
            .find(|c| c.name == name)
            .unwrap_or_else(|| panic!("missing check {name}"))
            .status
    }

    /// Storage that accepts connections and never answers, so every request hangs.
    async fn stalled_s3_profile() -> (StorageProfile, StorageCredential) {
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();
        tokio::spawn(async move {
            let mut held = Vec::new();
            while let Ok((socket, _)) = listener.accept().await {
                held.push(socket);
            }
        });
        let (profile, credential) = unreachable_s3_profile();
        let StorageProfile::S3(mut profile) = profile else {
            unreachable!()
        };
        profile.connection.endpoint = Some(format!("http://{addr}").parse().unwrap());
        (profile.into(), credential)
    }

    #[tokio::test]
    async fn stalled_storage_is_reported_within_the_request_limit() {
        let (mut profile, credential) = stalled_s3_profile().await;
        profile.normalize(Some(&credential)).expect("well-formed");
        // Arrived 24s ago against the 30s default: the probes' two thirds are
        // spent, and one second of cleanup time remains.
        let received_at = tokio::time::Instant::now()
            .checked_sub(Duration::from_secs(24))
            .unwrap();
        let request = RequestMetadata::new_unauthenticated().with_received_at(received_at);

        let started = std::time::Instant::now();
        let report = profile
            .validate_access_report(Some(&credential), None, &request)
            .await;
        assert!(
            started.elapsed() < Duration::from_secs(4),
            "{:?}",
            started.elapsed()
        );

        let error_of = |name| {
            report
                .checks
                .iter()
                .find(|c| c.name == name)
                .and_then(|c| c.error.as_ref())
                .map(|e| e.message.clone())
                .unwrap_or_default()
        };
        assert!(
            report.checks.iter().any(|c| c
                .error
                .as_ref()
                .is_some_and(|e| e.message.contains("probe time limit"))),
            "{:?}",
            report.checks
        );
        assert!(
            error_of(ValidationCheckName::Cleanup).contains("cleanup time limit"),
            "{:?}",
            report.checks
        );
        // A check that ran out of time names the host the profile points to.
        assert!(
            error_of(ValidationCheckName::Cleanup)
                .ends_with(" The storage profile points to `127.0.0.1`."),
            "{:?}",
            report.checks
        );
    }

    #[tokio::test]
    async fn unreachable_storage_names_its_endpoint() {
        let (mut profile, credential) = unreachable_s3_profile();
        profile.normalize(Some(&credential)).expect("well-formed");

        let error = profile
            .validate_access(
                Some(&credential),
                None,
                &RequestMetadata::new_unauthenticated(),
            )
            .await
            .expect_err("nothing listens on the endpoint");

        assert!(
            error.message.ends_with(
                " Lakekeeper got no response from the storage. The storage profile points to \
                 `127.0.0.1`. Check that these hosts resolve and that no firewall or egress rule \
                 of this server blocks them."
            ),
            "{}",
            error.message
        );
    }

    #[test]
    fn configured_hosts_name_each_host_once() {
        let s3 = |path_style_access: bool| -> StorageProfile {
            S3Profile::builder()
                .connection(
                    S3Connection::builder()
                        .bucket("test-bucket".to_string())
                        .region("local".to_string())
                        .endpoint("https://minio.example.com:9000".parse().unwrap())
                        .sts_endpoint("https://minio.example.com:9000/sts".parse().unwrap())
                        .path_style_access(path_style_access)
                        .flavor(S3Flavor::S3Compat)
                        .build(),
                )
                .settings(S3StorageSettings::builder().sts_enabled(true).build())
                .build()
                .into()
        };
        let domain = |host: &str| url::Host::Domain(host.to_string());
        assert_eq!(s3(true).configured_hosts(), [domain("minio.example.com")]);
        // With virtual-hosted addressing, the bucket has a host of its own.
        assert_eq!(
            s3(false).configured_hosts(),
            [
                domain("test-bucket.minio.example.com"),
                domain("minio.example.com")
            ]
        );

        let adls: StorageProfile = GenericAdlsProfile {
            connection: AdlsConnection {
                filesystem: "filesystem".to_string(),
                key_prefix: None,
                account_name: "account".to_string(),
                authority_host: Some("https://login.example.com".parse().unwrap()),
                host: Some("dfs.example.com".to_string()),
            },
            settings: AdlsStorageSettings {
                sas_token_validity_seconds: None,
                allow_alternative_protocols: false,
                sas_enabled: true,
                storage_layout: None,
            },
        }
        .into();
        assert_eq!(
            adls.configured_hosts(),
            [
                url::Host::Domain("account.dfs.example.com".to_string()),
                url::Host::Domain("login.example.com".to_string()),
            ]
        );
    }

    #[tokio::test]
    async fn the_report_accounts_for_the_warning_checks() {
        let profile = StorageProfile::Memory(MemoryProfile::default());
        let report = profile
            .validate_access_report(None, None, &RequestMetadata::new_unauthenticated())
            .await;
        for name in [
            ValidationCheckName::CorsOriginAllowed,
            ValidationCheckName::BucketAccessRestricted,
        ] {
            assert_eq!(
                status_of(&report, name),
                ValidationCheckStatus::Skipped,
                "{name}"
            );
        }
    }

    #[tokio::test]
    async fn unreachable_storage_is_a_cors_warning_not_a_failure() {
        let (mut profile, credential) = unreachable_s3_profile();
        // The SQL page, and so the CORS check, needs vended credentials.
        if let StorageProfile::S3(s3) = &mut profile {
            s3.settings.sts_enabled = true;
        }
        profile
            .normalize(Some(&credential))
            .expect("profile is well-formed");
        let report = profile
            .validate_access_report(
                Some(&credential),
                None,
                &RequestMetadata::new_unauthenticated(),
            )
            .await;
        assert_eq!(
            status_of(&report, ValidationCheckName::CorsOriginAllowed),
            ValidationCheckStatus::Warning
        );
    }

    #[tokio::test]
    async fn unreachable_storage_fails_the_probe_and_skips_vending() {
        let (mut profile, credential) = unreachable_s3_profile();
        profile
            .normalize(Some(&credential))
            .expect("profile is well-formed");

        let report = profile
            .validate_access_report(
                Some(&credential),
                None,
                &RequestMetadata::new_unauthenticated(),
            )
            .await;

        assert!(!report.valid, "{:?}", report.checks);
        // The client builds even when the endpoint is dead — the failure has to
        // show up on the probe, not on construction.
        assert_eq!(
            status_of(&report, ValidationCheckName::StorageClientInitialized),
            ValidationCheckStatus::Passed
        );
        assert_eq!(
            status_of(&report, ValidationCheckName::LakekeeperReadWrite),
            ValidationCheckStatus::Failed
        );
        // sts_enabled = false, so vending is not applicable rather than broken.
        for name in [
            ValidationCheckName::VendedCredentialsIssued,
            ValidationCheckName::VendedCredentialsReadWrite,
            ValidationCheckName::VendedCredentialsScopeEnforced,
        ] {
            assert_eq!(
                status_of(&report, name),
                ValidationCheckStatus::Skipped,
                "{name}"
            );
        }

        // Every failed check must carry an error, and the collapse used by
        // create/update must name the check that failed first.
        for check in report.checks.iter().filter(|c| c.is_failed()) {
            assert!(check.error.is_some(), "{} has no error", check.name);
        }
        let error = report.into_result().expect_err("report has failures");
        assert!(
            error
                .message
                .starts_with("Storage validation failed [lakekeeper-read-write]:"),
            "{}",
            error.message
        );
    }

    #[tokio::test]
    async fn every_check_is_reported_exactly_once_on_the_failure_path() {
        let (mut profile, credential) = unreachable_s3_profile();
        profile.normalize(Some(&credential)).expect("well-formed");

        let report = profile
            .validate_access_report(
                Some(&credential),
                None,
                &RequestMetadata::new_unauthenticated(),
            )
            .await;

        // `validate_access_report` owns exactly the storage-side checks.
        let names: Vec<_> = report.checks.iter().map(|c| c.name).collect();
        assert_eq!(names, STORAGE_CHECKS, "unexpected checks or order");
    }

    #[tokio::test]
    async fn backend_init_failure_skips_the_bucket_access_check() {
        let profile = StorageProfile::Stackit(
            super::stackit::StackitProfile::builder()
                .connection(
                    StackitConnection::builder()
                        .bucket("my-bucket".to_string())
                        .region("eu01".to_string())
                        .build(),
                )
                .credentials_group_urn(
                    "urn:sgws:identity::12345678901234567890:group/credentials-group-a1b2c3"
                        .to_string(),
                )
                .settings(StackitStorageSettings::builder().build())
                .build(),
        );
        let wrong_credential: StorageCredential = AzCredential::SharedAccessKey {
            key: "x".to_string(),
        }
        .into();

        let report = profile
            .validate_access_report(
                Some(&wrong_credential),
                None,
                &RequestMetadata::new_unauthenticated(),
            )
            .await;

        assert_eq!(
            status_of(&report, ValidationCheckName::StorageClientInitialized),
            ValidationCheckStatus::Failed
        );
        assert_eq!(
            status_of(&report, ValidationCheckName::BucketAccessRestricted),
            ValidationCheckStatus::Skipped
        );
    }

    #[tokio::test]
    async fn backend_init_failure_skips_every_downstream_check() {
        // A credential of the wrong storage type: the client cannot be built at all.
        let (profile, _) = unreachable_s3_profile();
        let wrong_credential: StorageCredential = AzCredential::SharedAccessKey {
            key: "x".to_string(),
        }
        .into();

        let report = profile
            .validate_access_report(
                Some(&wrong_credential),
                None,
                &RequestMetadata::new_unauthenticated(),
            )
            .await;

        assert!(!report.valid, "{:?}", report.checks);
        assert_eq!(
            status_of(&report, ValidationCheckName::StorageClientInitialized),
            ValidationCheckStatus::Failed
        );
        for name in [
            ValidationCheckName::LakekeeperReadWrite,
            ValidationCheckName::VendedCredentialsIssued,
            ValidationCheckName::VendedCredentialsReadWrite,
            ValidationCheckName::VendedCredentialsScopeEnforced,
            ValidationCheckName::Cleanup,
        ] {
            assert_eq!(
                status_of(&report, name),
                ValidationCheckStatus::Skipped,
                "{name} should be skipped when the backend cannot be built"
            );
        }
        assert_eq!(
            report.checks.iter().filter(|c| c.is_failed()).count(),
            1,
            "{:?}",
            report.checks
        );
    }
}

#[cfg(test)]
mod tests {
    use std::{collections::HashMap, str::FromStr};

    use iceberg::spec::{PartitionSpec, Schema, SortOrder, TableMetadata, TableMetadataBuilder};

    use super::{
        s3::{S3AwsSystemIdentityCredential, S3CloudflareR2Credential, test::test_block_on},
        *,
    };
    use crate::{
        server::io::{delete_file, read_metadata_file, write_file},
        service::{
            TableInfo,
            storage::{
                s3::S3AccessKeyCredential,
                storage_layout::{NamespaceNameContext, TabularNameContext},
            },
        },
    };

    #[test]
    fn the_debug_text_of_a_table_config_handoff_holds_no_credential() {
        let mut creds = TableProperties::default();
        creds.insert(&iceberg_ext::configs::table::s3::SecretAccessKey(
            "handoff-secret-key".to_string(),
        ));
        let handoff = TableConfigHandoff {
            table_config: TableConfig::with_vended_credential(VendedCredential {
                properties: creds.clone(),
                repeated_in_config: creds,
                expiration_ms: None,
                source: VendSource::new(VendedCredentialType::S3Sts, None, false),
            }),
            vend: None,
        };
        assert_eq!(format!("{handoff:?}"), "TableConfigHandoff { .. }");
    }

    #[test]
    fn an_s3_and_a_stackit_profile_of_one_bucket_overlap() {
        let stackit: StorageProfile = StackitProfile::builder()
            .connection(
                StackitConnection::builder()
                    .bucket("b".to_string())
                    .region("eu01".to_string())
                    .key_prefix("wh".to_string())
                    .build(),
            )
            .settings(StackitStorageSettings::builder().build())
            .build()
            .into();
        let s3 = |bucket: &str, prefix: &str| -> StorageProfile {
            S3Profile::builder()
                .connection(
                    S3Connection::builder()
                        .bucket(bucket.to_string())
                        .key_prefix(prefix.to_string())
                        .region("eu01".to_string())
                        .endpoint(
                            "https://object.storage.eu01.onstackit.cloud"
                                .parse()
                                .unwrap(),
                        )
                        .flavor(S3Flavor::S3Compat)
                        .build(),
                )
                .settings(S3StorageSettings::builder().sts_enabled(false).build())
                .build()
                .into()
        };

        assert!(s3("b", "wh/inner").is_overlapping_location(&stackit));
        assert!(stackit.is_overlapping_location(&s3("b", "wh/inner")));
        assert!(!s3("b", "other").is_overlapping_location(&stackit));
        assert!(!s3("c", "wh").is_overlapping_location(&stackit));
        let StorageProfile::Stackit(mut other_region) = stackit.clone() else {
            unreachable!("a STACKIT profile");
        };
        other_region.connection.region = "eu02".to_string();
        assert!(!s3("b", "wh").is_overlapping_location(&other_region.clone().into()));
        // A profile whose endpoint cannot be derived cannot be proven disjoint.
        other_region.connection.region = "EU01".to_string();
        assert!(s3("c", "wh").is_overlapping_location(&other_region.into()));
    }

    #[test]
    fn a_generic_adls_and_a_onelake_profile_of_one_folder_overlap() {
        const WORKSPACE: &str = "c5e8a1f3-7b2d-4e8a-9f1c-3b6d8e5a2f47";
        const LAKEHOUSE: &str = "9d3e7a1b-4c6f-4a8e-b2d5-1f8c7e3a9b04";
        let onelake = |endpoint_mode: EndpointMode| -> StorageProfile {
            OneLakeProfile {
                connection: OneLakeConnection {
                    workspace_id: Uuid::parse_str(WORKSPACE).unwrap(),
                    lakehouse_id: Uuid::parse_str(LAKEHOUSE).unwrap(),
                    directory_rel_path: Some("wh".to_string()),
                    top_level_folder: TopLevelFolder::Files,
                    endpoint_mode,
                    authority_host: None,
                },
                settings: OneLakeStorageSettings {
                    sas_token_validity_seconds: None,
                    sas_enabled: true,
                    storage_layout: None,
                },
            }
            .into()
        };
        let adls = |host: Option<&str>, filesystem: &str, key_prefix: &str| -> StorageProfile {
            GenericAdlsProfile {
                connection: AdlsConnection {
                    filesystem: filesystem.to_string(),
                    key_prefix: Some(key_prefix.to_string()),
                    account_name: "onelake".to_string(),
                    authority_host: None,
                    host: host.map(ToString::to_string),
                },
                settings: AdlsStorageSettings {
                    sas_token_validity_seconds: None,
                    allow_alternative_protocols: false,
                    sas_enabled: true,
                    storage_layout: None,
                },
            }
            .into()
        };
        let fabric = Some("dfs.fabric.microsoft.com");

        for endpoint_mode in [
            EndpointMode::Default,
            EndpointMode::Regional {
                region: "westus".to_string(),
            },
            EndpointMode::WorkspacePrivateLink,
        ] {
            let onelake = onelake(endpoint_mode);
            let inner = adls(fabric, WORKSPACE, &format!("{LAKEHOUSE}/Files/wh/inner"));
            assert!(inner.is_overlapping_location(&onelake), "{onelake:?}");
            assert!(onelake.is_overlapping_location(&inner), "{onelake:?}");
        }

        let onelake = onelake(EndpointMode::Default);
        for disjoint in [
            adls(fabric, WORKSPACE, &format!("{LAKEHOUSE}/Files/other")),
            adls(fabric, WORKSPACE, &format!("{LAKEHOUSE}/Tables/wh")),
            adls(fabric, LAKEHOUSE, &format!("{LAKEHOUSE}/Files/wh")),
            adls(None, WORKSPACE, &format!("{LAKEHOUSE}/Files/wh")),
        ] {
            assert!(!disjoint.is_overlapping_location(&onelake), "{disjoint:?}");
            assert!(!onelake.is_overlapping_location(&disjoint), "{disjoint:?}");
        }
    }

    #[test]
    fn test_split_location() {
        // Minimal authority-only Location — `abfss://` (no host) is now
        // rejected by the validator since an empty host is never useful and
        // backend-aliasing safety requires a non-empty authority.
        let location = Location::from_str("abfss://host").unwrap();
        let prefix = location.scheme();
        let full_path = location.authority_and_path();
        assert_eq!(prefix, "abfss");
        assert_eq!(full_path, "host");
        assert_eq!(join_location(prefix, full_path).unwrap(), location);

        let location = Location::from_str("abfss://foo/bar").unwrap();
        let prefix = location.scheme();
        let full_path = location.authority_and_path();
        assert_eq!(prefix, "abfss");
        assert_eq!(full_path, "foo/bar");
        assert_eq!(join_location(prefix, full_path).unwrap(), location);
    }

    #[test]
    fn test_default_locations() {
        let profile = StorageProfile::S3(
            S3Profile::builder()
                .connection(
                    S3Connection::builder()
                        .bucket("my-bucket".to_string())
                        .endpoint("http://localhost:9000".parse().unwrap())
                        .region("us-east-1".to_string())
                        .key_prefix("subfolder".to_string())
                        .flavor(S3Flavor::Aws)
                        .build(),
                )
                .settings(S3StorageSettings::builder().sts_enabled(false).build())
                .build(),
        );

        let ns_uuid = uuid::uuid!("00000000-0000-0000-0000-000000000001");
        let tabular_uuid = uuid::uuid!("00000000-0000-0000-0000-000000000002");
        let tabular_name = "test-table";

        let namespace_path = NamespacePath::new(vec![NamespaceNameContext {
            name: "ns".to_string(),
            uuid: ns_uuid,
        }]);

        let tabular_name_context = TabularNameContext {
            name: tabular_name.to_string(),
            uuid: tabular_uuid,
        };

        // Default layout is flat: no namespace directory under the base location.
        let target_location = format!("s3://my-bucket/subfolder/{tabular_uuid}");

        let namespace_location = profile.default_namespace_location(&namespace_path).unwrap();
        let tabular_location =
            profile.default_tabular_location(&namespace_location, &tabular_name_context);
        assert_eq!(tabular_location.to_string(), target_location);

        let mut namespace_location_without_slash = namespace_location.clone();
        namespace_location_without_slash.without_trailing_slash();
        let tabular_location_trailing = profile
            .default_tabular_location(&namespace_location_without_slash, &tabular_name_context);
        assert!(!namespace_location_without_slash.to_string().ends_with('/'));
        assert_eq!(tabular_location_trailing.to_string(), target_location);
    }

    #[test]
    fn test_redact_s3_access_key() {
        let secrets: StorageCredential = S3Credential::AccessKey(S3AccessKeyCredential {
            access_key_id: "
                AKIAIOSFODNN7EXAMPLE
            "
            .to_string(),
            secret_access_key: "
                wJalrXUtnFEMI/K7MDENG/bPxRfiCYEXAMPLEKEY
            "
            .to_string(),
            external_id: Some("abctnFEMI".to_string()),
        })
        .into();

        let debug_print = format!("{secrets:?}");
        assert!(!debug_print.contains("tnFEMI"));
    }

    #[test]
    fn test_redact_s3_external_id() {
        let secrets: StorageCredential =
            S3Credential::AwsSystemIdentity(S3AwsSystemIdentityCredential {
                external_id: Some("abctnFEMI".to_string()),
            })
            .into();
        let debug_print = format!("{secrets:?}");
        assert!(!debug_print.contains("tnFEMI"));
    }

    #[test]
    fn test_redact_cloudflare() {
        let secrets: StorageCredential = S3Credential::CloudflareR2(S3CloudflareR2Credential {
            access_key_id: "def".to_string(),
            secret_access_key: "abc".to_string(),
            token: "abc".to_string(),
            account_id: "hij".to_string(),
        })
        .into();
        let debug_print = format!("{secrets:?}");
        assert!(!debug_print.contains("abc"));
    }

    #[test]
    fn test_s3_profile_de_from_v1() {
        let value = serde_json::json!({
            "type": "s3",
            "bucket": "my-bucket",
            "endpoint": "http://localhost:9000",
            "region": "us-east-1",
            "sts-enabled": false,
        });

        let profile: StorageProfile = serde_json::from_value(value).unwrap();
        assert_eq!(
            profile,
            StorageProfile::S3(
                S3Profile::builder()
                    .connection(
                        S3Connection::builder()
                            .bucket("my-bucket".to_string())
                            .endpoint("http://localhost:9000".parse().unwrap())
                            .region("us-east-1".to_string())
                            .flavor(S3Flavor::Aws)
                            .build(),
                    )
                    .settings(S3StorageSettings::builder().sts_enabled(false).build(),)
                    .build()
            )
        );
    }

    #[test]
    fn test_s3_secret_de_from_v1() {
        let value = serde_json::json!({
            "type": "s3",
            "credential-type": "access-key",
            "aws-access-key-id": "AKIAIOSFODNN7EXAMPLE",
            "aws-secret-access-key": "wJalrXUtnFEMI/K7MDENG/bPxRfiCYEXAMPLEKEY"
        });

        let secret: StorageCredential = serde_json::from_value(value).unwrap();
        assert_eq!(
            secret,
            StorageCredential::S3(S3Credential::AccessKey(S3AccessKeyCredential {
                access_key_id: "AKIAIOSFODNN7EXAMPLE".to_string(),
                secret_access_key: "wJalrXUtnFEMI/K7MDENG/bPxRfiCYEXAMPLEKEY".to_string(),
                external_id: None
            }))
        );
    }

    #[test]
    fn test_credential_must_have_the_storage_type_of_the_profile() {
        let s3_credential: StorageCredential = S3Credential::AccessKey(S3AccessKeyCredential {
            access_key_id: "test-access-key-id".to_string(),
            secret_access_key: "test-secret-access-key".to_string(),
            external_id: None,
        })
        .into();
        let stackit_credential: StorageCredential =
            StackitCredential::AccessKey(StackitAccessKeyCredential {
                access_key_id: "test-access-key-id".to_string(),
                secret_access_key: "test-secret-access-key".to_string(),
            })
            .into();
        let az_credential: StorageCredential = AzCredential::SharedAccessKey {
            key: "test-key".to_string(),
        }
        .into();
        let gcs_credential: StorageCredential = GcsCredential::GcpSystemIdentity {}.into();

        let stackit: StorageProfile = StackitProfile::builder()
            .connection(
                StackitConnection::builder()
                    .bucket("my-bucket".to_string())
                    .region("eu01".to_string())
                    .build(),
            )
            .credentials_group_urn(
                "urn:sgws:identity::12345678901234567890:group/credentials-group-a1b2c3"
                    .to_string(),
            )
            .settings(StackitStorageSettings::builder().build())
            .build()
            .into();
        let adls: StorageProfile = GenericAdlsProfile {
            connection: AdlsConnection {
                filesystem: "filesystem".to_string(),
                key_prefix: None,
                account_name: "account".to_string(),
                authority_host: None,
                host: None,
            },
            settings: AdlsStorageSettings {
                sas_token_validity_seconds: None,
                allow_alternative_protocols: false,
                sas_enabled: true,
                storage_layout: None,
            },
        }
        .into();
        let onelake: StorageProfile = OneLakeProfile {
            connection: OneLakeConnection {
                workspace_id: uuid::uuid!("00000000-0000-0000-0000-000000000001"),
                lakehouse_id: uuid::uuid!("00000000-0000-0000-0000-000000000002"),
                directory_rel_path: None,
                top_level_folder: TopLevelFolder::default(),
                endpoint_mode: EndpointMode::Default,
                authority_host: None,
            },
            settings: OneLakeStorageSettings {
                sas_token_validity_seconds: None,
                sas_enabled: true,
                storage_layout: None,
            },
        }
        .into();
        let gcs: StorageProfile = GcsProfile {
            connection: GcsConnection {
                bucket: "my-bucket".to_string(),
                key_prefix: None,
            },
            settings: GcsStorageSettings {
                sts_enabled: false,
                storage_layout: None,
            },
        }
        .into();

        for (profile, own_credential, expected_type) in [
            (stackit, &stackit_credential, "stackit"),
            (adls, &az_credential, "adls"),
            (onelake, &az_credential, "adls"),
            (gcs, &gcs_credential, "gcs"),
        ] {
            profile.check_credential(Some(own_credential)).unwrap();
            let expected = format!("Expected storage of type {expected_type}, is: s3");
            let err = profile.check_credential(Some(&s3_credential)).unwrap_err();
            assert_eq!(
                err.to_string(),
                expected,
                "profile {}",
                profile.storage_type()
            );
            let err = profile.clone().normalize(Some(&s3_credential)).unwrap_err();
            assert_eq!(
                err.to_string(),
                expected,
                "profile {}",
                profile.storage_type()
            );
        }
    }

    #[test]
    fn test_is_allowed_location_s3() {
        let profile = StorageProfile::S3(
            S3Profile::builder()
                .connection(
                    S3Connection::builder()
                        .bucket("my.bucket".to_string())
                        .endpoint("http://localhost:9000".parse().unwrap())
                        .region("us-east-1".to_string())
                        .flavor(S3Flavor::Aws)
                        .key_prefix("my/subpath".to_string())
                        .build(),
                )
                .settings(S3StorageSettings::builder().sts_enabled(false).build())
                .build(),
        );

        let cases = vec![
            ("s3://my.bucket/my/subpath/ns-id", true),
            ("s3://my.bucket/my/subpath/ns-id/", true),
            ("s3://my.bucket/my/subpath/ns-id/tbl-id", true),
            ("s3://my.bucket/my/subpath/ns-id/tbl-id/", true),
            ("s3://other.bucket/my/subpath/ns-id/tbl-id/", false),
            ("s3://my.bucket/other/subpath/ns-id/tbl-id/", false),
            // Exact path should not be accepted
            ("s3://my.bucket/my/subpath", false),
            ("s3://my.bucket/my/subpath/", false),
        ];

        for (sublocation, expected_result) in cases {
            let sublocation = Location::from_str(sublocation).unwrap();
            assert_eq!(
                profile.is_allowed_location(&sublocation),
                expected_result,
                "Base Location: {}, Maybe sublocation: {sublocation}",
                profile.base_location().unwrap(),
            );
        }
    }

    #[test]
    fn test_is_allowed_location_wasbs() {
        let profile = StorageProfile::Adls(GenericAdlsProfile {
            connection: AdlsConnection {
                filesystem: "filesystem".to_string(),
                key_prefix: Some("test_prefix".to_string()),
                account_name: "account".to_string(),
                authority_host: None,
                host: None,
            },
            settings: AdlsStorageSettings {
                sas_token_validity_seconds: None,
                allow_alternative_protocols: true,
                sas_enabled: true,
                storage_layout: None,
            },
        });

        let cases = vec![
            (
                "abfss://filesystem@account.dfs.core.windows.net/test_prefix/ns/t",
                true,
            ),
            (
                "wasbs://filesystem@account.dfs.core.windows.net/test_prefix/ns/t",
                true,
            ),
        ];

        for (sublocation, expected_result) in cases {
            let sublocation = Location::from_str(sublocation).unwrap();
            assert_eq!(
                profile.is_allowed_location(&sublocation),
                expected_result,
                "Base Location: {}, Maybe sublocation: {sublocation}",
                profile.base_location().unwrap(),
            );
        }
    }

    #[test]
    fn test_is_allowed_location_adls_rejects_unparseable_paths() {
        let profile = adls_test_profile();
        let base = ADLS_TEST_BASE;
        for (sublocation, expected_result) in [
            (format!("{base}/ns/a%5Cb"), true),
            (format!(r"{base}/ns/..\test_prefix"), false),
            (format!(r"{base}/ns\t"), false),
            (format!("{base}/ns/%2E%2E/t"), false),
            (format!("{base}/ns/t."), false),
            (format!("{base}/ns./t"), false),
            (format!("{base}/ns/t.v2"), true),
        ] {
            let loc = Location::from_str(&sublocation).unwrap();
            assert_eq!(
                profile.is_allowed_location(&loc),
                expected_result,
                "sublocation={sublocation}",
            );
        }
    }

    const ADLS_TEST_BASE: &str = "abfss://filesystem@account.dfs.core.windows.net/test_prefix";
    const ONELAKE_TEST_BASE: &str = "abfss://0388d6cb-27fd-4dc5-948b-32ab7aab9577@onelake.dfs.fabric.microsoft.com/eb2b7644-2ae4-43ed-ad08-8cc295ffa7ac/Files/test_prefix";

    /// The ADLS profile whose base is [`ADLS_TEST_BASE`].
    fn adls_test_profile() -> StorageProfile {
        StorageProfile::Adls(GenericAdlsProfile {
            connection: AdlsConnection {
                filesystem: "filesystem".to_string(),
                key_prefix: Some("test_prefix".to_string()),
                account_name: "account".to_string(),
                authority_host: None,
                host: None,
            },
            settings: AdlsStorageSettings {
                sas_token_validity_seconds: None,
                allow_alternative_protocols: false,
                sas_enabled: true,
                storage_layout: None,
            },
        })
    }

    /// The `OneLake` profile whose base is [`ONELAKE_TEST_BASE`].
    fn onelake_test_profile() -> StorageProfile {
        use az::{EndpointMode, OneLakeProfile, TopLevelFolder};
        use uuid::Uuid;
        StorageProfile::OneLake(OneLakeProfile {
            connection: OneLakeConnection {
                workspace_id: Uuid::parse_str("0388d6cb-27fd-4dc5-948b-32ab7aab9577").unwrap(),
                lakehouse_id: Uuid::parse_str("eb2b7644-2ae4-43ed-ad08-8cc295ffa7ac").unwrap(),
                directory_rel_path: Some("test_prefix".to_string()),
                top_level_folder: TopLevelFolder::default(),
                endpoint_mode: EndpointMode::Default,
                authority_host: None,
            },
            settings: OneLakeStorageSettings {
                sas_token_validity_seconds: None,
                sas_enabled: true,
                storage_layout: None,
            },
        })
    }

    /// The reason of an [`ValidationError::InvalidLocation`].
    fn invalid_location_reason(error: ValidationError) -> String {
        let ValidationError::InvalidLocation(error) = error else {
            panic!("expected an invalid location, got {error:?}");
        };
        error.reason
    }

    fn trailing_dot_reason(segment: &str) -> String {
        format!(
            "ADLS path segment `{segment}` must not end with a dot: Azure drops trailing dots, so the path would address another directory."
        )
    }

    fn with_layout(mut profile: StorageProfile, namespace: &str, tabular: &str) -> StorageProfile {
        let layout =
            StorageLayout::try_new_full(namespace.to_string(), tabular.to_string()).unwrap();
        match &mut profile {
            StorageProfile::Adls(profile) => profile.settings.storage_layout = Some(layout),
            StorageProfile::OneLake(profile) => profile.settings.storage_layout = Some(layout),
            _ => unreachable!("only ADLS and OneLake profiles are used here"),
        }
        profile
    }

    #[test]
    fn test_normalize_refuses_a_generated_segment_that_ends_with_a_dot() {
        let mut adls_prefix = adls_test_profile();
        if let StorageProfile::Adls(profile) = &mut adls_prefix {
            profile.connection.key_prefix = Some("wh./data".to_string());
        }
        let mut onelake_prefix = onelake_test_profile();
        if let StorageProfile::OneLake(profile) = &mut onelake_prefix {
            profile.connection.directory_rel_path = Some("dir. /data".to_string());
        }
        for (mut profile, segment) in [
            (adls_prefix, "wh."),
            (onelake_prefix, "dir. "),
            (
                with_layout(adls_test_profile(), "{name}.", "{uuid}"),
                "test_namespace.",
            ),
            (
                with_layout(adls_test_profile(), "{uuid}", "{name}."),
                "test_tabular.",
            ),
        ] {
            let error = profile.normalize(None).unwrap_err();
            assert_eq!(invalid_location_reason(error), trailing_dot_reason(segment));
        }
        let mut profile = with_layout(adls_test_profile(), "{name}-{uuid}", "{name}.{uuid}");
        profile.normalize(None).unwrap();
    }

    #[test]
    fn test_normalize_lowercases_the_onelake_region_before_the_path_checks() {
        let mut profile = onelake_test_profile();
        if let StorageProfile::OneLake(profile) = &mut profile {
            profile.connection.endpoint_mode = az::EndpointMode::Regional {
                region: "WestUS".to_string(),
            };
        }
        profile.normalize(None).unwrap();
        let StorageProfile::OneLake(profile) = &profile else {
            unreachable!("the profile stays a OneLake profile");
        };
        assert_eq!(
            profile.connection.endpoint_mode,
            az::EndpointMode::Regional {
                region: "westus".to_string()
            }
        );
    }

    #[test]
    fn test_default_namespace_location_refuses_a_template_that_ends_with_a_dot() {
        let dotted = with_layout(adls_test_profile(), "{name}.", "{uuid}");
        let plain = with_layout(adls_test_profile(), "{name}", "{uuid}");
        let namespace_path = |name: &str| {
            NamespacePath::new(vec![NamespaceNameContext {
                name: name.to_string(),
                uuid: Uuid::now_v7(),
            }])
        };
        let error = dotted
            .default_namespace_location(&namespace_path("sales"))
            .unwrap_err();
        assert_eq!(
            invalid_location_reason(error),
            trailing_dot_reason("sales.")
        );
        assert_eq!(
            plain
                .default_namespace_location(&namespace_path("sales"))
                .unwrap()
                .to_string(),
            format!("{ADLS_TEST_BASE}/sales")
        );
    }

    #[test]
    fn test_require_allowed_location_names_the_reason() {
        let dot = format!("{ADLS_TEST_BASE}/ns/t.");
        let wasbs = "wasbs://filesystem@account.blob.core.windows.net/test_prefix/ns/t";
        let outside = "abfss://filesystem@account.dfs.core.windows.net/other_prefix/t";
        let percent = format!("{ONELAKE_TEST_BASE}/ns/%41bc");
        for (profile, location, message) in [
            (
                adls_test_profile(),
                dot.clone(),
                format!(
                    "Invalid location `{dot}`. Context: []. Source: ADLS path segment `t.` must \
                     not end with a dot: Azure drops trailing dots, so the path would address \
                     another directory."
                ),
            ),
            (
                adls_test_profile(),
                wasbs.to_string(),
                format!(
                    "Location {wasbs} uses the scheme `wasbs`, which the ADLS storage \
                     profile does not allow."
                ),
            ),
            (
                adls_test_profile(),
                outside.to_string(),
                format!(
                    "Location {outside} is not a valid sublocation of the storage \
                     profile {ADLS_TEST_BASE}/."
                ),
            ),
            (
                onelake_test_profile(),
                percent.clone(),
                format!(
                    "Location {percent} has the path segment `%41bc` with a `%`: \
                     `OneLake` decodes `%XX` escapes, so vended credentials would not work for it."
                ),
            ),
        ] {
            let error = profile
                .require_allowed_location(&Location::from_str(&location).unwrap())
                .unwrap_err();
            assert_eq!(
                (error.code, error.r#type.as_str(), error.message.as_str()),
                (400, "InvalidLocation", message.as_str()),
                "{location}"
            );
        }
    }

    #[test]
    fn test_is_allowed_location_onelake_rejects_percent_in_segments() {
        let profile = onelake_test_profile();
        let base = ONELAKE_TEST_BASE;
        let cases = vec![
            // Vanilla sub-locations are allowed.
            (format!("{base}/ns/t"), true),
            (format!("{base}/ns/t/metadata/00000.gz.metadata.json"), true),
            // Any `%` in a segment is rejected (OneLake collapses `%XX`).
            (format!("{base}/ns/%3F/data"), false),
            (format!("{base}/ns/%22/data"), false),
            (format!("{base}/ns/%41bc/data"), false),
            (format!("{base}/ns/has%percent/data"), false),
            // A segment that ends with a dot is rejected, as on ADLS.
            (format!("{base}/ns/t./data"), false),
            // Raw URL-safe special chars are NOT blocked (they don't go
            // through a `%` encoding on the wire).
            (format!("{base}/ns/star*name/data"), true),
            (format!("{base}/ns/dollar$name/data"), true),
        ];
        for (sublocation, expected_result) in cases {
            let loc = Location::from_str(&sublocation).unwrap();
            assert_eq!(
                profile.is_allowed_location(&loc),
                expected_result,
                "sublocation={sublocation}",
            );
        }
    }

    #[test]
    fn test_explain_vended_access_failure_explains_only_onelake() {
        use az::{EndpointMode, OneLakeProfile, TopLevelFolder};
        use uuid::Uuid;
        let unauthorized = || {
            ValidationError::IoOperationFailed(Box::new(
                lakekeeper_io::IOError::new(
                    lakekeeper_io::ErrorKind::PermissionDenied,
                    "Unauthorized",
                    "abfss://filesystem@account.dfs.core.windows.net/test_prefix/ns/t".to_string(),
                )
                .with_context(
                    "HTTP Error Message: Authentication Failed with Access token validation \
                     failed.",
                )
                .with_http_status(401),
            ))
        };
        let onelake = StorageProfile::OneLake(OneLakeProfile {
            connection: OneLakeConnection {
                workspace_id: Uuid::from_u128(1),
                lakehouse_id: Uuid::from_u128(2),
                directory_rel_path: Some("test_prefix".to_string()),
                top_level_folder: TopLevelFolder::default(),
                endpoint_mode: EndpointMode::Default,
                authority_host: None,
            },
            settings: OneLakeStorageSettings {
                sas_token_validity_seconds: None,
                sas_enabled: true,
                storage_layout: None,
            },
        });
        let adls = StorageProfile::Adls(GenericAdlsProfile {
            connection: AdlsConnection {
                filesystem: "filesystem".to_string(),
                key_prefix: Some("test_prefix".to_string()),
                account_name: "account".to_string(),
                authority_host: None,
                host: None,
            },
            settings: AdlsStorageSettings {
                sas_token_validity_seconds: None,
                allow_alternative_protocols: false,
                sas_enabled: true,
                storage_layout: None,
            },
        });

        let explained = onelake.explain_vended_access_failure(unauthorized());
        assert!(
            matches!(explained, ValidationError::TableConfig(_)),
            "{explained:?}"
        );
        let passed_through = adls.explain_vended_access_failure(unauthorized());
        assert!(
            matches!(passed_through, ValidationError::IoOperationFailed(_)),
            "{passed_through:?}"
        );
    }

    mod azure_integration_tests {
        use super::*;

        #[tokio::test]
        async fn test_vended_az() {
            for (cred, credential_type) in [
                (
                    super::az::test::azure_integration_tests::client_creds(),
                    VendedCredentialType::AdlsUserDelegationSas,
                ),
                (
                    super::az::test::azure_integration_tests::shared_key(),
                    VendedCredentialType::AdlsServiceSas,
                ),
            ] {
                let mut profile: StorageProfile =
                    az::test::azure_integration_tests::azure_profile().into();
                let cred: StorageCredential = cred.into();
                assert_vended_credential_type(&cred, &mut profile, credential_type).await;
                test_profile_vended_creds(&cred, &mut profile).await;
                test_profile_io(&cred, &mut profile).await;
            }
        }
    }

    mod onelake_integration_tests {
        use super::*;

        #[tokio::test]
        #[ignore = "live OneLake test; opt in with --ignored (see \
                    az::onelake_integration_tests module docs)"]
        async fn test_vended_onelake() {
            let cred: StorageCredential =
                super::az::test::onelake_integration_tests::client_creds().into();
            let mut profile: StorageProfile =
                az::test::onelake_integration_tests::onelake_profile().into();
            assert_vended_credential_type(
                &cred,
                &mut profile,
                VendedCredentialType::OnelakeUserDelegationSas,
            )
            .await;
            test_profile_vended_creds(&cred, &mut profile).await;
            test_profile_io(&cred, &mut profile).await;
        }
    }

    mod gcs_integration_tests {
        use super::*;

        #[tokio::test]
        async fn test_vended_gcs() {
            let key_prefix = Some(format!("test_prefix-{}", uuid::Uuid::now_v7()));
            let cred: StorageCredential = std::env::var("LAKEKEEPER_TEST__GCS_CREDENTIAL")
                .map(|s| GcsCredential::ServiceAccountKey {
                    key: serde_json::from_str::<GcsServiceKey>(&s).unwrap(),
                })
                .map_err(|_| ())
                .expect("Missing cred")
                .into();
            let bucket = std::env::var("LAKEKEEPER_TEST__GCS_BUCKET").expect("Missing bucket");
            let mut profile: StorageProfile = GcsProfile {
                connection: GcsConnection {
                    bucket,
                    key_prefix: key_prefix.clone(),
                },
                settings: GcsStorageSettings {
                    sts_enabled: true,
                    storage_layout: None,
                },
            }
            .into();

            assert_vended_credential_type(
                &cred,
                &mut profile,
                VendedCredentialType::GcsDownscopedToken,
            )
            .await;
            test_profile_vended_creds(&cred, &mut profile).await;
            test_profile_io(&cred, &mut profile).await;
        }
    }

    mod aws_integration_tests {
        use super::*;

        #[test]
        fn test_vended_aws() {
            test_block_on(
                async {
                    let key_prefix = format!("test_prefix-{}", uuid::Uuid::now_v7());
                    let bucket = std::env::var("LAKEKEEPER_TEST__AWS_S3_BUCKET").unwrap();
                    let region = std::env::var("LAKEKEEPER_TEST__AWS_S3_REGION").unwrap();
                    let sts_role_arn =
                        std::env::var("LAKEKEEPER_TEST__AWS_S3_STS_ROLE_ARN").unwrap();
                    let cred: StorageCredential = S3Credential::AccessKey(S3AccessKeyCredential {
                        access_key_id: std::env::var("LAKEKEEPER_TEST__AWS_S3_ACCESS_KEY_ID")
                            .unwrap(),
                        secret_access_key: std::env::var(
                            "LAKEKEEPER_TEST__AWS_S3_SECRET_ACCESS_KEY",
                        )
                        .unwrap(),
                        external_id: None,
                    })
                    .into();

                    let mut profile: StorageProfile = S3Profile::builder()
                        .connection(
                            S3Connection::builder()
                                .bucket(bucket)
                                .key_prefix(key_prefix.clone())
                                .region(region)
                                .flavor(S3Flavor::Aws)
                                .build(),
                        )
                        .sts_role_arn(sts_role_arn)
                        .settings(S3StorageSettings::builder().sts_enabled(true).build())
                        .build()
                        .into();

                    assert_vended_credential_type(&cred, &mut profile, VendedCredentialType::S3Sts)
                        .await;
                    test_profile_vended_creds(&cred, &mut profile).await;
                    test_profile_io(&cred, &mut profile).await;
                },
                true,
            );
        }

        #[tokio::test]
        // #[tracing_test::traced_test]
        async fn test_validate_aws() {
            use crate::service::storage::s3::test::aws_integration_tests::get_storage_profile;

            let (profile, credential) = get_storage_profile();
            let profile: StorageProfile = profile.into();
            let cred: StorageCredential = credential.into();
            Box::pin(profile.validate_access(
                Some(&cred),
                None,
                &RequestMetadata::new_unauthenticated(),
            ))
            .await
            .expect("Failed to validate access");
        }
    }

    mod s3_compat_integration_tests {
        use super::*;

        #[test]
        fn test_vended_s3_compat() {
            use super::super::s3::test::s3_compat_integration_tests::storage_profile;

            test_block_on(
                async {
                    let key_prefix = format!("test_prefix-{}", uuid::Uuid::now_v7());
                    let (profile, cred) = storage_profile(&key_prefix);
                    let mut profile: StorageProfile = profile.into();
                    let cred: StorageCredential = cred.into();

                    assert_vended_credential_type(&cred, &mut profile, VendedCredentialType::S3Sts)
                        .await;
                    test_profile_vended_creds(&cred, &mut profile).await;
                    test_profile_io(&cred, &mut profile).await;
                },
                true,
            );
        }
    }

    mod r2_integration_tests {
        use super::*;

        #[test]
        fn test_vended_r2_reports_its_credential_type() {
            test_block_on(
                async {
                    let (profile, cred) = s3::test::r2_integration_tests::get_storage_profile();
                    assert_vended_credential_type(
                        &cred.into(),
                        &mut profile.into(),
                        VendedCredentialType::R2TemporaryCredentials,
                    )
                    .await;
                },
                true,
            );
        }
    }

    mod oss_integration_tests {
        use super::*;

        #[test]
        fn test_vended_oss_reports_its_credential_type() {
            test_block_on(
                async {
                    let (profile, cred) = s3::test::oss_integration_tests::get_storage_profile();
                    assert_vended_credential_type(
                        &cred.into(),
                        &mut profile.into(),
                        VendedCredentialType::AliyunSts,
                    )
                    .await;
                },
                true,
            );
        }
    }

    mod stackit_integration_tests {
        use super::*;

        #[test]
        fn test_vended_stackit_reports_its_credential_type() {
            test_block_on(
                async {
                    let (profile, cred) =
                        stackit::tests::stackit_integration_tests::storage_profile(&format!(
                            "vend-record-{}",
                            uuid::Uuid::now_v7()
                        ));
                    assert_vended_credential_type(
                        &StorageCredential::Stackit(cred),
                        &mut StorageProfile::Stackit(profile),
                        VendedCredentialType::S3Sts,
                    )
                    .await;
                },
                true,
            );
        }
    }

    fn generate_table_metadata() -> TableMetadata {
        TableMetadataBuilder::new(
            Schema::builder().build().expect("Failed to build schema"),
            PartitionSpec::unpartition_spec(),
            SortOrder::unsorted_order(),
            format!("test-table-{}", uuid::Uuid::now_v7()),
            iceberg::spec::FormatVersion::V2,
            HashMap::new(),
        )
        .unwrap()
        .build()
        .expect("Failed to build table metadata")
        .metadata
    }

    #[allow(clippy::too_many_lines)]
    async fn test_profile_io(cred: &StorageCredential, profile: &mut StorageProfile) {
        profile
            .normalize(Some(cred))
            .expect("Failed to normalize profile");
        let base_location = profile
            .base_location()
            .expect("Failed to get base location");
        let table_location = base_location.clone();
        let mut metadata_location = table_location.clone();
        metadata_location
            .without_trailing_slash()
            .push("test.gz.metadata.json");

        let io = profile.file_io(Some(cred)).await.unwrap();

        let m = generate_table_metadata();

        write_file(&io, &metadata_location, m.clone(), CompressionCodec::Gzip)
            .await
            .unwrap();
        let read_metadata: TableMetadata = read_metadata_file(&io, &metadata_location)
            .await
            .expect("Failed to read metadata file");
        assert_eq!(read_metadata, m);
        delete_file(&io, &metadata_location)
            .await
            .expect("Failed to delete metadata file");
        // Check that the location is empty
        assert!(
            is_empty(&io, &table_location).await.unwrap(),
            "Location should be empty after delete"
        );

        // A directory emptied by a delete is removed where directories are real entities.
        let mut directory = base_location.clone();
        directory.without_trailing_slash().push("emptied");
        let marker = directory.cloning_push("marker");
        io.write(marker.as_str(), bytes::Bytes::from_static(b"marker"))
            .await
            .unwrap();
        io.delete(marker.as_str()).await.unwrap();
        let hierarchical = matches!(
            profile,
            StorageProfile::Adls(_) | StorageProfile::OneLake(_)
        );
        let expected = if hierarchical {
            lakekeeper_io::RemoveEmptyDirectoryOutcome::Removed
        } else {
            lakekeeper_io::RemoveEmptyDirectoryOutcome::Unsupported
        };
        assert_eq!(
            io.remove_empty_directory(directory.as_str()).await.unwrap(),
            expected
        );
        assert!(
            is_empty(&io, &table_location).await.unwrap(),
            "Location should be empty after removing the emptied directory"
        );

        // The base is a unique test prefix, so its empty directory is removed too.
        if hierarchical {
            assert_eq!(
                io.remove_empty_directory(base_location.as_str())
                    .await
                    .unwrap(),
                lakekeeper_io::RemoveEmptyDirectoryOutcome::Removed
            );
        }
    }

    /// The response config with vended read-write-delete credentials for `location`, as
    /// warehouse validation takes it.
    async fn vended_table_config(
        profile: &StorageProfile,
        cred: &StorageCredential,
        location: &Location,
    ) -> TableProperties {
        profile
            .generate_backend_table_config(
                DataAccess {
                    vended_credentials: true,
                    remote_signing: false,
                }
                .into(),
                Some(cred),
                location,
                StoragePermissions::ReadWriteDelete,
                &RequestMetadata::new_unauthenticated(),
                &TableInfo::new_random(WarehouseId::new_random()),
            )
            .await
            .unwrap()
            .into_response_config()
    }

    /// Vend a credential for a table below `profile`'s base location, and assert that the
    /// backend reports `credential_type`, with the access key ID the response carries where the
    /// type has one of its own.
    async fn assert_vended_credential_type(
        cred: &StorageCredential,
        profile: &mut StorageProfile,
        credential_type: VendedCredentialType,
    ) {
        profile
            .normalize(Some(cred))
            .expect("Failed to normalize profile");
        let mut table_location = profile
            .base_location()
            .expect("Failed to get base location");
        table_location.without_trailing_slash().push("vend-record");
        let vended = profile
            .generate_backend_table_config(
                DataAccess {
                    vended_credentials: true,
                    remote_signing: false,
                }
                .into(),
                Some(cred),
                &table_location,
                StoragePermissions::Read,
                &RequestMetadata::new_unauthenticated(),
                &TableInfo::new_random(WarehouseId::new_random()),
            )
            .await
            .expect("generate_backend_table_config failed")
            .vended_credential
            .expect("a credential is vended");

        let key_id = vended
            .properties
            .get_prop_opt::<iceberg_ext::configs::table::s3::AccessKeyId>();
        assert_eq!(
            vended.source,
            VendSource::new(credential_type, key_id, false)
        );
    }

    #[allow(clippy::too_many_lines)]
    async fn test_profile_vended_creds(cred: &StorageCredential, profile: &mut StorageProfile) {
        profile
            .normalize(Some(cred))
            .expect("Failed to normalize profile");
        let base_location = profile
            .base_location()
            .expect("Failed to get base location");
        let mut table_location1 = base_location.clone();
        table_location1.without_trailing_slash().push("test");
        let mut table_location2 = base_location.clone();
        table_location2.without_trailing_slash().push("test2");

        let config1 = vended_table_config(profile, cred, &table_location1).await;
        let config2 = vended_table_config(profile, cred, &table_location2).await;
        let (downscoped1, downscoped2): (StorageBackend, StorageBackend) = match profile {
            StorageProfile::Adls(p) => (
                p.connection
                    .lakekeeper_io_from_vended_table_config(&config1)
                    .await
                    .unwrap()
                    .into(),
                p.connection
                    .lakekeeper_io_from_vended_table_config(&config2)
                    .await
                    .unwrap()
                    .into(),
            ),
            StorageProfile::OneLake(p) => (
                p.connection
                    .lakekeeper_io_from_vended_table_config(&config1)
                    .await
                    .unwrap()
                    .into(),
                p.connection
                    .lakekeeper_io_from_vended_table_config(&config2)
                    .await
                    .unwrap()
                    .into(),
            ),
            StorageProfile::S3(_) | StorageProfile::Stackit(_) => (
                s3::lakekeeper_io_from_vended_table_config(&config1)
                    .await
                    .unwrap()
                    .into(),
                s3::lakekeeper_io_from_vended_table_config(&config2)
                    .await
                    .unwrap()
                    .into(),
            ),
            StorageProfile::Gcs(_) => (
                gcs::lakekeeper_io_from_vended_table_config(&config1)
                    .await
                    .unwrap()
                    .into(),
                gcs::lakekeeper_io_from_vended_table_config(&config2)
                    .await
                    .unwrap()
                    .into(),
            ),
            StorageProfile::Memory(_) => {
                unreachable!("Local storage does not support vended credentials")
            }
        };
        // can read & write in own locations
        let test_file1 = table_location1.cloning_push("test.txt");
        let test_file2 = table_location2.cloning_push("test.txt");

        downscoped1
            .write(
                test_file1.as_str(),
                bytes::Bytes::from_static(b"test content 1"),
            )
            .await
            .unwrap();
        downscoped2
            .write(
                test_file2.as_str(),
                bytes::Bytes::from_static(b"test content 2"),
            )
            .await
            .unwrap();

        let input1 = downscoped1.read(test_file1.as_str()).await.unwrap().bytes;
        assert_eq!(input1.as_ref(), b"test content 1");

        let input2 = downscoped2.read(test_file2.as_str()).await.unwrap().bytes;
        assert_eq!(input2.as_ref(), b"test content 2");

        // cannot read across locations
        let _ = downscoped1.read(test_file2.as_str()).await.unwrap_err();
        let _ = downscoped2.read(test_file1.as_str()).await.unwrap_err();

        // cannot write across locations
        let _ = downscoped1
            .write(
                test_file2.as_str(),
                bytes::Bytes::from_static(b"this-should-fail"),
            )
            .await
            .unwrap_err();
        let _ = downscoped2
            .write(
                test_file1.as_str(),
                bytes::Bytes::from_static(b"this-should-fail"),
            )
            .await
            .unwrap_err();

        // cannot delete across locations
        downscoped1.delete(test_file2.as_str()).await.unwrap_err();
        downscoped2.delete(test_file1.as_str()).await.unwrap_err();

        // can delete in own locations
        downscoped1.delete(test_file1.as_str()).await.unwrap();
        downscoped2.delete(test_file2.as_str()).await.unwrap();

        // cleanup
        profile
            .file_io(Some(cred))
            .await
            .unwrap()
            .remove_all(base_location.as_str())
            .await
            .unwrap();
    }

    #[test]
    fn test_memory_profile_serde() {
        let profile = MemoryProfile::default();
        let serialized = serde_json::to_string(&profile).unwrap();
        assert!(serialized.contains("memory://"));
        assert!(serialized.contains("base-location"));
        let deserialized: MemoryProfile = serde_json::from_str(&serialized).unwrap();
        assert_eq!(profile, deserialized);
    }

    #[tokio::test]
    #[tracing_test::traced_test]
    async fn test_local_profile_validate_access() {
        let profile: StorageProfile = MemoryProfile::default().into();
        let cred: Option<StorageCredential> = None;
        let request_metadata = RequestMetadata::new_unauthenticated();

        Box::pin(profile.validate_access(cred.as_ref(), None, &request_metadata))
            .await
            .unwrap();
    }
}

#[cfg(all(test, feature = "test-utils"))]
mod vends_expiring_credentials_tests {
    use super::{MemoryProfile, StorageProfile};
    use crate::api::iceberg::v1::{DataAccess, tables::DataAccessMode};

    #[test]
    fn memory_profile_never_vends_expiring_credentials() {
        let profile = StorageProfile::Memory(MemoryProfile::default());
        // The in-memory test profile vends no credentials, so the conditional
        // `loadTable` 304 fast-path must stay available for it regardless of the
        // requested access mode.
        assert!(!profile.vends_expiring_credentials(DataAccessMode::default()));
        assert!(
            !profile.vends_expiring_credentials(DataAccessMode::ServerDelegated(DataAccess {
                vended_credentials: true,
                remote_signing: false,
            }))
        );
        assert!(!profile.vends_expiring_credentials(DataAccessMode::ClientManaged));
    }
}

#[cfg(test)]
mod revalidate_after_tests {
    use super::revalidate_after_at;

    const NOW: i64 = 1_750_000_000_000;

    #[test]
    fn revalidate_after_is_half_remaining_and_before_expiry() {
        // 10-min credential → revalidate at +5 min, always before expiry.
        let expiry = NOW + 600_000;
        let reval = revalidate_after_at(expiry, NOW);
        assert_eq!(reval, NOW + 300_000);
        assert!(reval < expiry);
        // Capped at 1h: a 4h credential revalidates at +1h, not +2h.
        assert_eq!(
            revalidate_after_at(NOW + 4 * 3_600_000, NOW),
            NOW + 3_600_000
        );
        // Already expired → clamped to expiry, so the check never serves a 304.
        assert_eq!(revalidate_after_at(NOW - 1, NOW), NOW - 1);
        // Bogus clock (pre-1970 → now == i64::MAX) must not poison the result
        // with a far-future revalidation point: clamp to the real expiry.
        assert_eq!(revalidate_after_at(expiry, i64::MAX), expiry);
    }
}
