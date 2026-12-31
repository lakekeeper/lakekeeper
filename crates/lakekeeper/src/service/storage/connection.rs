//! The connection part of a storage profile, for every storage type.

use lakekeeper_io::{InvalidLocationError, Location, StorageBackend, s3::S3Location};
use serde::{Deserialize, Serialize};

#[cfg(feature = "test-utils")]
use super::MemoryConnection;
use super::{
    AdlsConnection, GcsConnection, OneLakeConnection, S3Connection, StackitConnection,
    StorageCredential, credential_as,
    error::{CredentialsError, UpdateError, ValidationError},
    required_credential_as,
};

/// The fields of a storage profile that say where the data of a warehouse lives and how
/// Lakekeeper reaches it, without the storage settings.
#[derive(Debug, Hash, Clone, Eq, PartialEq, Serialize, Deserialize, derive_more::From)]
#[cfg_attr(feature = "open-api", derive(utoipa::ToSchema))]
#[serde(tag = "type", rename_all = "kebab-case")]
pub enum StorageConnection {
    #[serde(rename = "adls", alias = "azdls")]
    #[cfg_attr(feature = "open-api", schema(title = "StorageConnectionAdls"))]
    Adls(AdlsConnection),
    #[serde(rename = "onelake")]
    #[cfg_attr(feature = "open-api", schema(title = "StorageConnectionOneLake"))]
    OneLake(OneLakeConnection),
    #[serde(rename = "s3")]
    #[cfg_attr(feature = "open-api", schema(title = "StorageConnectionS3"))]
    S3(S3Connection),
    #[serde(rename = "stackit")]
    #[cfg_attr(feature = "open-api", schema(title = "StorageConnectionStackit"))]
    Stackit(StackitConnection),
    #[serde(rename = "gcs")]
    #[cfg_attr(feature = "open-api", schema(title = "StorageConnectionGcs"))]
    Gcs(GcsConnection),
    #[cfg(feature = "test-utils")]
    Memory(MemoryConnection),
}

/// A storage connection names where a warehouse stores its data and how Lakekeeper reaches that
/// storage, without the profile's settings. Use it to work with a storage location on its own,
/// for example to build a storage client.
///
/// These methods run only the rules of the connection fields. They do not run the rules of the
/// storage settings, the rules that read the role for vended credentials (`sts-role-arn` on S3),
/// or the storage-layout and default-location checks of the profile. To check a whole storage
/// profile, use the methods of [`super::StorageProfile`].
impl StorageConnection {
    /// The connection, borrowed.
    fn borrowed(&self) -> StorageConnectionBorrowed<'_> {
        match self {
            StorageConnection::S3(connection) => StorageConnectionBorrowed::S3(connection),
            StorageConnection::Stackit(connection) => {
                StorageConnectionBorrowed::Stackit(connection)
            }
            StorageConnection::Adls(connection) => StorageConnectionBorrowed::Adls(connection),
            StorageConnection::OneLake(connection) => {
                StorageConnectionBorrowed::OneLake(connection)
            }
            StorageConnection::Gcs(connection) => StorageConnectionBorrowed::Gcs(connection),
            #[cfg(feature = "test-utils")]
            StorageConnection::Memory(connection) => StorageConnectionBorrowed::Memory(connection),
        }
    }

    /// The storage type, as [`super::StorageProfile::storage_type`] names it.
    #[must_use]
    pub fn storage_type(&self) -> &'static str {
        self.borrowed().storage_type()
    }

    /// The location below which the warehouse stores its data.
    ///
    /// # Errors
    /// Can fail for un-normalized connections.
    pub fn base_location(&self) -> Result<Location, InvalidLocationError> {
        self.borrowed().base_location()
    }

    /// Create a storage client for this connection with `credential`.
    ///
    /// # Errors
    /// Fails if `credential` is missing where the storage type needs one, belongs to another
    /// storage type or breaks a server rule, or if the client cannot be built.
    pub async fn file_io(
        &self,
        credential: Option<&StorageCredential>,
    ) -> Result<StorageBackend, CredentialsError> {
        self.borrowed().file_io(credential).await
    }

    /// Whether the data locations of the two connections overlap. This check is only an
    /// indication and does not guarantee that they do not overlap.
    #[must_use]
    pub fn is_overlapping_location(&self, other: &Self) -> bool {
        self.borrowed().is_overlapping_location(other.borrowed())
    }

    /// The hosts this connection sets for Lakekeeper to connect to. Hosts that the storage
    /// type fixes, such as those of AWS, Azure and Google, are not included.
    #[must_use]
    pub fn configured_hosts(&self) -> Vec<url::Host> {
        self.borrowed().configured_hosts()
    }

    /// Check that `other` may replace this connection, and return `other`. Both must have the
    /// same storage type, and `other` must not change a field that moves the data, such as the
    /// bucket or the key prefix. Each storage type names its fixed fields on its own
    /// `update_with`, for example [`S3Connection::update_with`].
    ///
    /// # Errors
    /// Fails if `other` is of another storage type or changes a fixed field.
    pub fn update_with(self, other: Self) -> Result<Self, UpdateError> {
        match (self, other) {
            (StorageConnection::S3(this), StorageConnection::S3(other)) => {
                this.update_with(other).map(Into::into)
            }
            (StorageConnection::Stackit(this), StorageConnection::Stackit(other)) => {
                this.update_with(other).map(Into::into)
            }
            (StorageConnection::Adls(this), StorageConnection::Adls(other)) => {
                this.update_with(other).map(Into::into)
            }
            (StorageConnection::OneLake(this), StorageConnection::OneLake(other)) => {
                this.update_with(other).map(Into::into)
            }
            (StorageConnection::Gcs(this), StorageConnection::Gcs(other)) => {
                this.update_with(other).map(Into::into)
            }
            #[cfg(feature = "test-utils")]
            (StorageConnection::Memory(_), StorageConnection::Memory(other)) => Ok(other.into()),
            (this, other) => Err(UpdateError::IncompatibleProfiles(
                this.storage_type().to_string(),
                other.storage_type().to_string(),
            )),
        }
    }

    /// Validate the connection and canonicalize it for use with `credential`, then check that
    /// its base location can be built.
    ///
    /// # Errors
    /// Fails if a field is invalid, if `credential` does not fit the connection, or if no valid
    /// base location can be built from it.
    pub fn normalize(
        &mut self,
        credential: Option<&StorageCredential>,
    ) -> Result<(), ValidationError> {
        match self {
            StorageConnection::S3(connection) => {
                connection.normalize(credential_as(credential, StorageCredential::try_to_s3)?)
            }
            StorageConnection::Stackit(connection) => connection.normalize(credential_as(
                credential,
                StorageCredential::try_to_stackit,
            )?),
            StorageConnection::Adls(connection) => {
                credential_as(credential, StorageCredential::try_to_az)?;
                connection.normalize()
            }
            StorageConnection::OneLake(connection) => {
                connection.normalize(credential_as(credential, StorageCredential::try_to_az)?)
            }
            StorageConnection::Gcs(connection) => {
                credential_as(credential, StorageCredential::try_to_gcs)?;
                connection.normalize()
            }
            #[cfg(feature = "test-utils")]
            StorageConnection::Memory(_) => Ok(()),
        }?;
        // Location rules, such as the ban on `#` and `?`, run only when the location is built.
        self.base_location()?;
        Ok(())
    }

    /// Checks the server's rules for `credential` with this connection, without contacting
    /// storage.
    ///
    /// # Errors
    /// Fails if `credential` belongs to another storage type or breaks a server rule.
    pub fn check_credential(
        &self,
        credential: Option<&StorageCredential>,
    ) -> Result<(), ValidationError> {
        self.borrowed().check_credential(credential)
    }
}

/// The connection part of a [`StorageConnection`] or a [`super::StorageProfile`], borrowed.
/// Both forward their methods that only read the connection to this type, so that behavior
/// lives here once. Rules of the whole profile stay on the profile.
#[derive(Debug, Clone, Copy)]
pub(super) enum StorageConnectionBorrowed<'a> {
    Adls(&'a AdlsConnection),
    OneLake(&'a OneLakeConnection),
    S3(&'a S3Connection),
    Stackit(&'a StackitConnection),
    Gcs(&'a GcsConnection),
    #[cfg(feature = "test-utils")]
    Memory(&'a MemoryConnection),
}

impl StorageConnectionBorrowed<'_> {
    pub(super) fn storage_type(self) -> &'static str {
        match self {
            StorageConnectionBorrowed::S3(_) => "s3",
            StorageConnectionBorrowed::Stackit(_) => "stackit",
            StorageConnectionBorrowed::Adls(_) => "adls",
            StorageConnectionBorrowed::OneLake(_) => "onelake",
            StorageConnectionBorrowed::Gcs(_) => "gcs",
            #[cfg(feature = "test-utils")]
            StorageConnectionBorrowed::Memory(_) => "memory",
        }
    }

    pub(super) fn base_location(self) -> Result<Location, InvalidLocationError> {
        match self {
            StorageConnectionBorrowed::S3(connection) => {
                connection.base_location().map(S3Location::into_location)
            }
            StorageConnectionBorrowed::Stackit(connection) => {
                connection.base_location().map(S3Location::into_location)
            }
            StorageConnectionBorrowed::Adls(connection) => connection.base_location(),
            StorageConnectionBorrowed::OneLake(connection) => connection.base_location(),
            StorageConnectionBorrowed::Gcs(connection) => connection.base_location(),
            #[cfg(feature = "test-utils")]
            StorageConnectionBorrowed::Memory(connection) => connection.base_location(),
        }
    }

    pub(super) async fn file_io(
        self,
        credential: Option<&StorageCredential>,
    ) -> Result<StorageBackend, CredentialsError> {
        match self {
            StorageConnectionBorrowed::S3(connection) => connection
                .lakekeeper_io(credential_as(credential, StorageCredential::try_to_s3)?)
                .await
                .map(Into::into),
            StorageConnectionBorrowed::Stackit(connection) => connection
                .lakekeeper_io(credential_as(
                    credential,
                    StorageCredential::try_to_stackit,
                )?)
                .await
                .map(Into::into),
            StorageConnectionBorrowed::Adls(connection) => connection
                .lakekeeper_io(required_credential_as(
                    credential,
                    "adls",
                    StorageCredential::try_to_az,
                )?)
                .await
                .map(Into::into),
            StorageConnectionBorrowed::OneLake(connection) => connection
                .lakekeeper_io(required_credential_as(
                    credential,
                    "onelake",
                    StorageCredential::try_to_az,
                )?)
                .await
                .map(Into::into),
            StorageConnectionBorrowed::Gcs(connection) => connection
                .lakekeeper_io(required_credential_as(
                    credential,
                    "gcs",
                    StorageCredential::try_to_gcs,
                )?)
                .await
                .map(Into::into),
            #[cfg(feature = "test-utils")]
            StorageConnectionBorrowed::Memory(_) => Ok(StorageBackend::Memory(
                lakekeeper_io::memory::MemoryStorage::new(),
            )),
        }
    }

    pub(super) fn is_overlapping_location(self, other: Self) -> bool {
        match (self, other) {
            (StorageConnectionBorrowed::S3(this), StorageConnectionBorrowed::S3(other)) => {
                this.is_overlapping_location(other)
            }
            (
                StorageConnectionBorrowed::Stackit(this),
                StorageConnectionBorrowed::Stackit(other),
            ) => this.is_overlapping_location(other),
            // An S3 connection can name a STACKIT bucket. An un-normalized STACKIT connection
            // cannot be proven disjoint, as between two STACKIT connections.
            (StorageConnectionBorrowed::S3(s3), StorageConnectionBorrowed::Stackit(stackit))
            | (StorageConnectionBorrowed::Stackit(stackit), StorageConnectionBorrowed::S3(s3)) => {
                stackit
                    .to_s3()
                    .map_or(true, |stackit| s3.is_overlapping_location(&stackit))
            }
            (StorageConnectionBorrowed::Adls(this), StorageConnectionBorrowed::Adls(other)) => {
                this.is_overlapping_location(other)
            }
            (
                StorageConnectionBorrowed::OneLake(this),
                StorageConnectionBorrowed::OneLake(other),
            ) => this.is_overlapping_location(other),
            // An ADLS connection can name a `OneLake` lakehouse folder.
            // shortcut: an ADLS connection that names the workspace or lakehouse by name, not by
            // ID, is not matched; matching it needs the Fabric API.
            (
                StorageConnectionBorrowed::Adls(adls),
                StorageConnectionBorrowed::OneLake(onelake),
            )
            | (
                StorageConnectionBorrowed::OneLake(onelake),
                StorageConnectionBorrowed::Adls(adls),
            ) => adls.storage_root().overlaps(&onelake.storage_root()),
            (StorageConnectionBorrowed::Gcs(this), StorageConnectionBorrowed::Gcs(other)) => {
                this.is_overlapping_location(other)
            }
            _ => false,
        }
    }

    pub(super) fn check_credential(
        self,
        credential: Option<&StorageCredential>,
    ) -> Result<(), ValidationError> {
        match self {
            StorageConnectionBorrowed::S3(connection) => {
                connection
                    .check_credential(credential_as(credential, StorageCredential::try_to_s3)?)?;
            }
            StorageConnectionBorrowed::Stackit(_) => {
                credential_as(credential, StorageCredential::try_to_stackit)?;
            }
            StorageConnectionBorrowed::Adls(_) | StorageConnectionBorrowed::OneLake(_) => {
                credential_as(credential, StorageCredential::try_to_az)?;
            }
            StorageConnectionBorrowed::Gcs(_) => {
                credential_as(credential, StorageCredential::try_to_gcs)?;
            }
            #[cfg(feature = "test-utils")]
            StorageConnectionBorrowed::Memory(_) => {}
        }
        Ok(())
    }

    pub(super) fn configured_hosts(self) -> Vec<url::Host> {
        let host_of = |url: &Option<url::Url>| {
            url.as_ref()
                .and_then(url::Url::host)
                .map(|host| host.to_owned())
        };
        let mut hosts: Vec<url::Host> = match self {
            StorageConnectionBorrowed::S3(connection) => connection.endpoint_hosts(),
            StorageConnectionBorrowed::Stackit(connection) if connection.endpoint.is_some() => {
                connection
                    .to_s3()
                    .map(|connection| connection.endpoint_hosts())
                    .unwrap_or_default()
            }
            StorageConnectionBorrowed::Stackit(_) => Vec::new(),
            StorageConnectionBorrowed::Adls(connection) => connection
                .custom_account_host()
                .map(url::Host::Domain)
                .into_iter()
                .chain(host_of(&connection.authority_host))
                .collect(),
            StorageConnectionBorrowed::OneLake(connection) => {
                host_of(&connection.authority_host).into_iter().collect()
            }
            StorageConnectionBorrowed::Gcs(_) => Vec::new(),
            #[cfg(feature = "test-utils")]
            StorageConnectionBorrowed::Memory(_) => Vec::new(),
        };
        // An S3 connection often uses the same host for the bucket, the endpoint and STS.
        hosts.dedup();
        hosts
    }
}

impl From<StorageConnectionBorrowed<'_>> for StorageConnection {
    fn from(connection: StorageConnectionBorrowed<'_>) -> Self {
        match connection {
            StorageConnectionBorrowed::S3(connection) => connection.clone().into(),
            StorageConnectionBorrowed::Stackit(connection) => connection.clone().into(),
            StorageConnectionBorrowed::Adls(connection) => connection.clone().into(),
            StorageConnectionBorrowed::OneLake(connection) => connection.clone().into(),
            StorageConnectionBorrowed::Gcs(connection) => connection.clone().into(),
            #[cfg(feature = "test-utils")]
            StorageConnectionBorrowed::Memory(connection) => connection.clone().into(),
        }
    }
}

#[cfg(test)]
mod tests {
    use serde_json::Value;

    use super::*;
    use crate::service::storage::{
        S3Connection, S3Credential, S3Flavor, S3Profile, S3StorageSettings,
        StackitAccessKeyCredential, StackitConnection, StackitCredential, StorageCredential,
        StorageProfile, error::UpdateError, s3::S3AccessKeyCredential, wire_format_tests,
    };

    fn connection_of(stored: Value) -> StorageConnection {
        serde_json::from_value::<StorageProfile>(stored)
            .unwrap()
            .connection()
    }

    #[test]
    fn connection_of_each_profile_has_the_connection_fields() {
        let cases = [
            (
                wire_format_tests::s3_stored(),
                wire_format_tests::s3_connection(),
            ),
            (
                wire_format_tests::stackit_stored(),
                wire_format_tests::stackit_connection(),
            ),
            (
                wire_format_tests::gcs_stored(),
                wire_format_tests::gcs_connection(),
            ),
            (
                wire_format_tests::adls_stored(),
                wire_format_tests::adls_connection(),
            ),
            (
                wire_format_tests::onelake_stored(),
                wire_format_tests::onelake_connection(),
            ),
            #[cfg(feature = "test-utils")]
            (
                wire_format_tests::memory_stored(),
                wire_format_tests::memory_connection(),
            ),
        ];
        for (stored, expected) in cases {
            let profile: StorageProfile = serde_json::from_value(stored).unwrap();
            let connection = profile.connection();
            assert_eq!(connection.storage_type(), profile.storage_type());
            assert_eq!(
                connection.base_location().unwrap(),
                profile.base_location().unwrap()
            );
            assert_eq!(serde_json::to_value(&connection).unwrap(), expected);
        }
    }

    #[test]
    fn connection_without_a_valid_base_location_is_refused() {
        let mut adls = wire_format_tests::adls_stored();
        adls["key-prefix"] = "wh#1".into();
        let mut onelake = wire_format_tests::onelake_stored();
        onelake["directory-rel-path"] = "wh#1".into();

        for stored in [adls, onelake] {
            let mut profile: StorageProfile = serde_json::from_value(stored).unwrap();
            let mut connection = profile.connection();
            let profile_error = profile.normalize(None).unwrap_err();
            assert!(
                matches!(profile_error, ValidationError::InvalidLocation(_)),
                "{profile_error:?}"
            );
            let connection_error = connection.normalize(None).unwrap_err();
            assert!(
                matches!(connection_error, ValidationError::InvalidLocation(_)),
                "{connection_error:?}"
            );
        }
    }

    fn oss_credential() -> StorageCredential {
        S3Credential::AliyunOss(S3AccessKeyCredential {
            access_key_id: "oss-access-key-id".to_string(),
            secret_access_key: "oss-secret-access-key".to_string(),
            external_id: None,
        })
        .into()
    }

    fn oss_connection() -> S3Connection {
        S3Connection::builder()
            .bucket("oss-bucket".to_string())
            .region("cn-hangzhou".to_string())
            .endpoint("https://oss-cn-hangzhou.aliyuncs.com".parse().unwrap())
            .flavor(S3Flavor::Aws)
            .build()
    }

    #[test]
    fn oss_connection_normalizes_without_a_role_but_its_profile_does_not() {
        let credential = oss_credential();
        let mut connection = StorageConnection::S3(oss_connection());
        connection.normalize(Some(&credential)).unwrap();
        let StorageConnection::S3(normalized) = &connection else {
            unreachable!("an S3 connection");
        };
        assert_eq!(normalized.flavor, S3Flavor::S3Compat);

        let mut profile: StorageProfile = S3Profile::builder()
            .connection(oss_connection())
            .settings(S3StorageSettings::builder().sts_enabled(false).build())
            .build()
            .into();
        let Err(ValidationError::InvalidProfile(error)) = profile.normalize(Some(&credential))
        else {
            panic!("the profile must need a role");
        };
        assert_eq!(error.entity, "sts-role-arn");
    }

    #[test]
    fn connection_update_keeps_the_bucket() {
        let connection = connection_of(wire_format_tests::s3_stored());
        let mut other = wire_format_tests::s3_connection();
        other["bucket"] = "other-bucket".into();
        let other: StorageConnection = serde_json::from_value(other).unwrap();

        let Err(UpdateError::ImmutableField(field)) = connection.update_with(other) else {
            panic!("the bucket must not change");
        };
        assert_eq!(field, "bucket");
    }

    #[test]
    fn connection_update_needs_the_same_storage_type() {
        let s3 = connection_of(wire_format_tests::s3_stored());
        let gcs = connection_of(wire_format_tests::gcs_stored());

        let Err(UpdateError::IncompatibleProfiles(this, other)) = s3.update_with(gcs) else {
            panic!("an S3 connection cannot become a GCS connection");
        };
        assert_eq!((this.as_str(), other.as_str()), ("s3", "gcs"));
    }

    #[test]
    fn overlapping_s3_and_stackit_connections() {
        let stackit = StorageConnection::Stackit(
            StackitConnection::builder()
                .bucket("b".to_string())
                .region("eu01".to_string())
                .key_prefix("wh".to_string())
                .build(),
        );
        let s3 = |bucket: &str, prefix: &str| {
            StorageConnection::S3(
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
        };

        assert!(s3("b", "wh/inner").is_overlapping_location(&stackit));
        assert!(stackit.is_overlapping_location(&s3("b", "wh/inner")));
        assert!(!s3("b", "other").is_overlapping_location(&stackit));
        assert!(!s3("c", "wh").is_overlapping_location(&stackit));
    }

    #[test]
    fn stackit_connection_normalizes_with_a_stackit_credential() {
        let credential: StorageCredential =
            StackitCredential::AccessKey(StackitAccessKeyCredential {
                access_key_id: "stackit-access-key-id".to_string(),
                secret_access_key: "stackit-secret-access-key".to_string(),
            })
            .into();
        let mut connection = connection_of(wire_format_tests::stackit_stored());
        let StorageConnection::Stackit(stackit) = &mut connection else {
            unreachable!("a STACKIT connection");
        };
        stackit.region = " eu01 ".to_string();
        stackit.key_prefix = Some("/wf/prefix/".to_string());

        connection.normalize(Some(&credential)).unwrap();
        assert_eq!(
            serde_json::to_value(&connection).unwrap(),
            wire_format_tests::stackit_connection()
        );
    }
}
