//! The audit record of a response that carries vended storage credentials.
//!
//! A backend reports what it vended as a [`VendSource`] on its `TableConfig`.
//! `StorageProfile::generate_table_config` turns that into a [`VendRecordDraft`] while
//! [`vend_recording`](crate::service::events::backends::audit::parts::vend_recording) holds,
//! and the route's `release` completes the draft with its [`VendEndpoint`] and dispatches it.

use iceberg::TableIdent;
use iceberg_ext::configs::table::s3;
use lakekeeper_io::Location;

use super::{StoragePermissions, TableConfig};
use crate::{
    WarehouseId,
    audit::{OperationRecord, RecordOrigin, RecordTime, Wire},
    request_metadata::RequestMetadata,
    service::{
        BasicTabularInfo, TabularId,
        authz::ResourceType,
        events::{
            EventDispatcher,
            backends::audit::{AuditOperation, AuditOutcome},
            dispatch::dispatch_inline_or_spawn,
        },
    },
};

/// The kind of a vended storage credential.
#[crate::audit::audit_part(field = "credential_type")]
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum CredentialType {
    /// Temporary credentials from STS `AssumeRole`: AWS, or an S3-compatible store with STS
    /// such as MinIO or STACKIT.
    S3Sts,
    /// Temporary credentials from the Cloudflare R2 temporary credentials API.
    R2TemporaryCredentials,
    /// Temporary credentials from Alibaba Cloud STS `AssumeRole`.
    AliyunSts,
    /// A service SAS for ADLS, signed with the storage account's shared key.
    AdlsServiceSas,
    /// A user delegation SAS for ADLS, signed with a key Azure delegates to an Entra ID
    /// identity.
    AdlsUserDelegationSas,
    /// A user delegation SAS for Microsoft Fabric `OneLake`.
    OnelakeUserDelegationSas,
    /// A downscoped OAuth access token for GCS, from Google STS.
    GcsDownscopedToken,
}

impl CredentialType {
    /// Whether the credential has a temporary access key ID of its own, which the storage
    /// provider's logs name.
    fn has_own_key_id(self) -> bool {
        match self {
            Self::S3Sts | Self::AliyunSts => true,
            // R2's temporary key ID is the parent key's, so it names no single vend. A SAS
            // and a token carry no key ID.
            Self::R2TemporaryCredentials
            | Self::AdlsServiceSas
            | Self::AdlsUserDelegationSas
            | Self::OnelakeUserDelegationSas
            | Self::GcsDownscopedToken => false,
        }
    }
}

/// The route whose response carries vended credentials. A retry names the route it retries.
#[crate::audit::audit_part(field = "endpoint")]
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum VendEndpoint {
    /// Load a table.
    LoadTable,
    /// Load the credentials of a table.
    LoadTableCredentials,
    /// Create a table.
    CreateTable,
    /// Register a table.
    RegisterTable,
    /// Load a generic table.
    LoadGenericTable,
    /// Load the credentials of a generic table.
    LoadGenericTableCredentials,
}

/// What a backend vended, as it reports it next to the credential.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) struct VendSource {
    pub(crate) credential_type: CredentialType,
    /// Whether the credential is one another request fetched: a cache hit, or a wait for
    /// another request's fetch.
    pub(crate) from_cache: bool,
}

/// The `context` of a vend record: the storage credentials one response carries, and the
/// access they give.
#[crate::audit::audit_part(context)]
struct VendContextRecord {
    /// The warehouse of the table.
    warehouse_id: String,
    /// The kind of table: `table` or `generic-table`.
    resource_type: Wire<ResourceType>,
    /// The table's id.
    resource_id: String,
    /// The table's namespace, as the request named it.
    namespace: String,
    /// The table's name, as the request named it.
    name: String,
    /// The storage location the credentials cover: the table's location.
    location: String,
    /// What the credentials allow below `location`.
    storage_permissions: Wire<StoragePermissions>,
    /// The kind of credential.
    credential_type: Wire<CredentialType>,
    /// The temporary access key ID, which the storage provider's logs name. Only for
    /// `s3_sts` and `aliyun_sts`. Records of one cached credential carry the same ID.
    #[serde(skip_serializing_if = "Option::is_none")]
    credential_id: Option<String>,
    /// When the credentials expire. Absent when no expiry is known.
    #[serde(skip_serializing_if = "Option::is_none")]
    expires_at: Option<RecordTime>,
    /// Whether the response reuses credentials another request fetched. Callers with the
    /// same storage permissions on the same table share a cached credential.
    from_cache: bool,
    /// The route whose response carries the credentials. A retry names the route it retries.
    endpoint: Wire<VendEndpoint>,
}

/// A vend record that waits for the route that releases the credentials.
#[derive(Debug)]
pub(crate) struct VendRecordDraft {
    origin: RecordOrigin,
    warehouse_id: WarehouseId,
    tabular_id: TabularId,
    requested_ident: TableIdent,
    location: Location,
    storage_permissions: StoragePermissions,
    source: VendSource,
    pub(super) credential_id: Option<String>,
    pub(super) expires_at: Option<RecordTime>,
}

impl VendRecordDraft {
    /// The draft for `table_config`, or `None` unless `recording`, `creds` is not empty and
    /// the backend reported a [`VendSource`].
    ///
    /// Borrowed inputs only: the backend owns the request for short-term credentials by now.
    pub(super) fn build(
        recording: bool,
        table_config: &TableConfig,
        location: &Location,
        storage_permissions: StoragePermissions,
        request_metadata: &RequestMetadata,
        tabular_info: &impl BasicTabularInfo,
    ) -> Option<Self> {
        if !recording || table_config.creds.inner().is_empty() {
            return None;
        }
        let source = table_config.vend_source?;
        let credential_id = if source.credential_type.has_own_key_id() {
            table_config.creds.get_prop_opt::<s3::AccessKeyId>()
        } else {
            None
        };
        Some(Self {
            origin: request_metadata.into(),
            warehouse_id: tabular_info.warehouse_id(),
            tabular_id: tabular_info.tabular_id(),
            requested_ident: tabular_info.requested_tabular_ident().clone(),
            location: location.clone(),
            storage_permissions,
            source,
            credential_id,
            expires_at: table_config
                .credentials_expiration_ms
                .and_then(chrono::DateTime::from_timestamp_millis)
                .map(RecordTime::from),
        })
    }

    /// Complete the record with `endpoint` and hand it to every listener of `events`.
    ///
    /// A listener that does not finish at once continues on a task of its own, so the
    /// response is not delayed and a dropped handler still delivers the record.
    pub(super) fn dispatch(self, endpoint: VendEndpoint, events: &EventDispatcher) {
        let (resource_type, resource_id) = match self.tabular_id {
            TabularId::Table(id) => (ResourceType::Table, id.to_string()),
            TabularId::View(id) => (ResourceType::View, id.to_string()),
            TabularId::GenericTable(id) => (ResourceType::GenericTable, id.to_string()),
        };
        let record = OperationRecord::new(
            AuditOperation::StorageCredentialsVended.as_wire(),
            self.origin,
            AuditOutcome::Success.as_wire(),
        )
        .context(VendContextRecord {
            warehouse_id: self.warehouse_id.to_string(),
            resource_type: resource_type.as_wire(),
            resource_id,
            namespace: self.requested_ident.namespace.to_string(),
            name: self.requested_ident.name,
            location: self.location.to_string(),
            storage_permissions: self.storage_permissions.as_wire(),
            credential_type: self.source.credential_type.as_wire(),
            credential_id: self.credential_id,
            expires_at: self.expires_at,
            from_cache: self.source.from_cache,
            endpoint: endpoint.as_wire(),
        })
        .message("Storage credentials vended");
        let events = events.clone();
        dispatch_inline_or_spawn(async move { record.dispatch(&events).await });
    }
}

#[cfg(test)]
mod tests {
    use iceberg_ext::configs::table::{TableProperties, creds};

    use super::*;
    use crate::service::TableInfo;

    const EXPIRES_AT_MS: i64 = 1_900_000_000_000;

    fn vended_config(credential_type: CredentialType) -> TableConfig {
        let mut creds = TableProperties::default();
        creds.insert(&s3::AccessKeyId("ASIATEMPORARYKEY".to_string()));
        creds.insert(&s3::SecretAccessKey("the-secret-key".to_string()));
        creds.insert(&s3::SessionToken("the-session-token".to_string()));
        creds.insert(&creds::ExpirationTimeMs(EXPIRES_AT_MS));
        TableConfig {
            config: creds.clone(),
            creds,
            credentials_expiration_ms: Some(EXPIRES_AT_MS),
            remote_signing: None,
            vend_source: Some(VendSource {
                credential_type,
                from_cache: false,
            }),
        }
    }

    fn build_for(recording: bool, table_config: &TableConfig) -> Option<VendRecordDraft> {
        let tabular_info = TableInfo::new_random(WarehouseId::new_random());
        VendRecordDraft::build(
            recording,
            table_config,
            &tabular_info.location,
            StoragePermissions::Read,
            &RequestMetadata::new_unauthenticated(),
            &tabular_info,
        )
    }

    #[test]
    fn no_draft_while_not_recording() {
        assert!(build_for(false, &vended_config(CredentialType::S3Sts)).is_none());
    }

    #[test]
    fn no_draft_without_a_credential() {
        let mut table_config = vended_config(CredentialType::S3Sts);
        table_config.creds = TableProperties::default();
        assert!(build_for(true, &table_config).is_none());
    }

    #[test]
    fn no_draft_when_the_backend_reports_no_source() {
        let mut table_config = vended_config(CredentialType::S3Sts);
        table_config.vend_source = None;
        assert!(build_for(true, &table_config).is_none());
    }

    #[test]
    fn a_draft_names_the_temporary_key_only_for_credentials_with_their_own_key() {
        let key_of = |credential_type| {
            build_for(true, &vended_config(credential_type))
                .expect("a vended credential while recording gives a draft")
                .credential_id
        };
        assert_eq!(
            key_of(CredentialType::S3Sts).as_deref(),
            Some("ASIATEMPORARYKEY")
        );
        assert_eq!(
            key_of(CredentialType::AliyunSts).as_deref(),
            Some("ASIATEMPORARYKEY")
        );
        assert_eq!(key_of(CredentialType::R2TemporaryCredentials), None);
    }

    #[test]
    fn a_draft_carries_the_expiry_and_no_expiry_when_none_is_known() {
        let draft = build_for(true, &vended_config(CredentialType::S3Sts)).expect("a draft");
        assert_eq!(
            draft.expires_at,
            Some(RecordTime::from(
                chrono::DateTime::from_timestamp_millis(EXPIRES_AT_MS).expect("valid millis")
            ))
        );

        let mut table_config = vended_config(CredentialType::S3Sts);
        table_config.credentials_expiration_ms = None;
        assert_eq!(
            build_for(true, &table_config).expect("a draft").expires_at,
            None
        );
    }
}
