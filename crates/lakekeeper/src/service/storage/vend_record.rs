//! The audit record of a response that carries vended storage credentials.
//!
//! A backend reports what it vended as a [`VendSource`] on the [`VendedCredential`] of its
//! `TableConfig`. `StorageProfile::generate_table_config` turns that into a [`VendRecordDraft`]
//! while [`vend_records_enabled`] holds, and the route's `release` completes the draft with its
//! [`VendEndpoint`] and dispatches it.
//!
//! [`vend_records_enabled`]: crate::service::events::backends::audit::parts::vend_records_enabled

use iceberg::TableIdent;
use lakekeeper_io::Location;

use super::{StoragePermissions, VendedCredential};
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
pub(crate) enum VendedCredentialType {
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

impl VendedCredentialType {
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
#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) struct VendSource {
    credential_type: VendedCredentialType,
    /// The temporary access key ID, for a credential that has one of its own.
    credential_id: Option<String>,
    /// Whether the credential is one another request fetched: a cache hit, or a wait for
    /// another request's fetch.
    from_cache: bool,
}

impl VendSource {
    /// The source of a credential of `credential_type`. It keeps `key_id` only for a type with
    /// a temporary access key ID of its own.
    pub(crate) fn new(
        credential_type: VendedCredentialType,
        key_id: Option<String>,
        from_cache: bool,
    ) -> Self {
        Self {
            credential_type,
            credential_id: key_id.filter(|_| credential_type.has_own_key_id()),
            from_cache,
        }
    }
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
    /// The storage permissions Lakekeeper decided on and vended the credentials for, below
    /// `location`.
    storage_permissions: Wire<StoragePermissions>,
    /// The kind of credential.
    credential_type: Wire<VendedCredentialType>,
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
    expires_at: Option<RecordTime>,
}

impl VendRecordDraft {
    /// The draft for `vended`.
    pub(super) fn build(
        vended: &VendedCredential,
        location: &Location,
        storage_permissions: StoragePermissions,
        request_metadata: &RequestMetadata,
        tabular_info: &impl BasicTabularInfo,
    ) -> Self {
        Self {
            origin: request_metadata.into(),
            warehouse_id: tabular_info.warehouse_id(),
            tabular_id: tabular_info.tabular_id(),
            requested_ident: tabular_info.requested_tabular_ident().clone(),
            location: location.clone(),
            storage_permissions,
            source: vended.source.clone(),
            expires_at: vended
                .expiration_ms
                .and_then(chrono::DateTime::from_timestamp_millis)
                .map(RecordTime::from),
        }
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
        let VendSource {
            credential_type,
            credential_id,
            from_cache,
        } = self.source;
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
            credential_type: credential_type.as_wire(),
            credential_id,
            expires_at: self.expires_at,
            from_cache,
            endpoint: endpoint.as_wire(),
        })
        .message("Storage credentials vended");
        let events = events.clone();
        dispatch_inline_or_spawn(async move { record.dispatch(&events).await });
    }
}

#[cfg(test)]
mod tests {
    use iceberg_ext::configs::table::TableProperties;

    use super::*;
    use crate::service::TableInfo;

    const EXPIRES_AT_MS: i64 = 1_900_000_000_000;

    fn draft_expiring_at(expiration_ms: Option<i64>) -> VendRecordDraft {
        let tabular_info = TableInfo::new_random(WarehouseId::new_random());
        VendRecordDraft::build(
            &VendedCredential {
                properties: TableProperties::default(),
                repeated_in_config: TableProperties::default(),
                expiration_ms,
                source: VendSource::new(VendedCredentialType::S3Sts, None, false),
            },
            &tabular_info.location,
            StoragePermissions::Read,
            &RequestMetadata::new_unauthenticated(),
            &tabular_info,
        )
    }

    #[test]
    fn a_draft_carries_the_expiry_and_no_expiry_when_none_is_known() {
        assert_eq!(
            draft_expiring_at(Some(EXPIRES_AT_MS)).expires_at,
            Some(RecordTime::from(
                chrono::DateTime::from_timestamp_millis(EXPIRES_AT_MS).expect("valid millis")
            ))
        );
        assert_eq!(draft_expiring_at(None).expires_at, None);
    }

    #[test]
    fn a_source_keeps_a_key_id_only_for_a_credential_type_with_its_own() {
        let key_id = || Some("STS.EXAMPLEKEY".to_string());
        assert_eq!(
            VendSource::new(VendedCredentialType::AliyunSts, key_id(), true).credential_id,
            key_id()
        );
        assert_eq!(
            VendSource::new(VendedCredentialType::R2TemporaryCredentials, key_id(), true)
                .credential_id,
            None
        );
    }
}
