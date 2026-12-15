//! Partial changes to the settings of a storage profile.
//!
//! A [`StorageSettings`] value names the settings to change. Everything it
//! leaves out keeps its value, and the stored credential is not touched.
//!
//! A profile field belongs here only if its effect stays inside the warehouse's
//! storage location. A field that reaches other resources in the cloud account,
//! or that changes which server or identity Lakekeeper uses, needs the credential
//! and stays on the full profile update.

use serde::{Deserialize, Deserializer, Serialize};
use serde_with::rust::double_option;

use super::{
    GcsProfile, GenericAdlsProfile, OneLakeProfile, S3Flavor, S3Profile, StorageProfile,
    error::UpdateError, stackit::StackitProfile, storage_layout::StorageLayout,
};

/// Changes to the settings of a storage profile.
///
/// `type` is required and must match the storage type of the warehouse. Every other
/// field is optional, and a field that is left out keeps its value. A field that can be
/// cleared is reset to its default when set to `null`.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
#[cfg_attr(feature = "open-api", derive(utoipa::ToSchema))]
#[serde(tag = "type", rename_all = "kebab-case")]
pub enum StorageSettings {
    /// Settings of an S3 storage profile.
    #[serde(rename = "s3")]
    #[cfg_attr(feature = "open-api", schema(title = "StorageSettingsS3"))]
    S3(S3StorageSettings),
    /// Settings of a STACKIT storage profile.
    #[serde(rename = "stackit")]
    #[cfg_attr(feature = "open-api", schema(title = "StorageSettingsStackit"))]
    Stackit(StackitStorageSettings),
    /// Settings of an ADLS storage profile.
    #[serde(rename = "adls", alias = "azdls")]
    #[cfg_attr(feature = "open-api", schema(title = "StorageSettingsAdls"))]
    Adls(AdlsStorageSettings),
    /// Settings of a `OneLake` storage profile.
    #[serde(rename = "onelake")]
    #[cfg_attr(feature = "open-api", schema(title = "StorageSettingsOneLake"))]
    OneLake(OneLakeStorageSettings),
    /// Settings of a GCS storage profile.
    #[serde(rename = "gcs")]
    #[cfg_attr(feature = "open-api", schema(title = "StorageSettingsGcs"))]
    Gcs(GcsStorageSettings),
    #[cfg(feature = "test-utils")]
    #[serde(rename = "memory")]
    Memory(MemoryStorageSettings),
}

impl StorageSettings {
    /// The storage type these settings are for, as in [`StorageProfile::storage_type`].
    #[must_use]
    pub fn storage_type(&self) -> &'static str {
        match self {
            StorageSettings::S3(_) => "s3",
            StorageSettings::Stackit(_) => "stackit",
            StorageSettings::Adls(_) => "adls",
            StorageSettings::OneLake(_) => "onelake",
            StorageSettings::Gcs(_) => "gcs",
            #[cfg(feature = "test-utils")]
            StorageSettings::Memory(_) => "memory",
        }
    }
}

/// Settings of an S3 storage profile.
#[derive(Debug, Clone, Default, PartialEq, Serialize, Deserialize)]
#[cfg_attr(feature = "open-api", derive(utoipa::ToSchema))]
#[serde(rename_all = "kebab-case", deny_unknown_fields)]
pub struct S3StorageSettings {
    /// Enable STS credential vending.
    #[serde(
        default,
        deserialize_with = "some",
        skip_serializing_if = "Option::is_none"
    )]
    #[cfg_attr(feature = "open-api", schema(nullable = false))]
    pub sts_enabled: Option<bool>,
    /// Validity of vended STS credentials in seconds. Default: 3600.
    #[serde(
        default,
        deserialize_with = "some",
        skip_serializing_if = "Option::is_none"
    )]
    #[cfg_attr(feature = "open-api", schema(nullable = false))]
    pub sts_token_validity_seconds: Option<u64>,
    /// Enable remote signing for S3 requests. When disabled, clients cannot use remote
    /// signing even if STS is disabled. Default: true.
    #[serde(
        default,
        deserialize_with = "some",
        skip_serializing_if = "Option::is_none"
    )]
    #[cfg_attr(feature = "open-api", schema(nullable = false))]
    pub remote_signing_enabled: Option<bool>,
    /// Push `s3.delete-enabled=false` to clients. This discourages Spark from deleting
    /// files directly on `DROP TABLE ... PURGE`, which bypasses soft-deletion. Has no effect if
    /// soft-deletion is disabled for the warehouse. Default: true.
    #[serde(
        default,
        deserialize_with = "some",
        skip_serializing_if = "Option::is_none"
    )]
    #[cfg_attr(feature = "open-api", schema(nullable = false))]
    pub push_s3_delete_disabled: Option<bool>,
    /// S3 flavor to use. Default: `aws`.
    #[serde(
        default,
        deserialize_with = "some",
        skip_serializing_if = "Option::is_none"
    )]
    #[cfg_attr(feature = "open-api", schema(nullable = false))]
    pub flavor: Option<S3Flavor>,
    /// Let clients that can write to a table also read and set the tags of its objects. The
    /// identities that Lakekeeper uses for the bucket must allow tagging too. `null` resets it
    /// to the default, false.
    #[serde(
        default,
        with = "double_option",
        skip_serializing_if = "Option::is_none"
    )]
    #[cfg_attr(feature = "open-api", schema(nullable = true))]
    pub allow_object_tagging: Option<Option<bool>>,
    /// Allow `s3a://` and `s3n://` in locations. We recommend it only to register old
    /// Hadoop-based tables. `null` resets it to the default, false.
    #[serde(
        default,
        with = "double_option",
        skip_serializing_if = "Option::is_none"
    )]
    #[cfg_attr(feature = "open-api", schema(nullable = true))]
    pub allow_alternative_protocols: Option<Option<bool>>,
    /// Use path style access for S3 requests. If the storage supports both styles, we
    /// recommend not to set it. `null` removes the setting.
    #[serde(
        default,
        with = "double_option",
        skip_serializing_if = "Option::is_none"
    )]
    #[cfg_attr(feature = "open-api", schema(nullable = true))]
    pub path_style_access: Option<Option<bool>>,
    /// Use the legacy MD5 checksum for S3 operations that require a checksum, such as
    /// `DeleteObjects`. `null` resets it to the default, false.
    #[serde(
        default,
        with = "double_option",
        skip_serializing_if = "Option::is_none"
    )]
    #[cfg_attr(feature = "open-api", schema(nullable = true))]
    pub legacy_md5_behavior: Option<Option<bool>>,
    /// Add `"Principal": "*"` to every statement of the STS session policy. Some
    /// S3-compatible STS implementations need it, while AWS and MinIO refuse a policy that has
    /// one. `null` resets it to the default, false.
    #[serde(
        default,
        with = "double_option",
        skip_serializing_if = "Option::is_none"
    )]
    #[cfg_attr(feature = "open-api", schema(nullable = true))]
    pub sts_session_policy_principal: Option<Option<bool>>,
    /// Storage layout for namespace and tabular paths. `null` resets it to the default layout.
    #[serde(
        default,
        with = "double_option",
        skip_serializing_if = "Option::is_none"
    )]
    #[cfg_attr(feature = "open-api", schema(nullable = true))]
    pub storage_layout: Option<Option<StorageLayout>>,
}

/// Settings of a STACKIT storage profile.
#[derive(Debug, Clone, Default, PartialEq, Serialize, Deserialize)]
#[cfg_attr(feature = "open-api", derive(utoipa::ToSchema))]
#[serde(rename_all = "kebab-case", deny_unknown_fields)]
pub struct StackitStorageSettings {
    /// Vend temporary downscoped credentials via STS. Requires `credentials-group-urn`.
    /// Default: true.
    #[serde(
        default,
        deserialize_with = "some",
        skip_serializing_if = "Option::is_none"
    )]
    #[cfg_attr(feature = "open-api", schema(nullable = false))]
    pub sts_enabled: Option<bool>,
    /// Validity of vended credentials in seconds. Default: 3600.
    #[serde(
        default,
        deserialize_with = "some",
        skip_serializing_if = "Option::is_none"
    )]
    #[cfg_attr(feature = "open-api", schema(nullable = false))]
    pub sts_token_validity_seconds: Option<u64>,
    /// Allow clients to have Lakekeeper sign their S3 requests. It is the only client path
    /// when `sts-enabled` is false. Default: true.
    #[serde(
        default,
        deserialize_with = "some",
        skip_serializing_if = "Option::is_none"
    )]
    #[cfg_attr(feature = "open-api", schema(nullable = false))]
    pub remote_signing_enabled: Option<bool>,
    /// Push `s3.delete-enabled=false` to clients. This discourages Spark from deleting
    /// files directly, which bypasses soft-deletion. Default: true.
    #[serde(
        default,
        deserialize_with = "some",
        skip_serializing_if = "Option::is_none"
    )]
    #[cfg_attr(feature = "open-api", schema(nullable = false))]
    pub push_s3_delete_disabled: Option<bool>,
    /// Storage layout for namespace and tabular paths. `null` resets it to the default layout.
    #[serde(
        default,
        with = "double_option",
        skip_serializing_if = "Option::is_none"
    )]
    #[cfg_attr(feature = "open-api", schema(nullable = true))]
    pub storage_layout: Option<Option<StorageLayout>>,
}

/// Settings of an ADLS storage profile.
#[derive(Debug, Clone, Default, PartialEq, Serialize, Deserialize)]
#[cfg_attr(feature = "open-api", derive(utoipa::ToSchema))]
#[serde(rename_all = "kebab-case", deny_unknown_fields)]
pub struct AdlsStorageSettings {
    /// Enable SAS token vending. When disabled, clients cannot use vended credentials.
    /// Default: true.
    #[serde(
        default,
        deserialize_with = "some",
        skip_serializing_if = "Option::is_none"
    )]
    #[cfg_attr(feature = "open-api", schema(nullable = false))]
    pub sas_enabled: Option<bool>,
    /// Allow `wasbs://` in locations. We recommend it only to register old tables.
    /// Default: false.
    #[serde(
        default,
        deserialize_with = "some",
        skip_serializing_if = "Option::is_none"
    )]
    #[cfg_attr(feature = "open-api", schema(nullable = false))]
    pub allow_alternative_protocols: Option<bool>,
    /// Validity of vended SAS tokens in seconds. Max: 7 days. `null` resets it to the
    /// default, 3600.
    #[serde(
        default,
        with = "double_option",
        skip_serializing_if = "Option::is_none"
    )]
    #[cfg_attr(feature = "open-api", schema(nullable = true))]
    pub sas_token_validity_seconds: Option<Option<u64>>,
    /// Storage layout for namespace and tabular paths. `null` resets it to the default layout.
    #[serde(
        default,
        with = "double_option",
        skip_serializing_if = "Option::is_none"
    )]
    #[cfg_attr(feature = "open-api", schema(nullable = true))]
    pub storage_layout: Option<Option<StorageLayout>>,
}

/// Settings of a `OneLake` storage profile.
#[derive(Debug, Clone, Default, PartialEq, Serialize, Deserialize)]
#[cfg_attr(feature = "open-api", derive(utoipa::ToSchema))]
#[serde(rename_all = "kebab-case", deny_unknown_fields)]
pub struct OneLakeStorageSettings {
    /// Enable SAS token vending. Default: true.
    #[serde(
        default,
        deserialize_with = "some",
        skip_serializing_if = "Option::is_none"
    )]
    #[cfg_attr(feature = "open-api", schema(nullable = false))]
    pub sas_enabled: Option<bool>,
    /// Validity of vended SAS tokens in seconds. Max: 3600, the `OneLake` limit. `null`
    /// resets it to the default, 3600.
    #[serde(
        default,
        with = "double_option",
        skip_serializing_if = "Option::is_none"
    )]
    #[cfg_attr(feature = "open-api", schema(nullable = true))]
    pub sas_token_validity_seconds: Option<Option<u64>>,
    /// Storage layout for namespace and tabular paths. `null` resets it to the default layout.
    #[serde(
        default,
        with = "double_option",
        skip_serializing_if = "Option::is_none"
    )]
    #[cfg_attr(feature = "open-api", schema(nullable = true))]
    pub storage_layout: Option<Option<StorageLayout>>,
}

/// Settings of a GCS storage profile.
#[derive(Debug, Clone, Default, PartialEq, Serialize, Deserialize)]
#[cfg_attr(feature = "open-api", derive(utoipa::ToSchema))]
#[serde(rename_all = "kebab-case", deny_unknown_fields)]
pub struct GcsStorageSettings {
    /// Enable STS downscoped token vending. When disabled, clients cannot use vended
    /// credentials. Default: true.
    #[serde(
        default,
        deserialize_with = "some",
        skip_serializing_if = "Option::is_none"
    )]
    #[cfg_attr(feature = "open-api", schema(nullable = false))]
    pub sts_enabled: Option<bool>,
    /// Storage layout for namespace and tabular paths. `null` resets it to the default layout.
    #[serde(
        default,
        with = "double_option",
        skip_serializing_if = "Option::is_none"
    )]
    #[cfg_attr(feature = "open-api", schema(nullable = true))]
    pub storage_layout: Option<Option<StorageLayout>>,
}

#[cfg(feature = "test-utils")]
#[derive(Debug, Clone, Default, PartialEq, Serialize, Deserialize)]
#[cfg_attr(feature = "open-api", derive(utoipa::ToSchema))]
#[serde(rename_all = "kebab-case", deny_unknown_fields)]
pub struct MemoryStorageSettings {
    #[serde(
        default,
        with = "double_option",
        skip_serializing_if = "Option::is_none"
    )]
    #[cfg_attr(feature = "open-api", schema(nullable = true))]
    pub storage_layout: Option<Option<StorageLayout>>,
}

// Wraps a present value in `Some`, so that `null` is an error for fields that cannot be cleared.
fn some<'de, D, T>(deserializer: D) -> Result<Option<T>, D::Error>
where
    D: Deserializer<'de>,
    T: Deserialize<'de>,
{
    T::deserialize(deserializer).map(Some)
}

// Sets `$field` of the profile if the settings name it.
macro_rules! set {
    ($profile:ident, $settings:ident, $($field:ident),+ $(,)?) => {
        $(
            if let Some(value) = $settings.$field {
                $profile.$field = value;
            }
        )+
    };
}

impl StorageProfile {
    /// Apply the given settings to this profile. Settings that are not named stay as they are.
    ///
    /// # Errors
    /// Fails if the settings are for another storage type than the profile.
    pub fn apply_settings(
        mut self,
        settings: StorageSettings,
    ) -> Result<StorageProfile, UpdateError> {
        match (&mut self, settings) {
            (StorageProfile::S3(p), StorageSettings::S3(s)) => apply_s3(p, s),
            (StorageProfile::Stackit(p), StorageSettings::Stackit(s)) => apply_stackit(p, s),
            (StorageProfile::Adls(p), StorageSettings::Adls(s)) => apply_adls(p, s),
            (StorageProfile::OneLake(p), StorageSettings::OneLake(s)) => apply_onelake(p, s),
            (StorageProfile::Gcs(p), StorageSettings::Gcs(s)) => apply_gcs(p, s),
            #[cfg(feature = "test-utils")]
            (StorageProfile::Memory(p), StorageSettings::Memory(s)) => set!(p, s, storage_layout),
            (profile, settings) => {
                return Err(UpdateError::IncompatibleProfiles(
                    profile.storage_type().to_string(),
                    settings.storage_type().to_string(),
                ));
            }
        }
        Ok(self)
    }
}

fn apply_s3(p: &mut S3Profile, s: S3StorageSettings) {
    set!(
        p,
        s,
        sts_enabled,
        sts_token_validity_seconds,
        remote_signing_enabled,
        push_s3_delete_disabled,
        flavor,
        allow_object_tagging,
        allow_alternative_protocols,
        path_style_access,
        legacy_md5_behavior,
        sts_session_policy_principal,
        storage_layout,
    );
}

fn apply_stackit(p: &mut StackitProfile, s: StackitStorageSettings) {
    set!(
        p,
        s,
        sts_enabled,
        sts_token_validity_seconds,
        remote_signing_enabled,
        push_s3_delete_disabled,
        storage_layout,
    );
}

fn apply_adls(p: &mut GenericAdlsProfile, s: AdlsStorageSettings) {
    set!(
        p,
        s,
        sas_enabled,
        allow_alternative_protocols,
        sas_token_validity_seconds,
        storage_layout,
    );
}

fn apply_onelake(p: &mut OneLakeProfile, s: OneLakeStorageSettings) {
    set!(
        p,
        s,
        sas_enabled,
        sas_token_validity_seconds,
        storage_layout
    );
}

fn apply_gcs(p: &mut GcsProfile, s: GcsStorageSettings) {
    set!(p, s, sts_enabled, storage_layout);
}

#[cfg(test)]
mod tests {
    use iceberg_ext::catalog::rest::ErrorModel;
    use serde_json::json;
    use uuid::Uuid;

    use super::*;
    use crate::service::storage::{EndpointMode, MemoryProfile, TopLevelFolder};

    fn layout(template: &str) -> StorageLayout {
        StorageLayout::try_new_flat(template.to_string()).unwrap()
    }

    fn s3_profile() -> S3Profile {
        S3Profile::builder()
            .bucket("bucket".to_string())
            .region("us-east-1".to_string())
            .sts_enabled(false)
            .sts_token_validity_seconds(1000)
            .remote_signing_enabled(false)
            .push_s3_delete_disabled(false)
            .flavor(S3Flavor::S3Compat)
            .allow_object_tagging(false)
            .allow_alternative_protocols(false)
            .path_style_access(false)
            .legacy_md5_behavior(false)
            .sts_session_policy_principal(false)
            .storage_layout(layout("{name}-{uuid}"))
            .build()
    }

    fn stackit_profile() -> StackitProfile {
        StackitProfile::builder()
            .bucket("bucket".to_string())
            .region("eu01".to_string())
            .sts_enabled(false)
            .sts_token_validity_seconds(1000)
            .remote_signing_enabled(false)
            .push_s3_delete_disabled(false)
            .storage_layout(layout("{name}-{uuid}"))
            .build()
    }

    fn adls_profile() -> GenericAdlsProfile {
        GenericAdlsProfile {
            filesystem: "fs".to_string(),
            key_prefix: None,
            account_name: "account".to_string(),
            authority_host: None,
            host: None,
            sas_token_validity_seconds: Some(600),
            allow_alternative_protocols: false,
            sas_enabled: false,
            storage_layout: Some(layout("{name}-{uuid}")),
        }
    }

    fn onelake_profile() -> OneLakeProfile {
        OneLakeProfile {
            workspace_id: Uuid::nil(),
            lakehouse_id: Uuid::nil(),
            directory_rel_path: None,
            top_level_folder: TopLevelFolder::Files,
            endpoint_mode: EndpointMode::Default,
            sas_token_validity_seconds: Some(600),
            sas_enabled: false,
            authority_host: None,
            storage_layout: Some(layout("{name}-{uuid}")),
        }
    }

    fn gcs_profile() -> GcsProfile {
        GcsProfile {
            bucket: "bucket".to_string(),
            key_prefix: None,
            sts_enabled: false,
            storage_layout: Some(layout("{name}-{uuid}")),
        }
    }

    fn parse(value: serde_json::Value) -> Result<StorageSettings, serde_json::Error> {
        serde_json::from_value(value)
    }

    fn layout_json() -> serde_json::Value {
        json!({"type": "tabular-only", "tabular": "{uuid}"})
    }

    #[test]
    fn parses_every_s3_field() {
        let settings = parse(json!({
            "type": "s3",
            "sts-enabled": true,
            "sts-token-validity-seconds": 5,
            "remote-signing-enabled": true,
            "push-s3-delete-disabled": true,
            "flavor": "aws",
            "allow-object-tagging": true,
            "allow-alternative-protocols": true,
            "path-style-access": true,
            "legacy-md5-behavior": true,
            "sts-session-policy-principal": true,
            "storage-layout": layout_json(),
        }))
        .unwrap();
        assert_eq!(
            settings,
            StorageSettings::S3(S3StorageSettings {
                sts_enabled: Some(true),
                sts_token_validity_seconds: Some(5),
                remote_signing_enabled: Some(true),
                push_s3_delete_disabled: Some(true),
                flavor: Some(S3Flavor::Aws),
                allow_object_tagging: Some(Some(true)),
                allow_alternative_protocols: Some(Some(true)),
                path_style_access: Some(Some(true)),
                legacy_md5_behavior: Some(Some(true)),
                sts_session_policy_principal: Some(Some(true)),
                storage_layout: Some(Some(layout("{uuid}"))),
            })
        );
    }

    #[test]
    fn parses_every_stackit_field() {
        let settings = parse(json!({
            "type": "stackit",
            "sts-enabled": true,
            "sts-token-validity-seconds": 5,
            "remote-signing-enabled": true,
            "push-s3-delete-disabled": true,
            "storage-layout": layout_json(),
        }))
        .unwrap();
        assert_eq!(
            settings,
            StorageSettings::Stackit(StackitStorageSettings {
                sts_enabled: Some(true),
                sts_token_validity_seconds: Some(5),
                remote_signing_enabled: Some(true),
                push_s3_delete_disabled: Some(true),
                storage_layout: Some(Some(layout("{uuid}"))),
            })
        );
    }

    #[test]
    fn parses_every_adls_field() {
        let settings = parse(json!({
            "type": "adls",
            "sas-enabled": true,
            "allow-alternative-protocols": true,
            "sas-token-validity-seconds": 5,
            "storage-layout": layout_json(),
        }))
        .unwrap();
        assert_eq!(
            settings,
            StorageSettings::Adls(AdlsStorageSettings {
                sas_enabled: Some(true),
                allow_alternative_protocols: Some(true),
                sas_token_validity_seconds: Some(Some(5)),
                storage_layout: Some(Some(layout("{uuid}"))),
            })
        );
    }

    #[test]
    fn parses_every_onelake_field() {
        let settings = parse(json!({
            "type": "onelake",
            "sas-enabled": true,
            "sas-token-validity-seconds": 5,
            "storage-layout": layout_json(),
        }))
        .unwrap();
        assert_eq!(
            settings,
            StorageSettings::OneLake(OneLakeStorageSettings {
                sas_enabled: Some(true),
                sas_token_validity_seconds: Some(Some(5)),
                storage_layout: Some(Some(layout("{uuid}"))),
            })
        );
    }

    #[test]
    fn parses_every_gcs_field() {
        let settings = parse(json!({
            "type": "gcs",
            "sts-enabled": true,
            "storage-layout": layout_json(),
        }))
        .unwrap();
        assert_eq!(
            settings,
            StorageSettings::Gcs(GcsStorageSettings {
                sts_enabled: Some(true),
                storage_layout: Some(Some(layout("{uuid}"))),
            })
        );
    }

    #[test]
    fn accepts_azdls_alias() {
        let settings = parse(json!({"type": "azdls", "sas-enabled": true})).unwrap();
        assert_eq!(
            settings,
            StorageSettings::Adls(AdlsStorageSettings {
                sas_enabled: Some(true),
                ..Default::default()
            })
        );
    }

    #[test]
    fn refuses_null_on_fields_that_cannot_be_cleared_and_fields_of_the_full_update() {
        const BOOLEAN: &str = "invalid type: null, expected a boolean";
        const U64: &str = "invalid type: null, expected u64";
        let cases = [
            (json!({"type": "s3", "sts-enabled": null}), BOOLEAN),
            (
                json!({"type": "s3", "sts-token-validity-seconds": null}),
                U64,
            ),
            (
                json!({"type": "s3", "remote-signing-enabled": null}),
                BOOLEAN,
            ),
            (
                json!({"type": "s3", "push-s3-delete-disabled": null}),
                BOOLEAN,
            ),
            (
                json!({"type": "s3", "flavor": null}),
                "invalid type: null, expected string or map",
            ),
            (
                json!({"type": "s3", "endpoint": "https://example.com"}),
                "unknown field `endpoint`, expected one of `sts-enabled`, \
                 `sts-token-validity-seconds`, `remote-signing-enabled`, \
                 `push-s3-delete-disabled`, `flavor`, `allow-object-tagging`, \
                 `allow-alternative-protocols`, `path-style-access`, `legacy-md5-behavior`, \
                 `sts-session-policy-principal`, `storage-layout`",
            ),
            (json!({"type": "stackit", "sts-enabled": null}), BOOLEAN),
            (
                json!({"type": "stackit", "sts-token-validity-seconds": null}),
                U64,
            ),
            (
                json!({"type": "stackit", "remote-signing-enabled": null}),
                BOOLEAN,
            ),
            (
                json!({"type": "stackit", "push-s3-delete-disabled": null}),
                BOOLEAN,
            ),
            (
                json!({"type": "stackit", "credentials-group-urn": "urn"}),
                "unknown field `credentials-group-urn`, expected one of `sts-enabled`, \
                 `sts-token-validity-seconds`, `remote-signing-enabled`, \
                 `push-s3-delete-disabled`, `storage-layout`",
            ),
            (json!({"type": "adls", "sas-enabled": null}), BOOLEAN),
            (
                json!({"type": "adls", "allow-alternative-protocols": null}),
                BOOLEAN,
            ),
            (
                json!({"type": "adls", "host": "example.com"}),
                "unknown field `host`, expected one of `sas-enabled`, \
                 `allow-alternative-protocols`, `sas-token-validity-seconds`, `storage-layout`",
            ),
            (json!({"type": "onelake", "sas-enabled": null}), BOOLEAN),
            (
                json!({"type": "onelake", "endpoint-mode": "default"}),
                "unknown field `endpoint-mode`, expected one of `sas-enabled`, \
                 `sas-token-validity-seconds`, `storage-layout`",
            ),
            (json!({"type": "gcs", "sts-enabled": null}), BOOLEAN),
            (
                json!({"type": "gcs", "bucket": "bucket"}),
                "unknown field `bucket`, expected `sts-enabled` or `storage-layout`",
            ),
        ];
        for (value, expected) in cases {
            let err = parse(value.clone()).unwrap_err();
            assert_eq!(err.to_string(), expected, "{value}");
        }
    }

    #[test]
    fn null_clears_and_missing_keeps() {
        let cleared = parse(json!({"type": "adls", "sas-token-validity-seconds": null})).unwrap();
        assert_eq!(
            cleared,
            StorageSettings::Adls(AdlsStorageSettings {
                sas_token_validity_seconds: Some(None),
                ..Default::default()
            })
        );
        let kept = parse(json!({"type": "adls"})).unwrap();
        assert_eq!(kept, StorageSettings::Adls(AdlsStorageSettings::default()));
    }

    #[test]
    fn serialization_skips_missing_and_keeps_null() {
        let settings = StorageSettings::Adls(AdlsStorageSettings {
            sas_token_validity_seconds: Some(None),
            ..Default::default()
        });
        assert_eq!(
            serde_json::to_value(&settings).unwrap(),
            json!({"type": "adls", "sas-token-validity-seconds": null})
        );
    }

    fn apply(profile: impl Into<StorageProfile>, settings: StorageSettings) -> StorageProfile {
        profile.into().apply_settings(settings).unwrap()
    }

    #[test]
    fn apply_changes_only_named_fields_s3() {
        let base = s3_profile();
        let new_layout = layout("{uuid}");
        let with = |change: fn(&mut S3Profile)| {
            let mut profile = base.clone();
            change(&mut profile);
            profile
        };
        let cases: Vec<(S3StorageSettings, S3Profile)> = vec![
            (
                S3StorageSettings {
                    sts_enabled: Some(true),
                    ..Default::default()
                },
                with(|p| p.sts_enabled = true),
            ),
            (
                S3StorageSettings {
                    sts_token_validity_seconds: Some(5),
                    ..Default::default()
                },
                with(|p| p.sts_token_validity_seconds = 5),
            ),
            (
                S3StorageSettings {
                    remote_signing_enabled: Some(true),
                    ..Default::default()
                },
                with(|p| p.remote_signing_enabled = true),
            ),
            (
                S3StorageSettings {
                    push_s3_delete_disabled: Some(true),
                    ..Default::default()
                },
                with(|p| p.push_s3_delete_disabled = true),
            ),
            (
                S3StorageSettings {
                    flavor: Some(S3Flavor::Aws),
                    ..Default::default()
                },
                with(|p| p.flavor = S3Flavor::Aws),
            ),
            (
                S3StorageSettings {
                    allow_object_tagging: Some(Some(true)),
                    ..Default::default()
                },
                with(|p| p.allow_object_tagging = Some(true)),
            ),
            (
                S3StorageSettings {
                    allow_alternative_protocols: Some(Some(true)),
                    ..Default::default()
                },
                with(|p| p.allow_alternative_protocols = Some(true)),
            ),
            (
                S3StorageSettings {
                    path_style_access: Some(Some(true)),
                    ..Default::default()
                },
                with(|p| p.path_style_access = Some(true)),
            ),
            (
                S3StorageSettings {
                    legacy_md5_behavior: Some(Some(true)),
                    ..Default::default()
                },
                with(|p| p.legacy_md5_behavior = Some(true)),
            ),
            (
                S3StorageSettings {
                    sts_session_policy_principal: Some(Some(true)),
                    ..Default::default()
                },
                with(|p| p.sts_session_policy_principal = Some(true)),
            ),
            (
                S3StorageSettings {
                    storage_layout: Some(Some(new_layout)),
                    ..Default::default()
                },
                with(|p| p.storage_layout = Some(layout("{uuid}"))),
            ),
        ];
        for (settings, expected) in cases {
            let applied = apply(base.clone(), StorageSettings::S3(settings.clone()));
            assert_eq!(applied, StorageProfile::S3(expected), "{settings:?}");
        }
    }

    #[test]
    fn apply_changes_only_named_fields_stackit() {
        let base = stackit_profile();
        let new_layout = layout("{uuid}");
        let cases: Vec<(StackitStorageSettings, StackitProfile)> = vec![
            (
                StackitStorageSettings {
                    sts_enabled: Some(true),
                    ..Default::default()
                },
                StackitProfile {
                    sts_enabled: true,
                    ..base.clone()
                },
            ),
            (
                StackitStorageSettings {
                    sts_token_validity_seconds: Some(5),
                    ..Default::default()
                },
                StackitProfile {
                    sts_token_validity_seconds: 5,
                    ..base.clone()
                },
            ),
            (
                StackitStorageSettings {
                    remote_signing_enabled: Some(true),
                    ..Default::default()
                },
                StackitProfile {
                    remote_signing_enabled: true,
                    ..base.clone()
                },
            ),
            (
                StackitStorageSettings {
                    push_s3_delete_disabled: Some(true),
                    ..Default::default()
                },
                StackitProfile {
                    push_s3_delete_disabled: true,
                    ..base.clone()
                },
            ),
            (
                StackitStorageSettings {
                    storage_layout: Some(Some(new_layout.clone())),
                    ..Default::default()
                },
                StackitProfile {
                    storage_layout: Some(new_layout),
                    ..base.clone()
                },
            ),
        ];
        for (settings, expected) in cases {
            let applied = apply(base.clone(), StorageSettings::Stackit(settings.clone()));
            assert_eq!(applied, StorageProfile::Stackit(expected), "{settings:?}");
        }
    }

    #[test]
    fn apply_changes_only_named_fields_adls() {
        let base = adls_profile();
        let new_layout = layout("{uuid}");
        let cases: Vec<(AdlsStorageSettings, GenericAdlsProfile)> = vec![
            (
                AdlsStorageSettings {
                    sas_enabled: Some(true),
                    ..Default::default()
                },
                GenericAdlsProfile {
                    sas_enabled: true,
                    ..base.clone()
                },
            ),
            (
                AdlsStorageSettings {
                    allow_alternative_protocols: Some(true),
                    ..Default::default()
                },
                GenericAdlsProfile {
                    allow_alternative_protocols: true,
                    ..base.clone()
                },
            ),
            (
                AdlsStorageSettings {
                    sas_token_validity_seconds: Some(Some(5)),
                    ..Default::default()
                },
                GenericAdlsProfile {
                    sas_token_validity_seconds: Some(5),
                    ..base.clone()
                },
            ),
            (
                AdlsStorageSettings {
                    storage_layout: Some(Some(new_layout.clone())),
                    ..Default::default()
                },
                GenericAdlsProfile {
                    storage_layout: Some(new_layout),
                    ..base.clone()
                },
            ),
        ];
        for (settings, expected) in cases {
            let applied = apply(base.clone(), StorageSettings::Adls(settings.clone()));
            assert_eq!(applied, StorageProfile::Adls(expected), "{settings:?}");
        }
    }

    #[test]
    fn apply_changes_only_named_fields_onelake() {
        let base = onelake_profile();
        let new_layout = layout("{uuid}");
        let cases: Vec<(OneLakeStorageSettings, OneLakeProfile)> = vec![
            (
                OneLakeStorageSettings {
                    sas_enabled: Some(true),
                    ..Default::default()
                },
                OneLakeProfile {
                    sas_enabled: true,
                    ..base.clone()
                },
            ),
            (
                OneLakeStorageSettings {
                    sas_token_validity_seconds: Some(Some(5)),
                    ..Default::default()
                },
                OneLakeProfile {
                    sas_token_validity_seconds: Some(5),
                    ..base.clone()
                },
            ),
            (
                OneLakeStorageSettings {
                    storage_layout: Some(Some(new_layout.clone())),
                    ..Default::default()
                },
                OneLakeProfile {
                    storage_layout: Some(new_layout),
                    ..base.clone()
                },
            ),
        ];
        for (settings, expected) in cases {
            let applied = apply(base.clone(), StorageSettings::OneLake(settings.clone()));
            assert_eq!(applied, StorageProfile::OneLake(expected), "{settings:?}");
        }
    }

    #[test]
    fn apply_changes_only_named_fields_gcs() {
        let base = gcs_profile();
        let new_layout = layout("{uuid}");
        let cases: Vec<(GcsStorageSettings, GcsProfile)> = vec![
            (
                GcsStorageSettings {
                    sts_enabled: Some(true),
                    ..Default::default()
                },
                GcsProfile {
                    sts_enabled: true,
                    ..base.clone()
                },
            ),
            (
                GcsStorageSettings {
                    storage_layout: Some(Some(new_layout.clone())),
                    ..Default::default()
                },
                GcsProfile {
                    storage_layout: Some(new_layout),
                    ..base.clone()
                },
            ),
        ];
        for (settings, expected) in cases {
            let applied = apply(base.clone(), StorageSettings::Gcs(settings.clone()));
            assert_eq!(applied, StorageProfile::Gcs(expected), "{settings:?}");
        }
    }

    #[test]
    fn apply_changes_only_named_fields_memory() {
        let base = MemoryProfile::builder()
            .base_location("memory://base".to_string())
            .storage_layout(layout("{name}-{uuid}"))
            .build();
        let new_layout = layout("{uuid}");
        let applied = apply(
            base.clone(),
            StorageSettings::Memory(MemoryStorageSettings {
                storage_layout: Some(Some(new_layout.clone())),
            }),
        );
        let expected = MemoryProfile::builder()
            .base_location("memory://base".to_string())
            .storage_layout(new_layout)
            .build();
        assert_eq!(applied, StorageProfile::Memory(expected));
    }

    #[test]
    fn apply_null_clears_optional_field() {
        let adls = apply(
            adls_profile(),
            StorageSettings::Adls(AdlsStorageSettings {
                sas_token_validity_seconds: Some(None),
                ..Default::default()
            }),
        );
        assert_eq!(
            adls,
            StorageProfile::Adls(GenericAdlsProfile {
                sas_token_validity_seconds: None,
                ..adls_profile()
            })
        );
        let s3 = apply(
            s3_profile(),
            StorageSettings::S3(S3StorageSettings {
                storage_layout: Some(None),
                ..Default::default()
            }),
        );
        assert_eq!(
            s3,
            StorageProfile::S3(S3Profile {
                storage_layout: None,
                ..s3_profile()
            })
        );
    }

    #[test]
    fn apply_refuses_other_storage_type() {
        let err = StorageProfile::S3(s3_profile())
            .apply_settings(StorageSettings::Gcs(GcsStorageSettings::default()))
            .unwrap_err();
        let model = ErrorModel::from(err);
        assert_eq!(model.code, 400);
        assert_eq!(model.r#type, "UpdateError");
        assert_eq!(
            model.message,
            "Incompatible profiles: s3 cannot be updated with gcs"
        );
    }

    #[test]
    fn settings_storage_type_matches_profile() {
        let cases: Vec<(StorageSettings, StorageProfile)> = vec![
            (
                StorageSettings::S3(S3StorageSettings::default()),
                s3_profile().into(),
            ),
            (
                StorageSettings::Stackit(StackitStorageSettings::default()),
                stackit_profile().into(),
            ),
            (
                StorageSettings::Adls(AdlsStorageSettings::default()),
                adls_profile().into(),
            ),
            (
                StorageSettings::OneLake(OneLakeStorageSettings::default()),
                onelake_profile().into(),
            ),
            (
                StorageSettings::Gcs(GcsStorageSettings::default()),
                gcs_profile().into(),
            ),
            (
                StorageSettings::Memory(MemoryStorageSettings::default()),
                MemoryProfile::default().into(),
            ),
        ];
        for (settings, profile) in cases {
            assert_eq!(settings.storage_type(), profile.storage_type());
        }
    }
}
