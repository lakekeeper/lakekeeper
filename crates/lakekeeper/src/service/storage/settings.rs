//! The settings part of a storage profile, for every storage type, and changes to it.

use iceberg_ext::catalog::rest::ErrorModel;
use serde::{Deserialize, Serialize, de::DeserializeOwned};
use serde_json::{Map, Value};

#[cfg(feature = "test-utils")]
use super::MemoryStorageSettings;
use super::{
    AdlsStorageSettings, GcsStorageSettings, OneLakeStorageSettings, S3StorageSettings,
    StackitStorageSettings, StorageProfile, error::UpdateError,
};
use crate::utils::strict_json::{StrictJsonError, from_value_strict};

/// The storage settings of a warehouse, by storage type. They control how Lakekeeper and
/// clients use the storage, for example whether Lakekeeper vends credentials. They do not
/// change the storage location of the warehouse or how Lakekeeper reaches it.
#[derive(Debug, Hash, Clone, Eq, PartialEq, Serialize, Deserialize, derive_more::From)]
#[cfg_attr(feature = "open-api", derive(utoipa::ToSchema))]
#[serde(tag = "type", rename_all = "kebab-case")]
pub enum StorageSettings {
    #[serde(rename = "adls", alias = "azdls")]
    #[cfg_attr(feature = "open-api", schema(title = "StorageSettingsAdls"))]
    Adls(AdlsStorageSettings),
    #[serde(rename = "onelake")]
    #[cfg_attr(feature = "open-api", schema(title = "StorageSettingsOneLake"))]
    OneLake(OneLakeStorageSettings),
    #[serde(rename = "s3")]
    #[cfg_attr(feature = "open-api", schema(title = "StorageSettingsS3"))]
    S3(S3StorageSettings),
    #[serde(rename = "stackit")]
    #[cfg_attr(feature = "open-api", schema(title = "StorageSettingsStackit"))]
    Stackit(StackitStorageSettings),
    #[serde(rename = "gcs")]
    #[cfg_attr(feature = "open-api", schema(title = "StorageSettingsGcs"))]
    Gcs(GcsStorageSettings),
    #[cfg(feature = "test-utils")]
    Memory(MemoryStorageSettings),
}

impl StorageSettings {
    /// The storage type, as [`StorageProfile::storage_type`] names it.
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

/// A change to the storage settings of a warehouse: a storage type and the settings of that
/// type to change. Build it with [`Self::from_json`] and apply it with
/// [`StorageProfile::apply_settings`].
#[derive(Debug, Clone, PartialEq)]
pub struct StorageSettingsPatch {
    storage_type: &'static str,
    changes: Map<String, Value>,
}

impl StorageSettingsPatch {
    /// Check `body`, a JSON object with `type` and any of that type's storage settings.
    ///
    /// # Errors
    /// Fails with a 400 if `body` has no valid `type`, has `null` on a setting that is not
    /// optional, has any other invalid value, or has a key that is not a storage setting of
    /// its type.
    pub fn from_json(body: Value) -> Result<Self, ErrorModel> {
        let Value::Object(mut changes) = body else {
            return Err(ErrorModel::bad_request(
                "The storage settings must be a JSON object.",
                "InvalidStorageSettings",
                None,
            ));
        };
        let settings = match from_value_strict::<StorageSettings>(Value::Object(changes.clone())) {
            Ok(settings) => settings,
            Err(StrictJsonError::Invalid(e)) => {
                return Err(ErrorModel::bad_request(
                    e.to_string(),
                    "InvalidStorageSettings",
                    Some(Box::new(e)),
                ));
            }
            Err(StrictJsonError::UnknownKeys(keys)) => {
                // The body parsed, so `type` holds the name of a storage type.
                let storage_type = changes
                    .get("type")
                    .and_then(Value::as_str)
                    .unwrap_or_default();
                let keys = keys
                    .iter()
                    .map(|key| format!("`{key}`"))
                    .collect::<Vec<_>>()
                    .join(", ");
                return Err(ErrorModel::bad_request(
                    format!(
                        "Fields that are not storage settings of storage type `{storage_type}`: {keys}. This request changes only storage settings. To change other fields, update the storage profile together with the storage credential."
                    ),
                    "InvalidStorageSettings",
                    None,
                ));
            }
        };
        changes.remove("type");
        Ok(Self {
            storage_type: settings.storage_type(),
            changes,
        })
    }

    /// The storage type whose settings this patch changes.
    #[must_use]
    pub fn storage_type(&self) -> &'static str {
        self.storage_type
    }

    /// The settings this patch changes, with their new values as sent and without `type`.
    #[must_use]
    pub fn changes(&self) -> &Map<String, Value> {
        &self.changes
    }
}

impl StorageProfile {
    /// Change the storage settings of this profile as `patch` says. A setting that `patch`
    /// does not name keeps its value, and `null` resets an optional setting. The connection
    /// and the other fields of the profile stay as they are. The result is not validated: the
    /// caller normalizes it with the stored credential before storing it.
    ///
    /// # Errors
    /// Fails with a 400 if `patch` is for another storage type.
    pub fn apply_settings(&mut self, patch: &StorageSettingsPatch) -> Result<(), ErrorModel> {
        if self.storage_type() != patch.storage_type {
            return Err(UpdateError::IncompatibleProfiles(
                self.storage_type().to_string(),
                patch.storage_type.to_string(),
            )
            .into());
        }
        let merged = match self {
            StorageProfile::S3(profile) => merge(&mut profile.settings, &patch.changes),
            StorageProfile::Stackit(profile) => merge(&mut profile.settings, &patch.changes),
            StorageProfile::Adls(profile) => merge(&mut profile.settings, &patch.changes),
            StorageProfile::OneLake(profile) => merge(&mut profile.settings, &patch.changes),
            StorageProfile::Gcs(profile) => merge(&mut profile.settings, &patch.changes),
            #[cfg(feature = "test-utils")]
            StorageProfile::Memory(profile) => merge(&mut profile.settings, &patch.changes),
        };
        // `from_json` has read every change as a setting of this type, so the merge does not
        // fail.
        merged.map_err(|e| {
            ErrorModel::internal(
                "Failed to apply the storage settings.",
                "StorageSettingsMergeFailed",
                Some(Box::new(e)),
            )
        })
    }
}

/// Lay `changes` over the JSON of `settings` and read the result back into `settings`.
fn merge<T: Serialize + DeserializeOwned>(
    settings: &mut T,
    changes: &Map<String, Value>,
) -> Result<(), serde_json::Error> {
    let mut merged: Map<String, Value> = serde_json::from_value(serde_json::to_value(&*settings)?)?;
    merged.extend(changes.clone());
    *settings = serde_json::from_value(Value::Object(merged))?;
    Ok(())
}

#[cfg(test)]
mod tests {
    use iceberg_ext::catalog::rest::ErrorModel;
    use serde_json::{Value, json};

    use super::*;
    use crate::{
        service::storage::{StorageConnection, StorageProfile, wire_format_tests},
        utils::strict_json::{StrictJsonError, from_value_strict},
    };

    fn s3_profile() -> StorageProfile {
        serde_json::from_value(wire_format_tests::s3_stored()).unwrap()
    }

    fn s3_profile_with(key: &str, value: Value) -> StorageProfile {
        let mut stored = wire_format_tests::s3_stored();
        stored[key] = value;
        serde_json::from_value(stored).unwrap()
    }

    fn patched_s3_profile(body: Value) -> StorageProfile {
        let patch = StorageSettingsPatch::from_json(body).unwrap();
        let mut profile = s3_profile();
        profile.apply_settings(&patch).unwrap();
        profile
    }

    fn refused(body: Value) -> ErrorModel {
        let error = StorageSettingsPatch::from_json(body).unwrap_err();
        assert_eq!(error.code, 400);
        assert_eq!(error.r#type, "InvalidStorageSettings");
        error
    }

    #[test]
    fn patch_changes_only_the_given_setting() {
        let profile = patched_s3_profile(json!({"type": "s3", "sts-token-validity-seconds": 1800}));
        assert_eq!(
            profile,
            s3_profile_with("sts-token-validity-seconds", json!(1800))
        );
    }

    #[test]
    fn patch_with_only_type_changes_nothing() {
        assert_eq!(patched_s3_profile(json!({"type": "s3"})), s3_profile());
    }

    #[test]
    fn patch_null_resets_an_optional_setting() {
        let profile = patched_s3_profile(json!({"type": "s3", "storage-layout": null}));
        let StorageProfile::S3(s3) = &profile else {
            unreachable!("an S3 profile");
        };
        assert_eq!(s3.settings.storage_layout, None);
        assert_eq!(profile, s3_profile_with("storage-layout", Value::Null));
    }

    #[test]
    fn patch_refuses_null_on_a_required_setting() {
        refused(json!({"type": "s3", "sts-enabled": null}));
    }

    /// For every storage type: its stored profile, its connection, and the profile fields that
    /// are neither connection fields nor settings, with the S3 alias `s3-url-detection-mode`.
    fn every_type() -> Vec<(Value, Value, Value)> {
        Vec::from([
            (
                wire_format_tests::s3_stored(),
                wire_format_tests::s3_connection(),
                json!({
                    "sts-role-arn": "arn:aws:iam::123456789012:role/wf-sts",
                    "remote-signing-url-style": "path",
                    "s3-url-detection-mode": "path"
                }),
            ),
            (
                wire_format_tests::stackit_stored(),
                wire_format_tests::stackit_connection(),
                json!({"credentials-group-urn": "urn:sgws:identity::123456789012:group/wf"}),
            ),
            (
                wire_format_tests::gcs_stored(),
                wire_format_tests::gcs_connection(),
                json!({}),
            ),
            (
                wire_format_tests::adls_stored(),
                wire_format_tests::adls_connection(),
                json!({}),
            ),
            (
                wire_format_tests::onelake_stored(),
                wire_format_tests::onelake_connection(),
                json!({}),
            ),
            #[cfg(feature = "test-utils")]
            (
                wire_format_tests::memory_stored(),
                wire_format_tests::memory_connection(),
                json!({}),
            ),
        ])
    }

    #[test]
    fn patch_refuses_fields_that_need_the_credential() {
        for (_, connection, profile_fields) in every_type() {
            let storage_type = connection["type"].as_str().unwrap().to_string();
            let fields = connection
                .as_object()
                .unwrap()
                .iter()
                .chain(profile_fields.as_object().unwrap())
                .filter(|(key, _)| *key != "type");
            for (key, value) in fields {
                let error = refused(json!({"type": storage_type, key: value}));
                let expected = format!(
                    "Fields that are not storage settings of storage type `{storage_type}`: `{key}`."
                );
                assert!(
                    error.message.starts_with(&expected),
                    "{expected} {}",
                    error.message
                );
            }
        }
    }

    #[test]
    fn patch_refuses_a_setting_of_another_type() {
        let error = refused(json!({"type": "s3", "sas-enabled": true}));
        assert_eq!(
            error.message,
            "Fields that are not storage settings of storage type `s3`: `sas-enabled`. This request changes only storage settings. To change other fields, update the storage profile together with the storage credential."
        );
    }

    #[test]
    fn patch_needs_a_type() {
        refused(json!({"sts-enabled": true}));
    }

    #[test]
    fn patch_of_another_type_is_refused() {
        let patch =
            StorageSettingsPatch::from_json(json!({"type": "gcs", "sts-enabled": false})).unwrap();
        assert_eq!(patch.storage_type(), "gcs");
        assert_eq!(
            Value::Object(patch.changes().clone()),
            json!({"sts-enabled": false})
        );

        let mut profile = s3_profile();
        let error = profile.apply_settings(&patch).unwrap_err();
        assert_eq!(error.code, 400);
        assert_eq!(
            error.message,
            "Incompatible profiles: s3 cannot be updated with gcs"
        );
        assert_eq!(profile, s3_profile());
    }

    #[test]
    fn every_setting_of_every_type_passes_the_key_check() {
        for (stored, connection, profile_fields) in every_type() {
            // The stored profile without its connection fields and its profile fields.
            let mut settings = stored.as_object().unwrap().clone();
            settings.retain(|key, _| {
                key == "type"
                    || (connection.get(key).is_none() && profile_fields.get(key).is_none())
            });
            let patch = StorageSettingsPatch::from_json(Value::Object(settings)).unwrap();

            let mut profile: StorageProfile = serde_json::from_value(stored.clone()).unwrap();
            assert_eq!(patch.storage_type(), profile.storage_type());
            profile.apply_settings(&patch).unwrap();
            assert_eq!(serde_json::to_value(&profile).unwrap(), stored);
        }
    }

    #[test]
    fn connection_keys_pass_the_key_check_and_other_keys_do_not() {
        for (_, connection, _) in every_type() {
            from_value_strict::<StorageConnection>(connection.clone()).unwrap();

            for (key, value) in [("sts-enabled", json!(true)), ("key_prefix", json!("x"))] {
                let mut with_key = connection.clone();
                with_key[key] = value;
                let Err(StrictJsonError::UnknownKeys(keys)) =
                    from_value_strict::<StorageConnection>(with_key)
                else {
                    panic!("`{key}` is not a connection field");
                };
                assert_eq!(keys, vec![key.to_string()]);
            }
        }
    }
}
