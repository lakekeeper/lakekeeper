#![allow(clippy::module_name_repetitions)]

use lakekeeper_io::{
    InvalidLocationError, Location,
    hf::{HfAuth, HfStorage, validate_repo_id},
};
use serde::{Deserialize, Serialize};
use veil::Redact;

use crate::{
    CONFIG, WarehouseId,
    api::{CatalogConfig, iceberg::supported_endpoints},
    service::storage::{
        error::{CredentialsError, UpdateError, ValidationError},
        storage_layout::StorageLayout,
    },
};

/// A Hugging Face Storage Bucket.
///
/// A bucket holds objects outside of a git repository, so Lakekeeper writes and deletes them
/// without creating a commit. Models, datasets and Spaces are git repositories and record one
/// commit per write, which is why this profile accepts buckets only.
#[derive(Debug, Hash, Eq, Clone, PartialEq, Serialize, Deserialize)]
#[cfg_attr(feature = "open-api", derive(utoipa::ToSchema))]
#[serde(rename_all = "kebab-case")]
pub struct HfProfile {
    /// Repository id of the bucket, `<namespace>/<name>`.
    /// The warehouse location is `hf://buckets/<namespace>/<name>/<key-prefix>`.
    pub bucket: String,
    /// Subpath in the bucket to use.
    pub key_prefix: Option<String>,
    /// Storage layout for namespace and tabular paths.
    #[serde(default)]
    pub storage_layout: Option<StorageLayout>,
}

#[derive(Redact, Hash, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[cfg_attr(feature = "open-api", derive(utoipa::ToSchema))]
#[serde(tag = "credential-type", rename_all = "kebab-case")]
/// Hugging Face credentials
pub enum HfCredential {
    /// A Hugging Face user access token.
    ///
    /// A fine-grained token scoped to the bucket grants the least: Lakekeeper writes and
    /// deletes objects below the warehouse location.
    #[cfg_attr(feature = "open-api", schema(title = "HfCredentialAccessToken"))]
    AccessToken {
        #[redact(partial)]
        token: String,
    },

    /// The token configured on the system that runs Lakekeeper: the `HF_TOKEN` environment
    /// variable, or the token file written by `hf auth login`.
    #[cfg_attr(feature = "open-api", schema(title = "HfCredentialSystemIdentity"))]
    SystemIdentity {},
}

#[derive(Debug, Hash, Copy, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[cfg_attr(feature = "open-api", derive(utoipa::ToSchema))]
#[serde(rename_all = "kebab-case")]
pub enum HfCredentialType {
    /// A user access token
    AccessToken,
    /// The token configured on the system that runs Lakekeeper
    SystemIdentity,
}

impl HfProfile {
    /// Create a new Hugging Face storage client.
    ///
    /// # Errors
    /// Fails if the credential is disabled on this deployment.
    pub fn lakekeeper_io(&self, credential: &HfCredential) -> Result<HfStorage, CredentialsError> {
        let auth = HfAuth::try_from(credential.clone())?;
        Ok(HfStorage::new(auth))
    }

    /// Validate the profile.
    ///
    /// # Errors
    /// Fails if the repository id is invalid, the key prefix is too long, the base location
    /// the two build is not a location, or the credential is one this deployment refuses.
    pub(super) fn normalize(
        &mut self,
        credential: Option<&HfCredential>,
    ) -> Result<(), ValidationError> {
        validate_repo_id(&self.bucket)?;
        self.normalize_key_prefix()?;
        // The Hub resolves repository ids without case, so two spellings of one bucket must
        // not become two warehouses over the same objects.
        self.bucket = self.bucket.to_ascii_lowercase();
        // Builds the location, which rejects a key prefix with an empty segment.
        self.base_location().map(|_| ())?;
        Self::check_credential(credential)?;
        Ok(())
    }

    /// Checks the server's rules for `credential` with this profile, without contacting
    /// storage.
    ///
    /// # Errors
    /// Fails if the credential is not a Hugging Face credential, or if this deployment
    /// refuses it.
    pub(crate) fn check_credential(
        credential: Option<&HfCredential>,
    ) -> Result<(), CredentialsError> {
        // Building the client applies the deployment rules: the system identity needs
        // `LAKEKEEPER__ENABLE_HF_SYSTEM_CREDENTIALS`, and an access token needs a token.
        credential.map_or(Ok(()), |credential| {
            HfAuth::try_from(credential.clone()).map(|_| ())
        })
    }

    /// Validate the profile with credentials.
    ///
    /// # Errors
    /// Fails if the bucket or key prefix changed.
    pub fn update_with(self, mut other: Self) -> Result<Self, UpdateError> {
        // A change of case is not a change of bucket: the Hub resolves both spellings.
        if !self.bucket.eq_ignore_ascii_case(&other.bucket) {
            return Err(UpdateError::ImmutableField("bucket".to_string()));
        }

        if self.key_prefix != other.key_prefix {
            return Err(UpdateError::ImmutableField("key_prefix".to_string()));
        }

        if other.storage_layout.is_none() {
            other.storage_layout = self.storage_layout;
        }

        Ok(other)
    }

    #[must_use]
    #[allow(clippy::unused_self)]
    pub fn generate_catalog_config(&self, _: WarehouseId) -> CatalogConfig {
        CatalogConfig {
            defaults: std::collections::HashMap::new(),
            overrides: std::collections::HashMap::new(),
            endpoints: supported_endpoints().to_vec(),
            idempotency_key_lifetime: None,
        }
    }

    /// Base location of this storage profile.
    ///
    /// # Errors
    /// Can fail for un-normalized profiles.
    pub fn base_location(&self) -> Result<Location, InvalidLocationError> {
        let segments: Vec<&str> = self
            .key_prefix
            .as_deref()
            .map(|prefix| prefix.split('/').collect())
            .unwrap_or_default();
        let location = lakekeeper_io::hf::HfLocation::new(&self.bucket, &segments)?;
        Ok(location.into_location())
    }

    fn normalize_key_prefix(&mut self) -> Result<(), ValidationError> {
        if let Some(key_prefix) = self.key_prefix.as_mut() {
            // Whitespace is trimmed as well: the Hub client trims the object path it sends,
            // so a prefix that starts with a space would address the keys of the same prefix
            // without one, and the overlap check would not see the two as one location.
            *key_prefix = key_prefix
                .trim_matches(|c: char| c == '/' || c.is_whitespace())
                .to_string();
            if key_prefix.starts_with(".well-known/acme-challenge/") {
                return Err(crate::service::storage::error::InvalidProfileError {
                    source: None,
                    reason: "Storage Profile `key_prefix` cannot start with `.well-known/acme-challenge/`.".to_string(),
                    entity: "key_prefix".to_string(),
                }
                .into());
            }
        }

        if let Some(key_prefix) = self.key_prefix.as_ref()
            && key_prefix.is_empty()
        {
            self.key_prefix = None;
        }

        // Hugging Face derives the path from the repository, so the prefix only has to leave
        // room for tables below it.
        if let Some(key_prefix) = self.key_prefix.as_ref()
            && key_prefix.len() > 896
        {
            return Err(crate::service::storage::error::InvalidProfileError {
                source: None,
                reason: "Storage Profile `key_prefix` must be less than 896 characters."
                    .to_string(),
                entity: "key_prefix".to_string(),
            }
            .into());
        }

        Ok(())
    }

    #[must_use]
    /// Check whether the location of this storage profile overlaps the given one.
    pub fn is_overlapping_location(&self, other: &Self) -> bool {
        // The Hub resolves repository ids without case, so two spellings name one bucket.
        if !self.bucket.eq_ignore_ascii_case(&other.bucket) {
            return false;
        }

        if self.key_prefix == other.key_prefix {
            return true;
        }

        match (&self.key_prefix, &other.key_prefix) {
            (Some(key_prefix), Some(other_key_prefix)) => {
                let kp1 = format!("{key_prefix}/");
                let kp2 = format!("{other_key_prefix}/");
                kp1.starts_with(&kp2) || kp2.starts_with(&kp1)
            }
            (None, _) | (_, None) => true,
        }
    }
}

impl TryFrom<HfCredential> for HfAuth {
    type Error = CredentialsError;

    fn try_from(credential: HfCredential) -> Result<Self, Self::Error> {
        if !CONFIG.enable_hf_system_credentials
            && matches!(credential, HfCredential::SystemIdentity {})
        {
            return Err(CredentialsError::Misconfiguration(
                "Hugging Face system identity credentials are disabled in this Lakekeeper deployment."
                    .to_string(),
            ));
        }

        Ok(match credential {
            HfCredential::AccessToken { token } => {
                // An empty token would leave the Hub client without one, and it then reads
                // the token of the server, which the deployment flag is there to control.
                let token = token.trim();
                if token.is_empty() {
                    return Err(CredentialsError::Misconfiguration(
                        "The Hugging Face access token is empty.".to_string(),
                    ));
                }
                HfAuth::AccessToken {
                    token: token.to_string(),
                }
            }
            HfCredential::SystemIdentity {} => HfAuth::SystemIdentity {},
        })
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    /// A bucket with a key prefix of only slashes, which normalizes to none.
    fn profile2() -> HfProfile {
        profile_with_prefix("my-org/my-bucket", "/")
    }

    fn profile_with_prefix(bucket: &str, key_prefix: &str) -> HfProfile {
        profile(bucket, Some(key_prefix))
    }

    fn profile(bucket: &str, key_prefix: Option<&str>) -> HfProfile {
        HfProfile {
            bucket: bucket.to_string(),
            key_prefix: key_prefix.map(ToString::to_string),
            storage_layout: None,
        }
    }

    #[test]
    fn base_location_names_the_bucket() {
        let location = profile("my-org/my-bucket", Some("warehouse"))
            .base_location()
            .unwrap();
        assert_eq!(location.as_str(), "hf://buckets/my-org/my-bucket/warehouse");
    }

    #[test]
    fn base_location_without_a_prefix_is_the_repository_root() {
        let location = profile("my-org/my-bucket", None).base_location().unwrap();
        assert_eq!(location.as_str(), "hf://buckets/my-org/my-bucket");
    }

    #[test]
    fn normalize_strips_slashes_from_the_key_prefix() {
        let mut profile = profile("my-org/my-bucket", Some("/warehouse/"));
        profile.normalize(None).unwrap();
        assert_eq!(profile.key_prefix.as_deref(), Some("warehouse"));
    }

    #[test]
    fn a_surrounding_slash_is_normalized_before_the_common_checks() {
        // The common checks build the base location from `key_prefix`, so a profile that is
        // spelled `/warehouse/` must be normalized first, not rejected as an empty segment.
        let mut profile = crate::service::storage::StorageProfile::Hf(profile(
            "my-org/my-bucket",
            Some("/warehouse/"),
        ));
        profile.normalize(None).unwrap();
        assert_eq!(
            profile.base_location().unwrap().as_str(),
            "hf://buckets/my-org/my-bucket/warehouse"
        );

        let mut root = crate::service::storage::StorageProfile::Hf(profile2());
        root.normalize(None).unwrap();
        assert_eq!(
            root.base_location().unwrap().as_str(),
            "hf://buckets/my-org/my-bucket"
        );
    }

    #[test]
    fn normalize_rejects_a_key_prefix_with_an_empty_segment() {
        // `warehouse//table` names the same objects as `warehouse/table` under another prefix,
        // so two profiles could claim the same files.
        let mut profile = profile("my-org/my-bucket", Some("warehouse//table"));
        assert!(profile.normalize(None).is_err());
    }

    #[test]
    fn normalize_rejects_an_invalid_bucket() {
        let mut profile = profile("my-org", None);
        assert!(profile.normalize(None).is_err());
    }

    #[test]
    fn profiles_of_the_same_bucket_overlap() {
        let prefix = profile("my-org/my-bucket", Some("a"));
        let nested = profile("my-org/my-bucket", Some("a/b"));
        let other = profile("my-org/my-bucket", Some("c"));
        let other_bucket = profile("my-org/other", Some("a"));
        assert!(prefix.is_overlapping_location(&nested));
        assert!(nested.is_overlapping_location(&prefix));
        assert!(!prefix.is_overlapping_location(&other));
        assert!(!prefix.is_overlapping_location(&other_bucket));
    }

    #[test]
    fn the_bucket_and_the_key_prefix_are_immutable() {
        let current = profile("my-org/my-bucket", Some("a"));
        let moved = profile("my-org/my-bucket", Some("b"));
        assert!(matches!(
            current.clone().update_with(moved),
            Err(UpdateError::ImmutableField(_))
        ));
        let other_bucket = profile("my-org/other", Some("a"));
        assert!(matches!(
            current.update_with(other_bucket),
            Err(UpdateError::ImmutableField(_))
        ));
    }

    #[test]
    fn base_location_is_parseable_back() {
        let location = profile("my-org/my-bucket", Some("warehouse"))
            .base_location()
            .unwrap();
        let parsed = lakekeeper_io::hf::HfLocation::try_from_location(&location).unwrap();
        assert_eq!(parsed.repo_id(), "my-org/my-bucket");
        assert_eq!(parsed.path(), "warehouse");
    }

    #[test]
    fn a_profile_round_trips_through_json() {
        let profile = profile("my-org/my-bucket", Some("warehouse"));
        let json = serde_json::to_value(&profile).unwrap();
        assert_eq!(
            json,
            serde_json::json!({
                "bucket": "my-org/my-bucket",
                "key-prefix": "warehouse",
                "storage-layout": null,
            })
        );
        assert_eq!(serde_json::from_value::<HfProfile>(json).unwrap(), profile);
    }

    #[test]
    fn a_credential_round_trips_through_json() {
        let credential: HfCredential =
            serde_json::from_str(r#"{"credential-type": "access-token", "token": "hf_secret"}"#)
                .unwrap();
        assert_eq!(
            credential,
            HfCredential::AccessToken {
                token: "hf_secret".to_string()
            }
        );
        // The token stays out of the debug output.
        assert!(!format!("{credential:?}").contains("hf_secret"));

        let credential: HfCredential =
            serde_json::from_str(r#"{"credential-type": "system-identity"}"#).unwrap();
        assert_eq!(credential, HfCredential::SystemIdentity {});
    }

    #[test]
    fn an_access_token_credential_needs_no_stored_secret_beyond_the_token() {
        let auth = HfAuth::try_from(HfCredential::AccessToken {
            token: "hf_secret".to_string(),
        })
        .unwrap();
        assert_eq!(
            auth,
            HfAuth::AccessToken {
                token: "hf_secret".to_string()
            }
        );
    }

    /// The system identity is stored as a credential without a token; the deployment decides
    /// whether the server accepts it, and it is off by default.
    #[test]
    fn the_system_identity_is_refused_while_the_deployment_flag_is_off() {
        assert!(!CONFIG.enable_hf_system_credentials);
        assert!(matches!(
            HfAuth::try_from(HfCredential::SystemIdentity {}),
            Err(CredentialsError::Misconfiguration(_))
        ));
        // Refused before the profile is stored, not only when a client is built.
        let mut profile = profile("my-org/my-bucket", None);
        assert!(
            profile
                .normalize(Some(&HfCredential::SystemIdentity {}))
                .is_err()
        );
        assert!(HfProfile::check_credential(Some(&HfCredential::SystemIdentity {})).is_err());
    }

    #[test]
    fn an_empty_access_token_is_refused() {
        // The Hub client ignores an empty token and then uses the server's.
        for token in ["", "   "] {
            assert!(
                HfAuth::try_from(HfCredential::AccessToken {
                    token: token.to_string()
                })
                .is_err(),
                "{token:?}"
            );
        }
    }

    #[test]
    fn normalize_trims_whitespace_around_the_key_prefix() {
        // The Hub client trims the object path, so `/ warehouse /` and `warehouse` must not
        // become two warehouses over the same keys.
        let mut spaced_slash = profile("my-org/my-bucket", Some("/ warehouse /"));
        spaced_slash.normalize(None).unwrap();
        assert_eq!(spaced_slash.key_prefix.as_deref(), Some("warehouse"));
        assert_eq!(
            spaced_slash.base_location().unwrap().as_str(),
            "hf://buckets/my-org/my-bucket/warehouse"
        );

        let mut blank = profile_with_prefix("my-org/my-bucket", "   ");
        blank.normalize(None).unwrap();
        assert_eq!(blank.key_prefix, None);

        // Both spellings normalize to one prefix, which is what the overlap check compares.
        let plain = profile("my-org/my-bucket", Some("warehouse"));
        let mut spaced = profile_with_prefix("my-org/my-bucket", " warehouse");
        spaced.normalize(None).unwrap();
        assert_eq!(spaced, plain);
        assert!(spaced.is_overlapping_location(&plain));
    }

    #[test]
    fn normalize_lowercases_the_bucket() {
        let mut profile = profile("My-Org/My-Bucket", None);
        profile.normalize(None).unwrap();
        assert_eq!(profile.bucket, "my-org/my-bucket");
        assert_eq!(
            profile.base_location().unwrap().as_str(),
            "hf://buckets/my-org/my-bucket"
        );
    }

    #[test]
    fn case_variants_of_one_bucket_overlap() {
        let lower = profile("my-org/my-bucket", Some("warehouse"));
        let upper = profile("My-Org/My-Bucket", Some("warehouse"));
        assert!(lower.is_overlapping_location(&upper));
        assert!(upper.is_overlapping_location(&lower));
    }
}
