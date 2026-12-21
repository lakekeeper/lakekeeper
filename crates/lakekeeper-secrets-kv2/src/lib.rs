use std::{fmt::Formatter, sync::Arc};

use anyhow::Context;
use async_trait::async_trait;
use iceberg_ext::catalog::rest::IcebergErrorResponse;
use serde::{Serialize, de::DeserializeOwned};
use tokio::{sync::RwLock, time::Sleep};
use uuid::Uuid;
use vaultrs::{
    api::AuthInfo,
    client::{Client, VaultClient},
    error::ClientError,
};
use vaultrs_login::{LoginMethod, engines::userpass::UserpassLogin};

pub mod config;

use lakekeeper::{
    api::{ErrorModel, Result},
    service::{
        health::{Health, HealthExt, HealthStatus},
        secrets::{Secret, SecretId, SecretStore},
    },
};

use crate::config::KV2Config;

#[async_trait::async_trait]
impl SecretStore for SecretsState {
    /// Get the secret for a given warehouse.
    async fn get_secret_by_id_impl<S: DeserializeOwned>(
        &self,
        secret_id: SecretId,
    ) -> Result<Option<Secret<S>>> {
        // it seems there is no atomic get for metadata and secret so we read_metadata, and then
        // read the secret with the current version defined in the previously read metadata
        let metadata = vaultrs::kv2::read_metadata(
            &*self.vault_client.read().await,
            self.secret_mount.as_str(),
            &secret_ident_to_key(secret_id),
        )
        .await;

        let metadata = match metadata {
            Ok(meta) => meta,
            Err(err) => {
                if matches!(&err, ClientError::APIError { code: 404, .. }) {
                    return Ok(None);
                }

                return Err(IcebergErrorResponse::from(ErrorModel::internal(
                    "secret metadata read failure",
                    "SecretReadFailed",
                    Some(Box::new(err)),
                )));
            }
        };

        Ok(Some(Secret {
            secret_id,
            secret: vaultrs::kv2::read_version::<S>(
                &*self.vault_client.read().await,
                self.secret_mount.as_str(),
                &secret_ident_to_key(secret_id),
                metadata.current_version,
            )
            .await
            .map_err(|err| {
                IcebergErrorResponse::from(ErrorModel::internal(
                    "secret read failure",
                    "SecretReadFailed",
                    Some(Box::new(err)),
                ))
            })?,
            created_at: metadata.created_time.parse().map_err(|err| {
                IcebergErrorResponse::from(ErrorModel::internal(
                    "secret metadata read failure",
                    "SecretReadFailed",
                    Some(Box::new(err)),
                ))
            })?,
            updated_at: Some(metadata.updated_time.parse().map_err(|err| {
                IcebergErrorResponse::from(ErrorModel::internal(
                    "secret metadata read failure",
                    "SecretReadFailed",
                    Some(Box::new(err)),
                ))
            })?),
        }))
    }

    /// Create a new secret
    async fn create_secret_impl<S: Send + Sync + Serialize + std::fmt::Debug>(
        &self,
        secret: S,
    ) -> Result<SecretId> {
        let secret_id = SecretId::from(Uuid::now_v7());
        vaultrs::kv2::set(
            &*self.vault_client.read().await,
            self.secret_mount.as_str(),
            &secret_ident_to_key(secret_id),
            &secret,
        )
        .await
        .map_err(|err| {
            ErrorModel::internal(
                "secret creation failure",
                "SecretCreationFailed",
                Some(Box::new(err)),
            )
        })?;
        Ok(secret_id)
    }

    /// Delete a secret
    async fn delete_secret_impl(&self, secret_id: &SecretId) -> Result<()> {
        Ok(vaultrs::kv2::delete_metadata(
            &*self.vault_client.read().await,
            self.secret_mount.as_str(),
            &secret_ident_to_key(*secret_id),
        )
        .await
        .map_err(|err| {
            ErrorModel::internal(
                "secret deletion failure",
                "SecretDeletionFailed",
                Some(Box::new(err)),
            )
        })?)
    }
}

enum VaultLogin {
    Userpass(UserpassLogin),
}

impl VaultLogin {
    fn userpass(user: &str, password: &str) -> Self {
        Self::Userpass(UserpassLogin::new(user, password))
    }
}

#[async_trait]
impl LoginMethod for VaultLogin {
    async fn login(&self, client: &impl Client, mount: &str) -> Result<AuthInfo, ClientError> {
        match self {
            Self::Userpass(login) => login.login(client, mount).await,
        }
    }
}

impl std::fmt::Debug for VaultLogin {
    fn fmt(&self, f: &mut Formatter<'_>) -> std::fmt::Result {
        match self {
            Self::Userpass(login) => f
                .debug_struct("UserpassLogin")
                .field("user", &login.username)
                .field("password", &"<REDACTED>")
                .finish(),
        }
    }
}

#[derive(Clone)]
pub struct SecretsState {
    // vaultrs doesn't have a Clone impl for Client, so we need to wrap it in an Arc
    // and since it stores the token internally it becomes a RwLock. Shouldn't be too
    // bad since we only need to read the client for most operations.
    vault_client: Arc<RwLock<VaultClient>>,
    secret_mount: String,
    vault_auth: Arc<VaultLogin>,
    health: Arc<RwLock<Vec<Health>>>,
}

impl SecretsState {
    /// Creates a new `SecretsState` from a `VaultConfig`
    ///
    /// This constructor spawns a background task that refreshes the login token.
    ///
    /// # Errors
    /// Fails if the initial login fails
    pub async fn from_config(
        KV2Config {
            url,
            user,
            password,
            secret_mount,
        }: &KV2Config,
    ) -> anyhow::Result<Self> {
        let slf = Self {
            vault_client: Arc::new(RwLock::new(VaultClient::new(
                vaultrs::client::VaultClientSettingsBuilder::default()
                    .address(url.clone())
                    .build()?,
            )?)),
            secret_mount: secret_mount.clone(),
            vault_auth: Arc::new(VaultLogin::userpass(user, password)),
            health: Arc::default(),
        };
        slf.login_task().await?;
        Ok(slf)
    }

    async fn login_task(&self) -> anyhow::Result<tokio::task::JoinHandle<()>> {
        let login = self.vault_auth.clone();
        let client_handle = self.vault_client.clone();
        let mut sleep = refresh_login(login.as_ref(), "userpass", client_handle.clone())
            .await
            .context("Failed to get initial login")?;

        Ok(tokio::task::spawn(async move {
            loop {
                tracing::debug!("Refreshing token");
                sleep.await;
                sleep = refresh_login(login.as_ref(), "userpass", client_handle.clone())
                    .await
                    .unwrap_or_else(|e| {
                        tracing::error!(?e, "Failed to refresh token: {:?}", e);
                        tokio::time::sleep(std::time::Duration::from_secs(1))
                    });
                tracing::debug!("Token refreshed");
            }
        }))
    }
}

async fn refresh_login(
    login: &impl LoginMethod,
    mount: &str,
    client_handle: Arc<RwLock<VaultClient>>,
) -> anyhow::Result<Sleep> {
    tracing::debug!("Refreshing token");

    let login_result = {
        let handle = client_handle.read().await;
        login.login(&*handle, mount).await
    };

    match login_result {
        Ok(token) => {
            let sleep_duration =
                std::time::Duration::from_secs(token.lease_duration.saturating_sub(10));
            let sleep = tokio::time::sleep(sleep_duration);
            let mut handle = client_handle.write().await;
            handle.set_token(token.client_token.as_str());
            tracing::debug!("Token refreshed");
            Ok(sleep)
        }
        Err(e) => {
            tracing::error!("Failed to refresh token: {:?}", e);
            Err(e.into())
        }
    }
}

#[async_trait]
impl HealthExt for SecretsState {
    async fn health(&self) -> Vec<Health> {
        self.health.read().await.clone()
    }

    async fn update_health(&self) {
        let handle = self.vault_client.read().await;
        let t = vaultrs::sys::health(&*handle).await;
        match t {
            Ok(_) => {
                tracing::debug!("Vault is healthy");
                set_vault_health(&self.health, HealthStatus::Healthy).await;
            }
            Err(err) => {
                tracing::error!(?err, "Vault is unhealthy");
                set_vault_health(&self.health, HealthStatus::Unhealthy).await;
            }
        }
    }
}

async fn set_vault_health(health: &Arc<RwLock<Vec<Health>>>, status: HealthStatus) {
    let mut lock = health.write().await;
    lock.clear();
    lock.extend([Health::now("vault", status)]);
}

impl std::fmt::Debug for SecretsState {
    fn fmt(&self, f: &mut Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("SecretsState")
            .field("vault_client", &"VaultClient")
            .field("secret_mount", &self.secret_mount)
            .field("vault_auth", &self.vault_auth)
            .field("health", &self.health)
            .finish()
    }
}

fn secret_ident_to_key(secret_id: SecretId) -> String {
    format!("secret/{secret_id}", secret_id = secret_id.as_uuid())
}

#[cfg(test)]
mod tests {
    use std::sync::Mutex;

    use vaultrs::api::AuthInfo;

    use super::*;

    struct RecordingLogin(Arc<Mutex<Option<String>>>);

    #[async_trait]
    impl LoginMethod for RecordingLogin {
        async fn login(&self, _client: &impl Client, mount: &str) -> Result<AuthInfo, ClientError> {
            *self.0.lock().unwrap() = Some(mount.to_string());
            Ok(AuthInfo {
                client_token: "test-token".into(),
                accessor: String::new(),
                policies: vec![],
                token_policies: vec![],
                metadata: None,
                lease_duration: 60,
                renewable: false,
                entity_id: String::new(),
                token_type: "service".into(),
                orphan: false,
            })
        }
    }

    #[tokio::test]
    async fn test_refresh_login_passes_mount_and_sets_token() {
        let recorded = Arc::new(Mutex::new(None));
        let client = Arc::new(RwLock::new(
            VaultClient::new(
                vaultrs::client::VaultClientSettingsBuilder::default()
                    .address("http://127.0.0.1:8200")
                    .build()
                    .unwrap(),
            )
            .unwrap(),
        ));
        let _sleep = refresh_login(
            &RecordingLogin(recorded.clone()),
            "custom-userpass",
            client.clone(),
        )
        .await
        .unwrap();
        assert_eq!(
            *recorded.lock().unwrap(),
            Some("custom-userpass".to_string())
        );
        assert_eq!(client.read().await.settings().token, "test-token");
    }

    #[test]
    fn test_secrets_state_debug_redacts_userpass_password() {
        let state = SecretsState {
            vault_client: Arc::new(RwLock::new(
                VaultClient::new(
                    vaultrs::client::VaultClientSettingsBuilder::default()
                        .address("http://127.0.0.1:8200")
                        .build()
                        .unwrap(),
                )
                .unwrap(),
            )),
            secret_mount: "secret".into(),
            vault_auth: Arc::new(VaultLogin::userpass("test-user", "test-password")),
            health: Arc::default(),
        };
        let debug = format!("{state:?}");
        assert!(debug.contains("user: \"test-user\""));
        assert!(debug.contains("password: \"<REDACTED>\""));
        assert!(!debug.contains("test-password"));
    }

    #[tokio::test]
    async fn test_set_vault_health_replaces_previous_entry() {
        let health = Arc::default();

        set_vault_health(&health, HealthStatus::Unhealthy).await;
        set_vault_health(&health, HealthStatus::Healthy).await;

        let entries = health.read().await;
        assert_eq!(entries.len(), 1);
        assert_eq!(entries[0].status(), HealthStatus::Healthy);
    }

    mod kv2_integration_tests {
        use lakekeeper::service::storage::{
            S3Credential, StorageCredential, s3::S3AccessKeyCredential,
        };

        use super::super::*;
        use crate::config::CONFIG;

        #[tokio::test]
        async fn test_write_read_secret() {
            let state = SecretsState::from_config(CONFIG.kv2.as_ref().unwrap())
                .await
                .unwrap();

            let secret: StorageCredential = S3Credential::AccessKey(S3AccessKeyCredential {
                access_key_id: "my access key".to_string(),
                secret_access_key: "my secret key".to_string(),
                external_id: None,
            })
            .into();

            let secret_id = state.create_storage_secret(secret.clone()).await.unwrap();

            let read_secret = state.require_storage_secret_by_id(secret_id).await.unwrap();

            assert_eq!(&*read_secret.secret, &secret);
        }

        #[tokio::test]
        async fn test_read_missing_secret() {
            let state = SecretsState::from_config(CONFIG.kv2.as_ref().unwrap())
                .await
                .unwrap();

            let secret_id = SecretId::from(Uuid::new_v4());

            let read_secret = state
                .get_secret_by_id_impl::<StorageCredential>(secret_id)
                .await;

            assert!(read_secret.unwrap().is_none());
        }

        #[tokio::test]
        async fn test_delete_secret() {
            let state = SecretsState::from_config(CONFIG.kv2.as_ref().expect("vault cfg missing"))
                .await
                .unwrap();

            let secret: StorageCredential = S3Credential::AccessKey(S3AccessKeyCredential {
                access_key_id: "my access key".to_string(),
                secret_access_key: "my secret key".to_string(),
                external_id: None,
            })
            .into();

            let secret_id = state
                .create_storage_secret(secret.clone())
                .await
                .expect("create secret failed");

            state.delete_secret(&secret_id).await.unwrap();

            let read_secret = state.require_storage_secret_by_id(secret_id).await;

            assert!(read_secret.is_err());
        }
    }
}
