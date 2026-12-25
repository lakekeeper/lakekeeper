use async_trait::async_trait;
use http::StatusCode;
use lakekeeper::{
    api::{ErrorModel, Result},
    service::{
        health::{Health, HealthExt},
        secrets::{Secret, SecretId, SecretStore},
    },
};
use serde::{Deserialize, Serialize};
use sqlx::PgPool;

use super::ReadWrite;
use crate::config::CONFIG;

#[derive(Clone)]
pub struct SecretsState {
    read_write: ReadWrite,
    current_key: String,
    previous_key: Option<String>,
}

impl std::fmt::Debug for SecretsState {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("SecretsState")
            .field("read_write", &self.read_write)
            .field("current_key", &"<REDACTED>")
            .field(
                "previous_key",
                &self.previous_key.as_ref().map(|_| "<REDACTED>"),
            )
            .finish()
    }
}

struct SecretRow {
    secret: Option<String>,
    created_at: chrono::DateTime<chrono::Utc>,
    updated_at: Option<chrono::DateTime<chrono::Utc>>,
}

async fn fetch_secret_row(
    pool: &PgPool,
    secret_id: SecretId,
    encryption_key: &str,
) -> Result<Option<SecretRow>, sqlx::Error> {
    sqlx::query_as!(
        SecretRow,
        r#"
            SELECT 
                pgp_sym_decrypt(secret, $2, 'cipher-algo=aes256') as secret,
                created_at,
                updated_at
            FROM secret
            WHERE secret_id = $1
            "#,
        secret_id.as_uuid(),
        encryption_key
    )
    .fetch_optional(pool)
    .await
}

fn secret_fetch_error(secret_id: SecretId, error: sqlx::Error) -> ErrorModel {
    ErrorModel::builder()
        .code(StatusCode::INTERNAL_SERVER_ERROR.into())
        .message("Error fetching secret".to_string())
        .r#type("SecretFetchError".to_string())
        .stack(vec![format!("secret_id: {secret_id}"), error.to_string()])
        .build()
}

#[async_trait]
impl HealthExt for SecretsState {
    async fn health(&self) -> Vec<Health> {
        self.read_write.health().await
    }

    async fn update_health(&self) {
        self.read_write.update_health().await;
    }
}

impl SecretsState {
    #[must_use]
    pub fn from_pools(read_pool: PgPool, write_pool: PgPool) -> Self {
        Self::from_pools_with_keys(
            read_pool,
            write_pool,
            CONFIG.pg_encryption_key.clone(),
            CONFIG.pg_encryption_key_previous.clone(),
        )
    }

    #[must_use]
    pub(crate) fn from_pools_with_keys(
        read_pool: PgPool,
        write_pool: PgPool,
        current_key: String,
        previous_key: Option<String>,
    ) -> Self {
        Self {
            read_write: ReadWrite::from_pools(read_pool, write_pool),
            current_key,
            previous_key: previous_key.filter(|key| !key.is_empty()),
        }
    }

    #[must_use]
    pub fn read_pool(&self) -> PgPool {
        self.read_write.read_pool.clone()
    }

    #[must_use]
    pub fn write_pool(&self) -> PgPool {
        self.read_write.write_pool.clone()
    }
}

#[async_trait::async_trait]
impl SecretStore for SecretsState {
    /// Get the secret for a given warehouse.
    async fn get_secret_by_id_impl<S: for<'de> Deserialize<'de>>(
        &self,
        secret_id: SecretId,
    ) -> Result<Option<Secret<S>>> {
        let mut result =
            fetch_secret_row(&self.read_write.read_pool, secret_id, &self.current_key).await;
        if matches!(result, Err(sqlx::Error::Database(_)))
            && let Some(previous_key) = self.previous_key.as_deref()
        {
            result = fetch_secret_row(&self.read_write.read_pool, secret_id, previous_key).await;
        }
        let secret = result.map_err(|e| secret_fetch_error(secret_id, e))?;

        let Some(secret) = secret else {
            return Ok(None);
        };

        let inner =
            serde_json::from_str(&secret.secret.unwrap_or("{}".to_string())).map_err(|e| {
                tracing::error!("Error parsing secret id {}: {}", secret_id, e);
                ErrorModel::builder()
                    .code(StatusCode::INTERNAL_SERVER_ERROR.into())
                    .message("Error parsing secret".to_string())
                    .r#type("SecretParseError".to_string())
                    // We do not add the error here as it might contain sensitive information
                    .stack(vec![format!("Secret ID: {}", secret_id)])
                    .build()
            })?;

        Ok(Some(Secret {
            secret_id,
            secret: inner,
            created_at: secret.created_at,
            updated_at: secret.updated_at,
        }))
    }

    /// Create a new secret
    async fn create_secret_impl<S: Send + Sync + Serialize + std::fmt::Debug>(
        &self,
        secret: S,
    ) -> Result<SecretId> {
        let secret_str = serde_json::to_string(&secret).map_err(|_e| {
            ErrorModel::builder()
                .code(StatusCode::INTERNAL_SERVER_ERROR.into())
                .message("Error serializing secret".to_string())
                .r#type("SecretSerializeError".to_string())
                // Redacted by veil
                .stack(vec![format!("secret: {:?}", secret)])
                .build()
        })?;

        let secret_id = sqlx::query_scalar!(
            r#"
            INSERT INTO secret (secret)
            VALUES (pgp_sym_encrypt($1, $2, 'cipher-algo=aes256'))
            RETURNING secret_id
            "#,
            secret_str,
            &self.current_key,
        )
        .fetch_one(&self.write_pool())
        .await
        .map_err(|e| {
            ErrorModel::builder()
                .code(StatusCode::INTERNAL_SERVER_ERROR.into())
                .message("Error creating secret".to_string())
                .r#type("SecretCreateError".to_string())
                .source(Some(Box::new(e)))
                .build()
        })?;

        Ok(secret_id.into())
    }

    /// Delete a secret
    async fn delete_secret_impl(&self, secret_id: &SecretId) -> Result<()> {
        sqlx::query!(
            r#"
            DELETE FROM secret
            WHERE secret_id = $1
            "#,
            secret_id.as_uuid()
        )
        .execute(&self.read_write.write_pool)
        .await
        .map_err(|e| {
            ErrorModel::builder()
                .code(StatusCode::INTERNAL_SERVER_ERROR.into())
                .message("Error deleting secret".to_string())
                .r#type("SecretDeleteError".to_string())
                .stack(vec![format!("secret_id: {}", secret_id)])
                .source(Some(Box::new(e)))
                .build()
        })?;

        Ok(())
    }
}

#[cfg(test)]
mod tests {
    use lakekeeper::service::storage::{
        S3Credential, StorageCredential, s3::S3AccessKeyCredential,
    };

    use super::*;

    fn test_credential() -> StorageCredential {
        S3Credential::AccessKey(S3AccessKeyCredential {
            access_key_id: "my access key".to_string(),
            secret_access_key: "my secret key".to_string(),
            external_id: None,
        })
        .into()
    }

    fn secrets_state(pool: &sqlx::PgPool, current: &str, previous: Option<&str>) -> SecretsState {
        SecretsState::from_pools_with_keys(
            pool.clone(),
            pool.clone(),
            current.to_string(),
            previous.map(str::to_string),
        )
    }

    #[lakekeeper_storage_postgres::db_test]
    async fn test_write_read_secret(pool: sqlx::PgPool) {
        let state = SecretsState::from_pools(pool.clone(), pool);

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

    #[lakekeeper_storage_postgres::db_test]
    async fn test_read_missing_secret(pool: sqlx::PgPool) {
        let state = SecretsState::from_pools(pool.clone(), pool);
        let missing_secret_id = SecretId::from(uuid::Uuid::new_v4());
        let read_secret = state
            .get_secret_by_id_impl::<StorageCredential>(missing_secret_id)
            .await;
        assert!(read_secret.unwrap().is_none());
    }

    #[lakekeeper_storage_postgres::db_test]
    async fn test_delete_secret(pool: sqlx::PgPool) {
        let state = SecretsState::from_pools(pool.clone(), pool);

        let secret: StorageCredential = S3Credential::AccessKey(S3AccessKeyCredential {
            access_key_id: "my access key".to_string(),
            secret_access_key: "my secret key".to_string(),
            external_id: None,
        })
        .into();

        let secret_id = state.create_storage_secret(secret.clone()).await.unwrap();

        state.delete_secret(&secret_id).await.unwrap();

        let read_secret = state.require_storage_secret_by_id(secret_id).await;

        assert!(read_secret.is_err());
    }

    #[lakekeeper_storage_postgres::db_test]
    async fn test_read_secret_with_previous_key_fallback(pool: sqlx::PgPool) {
        let credential = test_credential();
        let old_state = secrets_state(&pool, "old-key", None);
        let secret_id = old_state
            .create_secret_impl(credential.clone())
            .await
            .unwrap();
        let new_state = secrets_state(&pool, "new-key", Some("old-key"));

        let read = new_state
            .get_secret_by_id_impl::<StorageCredential>(secret_id)
            .await
            .unwrap()
            .expect("secret is readable with the previous key");
        assert_eq!(read.secret_id, secret_id);
        assert_eq!(read.secret, credential);
    }

    #[lakekeeper_storage_postgres::db_test]
    async fn test_read_missing_secret_with_previous_key_returns_none(pool: sqlx::PgPool) {
        let state = secrets_state(&pool, "new-key", Some("old-key"));
        let missing = SecretId::from(uuid::Uuid::new_v4());
        let read = state
            .get_secret_by_id_impl::<StorageCredential>(missing)
            .await
            .unwrap();
        assert!(read.is_none());
    }

    #[lakekeeper_storage_postgres::db_test]
    async fn test_read_secret_with_current_key_ignores_invalid_previous_key(pool: sqlx::PgPool) {
        let credential = test_credential();
        let state = secrets_state(&pool, "new-key", Some("wrong-key"));
        let id = state.create_secret_impl(credential.clone()).await.unwrap();
        let read = state
            .get_secret_by_id_impl::<StorageCredential>(id)
            .await
            .unwrap()
            .unwrap();
        assert_eq!(read.secret, credential);
    }

    #[lakekeeper_storage_postgres::db_test]
    async fn test_read_secret_with_previous_key_equal_to_current_key(pool: sqlx::PgPool) {
        let credential = test_credential();
        let state = secrets_state(&pool, "same-key", Some("same-key"));
        let id = state.create_secret_impl(credential.clone()).await.unwrap();
        let read = state
            .get_secret_by_id_impl::<StorageCredential>(id)
            .await
            .unwrap()
            .unwrap();
        assert_eq!(read.secret, credential);
    }

    #[lakekeeper_storage_postgres::db_test]
    async fn test_read_secret_with_unknown_key_returns_fetch_error(pool: sqlx::PgPool) {
        let other_state = secrets_state(&pool, "third-key", None);
        let id = other_state
            .create_secret_impl(test_credential())
            .await
            .unwrap();
        let reader = secrets_state(&pool, "new-key", Some("old-key"));
        let error = reader
            .get_secret_by_id_impl::<StorageCredential>(id)
            .await
            .unwrap_err()
            .error;
        assert_eq!(error.r#type, "SecretFetchError");
        assert_eq!(error.message, "Error fetching secret");
        assert_eq!(error.code, 500);
    }

    #[lakekeeper_storage_postgres::db_test]
    async fn test_empty_previous_key_is_unset(pool: sqlx::PgPool) {
        let credential = test_credential();
        let state = secrets_state(&pool, "new-key", Some(""));
        assert_eq!(state.previous_key, None);
        let current_id = state.create_secret_impl(credential.clone()).await.unwrap();
        let read = state
            .get_secret_by_id_impl::<StorageCredential>(current_id)
            .await
            .unwrap()
            .unwrap();
        assert_eq!(read.secret, credential);

        let old_state = secrets_state(&pool, "old-key", None);
        let old_id = old_state.create_secret_impl(credential).await.unwrap();
        let error = state
            .get_secret_by_id_impl::<StorageCredential>(old_id)
            .await
            .unwrap_err()
            .error;
        assert_eq!(error.r#type, "SecretFetchError");
    }

    #[lakekeeper_storage_postgres::db_test]
    async fn test_secret_keys_with_sql_special_characters_round_trip(pool: sqlx::PgPool) {
        let old_key = "old'key\\; --";
        let new_key = "new'key\\; --";
        let credential = test_credential();
        let old_state = secrets_state(&pool, old_key, None);
        let old_id = old_state
            .create_secret_impl(credential.clone())
            .await
            .unwrap();
        let new_state = secrets_state(&pool, new_key, Some(old_key));
        let read = new_state
            .get_secret_by_id_impl::<StorageCredential>(old_id)
            .await
            .unwrap()
            .unwrap();
        assert_eq!(read.secret, credential);
        let new_id = new_state
            .create_secret_impl(credential.clone())
            .await
            .unwrap();
        let read = new_state
            .get_secret_by_id_impl::<StorageCredential>(new_id)
            .await
            .unwrap()
            .unwrap();
        assert_eq!(read.secret, credential);
    }

    #[tokio::test]
    async fn test_secrets_state_debug_redacts_encryption_keys() {
        let pool = sqlx::PgPool::connect_lazy("postgres://localhost/unused").unwrap();
        let state = SecretsState::from_pools_with_keys(
            pool.clone(),
            pool,
            "secret-current-key".to_string(),
            Some("secret-previous-key".to_string()),
        );
        let debug = format!("{state:?}");
        assert!(debug.contains("current_key: \"<REDACTED>\""));
        assert!(debug.contains("previous_key: Some(\"<REDACTED>\")"));
        assert!(!debug.contains("secret-current-key"));
        assert!(!debug.contains("secret-previous-key"));
    }
}
