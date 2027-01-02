use anyhow::Context;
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

// Serializes the startup secret re-encryption pass; do not reuse this key for another lock.
const SECRET_REENCRYPT_LOCK_KEY: i64 = 0x6c6b_7372_6f74_0001;
const SECRET_REENCRYPT_BATCH_SIZE: i64 = 100;

#[derive(Debug, Clone, Copy, PartialEq, Eq, Default)]
pub struct ReencryptReport {
    pub scanned: u64,
    pub reencrypted: u64,
    pub unreadable: u64,
}

struct EncryptedSecretRow {
    secret_id: uuid::Uuid,
    secret: Vec<u8>,
}

struct StoredSecretRow {
    secret: Vec<u8>,
    created_at: chrono::DateTime<chrono::Utc>,
    updated_at: Option<chrono::DateTime<chrono::Utc>>,
}

async fn decrypt_secret(
    pool: &PgPool,
    ciphertext: &[u8],
    encryption_key: &str,
) -> Result<String, sqlx::Error> {
    sqlx::query_scalar!(
        r#"SELECT pgp_sym_decrypt($1, $2, 'cipher-algo=aes256') AS "plaintext!""#,
        ciphertext,
        encryption_key
    )
    .fetch_one(pool)
    .await
}

// pgcrypto reports a wrong key and corrupt ciphertext as this SQLSTATE and message.
fn is_pgcrypto_decryption_error(error: &sqlx::Error) -> bool {
    error.as_database_error().is_some_and(|db_error| {
        db_error.code().as_deref() == Some("39000")
            && db_error.message() == "Wrong key or corrupt data"
    })
}

async fn fetch_stored_secret_row(
    pool: &PgPool,
    secret_id: SecretId,
) -> Result<Option<StoredSecretRow>, sqlx::Error> {
    sqlx::query_as!(
        StoredSecretRow,
        r#"
            SELECT secret, created_at, updated_at
            FROM secret
            WHERE secret_id = $1
            "#,
        secret_id.as_uuid()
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

    /// Re-encrypt secrets that decrypt with the previous key using the current
    /// key.
    ///
    /// Returns `Ok(None)` when another instance holds the advisory lock. Returns
    /// an empty report without scanning when no previous key is configured or
    /// the previous key equals the current key.
    ///
    /// The write pool needs at least 2 connections because the advisory lock
    /// guard holds one connection for the whole pass. The pass takes a Postgres
    /// session advisory lock and releases it by closing that connection, so the
    /// write connection must be direct or go through a session pooler that
    /// releases advisory locks when it resets a server session for reuse, such
    /// as PgBouncer with its default `DISCARD ALL`. Do not use transaction or
    /// statement pooling (for example PgBouncer in transaction mode), or a
    /// session pooler with a custom reset such as `DEALLOCATE ALL` that does
    /// not release advisory locks, because closing the client connection leaves
    /// the server session and its lock open.
    ///
    /// The pass reads secrets in batches in separate statements and does not
    /// hold one snapshot for the whole scan, so rows inserted while the pass
    /// runs may be scanned or missed.
    ///
    /// # Errors
    /// Database errors other than a failed decryption abort the pass.
    pub async fn reencrypt_secrets_with_previous_key(
        &self,
    ) -> anyhow::Result<Option<ReencryptReport>> {
        let Some(previous_key) = self.previous_key.as_deref() else {
            return Ok(Some(ReencryptReport::default()));
        };
        if previous_key == self.current_key {
            return Ok(Some(ReencryptReport::default()));
        }

        let catalog_state = crate::CatalogState::from_pools(self.read_pool(), self.write_pool());
        let Some(_lock) =
            crate::PostgresAdvisoryLock::try_acquire(&catalog_state, SECRET_REENCRYPT_LOCK_KEY)
                .await?
        else {
            return Ok(None);
        };

        let batch_size = usize::try_from(SECRET_REENCRYPT_BATCH_SIZE)
            .expect("secret re-encryption batch size fits in usize");
        let mut report = ReencryptReport::default();
        let mut after_secret_id: Option<uuid::Uuid> = None;
        loop {
            let rows = match after_secret_id {
                None => sqlx::query_as!(
                    EncryptedSecretRow,
                    r#"
                    SELECT secret_id, secret
                    FROM secret
                    ORDER BY secret_id
                    LIMIT $1
                    "#,
                    SECRET_REENCRYPT_BATCH_SIZE,
                )
                .fetch_all(&self.write_pool())
                .await
                .context("failed to load secrets for re-encryption")?,
                Some(secret_id) => sqlx::query_as!(
                    EncryptedSecretRow,
                    r#"
                    SELECT secret_id, secret
                    FROM secret
                    WHERE secret_id > $1
                    ORDER BY secret_id
                    LIMIT $2
                    "#,
                    secret_id,
                    SECRET_REENCRYPT_BATCH_SIZE,
                )
                .fetch_all(&self.write_pool())
                .await
                .context("failed to load secrets for re-encryption")?,
            };
            let Some(last) = rows.last() else {
                break;
            };
            after_secret_id = Some(last.secret_id);
            let batch_len = rows.len();

            for row in rows {
                report.scanned += 1;
                let plaintext = match decrypt_secret(
                    &self.write_pool(),
                    &row.secret,
                    &self.current_key,
                )
                .await
                {
                    Ok(_) => continue,
                    Err(error) if is_pgcrypto_decryption_error(&error) => {
                        match decrypt_secret(&self.write_pool(), &row.secret, previous_key).await {
                            Ok(plaintext) => plaintext,
                            Err(error) if is_pgcrypto_decryption_error(&error) => {
                                report.unreadable += 1;
                                tracing::warn!(
                                    secret_id = %row.secret_id,
                                    "Secret cannot be decrypted with the current or previous encryption key; skipping"
                                );
                                continue;
                            }
                            Err(error) => {
                                return Err(anyhow::Error::new(error).context(format!(
                                    "failed to decrypt secret {} with the previous key",
                                    row.secret_id
                                )));
                            }
                        }
                    }
                    Err(error) => {
                        return Err(anyhow::Error::new(error).context(format!(
                            "failed to decrypt secret {} with the current key",
                            row.secret_id
                        )));
                    }
                };

                let result = sqlx::query!(
                    r#"
                    UPDATE secret
                    SET secret = pgp_sym_encrypt($2, $3, 'cipher-algo=aes256')
                    WHERE secret_id = $1 AND secret = $4
                    "#,
                    row.secret_id,
                    plaintext,
                    &self.current_key,
                    row.secret,
                )
                .execute(&self.write_pool())
                .await
                .with_context(|| format!("failed to re-encrypt secret {}", row.secret_id))?;
                if result.rows_affected() == 1 {
                    report.reencrypted += 1;
                }
            }
            if batch_len < batch_size {
                break;
            }
        }

        tracing::info!(
            scanned = report.scanned,
            reencrypted = report.reencrypted,
            unreadable = report.unreadable,
            "Secret re-encryption pass finished"
        );
        Ok(Some(report))
    }
}

#[async_trait::async_trait]
impl SecretStore for SecretsState {
    /// Get the secret for a given warehouse.
    async fn get_secret_by_id_impl<S: for<'de> Deserialize<'de>>(
        &self,
        secret_id: SecretId,
    ) -> Result<Option<Secret<S>>> {
        let secret = fetch_stored_secret_row(&self.read_write.read_pool, secret_id)
            .await
            .map_err(|e| secret_fetch_error(secret_id, e))?;
        let Some(secret) = secret else {
            return Ok(None);
        };
        let plaintext = match decrypt_secret(
            &self.read_write.read_pool,
            &secret.secret,
            &self.current_key,
        )
        .await
        {
            Ok(plaintext) => plaintext,
            Err(error) if is_pgcrypto_decryption_error(&error) => {
                let Some(previous_key) = self.previous_key.as_deref() else {
                    return Err(secret_fetch_error(secret_id, error).into());
                };
                match decrypt_secret(&self.read_write.read_pool, &secret.secret, previous_key).await
                {
                    Ok(plaintext) => plaintext,
                    Err(error) => return Err(secret_fetch_error(secret_id, error).into()),
                }
            }
            Err(error) => return Err(secret_fetch_error(secret_id, error).into()),
        };

        let inner = serde_json::from_str(&plaintext).map_err(|e| {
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

    async fn ciphertext(pool: &sqlx::PgPool, secret_id: SecretId) -> Vec<u8> {
        sqlx::query_scalar::<_, Vec<u8>>("SELECT secret FROM secret WHERE secret_id = $1")
            .bind(secret_id.as_uuid())
            .fetch_one(pool)
            .await
            .unwrap()
    }

    async fn updated_at(
        pool: &sqlx::PgPool,
        secret_id: SecretId,
    ) -> Option<chrono::DateTime<chrono::Utc>> {
        sqlx::query_scalar::<_, Option<chrono::DateTime<chrono::Utc>>>(
            "SELECT updated_at FROM secret WHERE secret_id = $1",
        )
        .bind(secret_id.as_uuid())
        .fetch_one(pool)
        .await
        .unwrap()
    }

    async fn insert_encrypted_secrets(
        pool: &sqlx::PgPool,
        plaintext: &str,
        key: &str,
        count: i64,
    ) -> Vec<SecretId> {
        sqlx::query_scalar::<_, uuid::Uuid>(
            "INSERT INTO secret (secret)
             SELECT pgp_sym_encrypt($1, $2, 'cipher-algo=aes256')
             FROM generate_series(1, $3)
             RETURNING secret_id",
        )
        .bind(plaintext)
        .bind(key)
        .bind(count)
        .fetch_all(pool)
        .await
        .unwrap()
        .into_iter()
        .map(SecretId::from)
        .collect()
    }

    async fn insert_corrupt_secrets(pool: &sqlx::PgPool, count: i64) -> Vec<SecretId> {
        sqlx::query_scalar::<_, uuid::Uuid>(
            "INSERT INTO secret (secret)
             SELECT $1::bytea
             FROM generate_series(1, $2)
             RETURNING secret_id",
        )
        .bind(b"not a pgp message".as_slice())
        .bind(count)
        .fetch_all(pool)
        .await
        .unwrap()
        .into_iter()
        .map(SecretId::from)
        .collect()
    }

    async fn snapshot_secrets(
        pool: &sqlx::PgPool,
    ) -> std::collections::HashMap<uuid::Uuid, (Vec<u8>, Option<chrono::DateTime<chrono::Utc>>)>
    {
        sqlx::query_as::<_, (uuid::Uuid, Vec<u8>, Option<chrono::DateTime<chrono::Utc>>)>(
            "SELECT secret_id, secret, updated_at FROM secret",
        )
        .fetch_all(pool)
        .await
        .unwrap()
        .into_iter()
        .map(|(secret_id, secret, updated_at)| (secret_id, (secret, updated_at)))
        .collect()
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

    #[lakekeeper_storage_postgres::db_test]
    async fn test_reencrypt_converts_previous_key_rows_and_skips_current_key_rows(
        pool: sqlx::PgPool,
    ) {
        let credential = test_credential();
        let old_state = secrets_state(&pool, "old-key", None);
        let new_state = secrets_state(&pool, "new-key", Some("old-key"));
        let old_id_1 = old_state
            .create_secret_impl(credential.clone())
            .await
            .unwrap();
        let old_id_2 = old_state
            .create_secret_impl(credential.clone())
            .await
            .unwrap();
        let current_id = new_state
            .create_secret_impl(credential.clone())
            .await
            .unwrap();
        let old_before_1 = ciphertext(&pool, old_id_1).await;
        let old_before_2 = ciphertext(&pool, old_id_2).await;
        let current_before = ciphertext(&pool, current_id).await;

        let report = new_state
            .reencrypt_secrets_with_previous_key()
            .await
            .unwrap()
            .unwrap();

        assert_eq!(
            report,
            ReencryptReport {
                scanned: 3,
                reencrypted: 2,
                unreadable: 0
            }
        );
        assert_ne!(ciphertext(&pool, old_id_1).await, old_before_1);
        assert_ne!(ciphertext(&pool, old_id_2).await, old_before_2);
        assert!(updated_at(&pool, old_id_1).await.is_some());
        assert_eq!(ciphertext(&pool, current_id).await, current_before);
        assert_eq!(updated_at(&pool, current_id).await, None);

        let new_only = secrets_state(&pool, "new-key", None);
        for id in [old_id_1, old_id_2, current_id] {
            let read = new_only
                .get_secret_by_id_impl::<StorageCredential>(id)
                .await
                .unwrap()
                .unwrap();
            assert_eq!(read.secret, credential);
        }

        let after_first = ciphertext(&pool, old_id_1).await;
        let second_report = new_state
            .reencrypt_secrets_with_previous_key()
            .await
            .unwrap()
            .unwrap();
        assert_eq!(
            second_report,
            ReencryptReport {
                scanned: 3,
                reencrypted: 0,
                unreadable: 0
            }
        );
        assert_eq!(ciphertext(&pool, old_id_1).await, after_first);
    }

    #[lakekeeper_storage_postgres::db_test]
    async fn test_reencrypt_returns_none_when_advisory_lock_held(pool: sqlx::PgPool) {
        let old_state = secrets_state(&pool, "old-key", None);
        let new_state = secrets_state(&pool, "new-key", Some("old-key"));
        let id = old_state
            .create_secret_impl(test_credential())
            .await
            .unwrap();
        let before = ciphertext(&pool, id).await;
        let catalog_state = crate::CatalogState::from_pools(pool.clone(), pool.clone());
        let guard =
            crate::PostgresAdvisoryLock::try_acquire(&catalog_state, SECRET_REENCRYPT_LOCK_KEY)
                .await
                .unwrap()
                .expect("test lock must be acquired");

        let result = new_state
            .reencrypt_secrets_with_previous_key()
            .await
            .unwrap();

        assert!(result.is_none());
        assert_eq!(ciphertext(&pool, id).await, before);
        drop(guard);
    }

    #[lakekeeper_storage_postgres::db_test]
    #[cfg_attr(test, tracing_test::traced_test)]
    async fn test_reencrypt_skips_and_counts_unreadable_rows(pool: sqlx::PgPool) {
        let old_state = secrets_state(&pool, "old-key", None);
        let third_state = secrets_state(&pool, "third-key", None);
        let new_state = secrets_state(&pool, "new-key", Some("old-key"));
        let old_id = old_state
            .create_secret_impl(test_credential())
            .await
            .unwrap();
        let third_id = third_state
            .create_secret_impl(test_credential())
            .await
            .unwrap();
        let corrupt_bytes = b"not a pgp message".to_vec();
        let corrupt_id = SecretId::from(
            sqlx::query_scalar::<_, uuid::Uuid>(
                "INSERT INTO secret (secret) VALUES ($1) RETURNING secret_id",
            )
            .bind(corrupt_bytes.as_slice())
            .fetch_one(&pool)
            .await
            .unwrap(),
        );
        let third_before = ciphertext(&pool, third_id).await;

        let report = new_state
            .reencrypt_secrets_with_previous_key()
            .await
            .unwrap()
            .unwrap();

        assert_eq!(
            report,
            ReencryptReport {
                scanned: 3,
                reencrypted: 1,
                unreadable: 2
            }
        );
        let new_only = secrets_state(&pool, "new-key", None);
        let read = new_only
            .get_secret_by_id_impl::<StorageCredential>(old_id)
            .await
            .unwrap()
            .unwrap();
        assert_eq!(read.secret, test_credential());
        assert_eq!(ciphertext(&pool, third_id).await, third_before);
        assert_eq!(ciphertext(&pool, corrupt_id).await, corrupt_bytes);
        assert!(logs_contain(
            "Secret cannot be decrypted with the current or previous encryption key; skipping"
        ));
        assert!(logs_contain(&third_id.to_string()));
        assert!(logs_contain(&corrupt_id.to_string()));
        assert!(logs_contain("Secret re-encryption pass finished"));
        assert!(logs_contain("reencrypted=1"));
        assert!(!logs_contain("old-key"));
        assert!(!logs_contain("new-key"));
        assert!(!logs_contain("third-key"));
    }

    #[lakekeeper_storage_postgres::db_test]
    async fn test_reencrypt_with_previous_key_equal_to_current_key_does_nothing(
        pool: sqlx::PgPool,
    ) {
        let state = secrets_state(&pool, "same-key", Some("same-key"));
        let id = state.create_secret_impl(test_credential()).await.unwrap();
        let before = ciphertext(&pool, id).await;

        let report = state
            .reencrypt_secrets_with_previous_key()
            .await
            .unwrap()
            .unwrap();

        assert_eq!(
            report,
            ReencryptReport {
                scanned: 0,
                reencrypted: 0,
                unreadable: 0
            }
        );
        assert_eq!(ciphertext(&pool, id).await, before);
        assert_eq!(updated_at(&pool, id).await, None);
    }

    #[lakekeeper_storage_postgres::db_test]
    async fn test_reencrypt_without_previous_key_does_nothing(pool: sqlx::PgPool) {
        let old_state = secrets_state(&pool, "old-key", None);
        let id = old_state
            .create_secret_impl(test_credential())
            .await
            .unwrap();
        let before = ciphertext(&pool, id).await;
        for state in [
            secrets_state(&pool, "new-key", None),
            secrets_state(&pool, "new-key", Some("")),
        ] {
            let report = state
                .reencrypt_secrets_with_previous_key()
                .await
                .unwrap()
                .unwrap();
            assert_eq!(
                report,
                ReencryptReport {
                    scanned: 0,
                    reencrypted: 0,
                    unreadable: 0
                }
            );
        }
        assert_eq!(ciphertext(&pool, id).await, before);
    }

    #[lakekeeper_storage_postgres::db_test]
    async fn test_reencrypt_converts_row_written_with_previous_key_after_pass(pool: sqlx::PgPool) {
        let old_state = secrets_state(&pool, "old-key", None);
        let new_state = secrets_state(&pool, "new-key", Some("old-key"));
        let first_id = old_state
            .create_secret_impl(test_credential())
            .await
            .unwrap();
        let first_report = new_state
            .reencrypt_secrets_with_previous_key()
            .await
            .unwrap()
            .unwrap();
        assert_eq!(
            first_report,
            ReencryptReport {
                scanned: 1,
                reencrypted: 1,
                unreadable: 0
            }
        );

        let late_id = old_state
            .create_secret_impl(test_credential())
            .await
            .unwrap();
        let read = new_state
            .get_secret_by_id_impl::<StorageCredential>(late_id)
            .await
            .unwrap()
            .unwrap();
        assert_eq!(read.secret, test_credential());

        let second_report = new_state
            .reencrypt_secrets_with_previous_key()
            .await
            .unwrap()
            .unwrap();
        assert_eq!(
            second_report,
            ReencryptReport {
                scanned: 2,
                reencrypted: 1,
                unreadable: 0
            }
        );
        let new_only = secrets_state(&pool, "new-key", None);
        for id in [first_id, late_id] {
            let read = new_only
                .get_secret_by_id_impl::<StorageCredential>(id)
                .await
                .unwrap()
                .unwrap();
            assert_eq!(read.secret, test_credential());
        }
    }

    #[lakekeeper_storage_postgres::db_test]
    async fn test_reencrypt_preserves_rows_created_concurrently_with_current_key(
        pool: sqlx::PgPool,
    ) {
        let old_state = secrets_state(&pool, "old-key", None);
        let new_state = secrets_state(&pool, "new-key", Some("old-key"));
        let mut old_ids = Vec::new();
        for _ in 0..10 {
            old_ids.push(
                old_state
                    .create_secret_impl(test_credential())
                    .await
                    .unwrap(),
            );
        }
        let writer_state = new_state.clone();
        let writer = async move {
            let mut ids = Vec::new();
            for _ in 0..10 {
                ids.push(
                    writer_state
                        .create_secret_impl(test_credential())
                        .await
                        .unwrap(),
                );
            }
            ids
        };
        let (result, new_ids) =
            tokio::join!(new_state.reencrypt_secrets_with_previous_key(), writer);
        let report = result.unwrap().unwrap();
        assert_eq!(report.reencrypted, 10);
        assert_eq!(report.unreadable, 0);
        for id in &new_ids {
            assert_eq!(updated_at(&pool, *id).await, None);
        }
        let new_only = secrets_state(&pool, "new-key", None);
        for id in old_ids.into_iter().chain(new_ids) {
            let read = new_only
                .get_secret_by_id_impl::<StorageCredential>(id)
                .await
                .unwrap()
                .unwrap();
            assert_eq!(read.secret, test_credential());
        }
    }

    #[lakekeeper_storage_postgres::db_test]
    async fn test_reencrypt_processes_all_rows_across_batches(pool: sqlx::PgPool) {
        let credential = test_credential();
        let plaintext = serde_json::to_string(&credential).unwrap();
        let new_state = secrets_state(&pool, "new-key", Some("old-key"));

        let mut old_ids = insert_encrypted_secrets(&pool, &plaintext, "old-key", 60).await;
        let mut corrupt_ids = insert_corrupt_secrets(&pool, 1).await;
        old_ids.extend(insert_encrypted_secrets(&pool, &plaintext, "old-key", 70).await);
        corrupt_ids.extend(insert_corrupt_secrets(&pool, 1).await);
        let current_ids = insert_encrypted_secrets(&pool, &plaintext, "new-key", 75).await;
        let total = old_ids.len() + corrupt_ids.len() + current_ids.len();
        assert_eq!(old_ids.len(), 130);
        assert_eq!(corrupt_ids.len(), 2);
        assert_eq!(current_ids.len(), 75);
        assert_eq!(
            total, 207,
            "fixture must span three batches of {SECRET_REENCRYPT_BATCH_SIZE}"
        );

        let before = snapshot_secrets(&pool).await;
        let report = new_state
            .reencrypt_secrets_with_previous_key()
            .await
            .unwrap()
            .unwrap();
        assert_eq!(
            report,
            ReencryptReport {
                scanned: 207,
                reencrypted: 130,
                unreadable: 2
            }
        );

        let after = snapshot_secrets(&pool).await;
        for id in &old_ids {
            let (ciphertext_before, updated_before) = &before[id.as_uuid()];
            let (ciphertext_after, updated_after) = &after[id.as_uuid()];
            assert_ne!(ciphertext_after, ciphertext_before);
            assert_eq!(updated_before, &None);
            assert!(updated_after.is_some());
        }
        for id in current_ids.iter().chain(corrupt_ids.iter()) {
            assert_eq!(after[id.as_uuid()], before[id.as_uuid()]);
        }

        let new_only = secrets_state(&pool, "new-key", None);
        for id in old_ids.iter().chain(current_ids.iter()) {
            let read = new_only
                .get_secret_by_id_impl::<StorageCredential>(*id)
                .await
                .unwrap()
                .unwrap();
            assert_eq!(read.secret_id, *id);
            assert_eq!(read.secret, credential);
        }
    }

    #[lakekeeper_storage_postgres::db_test]
    async fn test_reencrypt_binds_keys_with_sql_special_characters(pool: sqlx::PgPool) {
        let old_key = "old'key\\; --";
        let new_key = "new'key\\; --";
        let old_state = secrets_state(&pool, old_key, None);
        let new_state = secrets_state(&pool, new_key, Some(old_key));
        let id = old_state
            .create_secret_impl(test_credential())
            .await
            .unwrap();
        let before = ciphertext(&pool, id).await;

        let report = new_state
            .reencrypt_secrets_with_previous_key()
            .await
            .unwrap()
            .unwrap();

        assert_eq!(
            report,
            ReencryptReport {
                scanned: 1,
                reencrypted: 1,
                unreadable: 0
            }
        );
        assert_ne!(ciphertext(&pool, id).await, before);
        let new_only = secrets_state(&pool, new_key, None);
        let read = new_only
            .get_secret_by_id_impl::<StorageCredential>(id)
            .await
            .unwrap()
            .unwrap();
        assert_eq!(read.secret, test_credential());
    }

    const FAKE_DECRYPT_CANCEL_NEW_KEY: &str = r#"
        CREATE OR REPLACE FUNCTION pgp_sym_decrypt(data bytea, key text, options text)
        RETURNS text LANGUAGE plpgsql AS $$
        BEGIN
            IF key = 'new-key' THEN
                RAISE EXCEPTION
                    USING ERRCODE = '57014',
                          MESSAGE = 'canceling statement due to statement timeout';
            END IF;
            RETURN pgp_sym_decrypt_real(data, key, options);
        END
        $$"#;

    const FAKE_DECRYPT_BLOCK_THEN_WRONG_KEY: &str = r#"
        CREATE OR REPLACE FUNCTION pgp_sym_decrypt(data bytea, key text, options text)
        RETURNS text LANGUAGE plpgsql AS $$
        BEGIN
            IF key = 'new-key' THEN
                PERFORM pg_advisory_lock(424202, 1);
                PERFORM pg_advisory_lock(424201, 1);
                PERFORM pg_advisory_unlock(424202, 1);
                PERFORM pg_advisory_unlock(424201, 1);
                RAISE EXCEPTION
                    USING ERRCODE = '39000',
                          MESSAGE = 'Wrong key or corrupt data';
            END IF;
            RETURN pgp_sym_decrypt_real(data, key, options);
        END
        $$"#;

    async fn install_fake_sym_decrypt(pool: &sqlx::PgPool, definition: &str) {
        sqlx::query(
            "ALTER FUNCTION pgp_sym_decrypt(bytea, text, text) RENAME TO pgp_sym_decrypt_real",
        )
        .execute(pool)
        .await
        .unwrap();
        sqlx::query(sqlx::AssertSqlSafe(definition.to_string()))
            .execute(pool)
            .await
            .unwrap();
    }

    async fn restore_sym_decrypt(pool: &sqlx::PgPool) {
        sqlx::query("DROP FUNCTION pgp_sym_decrypt(bytea, text, text)")
            .execute(pool)
            .await
            .unwrap();
        sqlx::query(
            "ALTER FUNCTION pgp_sym_decrypt_real(bytea, text, text) RENAME TO pgp_sym_decrypt",
        )
        .execute(pool)
        .await
        .unwrap();
    }

    #[lakekeeper_storage_postgres::db_test]
    async fn test_reencrypt_propagates_current_key_query_canceled(pool: sqlx::PgPool) {
        let old_state = secrets_state(&pool, "old-key", None);
        let new_state = secrets_state(&pool, "new-key", Some("old-key"));
        let secret_id = old_state
            .create_secret_impl(test_credential())
            .await
            .unwrap();
        let before = ciphertext(&pool, secret_id).await;
        install_fake_sym_decrypt(&pool, FAKE_DECRYPT_CANCEL_NEW_KEY).await;

        let error = new_state
            .reencrypt_secrets_with_previous_key()
            .await
            .unwrap_err();
        assert_eq!(
            error.to_string(),
            format!("failed to decrypt secret {secret_id} with the current key")
        );
        let sqlx_error = error
            .chain()
            .find_map(|cause| cause.downcast_ref::<sqlx::Error>())
            .expect("re-encryption error keeps the sqlx error in its chain");
        assert_eq!(
            sqlx_error
                .as_database_error()
                .expect("sqlx error is a database error")
                .code()
                .as_deref(),
            Some("57014")
        );
        assert_eq!(ciphertext(&pool, secret_id).await, before);
    }

    #[lakekeeper_storage_postgres::db_test]
    async fn test_read_propagates_current_key_query_canceled(pool: sqlx::PgPool) {
        let old_state = secrets_state(&pool, "old-key", None);
        let secret_id = old_state
            .create_secret_impl(test_credential())
            .await
            .unwrap();
        let reader = secrets_state(&pool, "new-key", Some("old-key"));
        install_fake_sym_decrypt(&pool, FAKE_DECRYPT_CANCEL_NEW_KEY).await;

        let error = reader
            .get_secret_by_id_impl::<StorageCredential>(secret_id)
            .await
            .unwrap_err()
            .error;
        assert_eq!(error.r#type, "SecretFetchError");
        assert_eq!(error.message, "Error fetching secret");
        assert_eq!(error.code, 500);
    }

    #[lakekeeper_storage_postgres::db_test]
    async fn test_read_fallback_uses_same_ciphertext_snapshot(pool: sqlx::PgPool) {
        let credential = test_credential();
        let old_state = secrets_state(&pool, "old-key", None);
        let secret_id = old_state
            .create_secret_impl(credential.clone())
            .await
            .unwrap();
        let before = ciphertext(&pool, secret_id).await;
        install_fake_sym_decrypt(&pool, FAKE_DECRYPT_BLOCK_THEN_WRONG_KEY).await;
        let reader = secrets_state(&pool, "new-key", Some("old-key"));

        let mut updater = pool.acquire().await.unwrap();
        sqlx::query("SELECT pg_advisory_lock($1, $2)")
            .bind(424_201i32)
            .bind(1i32)
            .execute(&mut *updater)
            .await
            .unwrap();
        let update_ciphertext = async {
            tokio::time::timeout(std::time::Duration::from_secs(10), async {
                loop {
                    let decrypt_started: bool = sqlx::query_scalar(
                        "SELECT EXISTS (
                            SELECT 1 FROM pg_locks
                            WHERE locktype = 'advisory'
                              AND classid = $1 AND objid = $2 AND granted
                        )",
                    )
                    .bind(424_202i32)
                    .bind(1i32)
                    .fetch_one(&mut *updater)
                    .await
                    .unwrap();
                    if decrypt_started {
                        break;
                    }
                    tokio::time::sleep(std::time::Duration::from_millis(5)).await;
                }
            })
            .await
            .expect(
                "reader never attempted current-key decryption within 10s; \
                 the read likely failed before decryption",
            );
            sqlx::query(
                "UPDATE secret
                 SET secret = pgp_sym_encrypt(
                     pgp_sym_decrypt_real(secret, $1, 'cipher-algo=aes256'),
                     $2,
                     'cipher-algo=aes256'
                 )
                 WHERE secret_id = $3",
            )
            .bind("old-key")
            .bind("new-key")
            .bind(secret_id.as_uuid())
            .execute(&mut *updater)
            .await
            .unwrap();
            sqlx::query("SELECT pg_advisory_unlock($1, $2)")
                .bind(424_201i32)
                .bind(1i32)
                .execute(&mut *updater)
                .await
                .unwrap();
        };
        let read_secret = reader.get_secret_by_id_impl::<StorageCredential>(secret_id);
        let (read, ()) = tokio::join!(read_secret, update_ciphertext);
        let read = read
            .unwrap()
            .expect("secret stays readable when its ciphertext changes between key attempts");
        assert_eq!(read.secret_id, secret_id);
        assert_eq!(read.secret, credential);
        let after = ciphertext(&pool, secret_id).await;
        assert_ne!(after, before);

        restore_sym_decrypt(&pool).await;
        let new_only = secrets_state(&pool, "new-key", None);
        let read_after = new_only
            .get_secret_by_id_impl::<StorageCredential>(secret_id)
            .await
            .unwrap()
            .unwrap();
        assert_eq!(read_after.secret, credential);
    }

    #[derive(Debug)]
    struct FakeDatabaseError {
        code: Option<&'static str>,
        message: &'static str,
    }

    impl std::fmt::Display for FakeDatabaseError {
        fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
            f.write_str(self.message)
        }
    }

    impl std::error::Error for FakeDatabaseError {}

    impl sqlx::error::DatabaseError for FakeDatabaseError {
        fn message(&self) -> &str {
            self.message
        }

        fn code(&self) -> Option<std::borrow::Cow<'_, str>> {
            self.code.map(std::borrow::Cow::Borrowed)
        }

        fn as_error(&self) -> &(dyn std::error::Error + Send + Sync + 'static) {
            self
        }

        fn as_error_mut(&mut self) -> &mut (dyn std::error::Error + Send + Sync + 'static) {
            self
        }

        fn into_error(self: Box<Self>) -> Box<dyn std::error::Error + Send + Sync + 'static> {
            self
        }

        fn kind(&self) -> sqlx::error::ErrorKind {
            sqlx::error::ErrorKind::Other
        }
    }

    fn fake_database_error(code: Option<&'static str>, message: &'static str) -> sqlx::Error {
        sqlx::Error::Database(Box::new(FakeDatabaseError { code, message }))
    }

    #[test]
    fn test_pgcrypto_wrong_key_or_corrupt_data_is_decryption_error() {
        assert!(is_pgcrypto_decryption_error(&fake_database_error(
            Some("39000"),
            "Wrong key or corrupt data"
        )));
    }

    #[test]
    fn test_query_canceled_database_error_is_not_decryption_error() {
        assert!(!is_pgcrypto_decryption_error(&fake_database_error(
            Some("57014"),
            "canceling statement due to statement timeout"
        )));
    }

    #[test]
    fn test_other_pgcrypto_error_is_not_decryption_error() {
        assert!(!is_pgcrypto_decryption_error(&fake_database_error(
            Some("39000"),
            "Unsupported cipher algorithm"
        )));
    }

    #[test]
    fn test_non_database_error_is_not_decryption_error() {
        assert!(!is_pgcrypto_decryption_error(&sqlx::Error::RowNotFound));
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
