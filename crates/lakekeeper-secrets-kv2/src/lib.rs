use std::{
    fmt::Formatter,
    sync::Arc,
    time::{Duration, Instant},
};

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
use vaultrs_login::{
    LoginMethod,
    engines::{approle::AppRoleLogin, userpass::UserpassLogin},
};

pub mod config;

use lakekeeper::{
    api::{ErrorModel, Result},
    service::{
        health::{Health, HealthExt, HealthStatus},
        secrets::{Secret, SecretId, SecretStore},
    },
};

use crate::config::{KV2Config, KV2Credentials};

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
    AppRole(AppRoleLogin),
}

impl VaultLogin {
    fn from_credentials(credentials: KV2Credentials) -> Self {
        match credentials {
            KV2Credentials::Userpass { user, password } => {
                Self::Userpass(UserpassLogin::new(&user, &password))
            }
            KV2Credentials::AppRole { role_id, secret_id } => {
                Self::AppRole(AppRoleLogin::new(&role_id, &secret_id))
            }
        }
    }
}

#[async_trait]
impl LoginMethod for VaultLogin {
    async fn login(&self, client: &impl Client, mount: &str) -> Result<AuthInfo, ClientError> {
        match self {
            Self::Userpass(login) => login.login(client, mount).await,
            Self::AppRole(login) => login.login(client, mount).await,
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
            Self::AppRole(login) => f
                .debug_struct("AppRoleLogin")
                .field("role_id", &login.role_id)
                .field("secret_id", &"<REDACTED>")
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
    auth_mount: String,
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
    pub async fn from_config(config: &KV2Config) -> anyhow::Result<Self> {
        let slf = Self {
            vault_client: Arc::new(RwLock::new(VaultClient::new(
                vaultrs::client::VaultClientSettingsBuilder::default()
                    .address(config.url.clone())
                    .timeout(Some(VAULT_REQUEST_TIMEOUT))
                    .build()?,
            )?)),
            secret_mount: config.secret_mount.clone(),
            auth_mount: config.resolved_auth_mount().to_string(),
            vault_auth: Arc::new(VaultLogin::from_credentials(config.credentials()?)),
            health: Arc::default(),
        };
        slf.login_task().await?;
        Ok(slf)
    }

    async fn login_task(&self) -> anyhow::Result<tokio::task::JoinHandle<()>> {
        let login = self.vault_auth.clone();
        let auth_mount = self.auth_mount.clone();
        let client_handle = self.vault_client.clone();
        let (mut sleep, mut token_lease) = refresh_login(
            login.as_ref(),
            &auth_mount,
            client_handle.clone(),
            TokenLease::INITIAL,
        )
        .await
        .context("Failed to get initial login")?;

        Ok(tokio::task::spawn(async move {
            loop {
                tracing::debug!("Refreshing token");
                sleep.await;
                match refresh_login(
                    login.as_ref(),
                    &auth_mount,
                    client_handle.clone(),
                    token_lease,
                )
                .await
                {
                    Ok((next_sleep, next_token_lease)) => {
                        sleep = next_sleep;
                        token_lease = next_token_lease;
                    }
                    Err(e) => {
                        tracing::debug!(?e, "Token refresh failed, retrying in 1s");
                        sleep = tokio::time::sleep(std::time::Duration::from_secs(1));
                    }
                }
                tracing::debug!("Token refreshed");
            }
        }))
    }
}

/// Upper bound for a token lease accepted from Vault.
///
/// Vault sends lease durations as an arbitrary `u64` number of seconds. Clamping
/// keeps `Instant` expiry arithmetic and Tokio timer deadlines within range;
/// it also stays below Tokio's timer wheel maximum (about 2.2 years).
const MAX_LEASE_DURATION: Duration = Duration::from_secs(365 * 24 * 60 * 60);

fn clamped_lease_duration(lease_duration: u64) -> Duration {
    Duration::from_secs(lease_duration).min(MAX_LEASE_DURATION)
}

/// Timeout applied to every Vault HTTP request made by the client. It bounds
/// how long secret operations hold the shared client read guard, so waiting for
/// the write guard to install a new token is bounded too. Ten seconds stays
/// well below typical token leases.
const VAULT_REQUEST_TIMEOUT: Duration = Duration::from_secs(10);

/// Upper bound for one Vault login or zero-lease token renewal, covering
/// waiting for the client read lock and the HTTP round trip. It applies to
/// initial, direct and fallback logins. The HTTP round trip itself is capped
/// at [`VAULT_REQUEST_TIMEOUT`] by the Vault client timeout. When it elapses
/// the operation returns an error and the refresh loop retries after 1s.
const LOGIN_TIMEOUT: Duration = Duration::from_secs(30);

#[derive(Debug, thiserror::Error)]
#[error("login request timed out after {0:?}")]
struct LoginTimeout(Duration);

#[derive(Clone, Copy)]
struct TokenLease {
    renewable: bool,
    expires_at: Option<Instant>,
}

impl TokenLease {
    const INITIAL: Self = Self {
        renewable: false,
        expires_at: None,
    };

    fn from_auth_info(token: &AuthInfo, request_start: Instant) -> Self {
        Self {
            renewable: token.renewable,
            expires_at: lease_expiry(token.lease_duration, request_start),
        }
    }
}

#[derive(Debug, thiserror::Error)]
enum RenewalError {
    #[error("token renewal request failed")]
    Request(#[source] ClientError),
    #[error("token renewal timed out after {0:?}")]
    Timeout(Duration),
    #[error("token lease expired before renewal")]
    Expired,
}

async fn refresh_login(
    login: &impl LoginMethod,
    mount: &str,
    client_handle: Arc<RwLock<VaultClient>>,
    current_lease: TokenLease,
) -> anyhow::Result<(Sleep, TokenLease)> {
    tracing::debug!("Refreshing token");
    // Anchor the new lease before waiting on any lock or issuing the request so
    // latency cannot extend the token's true expiry.
    let request_start = Instant::now();

    let (token, lease_start) = if current_lease.renewable {
        match renew_token(&client_handle, current_lease.expires_at).await {
            Ok(token) => (token, request_start),
            Err(err) => {
                tracing::warn!(?err, "Failed to renew token, logging in again");
                // Anchor the fallback lease to the start of the fallback login
                // so time spent on the failed renewal cannot shorten it.
                let fallback_start = Instant::now();
                (
                    login_once(login, mount, &client_handle).await?,
                    fallback_start,
                )
            }
        }
    } else {
        (
            login_once(login, mount, &client_handle).await?,
            request_start,
        )
    };

    let next_lease = TokenLease::from_auth_info(&token, lease_start);
    {
        let mut handle = client_handle.write().await;
        handle.set_token(token.client_token.as_str());
    }
    let sleep = tokio::time::sleep(refresh_sleep(
        token.lease_duration,
        next_lease.expires_at,
        Instant::now(),
    ));
    tracing::debug!("Token refreshed");
    Ok((sleep, next_lease))
}

async fn renew_token(
    client_handle: &RwLock<VaultClient>,
    expires_at: Option<Instant>,
) -> Result<AuthInfo, RenewalError> {
    renew_token_with_timeout(client_handle, expires_at, LOGIN_TIMEOUT).await
}

async fn renew_token_with_timeout(
    client_handle: &RwLock<VaultClient>,
    expires_at: Option<Instant>,
    zero_lease_timeout: Duration,
) -> Result<AuthInfo, RenewalError> {
    let budget = match remaining_budget(expires_at, Instant::now()) {
        Some(budget) if budget.is_zero() => return Err(RenewalError::Expired),
        Some(budget) => budget,
        None => zero_lease_timeout,
    };

    let renew_result = tokio::time::timeout(budget, async {
        let handle = client_handle.read().await;
        handle.renew(None).await
    })
    .await;
    match renew_result {
        Ok(result) => result.map_err(RenewalError::Request),
        Err(_) => Err(RenewalError::Timeout(budget)),
    }
}

/// Computes the absolute expiry for a Vault lease from its duration and the
/// instant the request was started. Anchoring at request start keeps the
/// deadline conservative with respect to request latency. A zero duration
/// means no lease deadline. Oversized durations are clamped to
/// [`MAX_LEASE_DURATION`]; if the clamped addition still overflows `Instant`,
/// the lease is treated as already expired so the caller retries without
/// panicking.
fn lease_expiry(lease_duration: u64, request_start: Instant) -> Option<Instant> {
    if lease_duration == 0 {
        return None;
    }

    let lease = clamped_lease_duration(lease_duration);
    Some(request_start.checked_add(lease).unwrap_or(request_start))
}

fn remaining_budget(expires_at: Option<Instant>, now: Instant) -> Option<Duration> {
    expires_at.map(|expires_at| {
        expires_at
            .saturating_duration_since(now)
            .min(MAX_LEASE_DURATION)
    })
}

/// Returns the delay from lease issuance until the next refresh attempt.
/// Zero lease durations keep the 1s poll. Durations are clamped to
/// [`MAX_LEASE_DURATION`].
fn refresh_delay(lease_duration: u64) -> Duration {
    if lease_duration == 0 {
        return Duration::from_secs(1);
    }

    let lease = clamped_lease_duration(lease_duration);
    let half_lease = lease / 2;
    let ten_second_margin = lease.saturating_sub(Duration::from_secs(10));

    half_lease.max(ten_second_margin)
}

/// Margin before expiry at which a lease is refreshed: half the lease for
/// short leases, or 10s for leases over 20s.
fn refresh_margin(lease_duration: u64) -> Duration {
    if lease_duration == 0 {
        return Duration::ZERO;
    }

    clamped_lease_duration(lease_duration).saturating_sub(refresh_delay(lease_duration))
}

/// Computes how long to wait before refreshing a lease with absolute expiry
/// `expires_at`, evaluated at `now`. Anchoring the wakeup to the absolute
/// expiry keeps request latency from pushing the refresh past the true expiry.
/// A zero lease or missing expiry keeps the [`refresh_delay`] behavior.
fn refresh_sleep(lease_duration: u64, expires_at: Option<Instant>, now: Instant) -> Duration {
    if lease_duration == 0 {
        return refresh_delay(0);
    }

    let Some(expires_at) = expires_at else {
        return refresh_delay(lease_duration);
    };

    let margin = refresh_margin(lease_duration);
    let next_refresh_at = expires_at.checked_sub(margin).unwrap_or(now);
    next_refresh_at.saturating_duration_since(now)
}

async fn login_once(
    login: &impl LoginMethod,
    mount: &str,
    client_handle: &RwLock<VaultClient>,
) -> anyhow::Result<AuthInfo> {
    login_once_with_timeout(login, mount, client_handle, LOGIN_TIMEOUT).await
}

async fn login_once_with_timeout(
    login: &impl LoginMethod,
    mount: &str,
    client_handle: &RwLock<VaultClient>,
    login_timeout: Duration,
) -> anyhow::Result<AuthInfo> {
    let login_result = tokio::time::timeout(login_timeout, async {
        let handle = client_handle.read().await;
        login.login(&*handle, mount).await
    })
    .await;

    match login_result {
        Ok(Ok(token)) => Ok(token),
        Ok(Err(e)) => {
            tracing::error!(?e, "Failed to refresh token");
            Err(e.into())
        }
        Err(_) => {
            tracing::error!(?login_timeout, "Login request timed out");
            Err(anyhow::Error::new(LoginTimeout(login_timeout)))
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
            .field("auth_mount", &self.auth_mount)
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
    use std::sync::{
        Mutex,
        atomic::{AtomicUsize, Ordering},
    };

    use tokio::{
        io::{AsyncReadExt, AsyncWriteExt},
        net::{TcpListener, TcpStream},
        sync::mpsc,
        time::timeout,
    };
    use url::Url;
    use vaultrs::api::AuthInfo;

    use super::*;
    use crate::config::{KV2AuthMethod, KV2Config, KV2Credentials};

    const LOGIN_TOKEN: &str = "test-token";

    fn auth_response(token: &str, renewable: bool, lease_duration: u64) -> String {
        format!(
            r#"{{"auth":{{"client_token":"{token}","accessor":"test-accessor","policies":[],"token_policies":[],"metadata":null,"lease_duration":{lease_duration},"renewable":{renewable},"entity_id":"","token_type":"service","orphan":false}},"lease_id":"","lease_duration":0,"renewable":false,"request_id":""}}"#
        )
    }

    async fn read_http_request(stream: &mut TcpStream) -> String {
        let mut request = Vec::new();
        let mut buf = [0u8; 1024];
        loop {
            let n = stream.read(&mut buf).await.unwrap();
            if n == 0 {
                break;
            }
            request.extend_from_slice(&buf[..n]);
            let text = String::from_utf8_lossy(&request);
            if let Some((head, body)) = text.split_once("\r\n\r\n") {
                let content_length = head
                    .lines()
                    .find_map(|line| {
                        line.strip_prefix("content-length: ")
                            .or_else(|| line.strip_prefix("Content-Length: "))
                    })
                    .and_then(|v| v.trim().parse::<usize>().ok())
                    .unwrap_or(0);
                if body.len() >= content_length {
                    break;
                }
            }
        }
        String::from_utf8_lossy(&request).to_string()
    }

    async fn spawn_mock_vault_server(
        request_count: usize,
        responder: impl Fn(&str, usize) -> (u16, String) + Send + Sync + 'static,
    ) -> (
        Url,
        mpsc::UnboundedReceiver<String>,
        tokio::task::JoinHandle<()>,
    ) {
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let url = Url::parse(&format!("http://{}", listener.local_addr().unwrap())).unwrap();
        let (tx, rx) = mpsc::unbounded_channel();
        let handle = tokio::spawn(async move {
            for request_index in 0..request_count {
                let (mut stream, _) = listener.accept().await.unwrap();
                let request = read_http_request(&mut stream).await;
                let _ = tx.send(request.clone());
                let (status, body) = responder(&request, request_index);
                let reason = match status {
                    200 => "OK",
                    400 => "Bad Request",
                    _ => "Error",
                };
                let response = format!(
                    "HTTP/1.1 {status} {reason}\r\nContent-Type: application/json\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{body}",
                    body.len()
                );
                stream.write_all(response.as_bytes()).await.unwrap();
                let _ = stream.shutdown().await;
            }
        });
        (url, rx, handle)
    }

    async fn spawn_vault_login_server() -> (
        Url,
        mpsc::UnboundedReceiver<String>,
        tokio::task::JoinHandle<()>,
    ) {
        spawn_mock_vault_server(1, |_, _| (200, auth_response(LOGIN_TOKEN, false, 60))).await
    }

    async fn spawn_delayed_auth_server(
        delay: Duration,
        token: &str,
        renewable: bool,
        lease_duration: u64,
    ) -> (
        Url,
        mpsc::UnboundedReceiver<String>,
        tokio::task::JoinHandle<()>,
    ) {
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let url = Url::parse(&format!("http://{}", listener.local_addr().unwrap())).unwrap();
        let (tx, rx) = mpsc::unbounded_channel();
        let body = auth_response(token, renewable, lease_duration);
        let handle = tokio::spawn(async move {
            let (mut stream, _) = listener.accept().await.unwrap();
            let request = read_http_request(&mut stream).await;
            let _ = tx.send(request);
            tokio::time::sleep(delay).await;
            let response = format!(
                "HTTP/1.1 200 OK\r\nContent-Type: application/json\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{body}",
                body.len()
            );
            stream.write_all(response.as_bytes()).await.unwrap();
            let _ = stream.shutdown().await;
        });
        (url, rx, handle)
    }

    fn approle_config(url: Url, auth_mount: Option<&str>) -> KV2Config {
        KV2Config {
            url,
            auth_method: KV2AuthMethod::AppRole,
            auth_mount: auth_mount.map(str::to_string),
            user: None,
            password: None,
            role_id: Some("role-id".into()),
            secret_id: Some("secret-id".into()),
            secret_mount: "secret".into(),
        }
    }

    async fn wait_for_token(state: &SecretsState, expected: &str) {
        timeout(std::time::Duration::from_secs(5), async {
            loop {
                if state.vault_client.read().await.settings().token == expected {
                    return;
                }
                tokio::time::sleep(std::time::Duration::from_millis(10)).await;
            }
        })
        .await
        .unwrap();
    }

    fn collected_requests(mut rx: mpsc::UnboundedReceiver<String>) -> Vec<String> {
        let mut requests = Vec::new();
        while let Ok(request) = rx.try_recv() {
            requests.push(request);
        }
        requests
    }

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
        let before = Instant::now();
        let (_sleep, lease) = refresh_login(
            &RecordingLogin(recorded.clone()),
            "custom-userpass",
            client.clone(),
            TokenLease::INITIAL,
        )
        .await
        .unwrap();
        let after = Instant::now();
        assert!(!lease.renewable);
        let expires_at = lease.expires_at.expect("positive lease has expiry");
        assert!(expires_at >= before + Duration::from_secs(60));
        assert!(expires_at <= after + Duration::from_secs(60));
        assert_eq!(
            *recorded.lock().unwrap(),
            Some("custom-userpass".to_string())
        );
        assert_eq!(client.read().await.settings().token, "test-token");
    }

    #[test]
    fn test_refresh_delay() {
        assert_eq!(refresh_delay(0), std::time::Duration::from_secs(1));
        assert_eq!(refresh_delay(1), std::time::Duration::from_millis(500));
        assert_eq!(refresh_delay(2), std::time::Duration::from_secs(1));
        assert_eq!(refresh_delay(10), std::time::Duration::from_secs(5));
        assert_eq!(refresh_delay(11), std::time::Duration::from_millis(5500));
        assert_eq!(refresh_delay(19), std::time::Duration::from_millis(9500));
        assert_eq!(refresh_delay(20), std::time::Duration::from_secs(10));
        assert_eq!(refresh_delay(21), std::time::Duration::from_secs(11));
        assert_eq!(refresh_delay(60), std::time::Duration::from_secs(50));
        assert_eq!(
            refresh_delay(u64::MAX),
            MAX_LEASE_DURATION - Duration::from_secs(10)
        );
    }

    #[test]
    fn test_refresh_margin() {
        assert_eq!(refresh_margin(0), Duration::ZERO);
        assert_eq!(refresh_margin(1), Duration::from_millis(500));
        assert_eq!(refresh_margin(10), Duration::from_secs(5));
        assert_eq!(refresh_margin(20), Duration::from_secs(10));
        assert_eq!(refresh_margin(21), Duration::from_secs(10));
        assert_eq!(refresh_margin(60), Duration::from_secs(10));
        assert_eq!(refresh_margin(u64::MAX), Duration::from_secs(10));
    }

    #[test]
    fn test_refresh_sleep_uses_absolute_expiry() {
        let now = Instant::now();
        assert_eq!(
            refresh_sleep(60, Some(now + Duration::from_secs(60)), now),
            Duration::from_secs(50)
        );
        assert_eq!(
            refresh_sleep(60, Some(now + Duration::from_secs(5)), now),
            Duration::ZERO
        );
        assert_eq!(refresh_sleep(60, Some(now), now), Duration::ZERO);
        assert_eq!(
            refresh_sleep(10, Some(now + Duration::from_secs(10)), now),
            Duration::from_secs(5)
        );
        assert_eq!(refresh_sleep(0, None, now), Duration::from_secs(1));
        assert_eq!(refresh_sleep(60, None, now), Duration::from_secs(50));
        assert_eq!(
            refresh_sleep(u64::MAX, Some(now + MAX_LEASE_DURATION), now),
            MAX_LEASE_DURATION - Duration::from_secs(10)
        );
    }

    #[test]
    fn test_lease_expiry() {
        let now = Instant::now();
        assert_eq!(lease_expiry(0, now), None);
        assert_eq!(
            lease_expiry(1, now),
            Some(now + Duration::from_millis(1000))
        );
        assert_eq!(lease_expiry(60, now), Some(now + Duration::from_secs(60)));
        assert_eq!(lease_expiry(u64::MAX, now), Some(now + MAX_LEASE_DURATION));
        let far_future = lease_expiry(u64::MAX, now).unwrap();
        assert_eq!(
            remaining_budget(Some(far_future), now),
            Some(MAX_LEASE_DURATION)
        );
    }

    #[test]
    fn test_remaining_budget() {
        let now = Instant::now();
        assert_eq!(remaining_budget(None, now), None);
        assert_eq!(
            remaining_budget(Some(now + Duration::from_secs(60)), now),
            Some(Duration::from_secs(60))
        );
        assert_eq!(
            remaining_budget(
                Some(now + Duration::from_secs(10)),
                now + Duration::from_secs(4)
            ),
            Some(Duration::from_secs(6))
        );
        assert_eq!(
            remaining_budget(
                Some(now + Duration::from_secs(10)),
                now + Duration::from_secs(10)
            ),
            Some(Duration::ZERO)
        );
        assert_eq!(
            remaining_budget(
                Some(now + Duration::from_secs(10)),
                now + Duration::from_secs(15)
            ),
            Some(Duration::ZERO)
        );
        let two_years = Duration::from_secs(2 * 365 * 24 * 60 * 60);
        assert_eq!(
            remaining_budget(Some(now + two_years), now),
            Some(MAX_LEASE_DURATION)
        );
    }

    #[tokio::test]
    async fn test_expired_lease_skips_renewal_and_logs_in_again() {
        let (url, mut rx, handle) = spawn_mock_vault_server(1, |request, _| {
            if request.starts_with("POST /v1/auth/custom-approle/login HTTP/1.1") {
                (200, auth_response("fallback-token", false, 60))
            } else {
                (400, r#"{"errors":["unexpected request"]}"#.to_string())
            }
        })
        .await;
        let login = VaultLogin::from_credentials(KV2Credentials::AppRole {
            role_id: "role-id".into(),
            secret_id: "secret-id".into(),
        });
        let client = Arc::new(RwLock::new(
            VaultClient::new(
                vaultrs::client::VaultClientSettingsBuilder::default()
                    .address(url)
                    .build()
                    .unwrap(),
            )
            .unwrap(),
        ));
        let expired_lease = TokenLease {
            renewable: true,
            expires_at: Some(Instant::now()),
        };

        let (_sleep, lease) =
            refresh_login(&login, "custom-approle", client.clone(), expired_lease)
                .await
                .unwrap();
        let request = rx.recv().await.unwrap();
        assert!(request.starts_with("POST /v1/auth/custom-approle/login HTTP/1.1"));
        assert!(!lease.renewable);
        assert_eq!(client.read().await.settings().token, "fallback-token");
        handle.await.unwrap();
    }

    #[tokio::test]
    async fn test_successful_renewal_updates_lease_expiry() {
        let (url, _rx, handle) = spawn_mock_vault_server(1, |request, _| {
            if request.starts_with("POST /v1/auth/token/renew-self HTTP/1.1") {
                (200, auth_response("renewed-token", true, 30))
            } else {
                (400, r#"{"errors":["unexpected request"]}"#.to_string())
            }
        })
        .await;
        let login = VaultLogin::from_credentials(KV2Credentials::AppRole {
            role_id: "role-id".into(),
            secret_id: "secret-id".into(),
        });
        let client = Arc::new(RwLock::new(
            VaultClient::new(
                vaultrs::client::VaultClientSettingsBuilder::default()
                    .address(url)
                    .build()
                    .unwrap(),
            )
            .unwrap(),
        ));
        let current_lease = TokenLease {
            renewable: true,
            expires_at: Some(Instant::now() + Duration::from_secs(10)),
        };

        let before = Instant::now();
        let (_sleep, lease) =
            refresh_login(&login, "custom-approle", client.clone(), current_lease)
                .await
                .unwrap();
        let after = Instant::now();
        assert!(lease.renewable);
        let expires_at = lease.expires_at.expect("positive lease has expiry");
        assert!(expires_at >= before + Duration::from_secs(30));
        assert!(expires_at <= after + Duration::from_secs(30));
        assert_eq!(client.read().await.settings().token, "renewed-token");
        handle.await.unwrap();
    }

    #[tokio::test]
    async fn test_renewal_timeout_covers_waiting_for_client_lock() {
        let client = RwLock::new(
            VaultClient::new(
                vaultrs::client::VaultClientSettingsBuilder::default()
                    .address("http://127.0.0.1:8200")
                    .build()
                    .unwrap(),
            )
            .unwrap(),
        );
        let guard = client.write().await;
        let expires_at = Some(Instant::now() + Duration::from_millis(500));

        let result = timeout(Duration::from_secs(2), renew_token(&client, expires_at))
            .await
            .expect("renew_token must time out while waiting for the client lock");
        assert!(matches!(result, Err(RenewalError::Timeout(_))));
        drop(guard);
    }

    #[tokio::test]
    async fn test_zero_duration_lease_renews_within_timeout() {
        let (url, mut rx, handle) =
            spawn_delayed_auth_server(Duration::from_millis(100), "renewed-token", true, 0).await;
        let client = RwLock::new(
            VaultClient::new(
                vaultrs::client::VaultClientSettingsBuilder::default()
                    .address(url)
                    .build()
                    .unwrap(),
            )
            .unwrap(),
        );

        let token = timeout(Duration::from_secs(2), renew_token(&client, None))
            .await
            .expect("zero duration lease must not hang")
            .unwrap();
        let request = rx.recv().await.unwrap();
        assert!(request.starts_with("POST /v1/auth/token/renew-self HTTP/1.1"));
        assert_eq!(token.client_token, "renewed-token");
        assert_eq!(token.lease_duration, 0);
        handle.await.unwrap();
    }

    #[tokio::test]
    async fn test_zero_duration_lease_renewal_times_out() {
        let (url, _rx, handle) =
            spawn_delayed_auth_server(Duration::from_secs(5), "renewed-token", true, 0).await;
        let client = RwLock::new(
            VaultClient::new(
                vaultrs::client::VaultClientSettingsBuilder::default()
                    .address(url)
                    .build()
                    .unwrap(),
            )
            .unwrap(),
        );
        let renewal_timeout = Duration::from_millis(50);

        let result = timeout(
            Duration::from_secs(1),
            renew_token_with_timeout(&client, None, renewal_timeout),
        )
        .await
        .expect("zero duration lease renewal must enforce its timeout");
        assert!(
            matches!(result, Err(RenewalError::Timeout(timeout)) if timeout == renewal_timeout)
        );
        handle.abort();
    }

    #[tokio::test]
    async fn test_zero_duration_lease_renewal_timeout_covers_client_lock() {
        let client = unreachable_client();
        let guard = client.write().await;
        let renewal_timeout = Duration::from_millis(50);

        let result = timeout(
            Duration::from_secs(1),
            renew_token_with_timeout(&client, None, renewal_timeout),
        )
        .await
        .expect("zero duration lease renewal must time out while waiting for the client lock");
        assert!(
            matches!(result, Err(RenewalError::Timeout(timeout)) if timeout == renewal_timeout)
        );
        drop(guard);
    }

    #[tokio::test]
    async fn test_from_config_sets_vault_request_timeout() {
        let (url, _rx, handle) = spawn_vault_login_server().await;
        let config = approle_config(url, None);

        let state = SecretsState::from_config(&config).await.unwrap();
        assert_eq!(
            state.vault_client.read().await.settings().timeout,
            Some(VAULT_REQUEST_TIMEOUT)
        );
        drop(state);
        handle.await.unwrap();
    }

    #[tokio::test]
    async fn test_lease_expiry_is_anchored_to_request_start() {
        let delay = Duration::from_millis(200);
        let (url, _rx, handle) = spawn_delayed_auth_server(delay, "delayed-token", false, 60).await;
        let client = Arc::new(RwLock::new(
            VaultClient::new(
                vaultrs::client::VaultClientSettingsBuilder::default()
                    .address(url)
                    .build()
                    .unwrap(),
            )
            .unwrap(),
        ));
        let login = VaultLogin::from_credentials(KV2Credentials::AppRole {
            role_id: "role-id".into(),
            secret_id: "secret-id".into(),
        });

        let before = Instant::now();
        let (_sleep, lease) = refresh_login(
            &login,
            "custom-approle",
            client.clone(),
            TokenLease::INITIAL,
        )
        .await
        .unwrap();
        let after = Instant::now();
        let expires_at = lease.expires_at.expect("positive lease has expiry");
        assert!(expires_at >= before + Duration::from_secs(60));
        assert!(
            expires_at <= after + Duration::from_secs(60) - Duration::from_millis(100),
            "lease expiry should be anchored to request start, not response receipt: \
             expires_at={:?} after={:?}",
            expires_at.duration_since(before),
            after.duration_since(before)
        );
        handle.await.unwrap();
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
            vault_auth: Arc::new(VaultLogin::from_credentials(KV2Credentials::Userpass {
                user: "test-user".into(),
                password: "test-password".into(),
            })),
            auth_mount: "userpass".into(),
            health: Arc::default(),
        };
        let debug = format!("{state:?}");
        assert!(debug.contains("user: \"test-user\""));
        assert!(debug.contains("password: \"<REDACTED>\""));
        assert!(!debug.contains("test-password"));
    }

    #[test]
    fn test_vault_login_from_credentials_builds_expected_variant() {
        match VaultLogin::from_credentials(KV2Credentials::Userpass {
            user: "test-user".into(),
            password: "test-password".into(),
        }) {
            VaultLogin::Userpass(login) => {
                assert_eq!(login.username, "test-user");
                assert_eq!(login.password, "test-password");
            }
            VaultLogin::AppRole(_) => panic!("expected userpass login"),
        }

        match VaultLogin::from_credentials(KV2Credentials::AppRole {
            role_id: "role-id".into(),
            secret_id: "secret-id".into(),
        }) {
            VaultLogin::AppRole(login) => {
                assert_eq!(login.role_id, "role-id");
                assert_eq!(login.secret_id, "secret-id");
            }
            VaultLogin::Userpass(_) => panic!("expected approle login"),
        }
    }

    #[test]
    fn test_secrets_state_debug_redacts_approle_secret_id() {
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
            vault_auth: Arc::new(VaultLogin::from_credentials(KV2Credentials::AppRole {
                role_id: "role-id".into(),
                secret_id: "topsecret".into(),
            })),
            auth_mount: "approle".into(),
            health: Arc::default(),
        };
        let debug = format!("{state:?}");
        assert!(debug.contains("role_id: \"role-id\""));
        assert!(debug.contains("secret_id: \"<REDACTED>\""));
        assert!(debug.contains("auth_mount: \"approle\""));
        assert!(!debug.contains("topsecret"));
    }

    #[tokio::test]
    async fn test_refresh_login_approle_uses_custom_mount_and_sets_token() {
        let (url, mut rx, handle) = spawn_vault_login_server().await;
        let client = Arc::new(RwLock::new(
            VaultClient::new(
                vaultrs::client::VaultClientSettingsBuilder::default()
                    .address(url)
                    .build()
                    .unwrap(),
            )
            .unwrap(),
        ));
        let login = VaultLogin::from_credentials(KV2Credentials::AppRole {
            role_id: "role-id".into(),
            secret_id: "secret-id".into(),
        });

        let (_sleep, lease) = refresh_login(
            &login,
            "custom-approle",
            client.clone(),
            TokenLease::INITIAL,
        )
        .await
        .unwrap();
        assert!(!lease.renewable);

        let request = rx.recv().await.unwrap();
        assert!(request.starts_with("POST /v1/auth/custom-approle/login HTTP/1.1"));
        assert!(request.contains("\"role_id\":\"role-id\""));
        assert!(request.contains("\"secret_id\":\"secret-id\""));
        assert_eq!(client.read().await.settings().token, "test-token");
        handle.await.unwrap();
    }

    #[tokio::test]
    async fn test_from_config_uses_selected_method_and_auth_mount() {
        let cases = [
            (
                KV2Credentials::Userpass {
                    user: "test-user".into(),
                    password: "test-password".into(),
                },
                None,
                "/v1/auth/userpass/login/test-user",
            ),
            (
                KV2Credentials::AppRole {
                    role_id: "role-id".into(),
                    secret_id: "secret-id".into(),
                },
                None,
                "/v1/auth/approle/login",
            ),
            (
                KV2Credentials::AppRole {
                    role_id: "role-id".into(),
                    secret_id: "secret-id".into(),
                },
                Some("custom-approle".to_string()),
                "/v1/auth/custom-approle/login",
            ),
        ];

        for (credentials, auth_mount, expected_path) in cases {
            let (url, mut rx, handle) = spawn_vault_login_server().await;
            let (auth_method, user, password, role_id, secret_id) = match &credentials {
                KV2Credentials::Userpass { user, password } => (
                    KV2AuthMethod::Userpass,
                    Some(user.clone()),
                    Some(password.clone()),
                    None,
                    None,
                ),
                KV2Credentials::AppRole { role_id, secret_id } => (
                    KV2AuthMethod::AppRole,
                    None,
                    None,
                    Some(role_id.clone()),
                    Some(secret_id.clone()),
                ),
            };
            let config = KV2Config {
                url,
                auth_method,
                auth_mount,
                user,
                password,
                role_id,
                secret_id,
                secret_mount: "secret".into(),
            };

            let state = SecretsState::from_config(&config).await.unwrap();
            let request = rx.recv().await.unwrap();
            assert!(request.starts_with(&format!("POST {expected_path} HTTP/1.1")));
            match &credentials {
                KV2Credentials::Userpass { .. } => {
                    assert!(request.contains("\"password\":\"test-password\""));
                }
                KV2Credentials::AppRole { .. } => {
                    assert!(request.contains("\"role_id\":\"role-id\""));
                    assert!(request.contains("\"secret_id\":\"secret-id\""));
                }
            }
            let expected_mount = expected_path.split('/').nth(3).unwrap();
            assert!(format!("{state:?}").contains(&format!("auth_mount: \"{expected_mount}\"")));
            drop(state);
            handle.await.unwrap();
        }
    }

    #[tokio::test]
    async fn test_renewable_token_is_renewed_without_logging_in_again() {
        let (url, rx, handle) = spawn_mock_vault_server(2, |request, index| {
            if index == 0 {
                (200, auth_response("initial-token", true, 1))
            } else if request.starts_with("POST /v1/auth/token/renew-self HTTP/1.1") {
                (200, auth_response("renewed-token", true, 60))
            } else {
                (400, r#"{"errors":["secret_id already used"]}"#.to_string())
            }
        })
        .await;
        let config = approle_config(url, Some("custom-approle"));

        let state = SecretsState::from_config(&config).await.unwrap();
        handle.await.unwrap();
        let requests = collected_requests(rx);
        assert_eq!(requests.len(), 2);
        assert!(requests[0].starts_with("POST /v1/auth/custom-approle/login HTTP/1.1"));
        assert!(requests[1].starts_with("POST /v1/auth/token/renew-self HTTP/1.1"));
        wait_for_token(&state, "renewed-token").await;
    }

    #[tokio::test]
    async fn test_non_renewable_token_logs_in_again() {
        let (url, rx, handle) = spawn_mock_vault_server(2, |request, index| {
            if request.starts_with("POST /v1/auth/custom-approle/login HTTP/1.1") {
                if index == 0 {
                    (200, auth_response("initial-token", false, 1))
                } else {
                    (200, auth_response("second-token", false, 60))
                }
            } else {
                (400, r#"{"errors":["unexpected request"]}"#.to_string())
            }
        })
        .await;
        let config = approle_config(url, Some("custom-approle"));

        let state = SecretsState::from_config(&config).await.unwrap();
        handle.await.unwrap();
        let requests = collected_requests(rx);
        assert_eq!(requests.len(), 2);
        assert!(requests[0].starts_with("POST /v1/auth/custom-approle/login HTTP/1.1"));
        assert!(requests[1].starts_with("POST /v1/auth/custom-approle/login HTTP/1.1"));
        wait_for_token(&state, "second-token").await;
    }

    #[tokio::test]
    async fn test_failed_renewal_falls_back_to_login() {
        let (url, rx, handle) = spawn_mock_vault_server(3, |request, index| {
            if index == 0 {
                (200, auth_response("initial-token", true, 1))
            } else if request.starts_with("POST /v1/auth/token/renew-self HTTP/1.1") {
                (400, r#"{"errors":["token not renewable"]}"#.to_string())
            } else if index == 1 {
                (
                    400,
                    r#"{"errors":["login must wait for renewal"]}"#.to_string(),
                )
            } else {
                (200, auth_response("fallback-token", false, 60))
            }
        })
        .await;
        let config = approle_config(url, Some("custom-approle"));

        let state = SecretsState::from_config(&config).await.unwrap();
        handle.await.unwrap();
        let requests = collected_requests(rx);
        assert_eq!(requests.len(), 3);
        assert!(requests[0].starts_with("POST /v1/auth/custom-approle/login HTTP/1.1"));
        assert!(requests[1].starts_with("POST /v1/auth/token/renew-self HTTP/1.1"));
        assert!(requests[2].starts_with("POST /v1/auth/custom-approle/login HTTP/1.1"));
        wait_for_token(&state, "fallback-token").await;
    }

    #[tokio::test]
    async fn test_slow_renewal_times_out_and_falls_back_to_login() {
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let url = Url::parse(&format!("http://{}", listener.local_addr().unwrap())).unwrap();
        let (tx, mut rx) = mpsc::unbounded_channel();

        let server = tokio::spawn(async move {
            let (mut stream, _) = listener.accept().await.unwrap();
            let request = read_http_request(&mut stream).await;
            let _ = tx.send(request);
            let body = auth_response("initial-token", true, 1);
            let response = format!(
                "HTTP/1.1 200 OK\r\nContent-Type: application/json\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{body}",
                body.len()
            );
            stream.write_all(response.as_bytes()).await.unwrap();
            let _ = stream.shutdown().await;

            let (mut renew_stream, _) = listener.accept().await.unwrap();
            let request = read_http_request(&mut renew_stream).await;
            let _ = tx.send(request);
            tokio::spawn(async move {
                tokio::time::sleep(std::time::Duration::from_secs(10)).await;
                drop(renew_stream);
            });

            let (mut stream, _) = listener.accept().await.unwrap();
            let request = read_http_request(&mut stream).await;
            let _ = tx.send(request);
            let body = auth_response("fallback-token", false, 60);
            let response = format!(
                "HTTP/1.1 200 OK\r\nContent-Type: application/json\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{body}",
                body.len()
            );
            stream.write_all(response.as_bytes()).await.unwrap();
            let _ = stream.shutdown().await;
        });

        let config = approle_config(url, Some("custom-approle"));
        let state = SecretsState::from_config(&config).await.unwrap();

        let initial_request = timeout(std::time::Duration::from_secs(1), rx.recv())
            .await
            .unwrap()
            .unwrap();
        assert!(initial_request.starts_with("POST /v1/auth/custom-approle/login HTTP/1.1"));

        let renew_request = timeout(std::time::Duration::from_secs(1), rx.recv())
            .await
            .unwrap()
            .unwrap();
        assert!(renew_request.starts_with("POST /v1/auth/token/renew-self HTTP/1.1"));

        let login_request = timeout(std::time::Duration::from_secs(2), rx.recv())
            .await
            .unwrap()
            .unwrap();
        assert!(login_request.starts_with("POST /v1/auth/custom-approle/login HTTP/1.1"));

        wait_for_token(&state, "fallback-token").await;
        server.await.unwrap();
    }

    struct SlowFirstLogin {
        calls: AtomicUsize,
    }

    #[async_trait]
    impl LoginMethod for SlowFirstLogin {
        async fn login(
            &self,
            _client: &impl Client,
            _mount: &str,
        ) -> Result<AuthInfo, ClientError> {
            let call = self.calls.fetch_add(1, Ordering::SeqCst);
            if call == 0 {
                tokio::time::sleep(Duration::from_secs(5)).await;
            }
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

    fn unreachable_client() -> RwLock<VaultClient> {
        RwLock::new(
            VaultClient::new(
                vaultrs::client::VaultClientSettingsBuilder::default()
                    .address("http://127.0.0.1:8200")
                    .build()
                    .unwrap(),
            )
            .unwrap(),
        )
    }

    #[tokio::test]
    async fn test_hung_login_times_out_and_retry_succeeds() {
        let client = unreachable_client();
        let login = SlowFirstLogin {
            calls: AtomicUsize::new(0),
        };

        let err = timeout(
            Duration::from_secs(1),
            login_once_with_timeout(&login, "custom-approle", &client, Duration::from_millis(50)),
        )
        .await
        .expect("login_once_with_timeout must enforce its timeout")
        .expect_err("first login must time out");
        assert!(matches!(
            err.downcast_ref::<LoginTimeout>(),
            Some(LoginTimeout(_))
        ));
        assert_eq!(login.calls.load(Ordering::SeqCst), 1);

        let token = timeout(
            Duration::from_secs(1),
            login_once_with_timeout(&login, "custom-approle", &client, Duration::from_millis(50)),
        )
        .await
        .expect("retry must not hang")
        .expect("retry must succeed");
        assert_eq!(token.client_token, "test-token");
        assert_eq!(login.calls.load(Ordering::SeqCst), 2);
    }

    #[tokio::test]
    async fn test_login_timeout_covers_waiting_for_client_lock() {
        let client = unreachable_client();
        let guard = client.write().await;
        let recorded = Arc::new(Mutex::new(None));

        let err = timeout(
            Duration::from_secs(1),
            login_once_with_timeout(
                &RecordingLogin(recorded),
                "custom-approle",
                &client,
                Duration::from_millis(50),
            ),
        )
        .await
        .expect("login must time out while waiting for the client lock")
        .expect_err("login must not acquire a locked client");
        assert!(matches!(
            err.downcast_ref::<LoginTimeout>(),
            Some(LoginTimeout(_))
        ));
        drop(guard);
    }

    #[tokio::test]
    async fn test_fallback_login_lease_is_anchored_to_login_start() {
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let url = Url::parse(&format!("http://{}", listener.local_addr().unwrap())).unwrap();
        let (tx, rx) = mpsc::unbounded_channel();

        let server = tokio::spawn(async move {
            let (mut renew_stream, _) = listener.accept().await.unwrap();
            let request = read_http_request(&mut renew_stream).await;
            let _ = tx.send(request);
            tokio::spawn(async move {
                tokio::time::sleep(Duration::from_secs(10)).await;
                drop(renew_stream);
            });

            let (mut login_stream, _) = listener.accept().await.unwrap();
            let request = read_http_request(&mut login_stream).await;
            let _ = tx.send(request);
            let body = auth_response("fallback-token", true, 1);
            let response = format!(
                "HTTP/1.1 200 OK\r\nContent-Type: application/json\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{body}",
                body.len()
            );
            login_stream.write_all(response.as_bytes()).await.unwrap();
            let _ = login_stream.shutdown().await;

            let (mut next_stream, _) = listener.accept().await.unwrap();
            let request = read_http_request(&mut next_stream).await;
            let _ = tx.send(request);
            let body = auth_response("renewed-token", true, 60);
            let response = format!(
                "HTTP/1.1 200 OK\r\nContent-Type: application/json\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{body}",
                body.len()
            );
            next_stream.write_all(response.as_bytes()).await.unwrap();
            let _ = next_stream.shutdown().await;
        });

        let login = VaultLogin::from_credentials(KV2Credentials::AppRole {
            role_id: "role-id".into(),
            secret_id: "secret-id".into(),
        });
        let client = Arc::new(RwLock::new(
            VaultClient::new(
                vaultrs::client::VaultClientSettingsBuilder::default()
                    .address(url)
                    .build()
                    .unwrap(),
            )
            .unwrap(),
        ));
        let renewal_budget = Duration::from_millis(1100);
        let current_lease = TokenLease {
            renewable: true,
            expires_at: Some(Instant::now() + renewal_budget),
        };

        let before = Instant::now();
        let (_sleep, lease) =
            refresh_login(&login, "custom-approle", client.clone(), current_lease)
                .await
                .unwrap();
        let after = Instant::now();
        assert!(lease.renewable);
        let expires_at = lease.expires_at.expect("positive lease has expiry");
        assert!(
            expires_at
                >= before + renewal_budget + Duration::from_secs(1) - Duration::from_millis(100),
            "fallback lease expiry must be anchored to fallback login start, not pre-renewal start"
        );
        assert!(expires_at <= after + Duration::from_secs(1));
        assert_eq!(client.read().await.settings().token, "fallback-token");

        let (_next_sleep, next_lease) =
            refresh_login(&login, "custom-approle", client.clone(), lease)
                .await
                .unwrap();
        assert!(next_lease.renewable);
        assert_eq!(client.read().await.settings().token, "renewed-token");

        server.await.unwrap();
        let requests = collected_requests(rx);
        assert_eq!(requests.len(), 3);
        assert!(requests[0].starts_with("POST /v1/auth/token/renew-self HTTP/1.1"));
        assert!(requests[1].starts_with("POST /v1/auth/custom-approle/login HTTP/1.1"));
        assert!(requests[2].starts_with("POST /v1/auth/token/renew-self HTTP/1.1"));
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

        fn kv2_config() -> KV2Config {
            let _guard = crate::config::TEST_ENV_LOCK
                .lock()
                .unwrap_or_else(std::sync::PoisonError::into_inner);
            CONFIG.kv2.clone().expect("vault cfg missing")
        }

        #[tokio::test]
        async fn test_write_read_secret() {
            let config = kv2_config();
            let state = SecretsState::from_config(&config).await.unwrap();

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
            let config = kv2_config();
            let state = SecretsState::from_config(&config).await.unwrap();

            let secret_id = SecretId::from(Uuid::new_v4());

            let read_secret = state
                .get_secret_by_id_impl::<StorageCredential>(secret_id)
                .await;

            assert!(read_secret.unwrap().is_none());
        }

        #[tokio::test]
        async fn test_delete_secret() {
            let config = kv2_config();
            let state = SecretsState::from_config(&config).await.unwrap();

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
