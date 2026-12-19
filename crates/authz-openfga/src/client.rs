//! Get `OpenFGA` clients

use lakekeeper::{api::management::v1::grant::MAX_GRANTS_PER_REQUEST, service::ServerId};
use openfga_client::{
    client::ConsistencyPreference,
    error::Error as OpenFGAClientError,
    middle,
    tonic::transport::{Channel, ClientTlsConfig, Endpoint},
};

use super::{AUTH_CONFIG, OpenFGAAuthorizer, OpenFGAError, OpenFGAResult};
use crate::{
    auth::OpenFgaAuthService, config::OpenFGAAuth, migration::get_active_auth_model,
    token_file::token_file_authorizer,
};

pub type UnauthenticatedOpenFGAAuthorizer = OpenFGAAuthorizer;
pub type BearerOpenFGAAuthorizer = OpenFGAAuthorizer;
pub type ClientCredentialsOpenFGAAuthorizer = OpenFGAAuthorizer;

/// The tonic service used by Lakekeeper's `OpenFGA` clients.
pub type OpenFgaAuthLayer = OpenFgaAuthService;

/// The low-level `OpenFGA` client that Lakekeeper uses.
pub type OpenFgaServiceClient = openfga_client::client::OpenFgaServiceClient<OpenFgaAuthLayer>;

/// The high-level `OpenFGA` client that Lakekeeper uses.
pub type OpenFgaClient = openfga_client::client::OpenFgaClient<OpenFgaAuthLayer>;

pub async fn new_client_from_default_config() -> OpenFGAResult<OpenFgaServiceClient> {
    let endpoint = AUTH_CONFIG.endpoint.clone();

    let authorizer = match &AUTH_CONFIG.auth {
        OpenFGAAuth::Anonymous => {
            tracing::info!("Building OpenFGA Client without Authorization.");
            None
        }
        OpenFGAAuth::ClientCredentials {
            client_id,
            client_secret,
            token_endpoint,
            scope,
            allow_http_token_endpoint,
        } => {
            let scopes = if let Some(scope) = scope {
                scope.split(' ').collect::<Vec<_>>()
            } else {
                vec![]
            };
            tracing::info!(
                "Building OpenFGA Client with Client Credential Authorization. Token Endpoint: {token_endpoint}, Client ID: {client_id}, Scopes: {scopes:?}"
            );
            let authorizer = client_credentials_authorizer(
                token_endpoint,
                client_id,
                client_secret,
                &scopes,
                *allow_http_token_endpoint,
            )
            .await?;
            Some(authorizer)
        }
        OpenFGAAuth::ApiKey(k) => {
            tracing::info!("Building OpenFGA Client with API Key Authorization.");
            Some(bearer_authorizer(k)?)
        }
        OpenFGAAuth::TokenFile {
            path,
            refresh_interval,
        } => {
            tracing::info!(
                "Building OpenFGA Client with a token from a file. Token File: {}, read again at the latest after {refresh_interval:?}",
                path.display()
            );
            let authorizer = token_file_authorizer(path, *refresh_interval).await?;
            Some(authorizer)
        }
    };

    let channel = channel_for_endpoint(&endpoint)?;
    Ok(OpenFgaServiceClient::new(OpenFgaAuthService::new(
        channel, authorizer,
    )))
}

fn bearer_authorizer(token: &str) -> Result<middle::Authorizer, OpenFGAClientError> {
    middle::Authorizer::bearer(token).map_err(|e| {
        tracing::error!("Could not construct OpenFGA client. Invalid token: {e}");
        OpenFGAClientError::InvalidToken {
            reason: e.to_string(),
        }
    })
}

fn channel_for_endpoint(endpoint: &url::Url) -> Result<Channel, OpenFGAClientError> {
    let ep = Endpoint::new(endpoint.to_string()).map_err(|e| {
        tracing::error!("Could not construct OpenFGA client. Invalid endpoint `{endpoint}`: {e}");
        OpenFGAClientError::InvalidEndpoint(endpoint.to_string())
    })?;

    let ep = if endpoint.scheme() == "https" {
        let tls_config = ClientTlsConfig::new().with_enabled_roots();
        ep.tls_config(tls_config).map_err(|e| {
            tracing::error!(
                "Could not configure TLS for OpenFGA client endpoint `{endpoint}`: {e}"
            );
            OpenFGAClientError::TlsConfigurationFailed {
                endpoint: endpoint.to_string(),
                reason: e.to_string(),
            }
        })?
    } else {
        ep
    };

    Ok(ep.connect_lazy())
}

/// Build the authorizer that fetches `OpenFGA` access tokens with client credentials.
///
/// # Errors
/// - The token endpoint or a scope is not valid
/// - The first token could not be fetched
async fn client_credentials_authorizer(
    token_endpoint: &url::Url,
    client_id: &str,
    client_secret: &str,
    scopes: &[&str],
    allow_http_token_endpoint: bool,
) -> Result<middle::Authorizer, OpenFGAClientError> {
    warn_if_allow_http_token_endpoint_is_unused(token_endpoint, allow_http_token_endpoint);
    middle::Authorizer::client_credentials(
        token_endpoint.clone(),
        middle::ClientAuthentication::client_secret_basic(client_id, client_secret),
    )
    .add_scopes(scopes)
    .danger_allow_http(allow_http_token_endpoint)
    .build()
    .await
    .map_err(|e| {
        // middle's message names its own builder option; tell the operator which setting to change.
        if matches!(
            e,
            middle::Error::Config(middle::ConfigError::HttpTokenUrl(_))
        ) {
            tracing::error!(
                "LAKEKEEPER__OPENFGA__TOKEN_ENDPOINT `{token_endpoint}` uses http with a host other than localhost or a loopback address. Use https, or set LAKEKEEPER__OPENFGA__ALLOW_HTTP_TOKEN_ENDPOINT=true if the network already encrypts and authenticates this connection."
            );
        }
        OpenFGAClientError::CredentialRefreshError(e)
    })
}

/// An `https` token endpoint does not need the setting, and with it an `http` URL set later starts without an error.
fn warn_if_allow_http_token_endpoint_is_unused(
    token_endpoint: &url::Url,
    allow_http_token_endpoint: bool,
) {
    if allow_http_token_endpoint && token_endpoint.scheme() == "https" {
        tracing::warn!(
            "LAKEKEEPER__OPENFGA__ALLOW_HTTP_TOKEN_ENDPOINT is set, but LAKEKEEPER__OPENFGA__TOKEN_ENDPOINT `{token_endpoint}` uses https. Remove the setting, so that an http token endpoint is refused."
        );
    }
}

/// Create a new `OpenFGA` authorizer from the configuration.
///
/// # Errors
/// - Server connection fails
/// - Store (name) not found (from crate Config)
/// - Active Authorization model not found
pub async fn new_authorizer_from_default_config(
    server_id: ServerId,
) -> OpenFGAResult<OpenFGAAuthorizer> {
    let client = new_client_from_default_config().await?;
    new_authorizer(
        client,
        None,
        ConsistencyPreference::MinimizeLatency,
        server_id,
    )
    .await
}

/// Create an `OpenFGA` authorizer backed by a freshly-created, migrated store.
///
/// Test-only: each call provisions an isolated store (`test_store_<uuid>`) so
/// parallel integration tests never share assignment tuples. Endpoint/auth come
/// from the process config (as a non-test dependency that is
/// `LAKEKEEPER__OPENFGA__ENDPOINT`). Uses `HigherConsistency` so a write is
/// visible to the immediately-following read — exactly what assertion-driven
/// tests need.
///
/// # Errors
/// - `OpenFGA` is unreachable, or store creation / migration fails.
#[cfg(any(test, feature = "test-utils"))]
pub async fn new_authorizer_in_empty_store_from_default_config() -> OpenFGAResult<OpenFGAAuthorizer>
{
    let client = new_client_from_default_config().await?;
    let server_id = ServerId::new_random();
    let store_name = format!("test_store_{}", uuid::Uuid::now_v7());
    crate::migration::migrate(&client, Some(store_name.clone()), server_id).await?;
    new_authorizer(
        client,
        Some(store_name),
        ConsistencyPreference::HigherConsistency,
        server_id,
    )
    .await
}

/// Create a new `OpenFGA` authorizer with the given client.
/// This must be run after migration.
///
/// # Errors
/// - Store does not exist
/// - Active Authorization model not found
/// - Server connection fails
///
pub(crate) async fn new_authorizer(
    mut service_client: OpenFgaServiceClient,
    store_name: Option<String>,
    default_consistency: ConsistencyPreference,
    server_id: ServerId,
) -> OpenFGAResult<OpenFGAAuthorizer> {
    let active_model = get_active_auth_model(&mut service_client, store_name).await?;

    let client = OpenFgaClient::new(
        service_client,
        &active_model.store_id,
        &active_model.model_id,
    )
    .set_consistency(default_consistency);

    // A grant diff is written as one batch, so the API's cap and this client's batch
    // limit are a single invariant split across two crates with nothing linking them.
    // This pins the two Rust constants to each other only: the client value is a
    // local default, never negotiated with the server, so a server configured with
    // `OPENFGA_MAX_TUPLES_PER_WRITE` below the cap still fails such writes at
    // runtime. Documented as a production requirement next to the minimum-version
    // note in `authorization-openfga.md`.
    let max_tuples = client.max_tuples_per_write();
    if usize::try_from(max_tuples).unwrap_or(0) < MAX_GRANTS_PER_REQUEST {
        return Err(OpenFGAError::GrantBatchLimitTooSmall {
            required: MAX_GRANTS_PER_REQUEST,
            max: max_tuples,
        });
    }

    Ok(OpenFGAAuthorizer::new(client, server_id))
}

#[cfg(test)]
mod tests {
    use lakekeeper::tokio;

    use super::*;

    #[tokio::test]
    #[tracing_test::traced_test]
    async fn test_http_token_endpoint_on_another_host_needs_allow_http_token_endpoint() {
        let token_endpoint = "http://keycloak:8080/token".parse().unwrap();
        let error = client_credentials_authorizer(
            &token_endpoint,
            "client_id",
            "client_secret",
            &[],
            false,
        )
        .await
        .expect_err("an http token endpoint on another host is refused");

        assert!(matches!(
            error,
            OpenFGAClientError::CredentialRefreshError(middle::Error::Config(
                middle::ConfigError::HttpTokenUrl(ref host)
            )) if host == "keycloak"
        ));
        assert!(logs_contain(
            "set LAKEKEEPER__OPENFGA__ALLOW_HTTP_TOKEN_ENDPOINT=true"
        ));
    }

    /// Serves a token endpoint at `/token` on all addresses of this machine and returns its port.
    /// It answers with a token only if the client authenticates with `client_id:client_secret` in a Basic header.
    async fn serve_token_endpoint() -> u16 {
        use lakekeeper::axum::{
            Json, Router,
            http::{HeaderMap, StatusCode, header::AUTHORIZATION},
            routing::post,
        };

        let app = Router::new().route(
            "/token",
            post(|headers: HeaderMap| async move {
                // base64 of `client_id:client_secret`
                if headers.get(AUTHORIZATION).and_then(|v| v.to_str().ok())
                    != Some("Basic Y2xpZW50X2lkOmNsaWVudF9zZWNyZXQ=")
                {
                    return Err(StatusCode::UNAUTHORIZED);
                }
                Ok(Json(serde_json::json!({
                    "access_token": "test-token",
                    "token_type": "Bearer",
                    "expires_in": 300
                })))
            }),
        );
        let listener = tokio::net::TcpListener::bind("0.0.0.0:0").await.unwrap();
        let port = listener.local_addr().unwrap().port();
        tokio::spawn(async move { lakekeeper::axum::serve(listener, app).await.unwrap() });
        port
    }

    #[tokio::test]
    async fn test_http_token_endpoint_on_another_host_works_with_allow_http_token_endpoint() {
        let port = serve_token_endpoint().await;
        // `0.0.0.0` reaches this machine, but middle does not count it as a loopback address.
        let token_endpoint = format!("http://0.0.0.0:{port}/token").parse().unwrap();

        client_credentials_authorizer(&token_endpoint, "client_id", "client_secret", &[], true)
            .await
            .expect("the token is fetched over http");
    }

    #[test]
    #[tracing_test::traced_test]
    fn test_allow_http_token_endpoint_with_an_https_token_endpoint_warns() {
        let tls_token_endpoint = "https://keycloak:8443/token".parse().unwrap();
        let plain_token_endpoint = "http://keycloak:8080/token".parse().unwrap();

        warn_if_allow_http_token_endpoint_is_unused(&tls_token_endpoint, false);
        warn_if_allow_http_token_endpoint_is_unused(&plain_token_endpoint, true);
        assert!(!logs_contain("Remove the setting"));

        warn_if_allow_http_token_endpoint_is_unused(&tls_token_endpoint, true);
        assert!(logs_contain("Remove the setting"));
    }

    #[tokio::test]
    async fn test_https_endpoint_builds_a_channel() {
        let endpoint = "https://openfga.example.com".parse().unwrap();

        drop(channel_for_endpoint(&endpoint).expect("an https endpoint builds a channel"));
    }

    #[tokio::test]
    async fn test_an_invalid_endpoint_is_reported() {
        let endpoint = "file:///tmp/openfga".parse().unwrap();

        let error =
            channel_for_endpoint(&endpoint).expect_err("a file URL is not an OpenFGA endpoint");

        assert!(
            matches!(
                error,
                OpenFGAClientError::InvalidEndpoint(ref reported) if reported == "file:///tmp/openfga"
            ),
            "{error:?}"
        );
    }

    #[test]
    fn test_bearer_authorizer_maps_an_invalid_token() {
        let reason = middle::Error::InvalidHeaderValue.to_string();

        let error =
            bearer_authorizer("token with spaces").expect_err("a token with spaces is refused");
        assert!(matches!(
            error,
            OpenFGAClientError::InvalidToken { reason: ref reported } if reported == &reason
        ));
        assert!(bearer_authorizer("valid-token").is_ok());
    }
}
