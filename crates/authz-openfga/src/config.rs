use std::{path::PathBuf, sync::LazyLock, time::Duration};

use lakekeeper::{AuthZBackend, utils::time_conversion::std_duration_to_iso_8601_string};
use serde::{Deserialize, Deserializer, Serialize};
use url::Url;
use veil::Redact;

pub static CONFIG: LazyLock<DynAppConfig> = LazyLock::new(get_config);

#[allow(clippy::struct_excessive_bools)]
#[derive(Clone, Deserialize, Serialize, Debug, Default)]
pub struct DynAppConfig {
    // ------------- AUTHORIZATION - OPENFGA -------------
    #[serde(default)]
    pub authz_backend: AuthZBackend,
    #[serde(
        deserialize_with = "deserialize_openfga_config",
        serialize_with = "serialize_openfga_config"
    )]
    pub openfga: Option<OpenFGAConfig>,
}

impl DynAppConfig {
    pub fn is_openfga_enabled(&self) -> bool {
        self.authz_backend == AuthZBackend::External("openfga".to_string())
    }
}

fn get_config() -> DynAppConfig {
    let defaults = figment::providers::Serialized::defaults(DynAppConfig::default());

    #[cfg(not(test))]
    let prefixes = &["ICEBERG_REST__", "LAKEKEEPER__"];
    #[cfg(test)]
    let prefixes = &["LAKEKEEPER_TEST__"];

    let mut config = figment::Figment::from(defaults);
    for prefix in prefixes {
        let env = figment::providers::Env::prefixed(prefix).split("__");
        config = config.merge(env);
    }

    match config.extract::<DynAppConfig>() {
        Ok(c) => c,
        Err(e) => {
            panic!("Failed to extract OpenFGA config: {e}");
        }
    }
}

#[derive(Clone, Serialize, Deserialize, PartialEq, Debug)]
pub struct OpenFGAConfig {
    /// GRPC Endpoint Url
    pub endpoint: Url,
    /// Store Name - if not specified, `lakekeeper` is used.
    #[serde(default = "default_openfga_store_name")]
    pub store_name: String,
    /// Authentication configuration
    #[serde(default)]
    pub auth: OpenFGAAuth,
    /// Explicitly set the Authorization model prefix.
    /// Defaults to `collaboration` if not set.
    /// We recommend to use this setting only in combination with
    /// `authorization_model_version`
    #[serde(default = "default_openfga_model_prefix")]
    pub authorization_model_prefix: String,
    /// Version of the model to use, in the format `<major>.<minor>`.
    /// If specified, the model version must already exist. Under the default prefix
    /// it must be the version this release installs. Under another prefix (externally
    /// managed models) it must contain every type and relation that the server checks
    /// or writes; only the names are compared. Otherwise the server does not start.
    /// Migration is disabled if the model version is set.
    pub authorization_model_version: Option<String>,
    /// The maximum number of checks than can be handled by a batch check
    /// request. This is a [configuration option] of the `OpenFGA` server
    /// with default value 50.
    ///
    /// [configuration option]: https://openfga.dev/docs/getting-started/setup-openfga/configuration#OPENFGA_MAX_CHECKS_PER_BATCH_CHECK
    #[serde(default = "default_openfga_max_batch_check_size")]
    pub max_batch_check_size: usize,
}

#[derive(Clone, Default, Serialize, Deserialize, PartialEq, veil::Redact)]
#[serde(rename_all = "snake_case")]
pub enum OpenFGAAuth {
    #[default]
    Anonymous,
    ClientCredentials {
        client_id: String,
        #[redact]
        client_secret: String,
        token_endpoint: Url,
        scope: Option<String>,
        /// Allow an `http` token endpoint on a host other than `localhost` and the loopback addresses.
        allow_http_token_endpoint: bool,
    },
    #[redact(all)]
    ApiKey(String),
    /// A bearer token that another process keeps fresh in a file.
    TokenFile {
        path: PathBuf,
        /// The token is read again from the file at the latest this long after the last read.
        refresh_interval: Duration,
    },
}

fn deserialize_openfga_config<'de, D>(deserializer: D) -> Result<Option<OpenFGAConfig>, D::Error>
where
    D: Deserializer<'de>,
{
    let Some(OpenFGAConfigSerde {
        client_id,
        client_secret,
        scope,
        token_endpoint,
        allow_http_token_endpoint,
        api_key,
        token_file,
        token_file_refresh_interval,
        endpoint,
        store_name,
        authorization_model_prefix,
        authorization_model_version,
        max_batch_check_size,
    }) = Option::<OpenFGAConfigSerde>::deserialize(deserializer)?
    else {
        return Ok(None);
    };

    let auth = if let Some(path) = token_file {
        if client_id.is_some()
            || client_secret.is_some()
            || token_endpoint.is_some()
            || scope.is_some()
            || api_key.is_some()
        {
            return Err(serde::de::Error::custom(
                "openfga token_file cannot be combined with client_id, client_secret, \
                 token_endpoint, scope or api_key",
            ));
        }
        if allow_http_token_endpoint {
            return Err(serde::de::Error::custom(
                "openfga allow_http_token_endpoint applies only to client_id, not to token_file",
            ));
        }
        if token_file_refresh_interval < MIN_TOKEN_FILE_REFRESH_INTERVAL {
            return Err(serde::de::Error::custom(format!(
                "openfga token_file_refresh_interval must be at least {}",
                std_duration_to_iso_8601_string(&MIN_TOKEN_FILE_REFRESH_INTERVAL)
            )));
        }
        OpenFGAAuth::TokenFile {
            path,
            refresh_interval: token_file_refresh_interval,
        }
    } else if let Some(client_id) = client_id {
        let client_secret = client_secret.ok_or_else(|| {
            serde::de::Error::custom(
                "openfga client_secret is required when client_id is specified",
            )
        })?;
        let token_endpoint = token_endpoint.ok_or_else(|| {
            serde::de::Error::custom(
                "openfga token_endpoint is required when client_id is specified",
            )
        })?;
        OpenFGAAuth::ClientCredentials {
            client_id,
            client_secret,
            token_endpoint,
            scope,
            allow_http_token_endpoint,
        }
    } else {
        api_key.map_or(OpenFGAAuth::Anonymous, OpenFGAAuth::ApiKey)
    };

    if max_batch_check_size == 0 {
        return Err(serde::de::Error::custom(
            "openfga max_batch_check_size must be greater than zero",
        ));
    }

    Ok(Some(OpenFGAConfig {
        endpoint,
        store_name,
        auth,
        authorization_model_prefix,
        authorization_model_version,
        max_batch_check_size,
    }))
}

#[allow(clippy::ref_option)]
fn serialize_openfga_config<S>(
    value: &Option<OpenFGAConfig>,
    serializer: S,
) -> Result<S::Ok, S::Error>
where
    S: serde::Serializer,
{
    let Some(value) = value else {
        return None::<OpenFGAConfigSerde>.serialize(serializer);
    };

    let (token_file, token_file_refresh_interval) = if let OpenFGAAuth::TokenFile {
        path,
        refresh_interval,
    } = &value.auth
    {
        (Some(path.clone()), *refresh_interval)
    } else {
        (None, default_token_file_refresh_interval())
    };
    let (client_id, client_secret, token_endpoint, scope, allow_http_token_endpoint, api_key) =
        match &value.auth {
            OpenFGAAuth::ClientCredentials {
                client_id,
                client_secret,
                token_endpoint,
                scope,
                allow_http_token_endpoint,
            } => (
                Some(client_id),
                Some(client_secret),
                Some(token_endpoint),
                scope.clone(),
                *allow_http_token_endpoint,
                None,
            ),
            OpenFGAAuth::ApiKey(api_key) => (None, None, None, None, false, Some(api_key.clone())),
            OpenFGAAuth::Anonymous | OpenFGAAuth::TokenFile { .. } => {
                (None, None, None, None, false, None)
            }
        };

    OpenFGAConfigSerde {
        client_id: client_id.cloned(),
        client_secret: client_secret.cloned(),
        token_endpoint: token_endpoint.cloned(),
        scope,
        allow_http_token_endpoint,
        api_key,
        token_file,
        token_file_refresh_interval,
        endpoint: value.endpoint.clone(),
        store_name: value.store_name.clone(),
        authorization_model_prefix: value.authorization_model_prefix.clone(),
        authorization_model_version: value.authorization_model_version.clone(),
        max_batch_check_size: value.max_batch_check_size,
    }
    .serialize(serializer)
}

#[derive(Serialize, Deserialize, PartialEq, Redact)]
#[allow(clippy::result_large_err)]
struct OpenFGAConfigSerde {
    /// GRPC Endpoint Url
    endpoint: Url,
    /// Store Name - if not specified, `lakekeeper` is used.
    #[serde(default = "default_openfga_store_name")]
    store_name: String,
    #[serde(default = "default_openfga_model_prefix")]
    authorization_model_prefix: String,
    authorization_model_version: Option<String>,
    /// API-Key. If client-id is specified, this is ignored.
    api_key: Option<String>,
    /// Client id
    client_id: Option<String>,
    #[redact]
    /// Client secret
    client_secret: Option<String>,
    /// Scope for the client credentials
    scope: Option<String>,
    /// Token Endpoint to use when exchanging client credentials for an access token.
    token_endpoint: Option<Url>,
    /// Allow an `http` token endpoint on a host other than `localhost` and the loopback addresses.
    #[serde(default)]
    allow_http_token_endpoint: bool,
    /// File with a bearer token that another process keeps fresh.
    token_file: Option<PathBuf>,
    /// The token file is read again at the latest this long after the last read (ISO-8601
    /// duration, at least `PT2S`).
    #[serde(
        default = "default_token_file_refresh_interval",
        with = "lakekeeper::utils::time_conversion::iso8601_std_duration_serde"
    )]
    token_file_refresh_interval: Duration,
    #[serde(default = "default_openfga_max_batch_check_size")]
    max_batch_check_size: usize,
}

/// The shortest refresh interval of a token file. middle asks for a new token 1 s after the
/// last one at the earliest, so a token that lives at least 2 s is replaced before it expires.
const MIN_TOKEN_FILE_REFRESH_INTERVAL: Duration = Duration::from_secs(2);

fn default_token_file_refresh_interval() -> Duration {
    Duration::from_secs(60)
}

fn default_openfga_store_name() -> String {
    "lakekeeper".to_string()
}

fn default_openfga_model_prefix() -> String {
    crate::migration::OWN_MODEL_PREFIX.to_string()
}

fn default_openfga_max_batch_check_size() -> usize {
    50
}

#[cfg(test)]
#[allow(clippy::result_large_err)]
mod test {
    use super::*;

    #[test]
    fn test_openfga_config_no_auth() {
        figment::Jail::expect_with(|jail| {
            jail.set_env("LAKEKEEPER_TEST__AUTHZ_BACKEND", "openfga");
            jail.set_env("LAKEKEEPER_TEST__OPENFGA__ENDPOINT", "http://localhost");
            jail.set_env("LAKEKEEPER_TEST__OPENFGA__STORE_NAME", "store_name");
            let config = get_config();
            assert!(config.is_openfga_enabled());
            let authz_config = config.openfga.unwrap();
            assert_eq!(authz_config.store_name, "store_name");

            assert_eq!(authz_config.auth, OpenFGAAuth::Anonymous);

            Ok(())
        });
    }

    #[test]
    fn test_openfga_config_api_key() {
        figment::Jail::expect_with(|jail| {
            jail.set_env("LAKEKEEPER_TEST__AUTHZ_BACKEND", "OpEnFgA");
            jail.set_env("LAKEKEEPER_TEST__OPENFGA__ENDPOINT", "http://localhost");
            jail.set_env("LAKEKEEPER_TEST__OPENFGA__API_KEY", "api_key");
            let config = get_config();
            assert!(config.is_openfga_enabled());
            let authz_config = config.openfga.unwrap();
            assert_eq!(authz_config.store_name, "lakekeeper");

            assert_eq!(
                authz_config.auth,
                OpenFGAAuth::ApiKey("api_key".to_string())
            );
            Ok(())
        });
    }

    #[test]
    #[should_panic(expected = "openfga client_secret is required when client_id is specified")]
    fn test_openfga_client_config_fails_without_token() {
        figment::Jail::expect_with(|jail| {
            jail.set_env("LAKEKEEPER_TEST__AUTHZ_BACKEND", "openfga");
            jail.set_env("LAKEKEEPER_TEST__OPENFGA__ENDPOINT", "http://localhost");
            jail.set_env("LAKEKEEPER_TEST__OPENFGA__CLIENT_ID", "client_id");
            jail.set_env("LAKEKEEPER_TEST__OPENFGA__STORE_NAME", "store_name");
            get_config();
            Ok(())
        });
    }

    #[test]
    fn test_openfga_client_credentials() {
        figment::Jail::expect_with(|jail| {
            jail.set_env("LAKEKEEPER_TEST__AUTHZ_BACKEND", "openfga");
            jail.set_env("LAKEKEEPER_TEST__OPENFGA__ENDPOINT", "http://localhost");
            jail.set_env("LAKEKEEPER_TEST__OPENFGA__CLIENT_ID", "client_id");
            jail.set_env("LAKEKEEPER_TEST__OPENFGA__CLIENT_SECRET", "client_secret");
            jail.set_env(
                "LAKEKEEPER_TEST__OPENFGA__TOKEN_ENDPOINT",
                "https://example.com/token",
            );
            let config = get_config();
            assert!(config.is_openfga_enabled());
            let authz_config = config.openfga.unwrap();
            assert_eq!(authz_config.store_name, "lakekeeper");

            assert_eq!(
                authz_config.auth,
                OpenFGAAuth::ClientCredentials {
                    client_id: "client_id".to_string(),
                    client_secret: "client_secret".to_string(),
                    token_endpoint: "https://example.com/token".parse().unwrap(),
                    scope: None,
                    allow_http_token_endpoint: false,
                }
            );
            Ok(())
        });
    }

    #[test]
    fn test_openfga_client_credentials_with_scope() {
        figment::Jail::expect_with(|jail| {
            jail.set_env("LAKEKEEPER_TEST__AUTHZ_BACKEND", "openfga");
            jail.set_env("LAKEKEEPER_TEST__OPENFGA__ENDPOINT", "http://localhost");
            jail.set_env("LAKEKEEPER_TEST__OPENFGA__CLIENT_ID", "client_id");
            jail.set_env("LAKEKEEPER_TEST__OPENFGA__CLIENT_SECRET", "client_secret");
            jail.set_env("LAKEKEEPER_TEST__OPENFGA__SCOPE", "openfga");
            jail.set_env(
                "LAKEKEEPER_TEST__OPENFGA__TOKEN_ENDPOINT",
                "https://example.com/token",
            );
            let config = get_config();
            assert!(config.is_openfga_enabled());
            let authz_config = config.openfga.unwrap();

            assert_eq!(
                authz_config.auth,
                OpenFGAAuth::ClientCredentials {
                    client_id: "client_id".to_string(),
                    client_secret: "client_secret".to_string(),
                    token_endpoint: "https://example.com/token".parse().unwrap(),
                    scope: Some("openfga".to_string()),
                    allow_http_token_endpoint: false,
                }
            );
            Ok(())
        });
    }

    #[test]
    fn test_openfga_client_credentials_allow_http_token_endpoint() {
        figment::Jail::expect_with(|jail| {
            jail.set_env("LAKEKEEPER_TEST__AUTHZ_BACKEND", "openfga");
            jail.set_env("LAKEKEEPER_TEST__OPENFGA__ENDPOINT", "http://localhost");
            jail.set_env("LAKEKEEPER_TEST__OPENFGA__CLIENT_ID", "client_id");
            jail.set_env("LAKEKEEPER_TEST__OPENFGA__CLIENT_SECRET", "client_secret");
            jail.set_env(
                "LAKEKEEPER_TEST__OPENFGA__TOKEN_ENDPOINT",
                "http://keycloak:8080/token",
            );
            jail.set_env(
                "LAKEKEEPER_TEST__OPENFGA__ALLOW_HTTP_TOKEN_ENDPOINT",
                "true",
            );
            let config = get_config();
            let authz_config = config.openfga.unwrap();

            assert_eq!(
                authz_config.auth,
                OpenFGAAuth::ClientCredentials {
                    client_id: "client_id".to_string(),
                    client_secret: "client_secret".to_string(),
                    token_endpoint: "http://keycloak:8080/token".parse().unwrap(),
                    scope: None,
                    allow_http_token_endpoint: true,
                }
            );
            Ok(())
        });
    }

    #[test]
    fn test_openfga_token_file_with_default_refresh_interval() {
        figment::Jail::expect_with(|jail| {
            jail.set_env("LAKEKEEPER_TEST__AUTHZ_BACKEND", "openfga");
            jail.set_env("LAKEKEEPER_TEST__OPENFGA__ENDPOINT", "http://localhost");
            jail.set_env(
                "LAKEKEEPER_TEST__OPENFGA__TOKEN_FILE",
                "/var/run/secrets/tokens/openfga",
            );
            let authz_config = get_config().openfga.unwrap();

            assert_eq!(
                authz_config.auth,
                OpenFGAAuth::TokenFile {
                    path: "/var/run/secrets/tokens/openfga".into(),
                    refresh_interval: Duration::from_secs(60),
                }
            );
            Ok(())
        });
    }

    #[test]
    fn test_openfga_token_file_with_refresh_interval() {
        for (value, refresh_interval) in [
            ("PT30S", Duration::from_secs(30)),
            ("PT2.5S", Duration::from_millis(2500)),
            ("PT1H", Duration::from_secs(3600)),
        ] {
            figment::Jail::expect_with(|jail| {
                jail.set_env("LAKEKEEPER_TEST__AUTHZ_BACKEND", "openfga");
                jail.set_env("LAKEKEEPER_TEST__OPENFGA__ENDPOINT", "http://localhost");
                jail.set_env("LAKEKEEPER_TEST__OPENFGA__TOKEN_FILE", "/token");
                jail.set_env(
                    "LAKEKEEPER_TEST__OPENFGA__TOKEN_FILE_REFRESH_INTERVAL",
                    value,
                );
                let authz_config = get_config().openfga.unwrap();

                assert_eq!(
                    authz_config.auth,
                    OpenFGAAuth::TokenFile {
                        path: "/token".into(),
                        refresh_interval,
                    }
                );
                Ok(())
            });
        }
    }

    #[test]
    #[should_panic(expected = "openfga token_file_refresh_interval must be at least PT2S")]
    fn test_openfga_token_file_refresh_interval_zero_is_rejected() {
        figment::Jail::expect_with(|jail| {
            jail.set_env("LAKEKEEPER_TEST__AUTHZ_BACKEND", "openfga");
            jail.set_env("LAKEKEEPER_TEST__OPENFGA__ENDPOINT", "http://localhost");
            jail.set_env("LAKEKEEPER_TEST__OPENFGA__TOKEN_FILE", "/token");
            jail.set_env(
                "LAKEKEEPER_TEST__OPENFGA__TOKEN_FILE_REFRESH_INTERVAL",
                "PT0S",
            );
            get_config();
            Ok(())
        });
    }

    #[test]
    #[should_panic(expected = "openfga token_file_refresh_interval must be at least PT2S")]
    fn test_openfga_token_file_refresh_interval_below_two_seconds_is_rejected() {
        figment::Jail::expect_with(|jail| {
            jail.set_env("LAKEKEEPER_TEST__AUTHZ_BACKEND", "openfga");
            jail.set_env("LAKEKEEPER_TEST__OPENFGA__ENDPOINT", "http://localhost");
            jail.set_env("LAKEKEEPER_TEST__OPENFGA__TOKEN_FILE", "/token");
            jail.set_env(
                "LAKEKEEPER_TEST__OPENFGA__TOKEN_FILE_REFRESH_INTERVAL",
                "PT1.999S",
            );
            get_config();
            Ok(())
        });
    }

    #[test]
    #[should_panic(
        expected = "openfga token_file cannot be combined with client_id, client_secret, token_endpoint, scope or api_key"
    )]
    fn test_openfga_token_file_with_api_key_is_rejected() {
        figment::Jail::expect_with(|jail| {
            jail.set_env("LAKEKEEPER_TEST__AUTHZ_BACKEND", "openfga");
            jail.set_env("LAKEKEEPER_TEST__OPENFGA__ENDPOINT", "http://localhost");
            jail.set_env("LAKEKEEPER_TEST__OPENFGA__TOKEN_FILE", "/token");
            jail.set_env("LAKEKEEPER_TEST__OPENFGA__API_KEY", "api_key");
            get_config();
            Ok(())
        });
    }

    #[test]
    #[should_panic(
        expected = "openfga token_file cannot be combined with client_id, client_secret, token_endpoint, scope or api_key"
    )]
    fn test_openfga_token_file_with_client_id_is_rejected() {
        figment::Jail::expect_with(|jail| {
            jail.set_env("LAKEKEEPER_TEST__AUTHZ_BACKEND", "openfga");
            jail.set_env("LAKEKEEPER_TEST__OPENFGA__ENDPOINT", "http://localhost");
            jail.set_env("LAKEKEEPER_TEST__OPENFGA__TOKEN_FILE", "/token");
            jail.set_env("LAKEKEEPER_TEST__OPENFGA__CLIENT_ID", "client_id");
            get_config();
            Ok(())
        });
    }

    #[test]
    #[should_panic(
        expected = "openfga token_file cannot be combined with client_id, client_secret, token_endpoint, scope or api_key"
    )]
    fn test_openfga_token_file_with_client_secret_is_rejected() {
        figment::Jail::expect_with(|jail| {
            jail.set_env("LAKEKEEPER_TEST__AUTHZ_BACKEND", "openfga");
            jail.set_env("LAKEKEEPER_TEST__OPENFGA__ENDPOINT", "http://localhost");
            jail.set_env("LAKEKEEPER_TEST__OPENFGA__TOKEN_FILE", "/token");
            jail.set_env("LAKEKEEPER_TEST__OPENFGA__CLIENT_SECRET", "client_secret");
            get_config();
            Ok(())
        });
    }

    #[test]
    #[should_panic(
        expected = "openfga token_file cannot be combined with client_id, client_secret, token_endpoint, scope or api_key"
    )]
    fn test_openfga_token_file_with_token_endpoint_is_rejected() {
        figment::Jail::expect_with(|jail| {
            jail.set_env("LAKEKEEPER_TEST__AUTHZ_BACKEND", "openfga");
            jail.set_env("LAKEKEEPER_TEST__OPENFGA__ENDPOINT", "http://localhost");
            jail.set_env("LAKEKEEPER_TEST__OPENFGA__TOKEN_FILE", "/token");
            jail.set_env(
                "LAKEKEEPER_TEST__OPENFGA__TOKEN_ENDPOINT",
                "https://example.com/token",
            );
            get_config();
            Ok(())
        });
    }

    #[test]
    #[should_panic(
        expected = "openfga token_file cannot be combined with client_id, client_secret, token_endpoint, scope or api_key"
    )]
    fn test_openfga_token_file_with_scope_is_rejected() {
        figment::Jail::expect_with(|jail| {
            jail.set_env("LAKEKEEPER_TEST__AUTHZ_BACKEND", "openfga");
            jail.set_env("LAKEKEEPER_TEST__OPENFGA__ENDPOINT", "http://localhost");
            jail.set_env("LAKEKEEPER_TEST__OPENFGA__TOKEN_FILE", "/token");
            jail.set_env("LAKEKEEPER_TEST__OPENFGA__SCOPE", "openfga");
            get_config();
            Ok(())
        });
    }

    #[test]
    #[should_panic(
        expected = "openfga allow_http_token_endpoint applies only to client_id, not to token_file"
    )]
    fn test_openfga_token_file_with_allow_http_token_endpoint_is_rejected() {
        figment::Jail::expect_with(|jail| {
            jail.set_env("LAKEKEEPER_TEST__AUTHZ_BACKEND", "openfga");
            jail.set_env("LAKEKEEPER_TEST__OPENFGA__ENDPOINT", "http://localhost");
            jail.set_env("LAKEKEEPER_TEST__OPENFGA__TOKEN_FILE", "/token");
            jail.set_env(
                "LAKEKEEPER_TEST__OPENFGA__ALLOW_HTTP_TOKEN_ENDPOINT",
                "true",
            );
            get_config();
            Ok(())
        });
    }

    #[test]
    fn test_openfga_token_file_serialize_round_trip() {
        let config = DynAppConfig {
            authz_backend: AuthZBackend::External("openfga".to_string()),
            openfga: Some(OpenFGAConfig {
                endpoint: "http://localhost".parse().unwrap(),
                store_name: default_openfga_store_name(),
                auth: OpenFGAAuth::TokenFile {
                    path: "/token".into(),
                    refresh_interval: Duration::from_millis(2500),
                },
                authorization_model_prefix: default_openfga_model_prefix(),
                authorization_model_version: None,
                max_batch_check_size: default_openfga_max_batch_check_size(),
            }),
        };

        let value = serde_json::to_value(&config).unwrap();
        assert_eq!(value["openfga"]["token_file"], "/token");
        assert_eq!(value["openfga"]["token_file_refresh_interval"], "PT2.500S");
        let read: DynAppConfig = serde_json::from_value(value).unwrap();
        assert_eq!(read.openfga, config.openfga);
    }
}
