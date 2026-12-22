use std::sync::LazyLock;

use serde::{Deserialize, Serialize};
use url::Url;
use veil::Redact;

pub static CONFIG: LazyLock<DynAppConfig> = LazyLock::new(get_config);

#[cfg(test)]
pub(crate) static TEST_ENV_LOCK: std::sync::Mutex<()> = std::sync::Mutex::new(());

#[derive(Clone, Deserialize, Serialize, Debug, Default)]
pub struct DynAppConfig {
    /// Vault connection settings. Required when
    /// `lakekeeper::CONFIG.secret_backend == SecretBackend::KV2`; ignored
    /// otherwise.
    pub kv2: Option<KV2Config>,
}

#[derive(Clone, Copy, Debug, Default, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum KV2AuthMethod {
    #[default]
    Userpass,
    #[serde(rename = "approle")]
    AppRole,
}

impl KV2AuthMethod {
    pub fn default_mount(self) -> &'static str {
        match self {
            Self::Userpass => "userpass",
            Self::AppRole => "approle",
        }
    }
}

#[derive(Clone, Serialize, PartialEq, Redact)]
pub struct KV2Config {
    pub url: Url,
    pub auth_method: KV2AuthMethod,
    pub auth_mount: Option<String>,
    pub user: Option<String>,
    #[redact]
    pub password: Option<String>,
    pub role_id: Option<String>,
    #[redact]
    pub secret_id: Option<String>,
    pub secret_mount: String,
}

#[derive(Deserialize)]
struct KV2ConfigRaw {
    url: Url,
    #[serde(default)]
    auth_method: KV2AuthMethod,
    #[serde(default)]
    auth_mount: Option<String>,
    #[serde(default)]
    user: Option<String>,
    #[serde(default, deserialize_with = "deserialize_scalar_string")]
    password: Option<String>,
    #[serde(default)]
    role_id: Option<String>,
    #[serde(default, deserialize_with = "deserialize_scalar_string")]
    secret_id: Option<String>,
    secret_mount: String,
}

fn deserialize_scalar_string<'de, D>(deserializer: D) -> Result<Option<String>, D::Error>
where
    D: serde::Deserializer<'de>,
{
    struct ScalarStringVisitor;

    impl<'de> serde::de::Visitor<'de> for ScalarStringVisitor {
        type Value = Option<String>;

        fn expecting(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
            formatter.write_str("a string or scalar value")
        }

        fn visit_unit<E: serde::de::Error>(self) -> Result<Self::Value, E> {
            Ok(None)
        }

        fn visit_none<E: serde::de::Error>(self) -> Result<Self::Value, E> {
            Ok(None)
        }

        fn visit_str<E: serde::de::Error>(self, value: &str) -> Result<Self::Value, E> {
            Ok(Some(value.to_owned()))
        }

        fn visit_string<E: serde::de::Error>(self, value: String) -> Result<Self::Value, E> {
            Ok(Some(value))
        }

        fn visit_bool<E: serde::de::Error>(self, value: bool) -> Result<Self::Value, E> {
            Ok(Some(value.to_string()))
        }

        fn visit_i64<E: serde::de::Error>(self, value: i64) -> Result<Self::Value, E> {
            Ok(Some(value.to_string()))
        }

        fn visit_u64<E: serde::de::Error>(self, value: u64) -> Result<Self::Value, E> {
            Ok(Some(value.to_string()))
        }

        fn visit_f64<E: serde::de::Error>(self, value: f64) -> Result<Self::Value, E> {
            Ok(Some(value.to_string()))
        }
    }

    deserializer.deserialize_any(ScalarStringVisitor)
}

fn non_empty(value: Option<String>) -> Option<String> {
    value.filter(|v| !v.is_empty())
}

impl<'de> Deserialize<'de> for KV2Config {
    fn deserialize<D>(deserializer: D) -> Result<Self, D::Error>
    where
        D: serde::Deserializer<'de>,
    {
        let raw = KV2ConfigRaw::deserialize(deserializer)?;
        let config = Self {
            url: raw.url,
            auth_method: raw.auth_method,
            auth_mount: non_empty(raw.auth_mount),
            user: non_empty(raw.user),
            password: non_empty(raw.password),
            role_id: non_empty(raw.role_id),
            secret_id: non_empty(raw.secret_id),
            secret_mount: raw.secret_mount,
        };
        config.credentials().map_err(serde::de::Error::custom)?;
        Ok(config)
    }
}

#[derive(Clone, PartialEq, Eq, Redact)]
pub enum KV2Credentials {
    Userpass {
        user: String,
        #[redact]
        password: String,
    },
    AppRole {
        role_id: String,
        #[redact]
        secret_id: String,
    },
}

#[derive(Debug, PartialEq, Eq, thiserror::Error)]
pub enum KV2ConfigError {
    #[error("kv2 user cannot be set when auth_method is approle")]
    UserNotAllowed,
    #[error("kv2 password cannot be set when auth_method is approle")]
    PasswordNotAllowed,
    #[error("kv2 role_id cannot be set when auth_method is userpass")]
    RoleIdNotAllowed,
    #[error("kv2 secret_id cannot be set when auth_method is userpass")]
    SecretIdNotAllowed,
    #[error("kv2 user is required when auth_method is userpass")]
    MissingUser,
    #[error("kv2 password is required when auth_method is userpass")]
    MissingPassword,
    #[error("kv2 role_id is required when auth_method is approle")]
    MissingRoleId,
    #[error("kv2 secret_id is required when auth_method is approle")]
    MissingSecretId,
}

impl KV2Config {
    pub fn credentials(&self) -> Result<KV2Credentials, KV2ConfigError> {
        let user = non_empty(self.user.clone());
        let password = non_empty(self.password.clone());
        let role_id = non_empty(self.role_id.clone());
        let secret_id = non_empty(self.secret_id.clone());

        match self.auth_method {
            KV2AuthMethod::Userpass => {
                if role_id.is_some() {
                    return Err(KV2ConfigError::RoleIdNotAllowed);
                }
                if secret_id.is_some() {
                    return Err(KV2ConfigError::SecretIdNotAllowed);
                }
                let user = user.ok_or(KV2ConfigError::MissingUser)?;
                let password = password.ok_or(KV2ConfigError::MissingPassword)?;
                Ok(KV2Credentials::Userpass { user, password })
            }
            KV2AuthMethod::AppRole => {
                if user.is_some() {
                    return Err(KV2ConfigError::UserNotAllowed);
                }
                if password.is_some() {
                    return Err(KV2ConfigError::PasswordNotAllowed);
                }
                let role_id = role_id.ok_or(KV2ConfigError::MissingRoleId)?;
                let secret_id = secret_id.ok_or(KV2ConfigError::MissingSecretId)?;
                Ok(KV2Credentials::AppRole { role_id, secret_id })
            }
        }
    }

    pub fn resolved_auth_mount(&self) -> &str {
        self.auth_mount
            .as_deref()
            .unwrap_or(self.auth_method.default_mount())
    }
}

/// Hide the raw value of a malformed KV2 compound value that Figment parsed as
/// a string, because that raw value can contain Vault credentials.
fn is_hidden_kv2_string_error(error: &figment::Error) -> bool {
    matches!(
        &error.kind,
        figment::error::Kind::InvalidType(figment::error::Actual::Str(_), _)
    ) && error
        .path
        .first()
        .is_some_and(|part| part.eq_ignore_ascii_case("kv2"))
}

fn format_extract_error(error: figment::Error) -> String {
    error
        .into_iter()
        .map(|error| {
            if is_hidden_kv2_string_error(&error) {
                let mut error = error;
                error.kind = match error.kind {
                    figment::error::Kind::InvalidType(_, expected) => {
                        figment::error::Kind::InvalidType(
                            figment::error::Actual::Other("string (contents hidden)".to_string()),
                            expected,
                        )
                    }
                    kind => kind,
                };
                error.to_string()
            } else {
                error.to_string()
            }
        })
        .collect::<Vec<_>>()
        .join("\n")
}

/// Reads the configured text of Vault credentials directly from the
/// environment. Figment parses unprefixed values before they reach the
/// deserializer, which would rewrite numeric values such as `00123` or `1.50`.
/// Parsing the full untrimmed value keeps Figment's decoding of quoted strings
/// and single-character literals, its trimming of ordinary unquoted text, and
/// its untrimmed fallback when parsing fails. Numeric, boolean and container
/// values keep their exact trimmed source text.
struct RawKV2SecretEnv {
    prefix: &'static str,
}

fn raw_secret_env_value(value: String) -> figment::value::Value {
    match value.parse::<figment::value::Value>() {
        Ok(figment::value::Value::String(_, text)) => figment::value::Value::from(text),
        Ok(figment::value::Value::Char(_, ch)) => figment::value::Value::from(ch.to_string()),
        _ => figment::value::Value::from(value.trim().to_string()),
    }
}

impl figment::Provider for RawKV2SecretEnv {
    fn metadata(&self) -> figment::Metadata {
        figment::providers::Env::prefixed(self.prefix).metadata()
    }

    fn data(
        &self,
    ) -> Result<figment::value::Map<figment::Profile, figment::value::Dict>, figment::Error> {
        let env = figment::providers::Env::prefixed(self.prefix).split("__");
        let mut kv2 = figment::value::Dict::new();
        for (key, value) in env.iter() {
            if let Some(field) = key
                .as_str()
                .strip_prefix("kv2.")
                .filter(|field| matches!(*field, "password" | "secret_id"))
            {
                kv2.insert(field.to_string(), raw_secret_env_value(value));
            }
        }
        let mut dict = figment::value::Dict::new();
        if !kv2.is_empty() {
            dict.insert("kv2".to_string(), kv2.into());
        }
        Ok(figment::Profile::Default.collect(dict))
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
        config = config.merge(env).merge(RawKV2SecretEnv { prefix });
    }

    match config.extract::<DynAppConfig>() {
        Ok(c) => c,
        Err(e) => panic!("Failed to extract KV2 config: {}", format_extract_error(e)),
    }
}

#[cfg(test)]
#[allow(clippy::result_large_err)] // figment::Error is wide; not worth boxing in test setup.
mod tests {
    use super::*;

    fn with_jail(f: impl FnOnce(&mut figment::Jail) -> figment::Result<()>) {
        let _guard = TEST_ENV_LOCK
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        figment::Jail::expect_with(f);
    }

    fn expect_kv2_config_panic(envs: &[(&str, &str)], expected_error: &str) {
        with_jail(|jail| {
            jail.clear_env();
            jail.set_env("LAKEKEEPER_TEST__KV2__URL", "http://localhost:8200");
            jail.set_env("LAKEKEEPER_TEST__KV2__SECRET_MOUNT", "secret");
            for (key, value) in envs {
                jail.set_env(format!("LAKEKEEPER_TEST__KV2__{key}"), value);
            }
            let panic = std::panic::catch_unwind(get_config).unwrap_err();
            let message = panic.downcast_ref::<String>().unwrap();
            assert_eq!(
                message,
                &format!(
                    "Failed to extract KV2 config: {expected_error} for key \"KV2\" in \
                     `LAKEKEEPER_TEST__` environment variable(s)"
                )
            );
            Ok(())
        });
    }

    #[test]
    fn test_kv2_config_userpass_defaults_from_env() {
        with_jail(|jail| {
            jail.clear_env();
            jail.set_env("LAKEKEEPER_TEST__KV2__URL", "http://localhost:8200");
            jail.set_env("LAKEKEEPER_TEST__KV2__USER", "test-user");
            jail.set_env("LAKEKEEPER_TEST__KV2__PASSWORD", "test-password");
            jail.set_env("LAKEKEEPER_TEST__KV2__SECRET_MOUNT", "secret");

            let config = get_config().kv2.unwrap();
            assert_eq!(config.auth_method, KV2AuthMethod::Userpass);
            assert_eq!(config.auth_mount, None);
            assert_eq!(config.resolved_auth_mount(), "userpass");
            assert_eq!(config.user, Some("test-user".to_string()));
            assert_eq!(config.password, Some("test-password".to_string()));
            assert_eq!(config.role_id, None);
            assert_eq!(config.secret_id, None);
            assert_eq!(config.secret_mount, "secret");
            assert_eq!(
                config.credentials().unwrap(),
                KV2Credentials::Userpass {
                    user: "test-user".into(),
                    password: "test-password".into(),
                }
            );
            Ok(())
        });
    }

    #[test]
    fn test_kv2_config_compound_userpass_example_still_parses() {
        with_jail(|jail| {
            jail.clear_env();
            jail.set_env(
                "LAKEKEEPER_TEST__KV2",
                "{url=\"http://localhost:1234\", user=\"test\", \
                 password=\"test-password\", secret_mount=\"secret\"}",
            );

            let config = get_config().kv2.unwrap();
            assert_eq!(
                config,
                KV2Config {
                    url: Url::parse("http://localhost:1234").unwrap(),
                    auth_method: KV2AuthMethod::Userpass,
                    auth_mount: None,
                    user: Some("test".to_string()),
                    password: Some("test-password".to_string()),
                    role_id: None,
                    secret_id: None,
                    secret_mount: "secret".to_string(),
                }
            );
            Ok(())
        });
    }

    #[test]
    fn test_kv2_config_approle_from_env() {
        with_jail(|jail| {
            jail.clear_env();
            jail.set_env("LAKEKEEPER_TEST__KV2__URL", "http://localhost:8200");
            jail.set_env("LAKEKEEPER_TEST__KV2__SECRET_MOUNT", "secret");
            jail.set_env("LAKEKEEPER_TEST__KV2__AUTH_METHOD", "approle");
            jail.set_env("LAKEKEEPER_TEST__KV2__ROLE_ID", "role-id");
            jail.set_env("LAKEKEEPER_TEST__KV2__SECRET_ID", "secret-id");

            let config = get_config().kv2.unwrap();
            assert_eq!(config.auth_method, KV2AuthMethod::AppRole);
            assert_eq!(config.resolved_auth_mount(), "approle");
            assert_eq!(config.auth_mount, None);
            assert_eq!(config.user, None);
            assert_eq!(config.password, None);
            assert_eq!(config.role_id, Some("role-id".to_string()));
            assert_eq!(config.secret_id, Some("secret-id".to_string()));
            assert_eq!(
                config.credentials(),
                Ok(KV2Credentials::AppRole {
                    role_id: "role-id".into(),
                    secret_id: "secret-id".into(),
                })
            );
            Ok(())
        });
    }

    #[test]
    fn test_kv2_config_compound_approle_with_custom_auth_mount() {
        with_jail(|jail| {
            jail.clear_env();
            jail.set_env(
                "LAKEKEEPER_TEST__KV2",
                "{url=\"http://localhost:1234\", auth_method=\"approle\", \
                 auth_mount=\"custom-approle\", role_id=\"role-id\", \
                 secret_id=\"secret-id\", secret_mount=\"secret\"}",
            );

            let config = get_config().kv2.unwrap();
            assert_eq!(config.auth_method, KV2AuthMethod::AppRole);
            assert_eq!(config.auth_mount, Some("custom-approle".to_string()));
            assert_eq!(config.resolved_auth_mount(), "custom-approle");
            Ok(())
        });
    }

    #[test]
    fn test_kv2_config_rejects_missing_credentials() {
        expect_kv2_config_panic(&[], "kv2 user is required when auth_method is userpass");
        expect_kv2_config_panic(
            &[("USER", "test-user")],
            "kv2 password is required when auth_method is userpass",
        );
        expect_kv2_config_panic(
            &[("AUTH_METHOD", "approle")],
            "kv2 role_id is required when auth_method is approle",
        );
        expect_kv2_config_panic(
            &[("AUTH_METHOD", "approle"), ("ROLE_ID", "role-id")],
            "kv2 secret_id is required when auth_method is approle",
        );
    }

    #[test]
    fn test_kv2_config_rejects_credentials_of_other_method() {
        expect_kv2_config_panic(
            &[
                ("USER", "test-user"),
                ("PASSWORD", "test-password"),
                ("ROLE_ID", "role-id"),
            ],
            "kv2 role_id cannot be set when auth_method is userpass",
        );
        expect_kv2_config_panic(
            &[
                ("USER", "test-user"),
                ("PASSWORD", "test-password"),
                ("SECRET_ID", "secret-id"),
            ],
            "kv2 secret_id cannot be set when auth_method is userpass",
        );
        expect_kv2_config_panic(
            &[
                ("AUTH_METHOD", "approle"),
                ("ROLE_ID", "role-id"),
                ("SECRET_ID", "secret-id"),
                ("USER", "test-user"),
            ],
            "kv2 user cannot be set when auth_method is approle",
        );
        expect_kv2_config_panic(
            &[
                ("AUTH_METHOD", "approle"),
                ("ROLE_ID", "role-id"),
                ("SECRET_ID", "secret-id"),
                ("PASSWORD", "test-password"),
            ],
            "kv2 password cannot be set when auth_method is approle",
        );
    }

    #[test]
    fn test_kv2_config_empty_credentials_and_mount_are_unset() {
        with_jail(|jail| {
            jail.clear_env();
            jail.set_env("LAKEKEEPER_TEST__KV2__URL", "http://localhost:8200");
            jail.set_env("LAKEKEEPER_TEST__KV2__SECRET_MOUNT", "secret");
            jail.set_env("LAKEKEEPER_TEST__KV2__AUTH_METHOD", "approle");
            jail.set_env("LAKEKEEPER_TEST__KV2__ROLE_ID", "role-id");
            jail.set_env("LAKEKEEPER_TEST__KV2__SECRET_ID", "secret-id");
            jail.set_env("LAKEKEEPER_TEST__KV2__USER", "");
            jail.set_env("LAKEKEEPER_TEST__KV2__PASSWORD", "");
            jail.set_env("LAKEKEEPER_TEST__KV2__AUTH_MOUNT", "");

            let config = get_config().kv2.unwrap();
            assert_eq!(config.user, None);
            assert_eq!(config.password, None);
            assert_eq!(config.auth_mount, None);
            assert_eq!(config.resolved_auth_mount(), "approle");
            Ok(())
        });

        with_jail(|jail| {
            jail.clear_env();
            jail.set_env("LAKEKEEPER_TEST__KV2__URL", "http://localhost:8200");
            jail.set_env("LAKEKEEPER_TEST__KV2__SECRET_MOUNT", "secret");
            jail.set_env("LAKEKEEPER_TEST__KV2__AUTH_METHOD", "approle");
            jail.set_env("LAKEKEEPER_TEST__KV2__ROLE_ID", "");
            jail.set_env("LAKEKEEPER_TEST__KV2__SECRET_ID", "secret-id");
            let panic = std::panic::catch_unwind(get_config).unwrap_err();
            let message = panic.downcast_ref::<String>().unwrap();
            assert_eq!(
                message,
                "Failed to extract KV2 config: kv2 role_id is required when auth_method is \
                 approle for key \"KV2\" in `LAKEKEEPER_TEST__` environment variable(s)"
            );
            Ok(())
        });
    }

    #[test]
    fn test_kv2_config_rejects_unknown_auth_method_wire_name() {
        with_jail(|jail| {
            jail.clear_env();
            jail.set_env("LAKEKEEPER_TEST__KV2__URL", "http://localhost:8200");
            jail.set_env("LAKEKEEPER_TEST__KV2__SECRET_MOUNT", "secret");
            jail.set_env("LAKEKEEPER_TEST__KV2__AUTH_METHOD", "app_role");
            let panic = std::panic::catch_unwind(get_config).unwrap_err();
            let message = panic.downcast_ref::<String>().unwrap();
            assert_eq!(
                message,
                "Failed to extract KV2 config: unknown variant: found `app_role`, expected \
                 ``userpass` or `approle`` for key \"KV2.AUTH_METHOD\" in `LAKEKEEPER_TEST__` \
                 environment variable(s)"
            );
            Ok(())
        });
    }

    #[test]
    fn test_kv2_config_debug_redacts_password_and_secret_id() {
        with_jail(|jail| {
            jail.clear_env();
            jail.set_env("LAKEKEEPER_TEST__KV2__URL", "http://localhost:8200");
            jail.set_env("LAKEKEEPER_TEST__KV2__USER", "test-user");
            jail.set_env("LAKEKEEPER_TEST__KV2__PASSWORD", "hunter2");
            jail.set_env("LAKEKEEPER_TEST__KV2__SECRET_MOUNT", "secret");

            let config = get_config().kv2.unwrap();
            let debug = format!("{config:?}");
            assert!(debug.contains("password: Some(\"*******\")"));
            assert!(!debug.contains("hunter2"));
            let credentials_debug = format!("{:?}", config.credentials().unwrap());
            assert!(!credentials_debug.contains("hunter2"));
            Ok(())
        });

        with_jail(|jail| {
            jail.clear_env();
            jail.set_env("LAKEKEEPER_TEST__KV2__URL", "http://localhost:8200");
            jail.set_env("LAKEKEEPER_TEST__KV2__SECRET_MOUNT", "secret");
            jail.set_env("LAKEKEEPER_TEST__KV2__AUTH_METHOD", "approle");
            jail.set_env("LAKEKEEPER_TEST__KV2__ROLE_ID", "role-id");
            jail.set_env("LAKEKEEPER_TEST__KV2__SECRET_ID", "topsecret");

            let config = get_config().kv2.unwrap();
            let debug = format!("{config:?}");
            assert!(debug.contains("secret_id: Some(\"*********\")"));
            assert!(debug.contains("role_id: Some(\"role-id\")"));
            assert!(!debug.contains("topsecret"));
            Ok(())
        });
    }

    #[test]
    fn test_kv2_config_parses_numeric_password_and_secret_id() {
        with_jail(|jail| {
            jail.clear_env();
            jail.set_env("LAKEKEEPER_TEST__KV2__URL", "http://localhost:8200");
            jail.set_env("LAKEKEEPER_TEST__KV2__USER", "test-user");
            jail.set_env("LAKEKEEPER_TEST__KV2__PASSWORD", "12345");
            jail.set_env("LAKEKEEPER_TEST__KV2__SECRET_MOUNT", "secret");

            let config = get_config().kv2.unwrap();
            assert_eq!(config.password, Some("12345".to_string()));
            assert_eq!(
                config.credentials(),
                Ok(KV2Credentials::Userpass {
                    user: "test-user".into(),
                    password: "12345".into(),
                })
            );
            Ok(())
        });

        with_jail(|jail| {
            jail.clear_env();
            jail.set_env("LAKEKEEPER_TEST__KV2__URL", "http://localhost:8200");
            jail.set_env("LAKEKEEPER_TEST__KV2__SECRET_MOUNT", "secret");
            jail.set_env("LAKEKEEPER_TEST__KV2__AUTH_METHOD", "approle");
            jail.set_env("LAKEKEEPER_TEST__KV2__ROLE_ID", "role-id");
            jail.set_env("LAKEKEEPER_TEST__KV2__SECRET_ID", "12345");

            let config = get_config().kv2.unwrap();
            assert_eq!(config.secret_id, Some("12345".to_string()));
            assert_eq!(
                config.credentials(),
                Ok(KV2Credentials::AppRole {
                    role_id: "role-id".into(),
                    secret_id: "12345".into(),
                })
            );
            Ok(())
        });
    }

    #[test]
    fn test_kv2_config_preserves_numeric_text_of_password_and_secret_id() {
        with_jail(|jail| {
            jail.clear_env();
            jail.set_env("LAKEKEEPER_TEST__KV2__URL", "http://localhost:8200");
            jail.set_env("LAKEKEEPER_TEST__KV2__USER", "test-user");
            jail.set_env("LAKEKEEPER_TEST__KV2__PASSWORD", "00123");
            jail.set_env("LAKEKEEPER_TEST__KV2__SECRET_MOUNT", "secret");

            let config = get_config().kv2.unwrap();
            assert_eq!(config.password, Some("00123".to_string()));
            assert_eq!(
                config.credentials(),
                Ok(KV2Credentials::Userpass {
                    user: "test-user".into(),
                    password: "00123".into(),
                })
            );
            Ok(())
        });

        with_jail(|jail| {
            jail.clear_env();
            jail.set_env("LAKEKEEPER_TEST__KV2__URL", "http://localhost:8200");
            jail.set_env("LAKEKEEPER_TEST__KV2__SECRET_MOUNT", "secret");
            jail.set_env("LAKEKEEPER_TEST__KV2__AUTH_METHOD", "approle");
            jail.set_env("LAKEKEEPER_TEST__KV2__ROLE_ID", "role-id");
            jail.set_env("LAKEKEEPER_TEST__KV2__SECRET_ID", "1.50");

            let config = get_config().kv2.unwrap();
            assert_eq!(config.secret_id, Some("1.50".to_string()));
            assert_eq!(
                config.credentials(),
                Ok(KV2Credentials::AppRole {
                    role_id: "role-id".into(),
                    secret_id: "1.50".into(),
                })
            );
            Ok(())
        });
    }

    #[test]
    fn test_kv2_config_decodes_quoted_password() {
        with_jail(|jail| {
            jail.clear_env();
            jail.set_env("LAKEKEEPER_TEST__KV2__URL", "http://localhost:8200");
            jail.set_env("LAKEKEEPER_TEST__KV2__USER", "test-user");
            jail.set_env("LAKEKEEPER_TEST__KV2__PASSWORD", "\"test-password\"");
            jail.set_env("LAKEKEEPER_TEST__KV2__SECRET_MOUNT", "secret");

            let config = get_config().kv2.unwrap();
            assert_eq!(config.password, Some("test-password".to_string()));
            assert_eq!(
                config.credentials(),
                Ok(KV2Credentials::Userpass {
                    user: "test-user".into(),
                    password: "test-password".into(),
                })
            );
            Ok(())
        });
    }

    #[test]
    fn test_kv2_config_decodes_quoted_numeric_secret_id() {
        with_jail(|jail| {
            jail.clear_env();
            jail.set_env("LAKEKEEPER_TEST__KV2__URL", "http://localhost:8200");
            jail.set_env("LAKEKEEPER_TEST__KV2__SECRET_MOUNT", "secret");
            jail.set_env("LAKEKEEPER_TEST__KV2__AUTH_METHOD", "approle");
            jail.set_env("LAKEKEEPER_TEST__KV2__ROLE_ID", "role-id");
            jail.set_env("LAKEKEEPER_TEST__KV2__SECRET_ID", "\"00123\"");

            let config = get_config().kv2.unwrap();
            assert_eq!(config.secret_id, Some("00123".to_string()));
            assert_eq!(
                config.credentials(),
                Ok(KV2Credentials::AppRole {
                    role_id: "role-id".into(),
                    secret_id: "00123".into(),
                })
            );
            Ok(())
        });
    }

    #[test]
    fn test_kv2_config_decodes_escaped_quote_in_password() {
        with_jail(|jail| {
            jail.clear_env();
            jail.set_env("LAKEKEEPER_TEST__KV2__URL", "http://localhost:8200");
            jail.set_env("LAKEKEEPER_TEST__KV2__USER", "test-user");
            jail.set_env("LAKEKEEPER_TEST__KV2__PASSWORD", "\"pa\\\"ss\"");
            jail.set_env("LAKEKEEPER_TEST__KV2__SECRET_MOUNT", "secret");

            let config = get_config().kv2.unwrap();
            assert_eq!(config.password, Some("pa\"ss".to_string()));
            assert_eq!(
                config.credentials(),
                Ok(KV2Credentials::Userpass {
                    user: "test-user".into(),
                    password: "pa\"ss".into(),
                })
            );
            Ok(())
        });
    }

    #[test]
    fn test_kv2_config_trims_unquoted_password_whitespace() {
        with_jail(|jail| {
            jail.clear_env();
            jail.set_env("LAKEKEEPER_TEST__KV2__URL", "http://localhost:8200");
            jail.set_env("LAKEKEEPER_TEST__KV2__USER", "test-user");
            jail.set_env("LAKEKEEPER_TEST__KV2__PASSWORD", "  secret  ");
            jail.set_env("LAKEKEEPER_TEST__KV2__SECRET_MOUNT", "secret");

            let config = get_config().kv2.unwrap();
            assert_eq!(config.password, Some("secret".to_string()));
            assert_eq!(
                config.credentials(),
                Ok(KV2Credentials::Userpass {
                    user: "test-user".into(),
                    password: "secret".into(),
                })
            );
            Ok(())
        });

        with_jail(|jail| {
            jail.clear_env();
            jail.set_env("LAKEKEEPER_TEST__KV2__URL", "http://localhost:8200");
            jail.set_env("LAKEKEEPER_TEST__KV2__SECRET_MOUNT", "secret");
            jail.set_env("LAKEKEEPER_TEST__KV2__AUTH_METHOD", "approle");
            jail.set_env("LAKEKEEPER_TEST__KV2__ROLE_ID", "role-id");
            jail.set_env("LAKEKEEPER_TEST__KV2__SECRET_ID", "  secret-id  ");

            let config = get_config().kv2.unwrap();
            assert_eq!(config.secret_id, Some("secret-id".to_string()));
            assert_eq!(
                config.credentials(),
                Ok(KV2Credentials::AppRole {
                    role_id: "role-id".into(),
                    secret_id: "secret-id".into(),
                })
            );
            Ok(())
        });
    }

    #[test]
    fn test_kv2_config_preserves_interior_whitespace_of_quoted_password() {
        with_jail(|jail| {
            jail.clear_env();
            jail.set_env("LAKEKEEPER_TEST__KV2__URL", "http://localhost:8200");
            jail.set_env("LAKEKEEPER_TEST__KV2__USER", "test-user");
            jail.set_env("LAKEKEEPER_TEST__KV2__PASSWORD", "\" padded \"");
            jail.set_env("LAKEKEEPER_TEST__KV2__SECRET_MOUNT", "secret");

            let config = get_config().kv2.unwrap();
            assert_eq!(config.password, Some(" padded ".to_string()));
            assert_eq!(
                config.credentials(),
                Ok(KV2Credentials::Userpass {
                    user: "test-user".into(),
                    password: " padded ".into(),
                })
            );
            Ok(())
        });
    }

    #[test]
    fn test_kv2_config_decodes_single_char_literal_and_keeps_multi_char_literal() {
        with_jail(|jail| {
            jail.clear_env();
            jail.set_env("LAKEKEEPER_TEST__KV2__URL", "http://localhost:8200");
            jail.set_env("LAKEKEEPER_TEST__KV2__USER", "test-user");
            jail.set_env("LAKEKEEPER_TEST__KV2__PASSWORD", "'x'");
            jail.set_env("LAKEKEEPER_TEST__KV2__SECRET_MOUNT", "secret");

            let config = get_config().kv2.unwrap();
            assert_eq!(config.password, Some("x".to_string()));
            assert_eq!(
                config.credentials(),
                Ok(KV2Credentials::Userpass {
                    user: "test-user".into(),
                    password: "x".into(),
                })
            );
            Ok(())
        });

        with_jail(|jail| {
            jail.clear_env();
            jail.set_env("LAKEKEEPER_TEST__KV2__URL", "http://localhost:8200");
            jail.set_env("LAKEKEEPER_TEST__KV2__USER", "test-user");
            jail.set_env("LAKEKEEPER_TEST__KV2__PASSWORD", "'abc'");
            jail.set_env("LAKEKEEPER_TEST__KV2__SECRET_MOUNT", "secret");

            let config = get_config().kv2.unwrap();
            assert_eq!(config.password, Some("'abc'".to_string()));
            assert_eq!(
                config.credentials(),
                Ok(KV2Credentials::Userpass {
                    user: "test-user".into(),
                    password: "'abc'".into(),
                })
            );
            Ok(())
        });
    }

    #[test]
    fn test_kv2_config_keeps_raw_unterminated_quoted_password() {
        with_jail(|jail| {
            jail.clear_env();
            jail.set_env("LAKEKEEPER_TEST__KV2__URL", "http://localhost:8200");
            jail.set_env("LAKEKEEPER_TEST__KV2__USER", "test-user");
            jail.set_env("LAKEKEEPER_TEST__KV2__PASSWORD", "  \"unterminated  ");
            jail.set_env("LAKEKEEPER_TEST__KV2__SECRET_MOUNT", "secret");

            let config = get_config().kv2.unwrap();
            assert_eq!(config.password, Some("  \"unterminated  ".to_string()));
            Ok(())
        });
    }

    #[test]
    fn test_kv2_config_preserves_whitespace_on_figment_parse_fallback() {
        with_jail(|jail| {
            jail.clear_env();
            jail.set_env("LAKEKEEPER_TEST__KV2__URL", "http://localhost:8200");
            jail.set_env("LAKEKEEPER_TEST__KV2__USER", "test-user");
            jail.set_env("LAKEKEEPER_TEST__KV2__PASSWORD", "  [unterminated  ");
            jail.set_env("LAKEKEEPER_TEST__KV2__SECRET_MOUNT", "secret");

            let config = get_config().kv2.unwrap();
            assert_eq!(config.password, Some("  [unterminated  ".to_string()));
            Ok(())
        });

        with_jail(|jail| {
            jail.clear_env();
            jail.set_env("LAKEKEEPER_TEST__KV2__URL", "http://localhost:8200");
            jail.set_env("LAKEKEEPER_TEST__KV2__SECRET_MOUNT", "secret");
            jail.set_env("LAKEKEEPER_TEST__KV2__AUTH_METHOD", "approle");
            jail.set_env("LAKEKEEPER_TEST__KV2__ROLE_ID", "role-id");
            jail.set_env("LAKEKEEPER_TEST__KV2__SECRET_ID", "  [unterminated  ");

            let config = get_config().kv2.unwrap();
            assert_eq!(config.secret_id, Some("  [unterminated  ".to_string()));
            Ok(())
        });
    }

    #[test]
    fn test_kv2_config_preserves_boolean_and_negative_zero_text() {
        with_jail(|jail| {
            jail.clear_env();
            jail.set_env("LAKEKEEPER_TEST__KV2__URL", "http://localhost:8200");
            jail.set_env("LAKEKEEPER_TEST__KV2__USER", "test-user");
            jail.set_env("LAKEKEEPER_TEST__KV2__PASSWORD", "true");
            jail.set_env("LAKEKEEPER_TEST__KV2__SECRET_MOUNT", "secret");

            let config = get_config().kv2.unwrap();
            assert_eq!(config.password, Some("true".to_string()));
            Ok(())
        });

        with_jail(|jail| {
            jail.clear_env();
            jail.set_env("LAKEKEEPER_TEST__KV2__URL", "http://localhost:8200");
            jail.set_env("LAKEKEEPER_TEST__KV2__SECRET_MOUNT", "secret");
            jail.set_env("LAKEKEEPER_TEST__KV2__AUTH_METHOD", "approle");
            jail.set_env("LAKEKEEPER_TEST__KV2__ROLE_ID", "role-id");
            jail.set_env("LAKEKEEPER_TEST__KV2__SECRET_ID", "-0");

            let config = get_config().kv2.unwrap();
            assert_eq!(config.secret_id, Some("-0".to_string()));
            Ok(())
        });
    }

    #[test]
    fn test_kv2_config_container_secret_error_hides_contents() {
        with_jail(|jail| {
            jail.clear_env();
            jail.set_env(
                "LAKEKEEPER_TEST__KV2",
                "{url=\"http://localhost:8200\", secret_mount=\"secret\", \
                 auth_method=\"approle\", role_id=\"role-id\", secret_id=[\"topsecret\"]}",
            );
            let panic = std::panic::catch_unwind(get_config).unwrap_err();
            let message = panic.downcast_ref::<String>().unwrap();
            assert!(!message.contains("topsecret"));
            assert_eq!(
                message,
                "Failed to extract KV2 config: invalid type: found sequence, expected a string \
                 or scalar value for key \"KV2.SECRET_ID\" in `LAKEKEEPER_TEST__` environment \
                 variable(s)"
            );
            Ok(())
        });

        with_jail(|jail| {
            jail.clear_env();
            jail.set_env(
                "LAKEKEEPER_TEST__KV2",
                "{url=\"http://localhost:8200\", secret_mount=\"secret\", \
                 user=\"test-user\", password=[\"topsecret\"]}",
            );
            let panic = std::panic::catch_unwind(get_config).unwrap_err();
            let message = panic.downcast_ref::<String>().unwrap();
            assert!(!message.contains("topsecret"));
            assert_eq!(
                message,
                "Failed to extract KV2 config: invalid type: found sequence, expected a string \
                 or scalar value for key \"KV2.PASSWORD\" in `LAKEKEEPER_TEST__` environment \
                 variable(s)"
            );
            Ok(())
        });
    }

    #[test]
    fn test_kv2_config_round_trips_with_null_optional_credentials() {
        let userpass = KV2Config {
            url: Url::parse("http://localhost:8200").unwrap(),
            auth_method: KV2AuthMethod::Userpass,
            auth_mount: Some("custom-userpass".to_string()),
            user: Some("test-user".to_string()),
            password: Some("00123".to_string()),
            role_id: None,
            secret_id: None,
            secret_mount: "secret".to_string(),
        };
        let serialized = serde_json::to_string(&userpass).unwrap();
        assert!(serialized.contains("\"secret_id\":null"));
        assert_eq!(
            serde_json::from_str::<KV2Config>(&serialized).unwrap(),
            userpass
        );

        let approle = KV2Config {
            url: Url::parse("http://localhost:8200").unwrap(),
            auth_method: KV2AuthMethod::AppRole,
            auth_mount: None,
            user: None,
            password: None,
            role_id: Some("role-id".to_string()),
            secret_id: Some("1.50".to_string()),
            secret_mount: "secret".to_string(),
        };
        let serialized = serde_json::to_string(&approle).unwrap();
        assert!(serialized.contains("\"password\":null"));
        assert_eq!(
            serde_json::from_str::<KV2Config>(&serialized).unwrap(),
            approle
        );
    }

    #[test]
    fn test_kv2_config_malformed_compound_error_hides_contents() {
        with_jail(|jail| {
            jail.clear_env();
            let compound = "{url=\"http://localhost:8200\", password=\"topsecret\"";
            jail.set_env("LAKEKEEPER_TEST__KV2", compound);
            let panic = std::panic::catch_unwind(get_config).unwrap_err();
            let message = panic.downcast_ref::<String>().unwrap();
            assert!(!message.contains("topsecret"));
            assert_eq!(
                message,
                "Failed to extract KV2 config: invalid type: found string (contents hidden), \
                 expected struct KV2ConfigRaw for key \"KV2\" in `LAKEKEEPER_TEST__` \
                 environment variable(s)"
            );
            Ok(())
        });
    }
}
