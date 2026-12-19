//! Contains Configuration of the service Module
#![allow(clippy::ref_option)]

use core::result::Result::Ok;
use std::{
    collections::{HashMap, HashSet},
    convert::Infallible,
    fmt,
    net::{IpAddr, Ipv4Addr},
    ops::{Deref, DerefMut},
    path::PathBuf,
    str::FromStr,
    sync::{Arc, LazyLock},
    time::Duration,
};

use anyhow::{Context, anyhow};
use figment::value::Uncased;
use http::HeaderValue;
use itertools::Itertools;
use serde::{Deserialize, Deserializer, Serialize};
use url::Url;

use crate::{
    WarehouseId,
    service::{
        ArcProjectId, ProjectId, RoleProviderId, UserId,
        authn::{
            ClaimRuleConfig, K8S_IDP_ID, OIDC_IDP_ID, OidcProviderConfig,
            oidc_provider_configs_from_config,
        },
    },
};

const DEFAULT_RESERVED_NAMESPACES: [&str; 3] = ["system", "examples", "information_schema"];

pub static CONFIG: LazyLock<DynAppConfig> = LazyLock::new(get_config);
pub static DEFAULT_PROJECT_ID: LazyLock<Option<ArcProjectId>> =
    LazyLock::new(|| resolve_default_project_id(&CONFIG));

/// Resolve the effective default project id: the configured `default_project_id` when set,
/// otherwise the NIL uuid — both gated on `enable_default_project`. `None` disables the default.
fn resolve_default_project_id(config: &DynAppConfig) -> Option<ArcProjectId> {
    config.enable_default_project.then(|| {
        config
            .default_project_id
            .clone()
            .map_or_else(|| Arc::new(uuid::Uuid::nil().into()), Arc::new)
    })
}

/// Load and validate configuration from the environment.
///
/// `pub(crate)` so tests can drive the whole seam from environment variables through to
/// enforcement — a rule that never reaches a field is invisible to config-level tests.
pub(crate) fn get_config() -> DynAppConfig {
    let defaults = figment::providers::Serialized::defaults(DynAppConfig::default());

    #[cfg(not(test))]
    let prefixes = &["ICEBERG_REST__", "LAKEKEEPER__"];
    #[cfg(test)]
    let prefixes = &["LAKEKEEPER_TEST__"];

    let config_keys_map = &[("METRICS_PORT", "METRICS__PORT")];

    let mut config = figment::Figment::from(defaults);
    for prefix in prefixes {
        let env = figment::providers::Env::prefixed(prefix)
            .map(|env_key| {
                config_keys_map
                    .iter()
                    .find_map(|(k, v)| {
                        if *k == env_key {
                            Some(Uncased::from_borrowed(v))
                        } else {
                            None
                        }
                    })
                    .unwrap_or(env_key.into())
            })
            .split("__");
        config = config.merge(env);
    }

    // `Display` renders figment's "for key ... in LAKEKEEPER__ environment variable(s)"
    // pointer; `Debug` (what `expect` prints) loses it.
    let mut config = config
        .extract::<DynAppConfig>()
        .unwrap_or_else(|e| panic!("Invalid configuration: {e}"));

    validate_openid_provider_ids(&config);
    validate_required_claims(&config);
    validate_display_name_templates(&config);
    validate_task_drain(&config);
    validate_single_project(&config);

    if !config.openid_providers.is_empty() && config.openid_provider_uri.is_none() {
        tracing::warn!(
            "LAKEKEEPER__OPENID_PROVIDERS is set but LAKEKEEPER__OPENID_PROVIDER_URI is not. \
             API authentication will work, but the UI login button is disabled — the UI \
             redirects only to the primary provider. Set LAKEKEEPER__OPENID_PROVIDER_URI to \
             enable UI login."
        );
    }

    // Ensure base_uri has a trailing slash
    if let Some(base_uri) = config.base_uri.as_mut() {
        let base_uri_path = base_uri.path().to_string();
        base_uri.set_path(&format!("{}/", base_uri_path.trim_end_matches('/')));
    }

    config
        .reserved_namespaces
        .extend(DEFAULT_RESERVED_NAMESPACES.into_iter().map(str::to_string));

    for (name, engine) in &config.trusted_engines {
        assert!(
            !engine.owner_property().trim().is_empty(),
            "Invalid trusted engine '{name}': owner_property must not be empty"
        );
        for idp_id in engine.identities().keys() {
            assert!(
                !idp_id.trim().is_empty(),
                "Invalid trusted engine '{name}': identity IdP ID must not be empty"
            );
        }
    }
    warn_about_trino_owner_properties(&config.trusted_engines);
    config.protected_properties = protected_properties(&config.trusted_engines);

    // Fail early if the base_uri is not a valid URL
    if let Some(uri) = &config.base_uri {
        uri.join("catalog").expect("Valid URL");
        uri.join("management").expect("Valid URL");
    }

    validate_cache_ttls(&mut config);
    validate_cache_invalidation(&mut config.cache.invalidation);
    validate_authentication_cache(&mut config.cache.authentication);
    warn_deprecated_cache_options(&config);
    if let Err(e) = config
        .scim
        .resolve_runtime(resolve_default_project_id(&config))
    {
        panic!("{e:#}");
    }

    config
}

/// The poll interval is kept between 100 ms and 60 s, the grace period at most 60 s.
fn validate_cache_invalidation(config: &mut CacheInvalidation) {
    let interval = config.poll_interval;
    config.poll_interval = interval.clamp(Duration::from_millis(100), Duration::from_secs(60));
    if config.poll_interval != interval {
        tracing::warn!(
            "LAKEKEEPER__CACHE__INVALIDATION__POLL_INTERVAL ({interval:?}) is outside 100 ms to \
             60 s; using {:?}",
            config.poll_interval
        );
    }
    let grace = config.reevict_grace;
    config.reevict_grace = grace.min(Duration::from_secs(60));
    if config.reevict_grace != grace {
        tracing::warn!(
            "LAKEKEEPER__CACHE__INVALIDATION__REEVICT_GRACE ({grace:?}) is above 60 s; using 60 s"
        );
    }
}

/// The time to live is kept at most 300 s.
fn validate_authentication_cache(config: &mut AuthenticationCache) {
    let time_to_live = config.time_to_live_secs;
    config.time_to_live_secs = time_to_live.min(AuthenticationCache::MAX_TIME_TO_LIVE_SECS);
    if config.time_to_live_secs != time_to_live {
        tracing::warn!(
            "LAKEKEEPER__CACHE__AUTHENTICATION__TIME_TO_LIVE_SECS ({time_to_live}) is above {}; \
             using {}",
            AuthenticationCache::MAX_TIME_TO_LIVE_SECS,
            AuthenticationCache::MAX_TIME_TO_LIVE_SECS,
        );
    }
}

fn warn_deprecated_cache_options(config: &DynAppConfig) {
    if config.cache.role_members.is_set() {
        tracing::warn!(
            "LAKEKEEPER__CACHE__ROLE_MEMBERS__* (or ICEBERG_REST__CACHE__ROLE_MEMBERS__*) is \
             deprecated and has no effect: role member lists are read from the database. \
             Remove these settings."
        );
    }
}

/// Caches whose entries name roles must not outlive the role cache: a deleted role would
/// stay visible through them after the role cache evicted it.
///
/// Only meaningful while both caches are active; with either disabled the TTL relationship
/// has no effect at runtime.
fn validate_cache_ttls(config: &mut DynAppConfig) {
    // Rejected rather than lowered: both settings predate this check, so a deployment
    // reaching it wrote them itself.
    if config.cache.user_assignments.enabled && config.cache.role.enabled {
        assert!(
            config.cache.user_assignments.time_to_live_secs <= config.cache.role.time_to_live_secs,
            "Invalid cache configuration: user_assignments.time_to_live_secs ({}) must not exceed role.time_to_live_secs ({})",
            config.cache.user_assignments.time_to_live_secs,
            config.cache.role.time_to_live_secs,
        );
    }

    // Same reasoning for role ancestors: entries name roles, so outliving the role cache
    // would keep a deleted role visible through them.
    //
    // Lowered to the role TTL rather than rejected. This cache is newer than the role cache,
    // so a deployment that lowered `role` (and `user_assignments` with it, which the check
    // above already required) has no ancestors setting of its own, and refusing to start
    // would fail on a value the operator never wrote.
    if config.cache.role_ancestors.enabled
        && config.cache.role.enabled
        && config.cache.role_ancestors.time_to_live_secs > config.cache.role.time_to_live_secs
    {
        tracing::warn!(
            "cache.role_ancestors.time_to_live_secs ({}) exceeds cache.role.time_to_live_secs \
             ({}); using the role TTL for both, so an evicted role cannot stay visible \
             through its ancestors",
            config.cache.role_ancestors.time_to_live_secs,
            config.cache.role.time_to_live_secs,
        );
        config.cache.role_ancestors.time_to_live_secs = config.cache.role.time_to_live_secs;
    }
}

fn validate_openid_provider_ids(config: &DynAppConfig) {
    // Grammar `[a-z0-9-]+` (same shape as `RoleProviderId`). Lowercase-only
    // means env-var (which figment lowercases) and YAML/TOML keys agree on
    // one canonical form, so case-collisions, control characters, the
    // `~` separator, and case-insensitive reserved-name aliases are all
    // forbidden by the grammar — no separate checks needed.
    for idp_id in config.openid_providers.keys() {
        assert!(
            !idp_id.is_empty(),
            "Invalid OIDC provider: IdP ID must not be empty"
        );
        assert!(
            idp_id
                .chars()
                .all(|c| c.is_ascii_lowercase() || c.is_ascii_digit() || c == '-'),
            "Invalid OIDC provider '{idp_id}': IdP ID must match `[a-z0-9-]+`"
        );
        // Reserved names — direct equality is sufficient because the grammar
        // already excludes any case variant.
        assert!(
            idp_id != K8S_IDP_ID,
            "Invalid OIDC provider '{idp_id}': IdP ID '{K8S_IDP_ID}' is reserved"
        );
        assert!(
            idp_id != OIDC_IDP_ID,
            "Invalid OIDC provider '{idp_id}': IdP ID '{OIDC_IDP_ID}' is reserved"
        );
    }
}

/// Idle exit and max lifetime stop the process, so they would stop the HTTP API with the
/// workers.
fn validate_task_drain(config: &DynAppConfig) {
    for (name, value) in [
        (
            "LAKEKEEPER__TASK_IDLE_EXIT_AFTER",
            config.task_idle_exit_after,
        ),
        ("LAKEKEEPER__TASK_MAX_LIFETIME", config.task_max_lifetime),
    ] {
        let Some(value) = value else { continue };
        assert!(
            !config.serve_http_api,
            "{name} is set, but this process serves the HTTP API, which would stop with the \
             workers. Set it only on headless workers (LAKEKEEPER__SERVE_HTTP_API=false)."
        );
        assert!(
            !value.is_zero(),
            "{name} must be greater than 0. Leave it unset to turn it off."
        );
    }
}

/// A single-project server serves its default project, so it needs one.
fn validate_single_project(config: &DynAppConfig) {
    assert!(
        !config.single_project || config.enable_default_project,
        "LAKEKEEPER__SINGLE_PROJECT is true, but LAKEKEEPER__ENABLE_DEFAULT_PROJECT is false. \
         A single-project server serves its default project, so it needs one."
    );
}

fn validate_required_claims(config: &DynAppConfig) {
    assert!(
        config.openid_required_claims.is_empty() || config.openid_provider_uri.is_some(),
        "`openid_required_claims` is set but `openid_provider_uri` is not; the rules would \
         never apply. Configure the provider, or move the rules under \
         `openid_providers.<idp_id>.required_claims`."
    );
    assert!(
        config.openid_scope.is_none() || config.openid_provider_uri.is_some(),
        "`openid_scope` is set but `openid_provider_uri` is not; the scope would never be \
         enforced. Configure the provider, or move the scope under \
         `openid_providers.<idp_id>.scope`."
    );
    let scopes = std::iter::once((OIDC_IDP_ID, &config.openid_scope)).chain(
        config
            .openid_providers
            .iter()
            .map(|(id, p)| (id.as_str(), &p.scope)),
    );
    for (idp_id, scope) in scopes {
        if let Some(scope) = scope {
            assert!(
                !scope.is_empty() && !scope.contains(char::is_whitespace),
                "Invalid `scope` for OIDC provider '{idp_id}': a single non-empty scope \
                 without whitespace is required; no token could ever satisfy '{scope}'. An \
                 empty value does not mean `no scope` — unset the variable entirely."
            );
        }
    }
    // The Kubernetes authenticator is configured with no issuers, so without an audience it
    // accepts every JWT. It sits last in the chain, which means it takes exactly the tokens a
    // guarded OIDC provider declined on audience — and admits them with no rules at all.
    let any_guarded = !config.openid_required_claims.is_empty()
        || config.openid_scope.is_some()
        || config
            .openid_providers
            .values()
            .any(OidcProviderConfig::is_guarded);
    assert!(
        !(any_guarded
            && config.enable_kubernetes_authentication
            && config
                .kubernetes_authentication_audience
                .as_ref()
                .is_none_or(Vec::is_empty)),
        "An OIDC provider enforces a scope or required claims while Kubernetes \
         authentication is enabled without `KUBERNETES_AUTHENTICATION_AUDIENCE`. The \
         Kubernetes authenticator then accepts any token the OIDC providers decline, \
         admitting them without those rules. Set the audience, or disable Kubernetes \
         authentication."
    );
    for (idp_id, provider) in &config.openid_providers {
        let guarded = provider.is_guarded();
        assert!(
            !guarded || provider.require_connected_on_startup,
            "OIDC provider '{idp_id}' enforces a scope or required claims but sets \
             `require_connected_on_startup=false`. A provider skipped at boot enforces \
             nothing, and another provider publishing the same issuer would admit its \
             tokens unchecked. Set `require_connected_on_startup=true`."
        );
    }
    let providers = std::iter::once((OIDC_IDP_ID, &config.openid_required_claims)).chain(
        config
            .openid_providers
            .iter()
            .map(|(id, p)| (id.as_str(), &p.required_claims)),
    );
    for (idp_id, rules) in providers {
        for (name, rule) in rules {
            assert!(
                is_valid_claim_rule_name(name),
                "Invalid required claim rule '{name}' for OIDC provider '{idp_id}': rule name \
                 must match `[a-z0-9-]+`; write `tenant-filter`, not `tenant_filter`"
            );
            if let Err(e) = rule.to_rule() {
                panic!("Invalid required claim rule '{name}' for OIDC provider '{idp_id}': {e}");
            }
        }
    }
}

/// Refuses a display-name template that can never render, so no provider names users with it.
fn validate_display_name_templates(config: &DynAppConfig) {
    for (idp_id, provider) in oidc_provider_configs_from_config(config) {
        if let Err(e) = provider.to_display_name_template() {
            panic!("Invalid `display_name_template` for OIDC provider '{idp_id}': {e}");
        }
    }
}

/// Whether `name` is a valid name for a claim rule: `[a-z0-9-]+`.
fn is_valid_claim_rule_name(name: &str) -> bool {
    !name.is_empty()
        && name
            .chars()
            .all(|c| c.is_ascii_lowercase() || c.is_ascii_digit() || c == '-')
}

/// The view property in which Trino stores the user a `SECURITY DEFINER` view runs as. Trino
/// reads and writes exactly this key.
pub(crate) const TRINO_OWNER_PROPERTY: &str = "trino.run-as-owner";

/// View properties that engines read to run a view as the user they name.
///
/// Trino runs a view as the user in `trino.run-as-owner`, so whoever writes that property chooses
/// whose permissions the view's query uses. These keys are protected with or without configured
/// trusted engines: only a trusted engine whose owner property is the exact key may write them.
pub(crate) const ENGINE_OWNER_PROPERTIES: &[&str] = &[TRINO_OWNER_PROPERTY];

/// Trino reads the owner of a view only from [`TRINO_OWNER_PROPERTY`]. A Trino engine configured
/// with another owner property cannot write that key, so its `SECURITY DEFINER` views fail.
fn warn_about_trino_owner_properties(trusted_engines: &HashMap<String, TrustedEngine>) {
    for (name, owner_property) in trino_engines_with_other_owner_property(trusted_engines) {
        tracing::warn!(
            "Trusted engine '{name}' has type 'trino' and owner property '{owner_property}'. \
             Trino stores the owner of a view in '{TRINO_OWNER_PROPERTY}', and only a trusted \
             engine with exactly this owner property may write it. Set \
             LAKEKEEPER__TRUSTED_ENGINES__{}__OWNER_PROPERTY={TRINO_OWNER_PROPERTY}, or Trino \
             cannot create SECURITY DEFINER views.",
            name.to_uppercase()
        );
    }
}

/// `(name, owner property)` of each Trino engine whose owner property is not
/// [`TRINO_OWNER_PROPERTY`], sorted by name.
fn trino_engines_with_other_owner_property(
    trusted_engines: &HashMap<String, TrustedEngine>,
) -> Vec<(&str, &str)> {
    trusted_engines
        .iter()
        .filter_map(|(name, engine)| match engine {
            TrustedEngine::Trino(trino) => (trino.owner_property != TRINO_OWNER_PROPERTY)
                .then_some((name.as_str(), trino.owner_property.as_str())),
        })
        .sorted_unstable()
        .collect()
}

/// The view properties only a trusted engine may write: [`ENGINE_OWNER_PROPERTIES`] and the owner
/// properties of the given trusted engines.
pub(crate) fn protected_properties(
    trusted_engines: &HashMap<String, TrustedEngine>,
) -> HashSet<String> {
    ENGINE_OWNER_PROPERTIES
        .iter()
        .map(ToString::to_string)
        .chain(
            trusted_engines
                .values()
                .map(|e| e.owner_property().to_string()),
        )
        .collect()
}

/// Who may act as an engine, for tokens from one `IdP`.
///
/// The map key (not part of this struct) is the `IdP` ID. A token from that `IdP` matches only
/// if it meets every configured condition: one of `audiences` is among its audiences, its
/// subject is one of `subjects`, and it satisfies every rule in `claims`. Built only from a
/// validated [`EngineIdentityConfig`], so every configured claim rule is compiled.
#[derive(Clone, Debug, Serialize, Deserialize, PartialEq)]
#[serde(try_from = "EngineIdentityConfig", into = "EngineIdentityConfig")]
pub struct EngineIdentity {
    config: EngineIdentityConfig,
    claim_rules: Vec<limes::ClaimRule>,
}

/// An engine identity as written in configuration; see [`EngineIdentity`].
///
/// Unknown fields are refused: a misspelt condition would otherwise be dropped and the identity
/// would match more tokens than configured.
#[derive(Clone, Debug, Default, Serialize, Deserialize, PartialEq)]
#[serde(deny_unknown_fields)]
pub struct EngineIdentityConfig {
    /// The token must carry one of these audiences.
    #[serde(default)]
    pub audiences: Vec<String>,
    /// The token's subject must be one of these.
    #[serde(default)]
    pub subjects: Vec<String>,
    /// Rules keyed by rule name (`[a-z0-9-]+`), in the grammar of a provider's required claims.
    /// The token must satisfy all of them.
    #[serde(default)]
    pub claims: HashMap<String, ClaimRuleConfig>,
}

impl TryFrom<EngineIdentityConfig> for EngineIdentity {
    type Error = anyhow::Error;

    fn try_from(config: EngineIdentityConfig) -> anyhow::Result<Self> {
        anyhow::ensure!(
            !config.audiences.is_empty()
                || !config.subjects.is_empty()
                || !config.claims.is_empty(),
            "an engine identity needs at least one audience, subject or claim rule"
        );
        anyhow::ensure!(
            config.audiences.iter().all(|a| !a.trim().is_empty()),
            "engine identity audiences must not contain empty strings"
        );
        anyhow::ensure!(
            config.subjects.iter().all(|s| !s.trim().is_empty()),
            "engine identity subjects must not contain empty strings"
        );
        let mut names: Vec<&String> = config.claims.keys().collect();
        names.sort();
        let claim_rules = names
            .into_iter()
            .map(|name| {
                anyhow::ensure!(
                    is_valid_claim_rule_name(name),
                    "invalid engine claim rule `{name}`: rule name must match `[a-z0-9-]+`"
                );
                config.claims[name]
                    .to_rule()
                    .map_err(|e| anyhow::anyhow!("invalid engine claim rule `{name}`: {e}"))
            })
            .collect::<anyhow::Result<_>>()?;
        Ok(Self {
            config,
            claim_rules,
        })
    }
}

impl From<EngineIdentity> for EngineIdentityConfig {
    fn from(identity: EngineIdentity) -> Self {
        identity.config
    }
}

impl EngineIdentity {
    /// Audiences of which the token must carry one; empty if not configured.
    #[must_use]
    pub fn audiences(&self) -> &[String] {
        &self.config.audiences
    }

    /// Subjects of which the token's subject must be one; empty if not configured.
    #[must_use]
    pub fn subjects(&self) -> &[String] {
        &self.config.subjects
    }

    /// Claim rules keyed by rule name, as configured. The token must satisfy all of them.
    #[must_use]
    pub fn claims(&self) -> &HashMap<String, ClaimRuleConfig> {
        &self.config.claims
    }

    /// Whether a token from this identity's `IdP` meets every configured condition.
    #[must_use]
    pub fn matches(&self, authentication: &limes::Authentication) -> bool {
        let audiences = &self.config.audiences;
        let subjects = &self.config.subjects;
        let audience_match = audiences.is_empty()
            || audiences
                .iter()
                .any(|a| authentication.audiences().contains(a));
        let subject = authentication.subject().subject_in_idp();
        let subject_match = subjects.is_empty() || subjects.iter().any(|s| s == subject);
        audience_match
            && subject_match
            && self
                .claim_rules
                .iter()
                .all(|rule| authentication.satisfies(rule))
    }
}

#[derive(Clone, Debug, Serialize, Deserialize, PartialEq)]
pub struct TrinoEngineConfig {
    pub owner_property: String,
    /// Map from `IdP` ID to identity configuration.
    #[serde(default)]
    pub identities: HashMap<String, EngineIdentity>,
}

impl TrinoEngineConfig {
    #[must_use]
    pub fn determine_security_model(&self, properties: &HashMap<String, String>) -> SecurityModel {
        if let Some(owner) = properties.get(&self.owner_property) {
            SecurityModel::Definer(owner.clone())
        } else {
            SecurityModel::Invoker
        }
    }
}

#[derive(Clone, Debug, Serialize, Deserialize, PartialEq)]
#[serde(tag = "type", rename_all = "lowercase")]
pub enum TrustedEngine {
    Trino(TrinoEngineConfig),
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "lowercase")]
pub enum SecurityModel {
    Invoker,
    Definer(String),
}

/// Multiple matched engines resolved to different owners for the same view.
#[derive(Debug, Clone, thiserror::Error)]
#[error("Ambiguous security model: multiple engines resolve to different owners")]
pub struct AmbiguousSecurityModel {
    pub owners: Vec<String>,
}

impl TrustedEngine {
    #[must_use]
    pub fn determine_security_model(&self, properties: &HashMap<String, String>) -> SecurityModel {
        match self {
            TrustedEngine::Trino(c) => c.determine_security_model(properties),
        }
    }

    #[must_use]
    pub fn owner_property(&self) -> &str {
        match self {
            TrustedEngine::Trino(c) => &c.owner_property,
        }
    }

    #[must_use]
    pub fn identities(&self) -> &HashMap<String, EngineIdentity> {
        match self {
            TrustedEngine::Trino(c) => &c.identities,
        }
    }
}

/// The set of trusted engines that matched the current request's token.
///
/// Consumers should use the high-level methods instead of iterating over engines.
#[derive(Debug, Clone, Default)]
pub struct MatchedEngines {
    engines: Vec<TrustedEngine>,
}

impl MatchedEngines {
    #[must_use]
    pub fn new(engines: Vec<TrustedEngine>) -> Self {
        Self { engines }
    }

    #[must_use]
    pub fn single(engine: TrustedEngine) -> Self {
        Self {
            engines: vec![engine],
        }
    }

    /// Whether the request comes from any trusted engine.
    #[must_use]
    pub fn is_trusted(&self) -> bool {
        !self.engines.is_empty()
    }

    /// Determine security model from view properties.
    ///
    /// Returns `Definer` if any matched engine's owner property is set.
    /// Returns an error if multiple engines resolve to different owners
    /// (ambiguous delegation).
    pub fn determine_security_model(
        &self,
        properties: &HashMap<String, String>,
    ) -> Result<SecurityModel, AmbiguousSecurityModel> {
        let mut found_owner: Option<String> = None;
        for engine in &self.engines {
            if let SecurityModel::Definer(owner) = engine.determine_security_model(properties) {
                if let Some(ref prev) = found_owner {
                    if *prev != owner {
                        return Err(AmbiguousSecurityModel {
                            owners: vec![prev.clone(), owner],
                        });
                    }
                } else {
                    found_owner = Some(owner);
                }
            }
        }
        Ok(found_owner.map_or(SecurityModel::Invoker, SecurityModel::Definer))
    }

    /// Whether this request is allowed to modify the given property.
    /// True if any matched engine's security model property matches.
    #[must_use]
    pub fn owns_property(&self, property: &str) -> bool {
        self.engines.iter().any(|e| e.owner_property() == property)
    }
}

#[allow(clippy::struct_excessive_bools)] // Each flag is its own environment variable.
#[derive(Clone, Deserialize, Serialize, Debug)]
/// Configuration of this Module
pub struct DynAppConfig {
    /// Base URL for this REST Catalog.
    /// This is used as the "uri" and "s3.signer.url"
    /// while generating the Catalog Config
    pub base_uri: Option<url::Url>,
    /// Port to listen on.
    pub listen_port: u16,
    /// Bind IP the server listens on.
    /// Defaults to 0.0.0.0
    pub bind_ip: IpAddr,
    /// Serve the main HTTP API (default: true). When false, the process runs
    /// headless: metrics, health checks, background services and task-queue
    /// workers still run, and the listener serves only `/health` for probes;
    /// the catalog and management API is not exposed. Enables headless worker
    /// deployments that execute task-queue work without serving the API.
    pub serve_http_api: bool,
    /// If x-forwarded-x headers should be respected.
    /// Defaults to true
    pub use_x_forwarded_headers: bool,
    /// If true (default), a default project id is used when a request does not
    /// specify one (via the `x-project-id` header). The value is
    /// `default_project_id` if set, otherwise the NIL uuid.
    pub enable_default_project: bool,
    /// Project id to use as the default when a request does not specify one and
    /// `enable_default_project` is true. When unset, the NIL uuid is used.
    ///
    /// Set this to serve a single non-NIL project without requiring clients to
    /// send the `x-project-id` header (e.g. query engines addressing a warehouse
    /// by bare name).
    pub default_project_id: Option<ProjectId>,
    /// If true, the server creates no project other than its default project
    /// and refuses to delete the default project. It reports `single-project`
    /// in the server info, so that the UI can hide project selection. Other
    /// projects that exist keep working. Requires `enable_default_project`.
    pub single_project: bool,
    /// If true, the swagger UI is served at /swagger-ui
    pub serve_swagger_ui: bool,
    /// Template to obtain the "prefix" for a warehouse,
    /// may contain `{warehouse_id}` placeholder.
    ///
    /// If this prefix contains more path segments than the
    /// `warehouse_id`, make sure to strip them using a
    /// reverse proxy before routing to the catalog service.
    /// Example value: `{warehouse_id}`
    prefix_template: String,
    /// CORS allowed origins.
    #[serde(
        deserialize_with = "deserialize_origin",
        serialize_with = "serialize_origin"
    )]
    pub allow_origin: Option<Vec<HeaderValue>>,
    /// Reserved namespaces that cannot be created by users.
    /// This is used to prevent users to create certain
    /// (sub)-namespaces. By default, `system` and `examples` are
    /// reserved. More namespaces can be added here.
    #[serde(
        deserialize_with = "deserialize_reserved_namespaces",
        serialize_with = "serialize_reserved_namespaces"
    )]
    pub reserved_namespaces: ReservedNamespaces,
    // ------------- STORAGE OPTIONS -------------
    /// If true, can create Warehouses with using System Identities.
    pub(crate) enable_aws_system_credentials: bool,
    /// If false, System Identities cannot be used directly to access files.
    /// Instead, `assume_role_arn` must be provided by the user if `SystemIdentities` are used.
    pub(crate) s3_enable_direct_system_credentials: bool,
    /// If true, users must set `external_id` when using system identities with
    /// `assume_role_arn`.
    pub(crate) s3_require_external_id_for_system_credentials: bool,

    /// Enable Azure System Identities
    pub(crate) enable_azure_system_credentials: bool,

    /// Enable GCP System Identities
    pub(crate) enable_gcp_system_credentials: bool,

    // ------------- TRACING CLOUDEVENTS ----------
    pub log_cloudevents: Option<bool>,

    // ------------- AUTHENTICATION -------------
    pub openid_provider_uri: Option<Url>,
    /// Expected audience for the provided token.
    /// Specify multiple audiences as a comma-separated list.
    #[serde(
        deserialize_with = "deserialize_comma_separated",
        serialize_with = "serialize_comma_separated"
    )]
    pub openid_audience: Option<Vec<String>>,
    /// Additional issuers to trust for `OpenID` Connect
    #[serde(
        deserialize_with = "deserialize_comma_separated",
        serialize_with = "serialize_comma_separated"
    )]
    pub openid_additional_issuers: Option<Vec<String>>,
    /// A scope that must be present in provided tokens
    pub openid_scope: Option<String>,
    /// Rules a verified token must satisfy; see
    /// [`OidcProviderConfig::required_claims`](crate::service::authn::OidcProviderConfig).
    /// Applies to the single-provider `openid_provider_uri` setup.
    #[serde(default)]
    pub openid_required_claims: HashMap<String, ClaimRuleConfig>,
    pub enable_kubernetes_authentication: bool,
    /// Audience expected in provided JWT tokens.
    #[serde(
        deserialize_with = "deserialize_comma_separated",
        serialize_with = "serialize_comma_separated"
    )]
    pub kubernetes_authentication_audience: Option<Vec<String>>,
    /// Accept legacy k8s token without audience and issuer
    /// set to kubernetes/serviceaccount or `https://kubernetes.default.svc.cluster.local`
    pub kubernetes_authentication_accept_legacy_serviceaccount: bool,
    /// Which Kubernetes `TokenReview` field becomes the user's subject in the
    /// Lakekeeper user ID (`kubernetes~<subject>`). Defaults to `uid`.
    ///
    /// Set to `username` to use `system:serviceaccount:<namespace>:<name>`,
    /// which is stable across clusters. Changing this after users exist changes
    /// their IDs and orphans existing role assignments, so choose it at initial
    /// setup.
    #[serde(default)]
    pub kubernetes_authentication_subject_source: KubernetesSubjectSource,
    /// Claim(s) to use in provided JWT tokens as the subject.
    /// Accepts a comma-separated list of claim names; the first claim present
    /// in the token is used. A single claim name (without a comma) is also
    /// accepted for backward compatibility.
    #[serde(
        deserialize_with = "deserialize_comma_separated",
        serialize_with = "serialize_comma_separated"
    )]
    pub openid_subject_claim: Option<Vec<String>>,
    /// Claim to use in provided JWT tokens to extract roles.
    /// The field should contain a single string claim path.
    /// Supports nested claims using dot notation, e.g., `resource_access.account.roles`
    pub openid_roles_claim: Option<String>,
    /// Template for a user's display name when the token carries no name claim
    /// (e.g. a machine / service-account token). Placeholders `{claim.path}` are
    /// substituted from the token's claims (dot notation); `{email}` and `{sub}`
    /// are the common cases. Example: `Service Account {email}`. Applies to the
    /// single-provider `openid_provider_uri` setup; the per-provider equivalent is
    /// `openid_providers.<id>.display_name_template`.
    pub openid_display_name_template: Option<String>,
    /// Multiple OIDC providers keyed by identity provider ID.
    /// When set, each provider gets its own JWKS authenticator and is added
    /// in addition to the single-provider configuration (`openid_provider_uri`).
    #[serde(default)]
    pub openid_providers: HashMap<String, OidcProviderConfig>,

    // ------------- AUTHORIZATION - OPENFGA -------------
    #[serde(default)]
    pub authz_backend: AuthZBackend,

    /// Principals granted instance-admin privileges via deployment config.
    ///
    /// Instance admins bypass authorization for all control-plane actions
    /// (bootstrap, project/warehouse/role/namespace/table/view management) but
    /// NOT for data-plane actions (`CatalogTableAction::ReadData` /
    /// `WriteData`). The privilege cannot be revoked from within Lakekeeper at
    /// runtime; change the deployment config to add or remove admins.
    ///
    /// Accepts a TOML inline array of user IDs (each of form
    /// `<idp_id>~<subject>`) — for simple string arrays this is syntactically
    /// identical to JSON:
    ///
    /// ```text
    /// LAKEKEEPER__INSTANCE_ADMINS=["kubernetes~system:serviceaccount:lk:op","oidc~alice"]
    /// ```
    ///
    /// A bare string (e.g. `oidc~alice`) is rejected — even a single admin
    /// must be wrapped in brackets: `["oidc~alice"]`.
    #[serde(default)]
    pub instance_admins: HashSet<UserId>,
    // ------------- TRUSTED ENGINES -------------
    #[serde(default)]
    pub trusted_engines: HashMap<String, TrustedEngine>,
    /// View properties only a trusted engine may write: the engine owner properties Lakekeeper
    /// knows (`trino.run-as-owner`) and the owner properties of all trusted engines, pre-computed
    /// at startup.
    #[serde(skip)]
    pub protected_properties: HashSet<String>,
    // ------------- Health -------------
    pub health_check_frequency_seconds: u64,

    // ------------- Secrets -------------
    pub secret_backend: SecretBackend,
    #[serde(
        deserialize_with = "crate::config::seconds_to_std_duration",
        serialize_with = "crate::config::serialize_std_duration_as_ms"
    )]
    // ------------- Tasks -------------
    /// Duration to wait after no new task was found before polling for new tasks again.
    pub task_poll_interval: std::time::Duration,
    /// Number of workers to spawn for finalizing soft-deleted tabulars once
    /// their expiration elapses. (default: 2)
    ///
    /// The `task_tabular_expiration_workers` alias keeps the pre-rename env var
    /// `LAKEKEEPER__TASK_TABULAR_EXPIRATION_WORKERS` working.
    #[serde(alias = "task_tabular_expiration_workers")]
    pub task_soft_deletion_workers: usize,
    /// Number of workers to spawn for purging tabulars. (default: 2)
    pub task_tabular_purge_workers: usize,
    /// Number of workers to spawn for cleaning task logs. (default: 2)
    pub task_log_cleanup_workers: usize,
    /// Number of workers to spawn for measuring table health. (default: 2)
    pub task_table_health_workers: usize,
    /// How long the task workers may finish their running tasks after a stop signal before they
    /// are stopped. Zero stops them without waiting. (default: 0)
    #[serde(
        deserialize_with = "seconds_to_std_duration",
        serialize_with = "serialize_std_duration_as_ms"
    )]
    pub task_drain_timeout: Duration,
    /// Stop a headless worker after this long without a running task. Waits for running tasks
    /// without a deadline. (default: off)
    #[serde(
        default,
        deserialize_with = "optional_seconds_to_std_duration",
        serialize_with = "serialize_optional_std_duration_as_ms"
    )]
    pub task_idle_exit_after: Option<Duration>,
    /// Stop a headless worker this long after its start: it picks no more tasks and exits when
    /// its running tasks end. (default: off)
    #[serde(
        default,
        deserialize_with = "optional_seconds_to_std_duration",
        serialize_with = "serialize_optional_std_duration_as_ms"
    )]
    pub task_max_lifetime: Option<Duration>,
    // ------------- Tabular -------------
    /// Delay in seconds after which a tabular will be deleted
    #[serde(
        deserialize_with = "seconds_to_duration",
        serialize_with = "duration_to_seconds"
    )]
    pub default_tabular_expiration_delay_seconds: chrono::Duration,

    // ------------- Page size for paginated queries -------------
    pub pagination_size_default: u32,
    pub pagination_size_max: u32,

    // ------------- Metrics -------------
    #[serde(default)]
    pub(crate) metrics: Metrics,

    // ------------- Stats -------------
    /// Interval to wait before writing the latest accumulated endpoint statistics into the database.
    ///
    /// Accepts a string of format "{number}{ms|s}", e.g. "30s" for 30 seconds or "500ms" for 500
    /// milliseconds.
    #[serde(
        deserialize_with = "seconds_to_std_duration",
        serialize_with = "serialize_std_duration_as_ms"
    )]
    pub endpoint_stat_flush_interval: Duration,

    // ------------- Caching -------------
    #[serde(default)]
    pub(crate) cache: Cache,

    // ------------- Audit logging -------------
    pub(crate) audit: AuditConfig,

    // ------------- Testing -------------
    pub skip_storage_validation: bool,

    // ------------- Idempotency -------------
    #[serde(default)]
    pub idempotency: IdempotencyConfig,

    // ------------- Debug -------------
    #[serde(default)]
    pub debug: DebugConfig,

    // ------------- Roles -------------
    #[serde(default)]
    pub role: RoleConfig,

    // ------------- SCIM -------------
    #[serde(default)]
    pub(crate) scim: ScimConfig,

    // ------------- Referenced-By Chains -------------
    #[serde(default)]
    pub referenced_by: ReferencedByConfig,

    // ------------- Request Limits -------------
    /// Maximum request body size in bytes. Defaults to 32 MB.
    ///
    /// Table commits that remove many snapshots at once (e.g. the first
    /// `expire_snapshots` run on a table with a large snapshot backlog) send a single
    /// `updateTable` request listing every removed snapshot id, which can grow to several MB.
    pub max_request_body_size: usize,
    /// Maximum request time. Defaults to 30 seconds.
    #[serde(
        deserialize_with = "seconds_to_std_duration",
        serialize_with = "serialize_std_duration_as_ms"
    )]
    pub max_request_time: Duration,

    // ------------- Maintenance -------------
    /// Maintenance mode.
    ///
    /// `off` (default) serves all requests normally.
    ///
    /// `read-only` is intended to be set by a Kubernetes operator during a
    /// zero-downtime version upgrade: a rolling restart sets the flag on every
    /// pod, the operator then runs migrations against the database, and a
    /// second rolling restart removes the flag once new pods are ready. The
    /// value is captured once at startup and acts as a floor: an instance admin
    /// can switch a running process into read-only with
    /// `POST /management/v1/server/maintenance-mode`, but not out of a
    /// `read-only` set here (see [`crate::service::maintenance_mode`]).
    ///
    /// When `read-only`, mutating HTTP requests (anything other than GET, HEAD
    /// or OPTIONS) on `/catalog/v1` and `/management/v1` are rejected with
    /// `503 Service Unavailable` and a `Retry-After` header. Built-in task
    /// queue workers are not started. Per-warehouse user auto-registration on
    /// `GET /v1/config` is suppressed.
    #[serde(default)]
    pub maintenance_mode: MaintenanceMode,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Default, Serialize, Deserialize)]
#[cfg_attr(feature = "open-api", derive(utoipa::ToSchema))]
#[serde(rename_all = "kebab-case")]
pub enum MaintenanceMode {
    /// Normal operation.
    #[default]
    Off,
    /// Reject mutating requests with 503, pick no new tasks, suppress
    /// side-effecting writes on read endpoints. When set by configuration,
    /// built-in task queue workers are not started.
    ReadOnly,
}

impl MaintenanceMode {
    #[must_use]
    pub fn is_read_only(self) -> bool {
        matches!(self, Self::ReadOnly)
    }
}

pub(crate) fn seconds_to_duration<'de, D>(deserializer: D) -> Result<chrono::Duration, D::Error>
where
    D: Deserializer<'de>,
{
    let buf = String::deserialize(deserializer)?;

    Ok(chrono::Duration::seconds(
        i64::from_str(&buf).map_err(serde::de::Error::custom)?,
    ))
}

pub(crate) fn duration_to_seconds<S>(
    duration: &chrono::Duration,
    serializer: S,
) -> Result<S::Ok, S::Error>
where
    S: serde::Serializer,
{
    duration.num_seconds().to_string().serialize(serializer)
}

pub(crate) fn seconds_to_std_duration<'de, D>(deserializer: D) -> Result<Duration, D::Error>
where
    D: Deserializer<'de>,
{
    let buf = String::deserialize(deserializer)?;
    parse_std_duration(&buf).map_err(serde::de::Error::custom)
}

fn parse_std_duration(buf: &str) -> Result<Duration, std::num::ParseIntError> {
    Ok(if let Some(millis) = buf.strip_suffix("ms") {
        Duration::from_millis(u64::from_str(millis)?)
    } else if let Some(secs) = buf.strip_suffix('s') {
        Duration::from_secs(u64::from_str(secs)?)
    } else {
        Duration::from_secs(u64::from_str(buf)?)
    })
}

fn optional_seconds_to_std_duration<'de, D>(deserializer: D) -> Result<Option<Duration>, D::Error>
where
    D: Deserializer<'de>,
{
    Option::<String>::deserialize(deserializer)?
        .map(|buf| parse_std_duration(&buf).map_err(serde::de::Error::custom))
        .transpose()
}

fn serialize_optional_std_duration_as_ms<S>(
    duration: &Option<Duration>,
    serializer: S,
) -> Result<S::Ok, S::Error>
where
    S: serde::Serializer,
{
    duration
        .map(|d| format!("{}ms", d.as_millis()))
        .serialize(serializer)
}

pub(crate) fn serialize_std_duration_as_ms<S>(
    duration: &Duration,
    serializer: S,
) -> Result<S::Ok, S::Error>
where
    S: serde::Serializer,
{
    format!("{}ms", duration.as_millis()).serialize(serializer)
}

pub(crate) fn deserialize_comma_separated<'de, D>(
    deserializer: D,
) -> Result<Option<Vec<String>>, D::Error>
where
    D: Deserializer<'de>,
{
    let buf = Option::<serde_json::Value>::deserialize(deserializer)?;
    buf.map(|buf| {
        buf.as_str()
            .map(str::to_string)
            .or(buf.as_i64().map(|i| i.to_string()))
            .map(|s| s.split(',').map(str::to_string).collect::<Vec<_>>())
            .ok_or_else(|| serde::de::Error::custom("Expected a string"))
    })
    .transpose()
}

/// A list of strings from a figment bracket list (`[a, b]`).
///
/// figment types a bare `[0644]` as a number, and rendering it back to a string would not
/// reproduce what was written (`644`), so a rule would silently compare against a value the
/// operator never configured. Numbers and booleans must therefore be quoted.
pub(crate) fn deserialize_string_list<'de, D>(
    deserializer: D,
) -> Result<Option<Vec<String>>, D::Error>
where
    D: Deserializer<'de>,
{
    let Some(values) = Option::<Vec<serde_json::Value>>::deserialize(deserializer)? else {
        return Ok(None);
    };
    values
        .into_iter()
        .map(|v| match v {
            serde_json::Value::String(s) => Ok(s),
            other @ (serde_json::Value::Number(_) | serde_json::Value::Bool(_)) => {
                Err(serde::de::Error::custom(format!(
                    "expected a string, found {other}; quote values that look like numbers or \
                     booleans so they reach the rule exactly as written, e.g. [\"0644\"]"
                )))
            }
            other => Err(serde::de::Error::custom(format!(
                "expected a string, found {other}"
            ))),
        })
        .collect::<Result<Vec<_>, _>>()
        .map(Some)
}

pub(crate) fn serialize_comma_separated<S>(
    value: &Option<Vec<String>>,
    serializer: S,
) -> Result<S::Ok, S::Error>
where
    S: serde::Serializer,
{
    value
        .as_deref()
        .map(|value| value.join(","))
        .serialize(serializer)
}

fn deserialize_origin<'de, D>(deserializer: D) -> Result<Option<Vec<HeaderValue>>, D::Error>
where
    D: Deserializer<'de>,
{
    Option::deserialize(deserializer)?
        .map(|buf: String| {
            buf.split(',')
                .map(|s| HeaderValue::from_str(s).map_err(serde::de::Error::custom))
                .collect::<Result<Vec<_>, _>>()
        })
        .transpose()
}

#[allow(clippy::ref_option)]
fn serialize_origin<S>(value: &Option<Vec<HeaderValue>>, serializer: S) -> Result<S::Ok, S::Error>
where
    S: serde::Serializer,
{
    value
        .as_deref()
        .map(|value| {
            value
                .iter()
                .map(|hv| hv.to_str().context("Couldn't serialize cors header"))
                .collect::<anyhow::Result<Vec<_>>>()
                .map(|inner| inner.join(","))
        })
        .transpose()
        .map_err(serde::ser::Error::custom)?
        .serialize(serializer)
}

#[derive(Debug, Default, Clone, PartialEq)]
pub enum AuthZBackend {
    #[default]
    AllowAll,
    External(String),
}

// Add a custom deserializer to handle the special cases
impl<'de> Deserialize<'de> for AuthZBackend {
    fn deserialize<D>(deserializer: D) -> Result<Self, D::Error>
    where
        D: Deserializer<'de>,
    {
        let raw = String::deserialize(deserializer)?;
        let normalized = raw.trim().to_lowercase();
        if normalized == "allowall" || normalized == "allow-all" {
            Ok(Self::AllowAll)
        } else {
            Ok(Self::External(normalized))
        }
    }
}

impl Serialize for AuthZBackend {
    fn serialize<S>(&self, serializer: S) -> Result<S::Ok, S::Error>
    where
        S: serde::Serializer,
    {
        match self {
            AuthZBackend::AllowAll => "allowall".serialize(serializer),
            AuthZBackend::External(s) => s.to_lowercase().serialize(serializer),
        }
    }
}

/// Which Kubernetes `TokenReview` field is used as the subject in the
/// Lakekeeper user ID (`kubernetes~<subject>`).
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "kebab-case")]
pub enum KubernetesSubjectSource {
    /// `user.uid` — the service account's Kubernetes UID (default). Assigned
    /// per cluster, so the same service account has a different UID in each
    /// cluster.
    #[default]
    Uid,
    /// `user.username` — `system:serviceaccount:<namespace>:<name>`. Stable
    /// across clusters, which makes it suitable for pre-provisioning identities.
    Username,
}

impl KubernetesSubjectSource {
    #[must_use]
    pub fn to_limes(self) -> limes::kubernetes::KubernetesSubjectSource {
        match self {
            Self::Uid => limes::kubernetes::KubernetesSubjectSource::Uid,
            Self::Username => limes::kubernetes::KubernetesSubjectSource::Username,
        }
    }
}

#[derive(Debug, Clone, Serialize, Deserialize, PartialEq)]
pub enum SecretBackend {
    #[serde(alias = "kv2", alias = "Kv2")]
    KV2,
    #[serde(alias = "postgres")]
    Postgres,
}

#[derive(Clone, Serialize, Deserialize, PartialEq, Debug)]
pub struct IdempotencyConfig {
    /// Whether idempotency key support is enabled.
    /// When enabled, `idempotency-key-lifetime` is advertised in getConfig.
    pub enabled: bool,
    /// How long idempotency records are kept (ISO-8601 duration).
    /// This value is advertised to clients via getConfig.
    /// Default: PT30M (30 minutes)
    #[serde(with = "crate::utils::time_conversion::iso8601_std_duration_serde")]
    pub lifetime: Duration,
    /// Grace period added on top of lifetime for clock skew / transit delays (ISO-8601 duration).
    /// Default: PT5M (5 minutes)
    #[serde(with = "crate::utils::time_conversion::iso8601_std_duration_serde")]
    pub grace_period: Duration,
    /// Maximum time a background cleanup task may run before being considered dead.
    /// If a cleanup exceeds this, the next attempt takes over.
    /// Default: PT30S (30 seconds)
    #[serde(with = "crate::utils::time_conversion::iso8601_std_duration_serde")]
    pub cleanup_timeout: Duration,
}

impl Default for IdempotencyConfig {
    fn default() -> Self {
        Self {
            enabled: true,
            lifetime: Duration::from_mins(30),
            grace_period: Duration::from_mins(5),
            cleanup_timeout: Duration::from_secs(30),
        }
    }
}

impl IdempotencyConfig {
    /// Returns the lifetime as an ISO-8601 duration string for advertising in getConfig.
    #[must_use]
    pub fn lifetime_iso8601(&self) -> String {
        // Never the weeks form: this value is advertised in `GET /v1/config`,
        // and the Iceberg Java client feeds it to `java.time.Duration.parse`,
        // which rejects `P<n>W` and fails the entire config response with it.
        crate::utils::time_conversion::std_duration_to_iso_8601_string_no_weeks(&self.lifetime)
    }

    /// Total retention duration (lifetime + grace).
    #[must_use]
    pub fn total_retention(&self) -> Duration {
        self.lifetime + self.grace_period
    }
}

#[derive(Clone, Serialize, Deserialize, PartialEq, Debug)]
pub struct RoleConfig {
    /// Maximum number of `role_membership` (role→role) edges allowed in any
    /// nesting chain. Enforced at write time on the catalog (Postgres) path: an
    /// edge that would make some chain longer than this is rejected with
    /// `RoleMembershipDepthExceeded` (HTTP 409). The OpenFGA authorization path
    /// is not bounded here — it relies on its own resolution limits, the same
    /// asymmetry as cycle prevention. Default: 10.
    pub max_nesting_depth: usize,
}

/// Configuration of the inbound SCIM 2.0 provisioning API.
#[derive(Clone, Serialize, Deserialize, PartialEq, Eq)]
#[serde(default)]
pub(crate) struct ScimConfig {
    /// Serve the SCIM API. Default: false.
    pub enabled: bool,
    /// Static bearer token that authenticates SCIM requests. Set either this or
    /// `token_file`, never both.
    pub token: Option<String>,
    /// Path to a file holding the static bearer token.
    pub token_file: Option<PathBuf>,
    /// Identity provider prefix for Lakekeeper user IDs created by SCIM.
    /// Default: `oidc`.
    pub idp_id: String,
    /// Project that receives roles created from SCIM groups. Defaults to the
    /// configured default project.
    pub project_id: Option<ProjectId>,
    /// Role provider namespace for roles created from SCIM groups.
    /// Default: `scim`.
    pub provider_id: RoleProviderId,
    /// SCIM User attribute that becomes the subject of the Lakekeeper user ID.
    pub subject_attribute: ScimSubjectAttribute,
}

impl Default for ScimConfig {
    fn default() -> Self {
        Self {
            enabled: false,
            token: None,
            token_file: None,
            idp_id: OIDC_IDP_ID.to_string(),
            project_id: None,
            provider_id: RoleProviderId::new_unchecked("scim"),
            subject_attribute: ScimSubjectAttribute::ExternalId,
        }
    }
}

impl fmt::Debug for ScimConfig {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("ScimConfig")
            .field("enabled", &self.enabled)
            .field("token", &self.token.as_ref().map(|_| "<redacted>"))
            .field("token_file", &self.token_file)
            .field("idp_id", &self.idp_id)
            .field("project_id", &self.project_id)
            .field("provider_id", &self.provider_id)
            .field("subject_attribute", &self.subject_attribute)
            .finish()
    }
}

/// Which SCIM User field holds the subject used in the Lakekeeper user ID.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Default, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum ScimSubjectAttribute {
    /// Use the SCIM `externalId`.
    #[default]
    ExternalId,
    /// Use the SCIM `userName`.
    UserName,
}

/// Validated SCIM settings for a running server.
#[derive(Clone)]
pub struct ScimRuntimeConfig {
    pub token: Arc<str>,
    pub idp_id: String,
    pub project_id: ArcProjectId,
    pub provider_id: RoleProviderId,
    pub subject_attribute: ScimSubjectAttribute,
}

impl fmt::Debug for ScimRuntimeConfig {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("ScimRuntimeConfig")
            .field("token", &"<redacted>")
            .field("idp_id", &self.idp_id)
            .field("project_id", &self.project_id)
            .field("provider_id", &self.provider_id)
            .field("subject_attribute", &self.subject_attribute)
            .finish()
    }
}

/// Largest SCIM token file accepted at startup.
const MAX_SCIM_TOKEN_FILE_BYTES: u64 = 16 * 1024;

fn read_scim_token_file(path: &std::path::Path) -> anyhow::Result<String> {
    use std::io::Read as _;

    let metadata = std::fs::metadata(path).with_context(|| {
        format!(
            "Failed to read LAKEKEEPER__SCIM__TOKEN_FILE `{}`",
            path.display()
        )
    })?;
    if !metadata.is_file() {
        anyhow::bail!(
            "Invalid SCIM configuration: LAKEKEEPER__SCIM__TOKEN_FILE `{}` must be a regular file",
            path.display()
        );
    }
    let file = std::fs::File::open(path).with_context(|| {
        format!(
            "Failed to read LAKEKEEPER__SCIM__TOKEN_FILE `{}`",
            path.display()
        )
    })?;
    let mut contents = String::new();
    file.take(MAX_SCIM_TOKEN_FILE_BYTES + 1)
        .read_to_string(&mut contents)
        .with_context(|| {
            format!(
                "Failed to read LAKEKEEPER__SCIM__TOKEN_FILE `{}`",
                path.display()
            )
        })?;
    if u64::try_from(contents.len()).unwrap_or(u64::MAX) > MAX_SCIM_TOKEN_FILE_BYTES {
        anyhow::bail!(
            "Invalid SCIM configuration: LAKEKEEPER__SCIM__TOKEN_FILE `{}` exceeds the maximum size of {MAX_SCIM_TOKEN_FILE_BYTES} bytes",
            path.display()
        );
    }
    Ok(contents)
}

impl ScimConfig {
    /// Validate this configuration and return the runtime settings, or `None`
    /// when SCIM is disabled.
    ///
    /// # Errors
    /// Returns an error if SCIM is enabled without exactly one non-empty token
    /// source, uses a reserved provider namespace, has an invalid `IdP` ID, or
    /// has no target project.
    pub(crate) fn resolve_runtime(
        &self,
        default_project: Option<ArcProjectId>,
    ) -> anyhow::Result<Option<ScimRuntimeConfig>> {
        if !self.enabled {
            return Ok(None);
        }
        let raw_token = match (&self.token, &self.token_file) {
            (Some(token), None) => token.clone(),
            (None, Some(path)) => read_scim_token_file(path)?,
            (Some(_), Some(_)) => {
                anyhow::bail!(
                    "Invalid SCIM configuration: set exactly one of \
                     LAKEKEEPER__SCIM__TOKEN or LAKEKEEPER__SCIM__TOKEN_FILE, not both"
                );
            }
            (None, None) => {
                anyhow::bail!(
                    "Invalid SCIM configuration: LAKEKEEPER__SCIM__ENABLED is true, but neither \
                     LAKEKEEPER__SCIM__TOKEN nor LAKEKEEPER__SCIM__TOKEN_FILE is set"
                );
            }
        };
        let token = raw_token.trim();
        if token.is_empty() {
            anyhow::bail!(
                "Invalid SCIM configuration: LAKEKEEPER__SCIM__TOKEN or \
                 LAKEKEEPER__SCIM__TOKEN_FILE must not be empty"
            );
        }
        if self.provider_id.is_lakekeeper() {
            anyhow::bail!(
                "Invalid SCIM configuration: LAKEKEEPER__SCIM__PROVIDER_ID must not be the \
                 reserved `lakekeeper` namespace"
            );
        }
        if self.provider_id.is_system() {
            anyhow::bail!(
                "Invalid SCIM configuration: LAKEKEEPER__SCIM__PROVIDER_ID must not be the \
                 reserved `system` namespace"
            );
        }
        RoleProviderId::try_new(self.idp_id.clone()).map_err(|e| {
            anyhow!(
                "Invalid SCIM configuration: LAKEKEEPER__SCIM__IDP_ID '{}': {e}",
                self.idp_id
            )
        })?;
        let project_id = self
            .project_id
            .clone()
            .map(Arc::new)
            .or(default_project)
            .ok_or_else(|| {
                anyhow!(
                    "Invalid SCIM configuration: no target project is available for SCIM groups; \
                     set LAKEKEEPER__SCIM__PROJECT_ID or enable the default project"
                )
            })?;
        Ok(Some(ScimRuntimeConfig {
            token: Arc::from(token),
            idp_id: self.idp_id.clone(),
            project_id,
            provider_id: self.provider_id.clone(),
            subject_attribute: self.subject_attribute,
        }))
    }
}

impl Default for RoleConfig {
    fn default() -> Self {
        Self {
            max_nesting_depth: 10,
        }
    }
}

#[derive(Clone, Serialize, Deserialize, PartialEq, Debug)]
pub struct ReferencedByConfig {
    /// Maximum number of views a client may declare in the `referenced-by`
    /// chain of a single load request. Every entry widens the authorization
    /// work for that request, so the raw client-supplied list is bounded
    /// before it is used. A longer chain is rejected with
    /// `ReferencedByDepthExceeded` (HTTP 400), regardless of whether a trusted
    /// engine matched. Default: 10.
    pub max_nesting_depth: usize,
}

impl Default for ReferencedByConfig {
    fn default() -> Self {
        Self {
            max_nesting_depth: 10,
        }
    }
}

#[derive(Clone, Serialize, Deserialize, PartialEq, Debug, Default)]
pub struct DebugConfig {
    /// If true, log all request bodies to the debug log for debugging purposes.
    /// This is expensive and should only be used for debugging.
    pub log_request_bodies: bool,
    /// If true, log the Authorization header in request spans for debugging purposes.
    /// This exposes sensitive credentials and should never be enabled in production.
    pub log_authorization_header: bool,
}

#[derive(Debug, Clone, Serialize, Deserialize, PartialEq)]
pub(crate) struct AuditConfig {
    pub tracing: AuditTracingConfig,
}

#[derive(Debug, Clone, Serialize, Deserialize, PartialEq)]
pub(crate) struct AuditTracingConfig {
    pub enabled: bool,
    /// Put the email of a user principal on audit records, best-effort: the actor's, a
    /// subject's and a grant recipient's. From the token when it is the principal's and
    /// carries one, otherwise from the user cache and the database.
    #[serde(default)]
    pub include_user_email: bool,
    /// Put a role's `source_id` next to its id and `provider_id` on audit records: on an
    /// assumed role, and on every role a record names. A source id is chosen at the role's
    /// provider and may be a free-form name, so it might hold personal data.
    #[serde(default = "include_role_source_id_default")]
    pub include_role_source_id: bool,
}

fn include_role_source_id_default() -> bool {
    true
}

/// Cache for `UserId → ListUserRoleAssignmentsResult` lookups.
///
/// Hot path: checked on every authorisation request.
/// `time_to_live_secs` must not exceed `role.time_to_live_secs` to bound
/// the window where a deleted role can appear in user assignment results.
#[derive(Debug, Clone, Serialize, Deserialize, PartialEq)]
#[serde(default)]
pub(crate) struct UserAssignmentsCache {
    pub(crate) enabled: bool,
    pub(crate) capacity: u64,
    pub(crate) time_to_live_secs: u64,
}

impl Default for UserAssignmentsCache {
    fn default() -> Self {
        Self {
            enabled: true,
            capacity: 50_000,
            time_to_live_secs: 120,
        }
    }
}

/// Deprecated `cache.role_members` options. Lakekeeper has no role-members cache:
/// role member lists are read from the database. The options are accepted so that
/// existing configurations keep starting, and setting any of them logs a warning.
#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Default)]
#[serde(default)]
pub(crate) struct RoleMembersCache {
    pub(crate) enabled: Option<bool>,
    pub(crate) capacity: Option<u64>,
    pub(crate) time_to_live_secs: Option<u64>,
}

impl RoleMembersCache {
    fn is_set(&self) -> bool {
        self.enabled.is_some() || self.capacity.is_some() || self.time_to_live_secs.is_some()
    }
}

/// Cache for `RoleId → the roles it is transitively a member of`.
///
/// Read on authorization requests that name a role rather than a user — the roles a
/// nesting-aware policy has to see. Keyed per role. Entries are bounded by
/// [`RoleConfig::max_nesting_depth`], which the write path enforces per edge, and most roles
/// are nested in nothing at all, so the common entry is empty.
///
/// `time_to_live_secs` must not exceed `role.time_to_live_secs`, for the same reason it must
/// not for user assignments: entries name roles, and outliving the role cache would keep a
/// deleted one visible through them.
#[derive(Debug, Clone, Serialize, Deserialize, PartialEq)]
#[serde(default)]
pub(crate) struct RoleAncestorsCache {
    pub(crate) enabled: bool,
    pub(crate) capacity: u64,
    pub(crate) time_to_live_secs: u64,
}

impl Default for RoleAncestorsCache {
    fn default() -> Self {
        Self {
            enabled: true,
            capacity: 10_000,
            time_to_live_secs: 120,
        }
    }
}

#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Default)]
pub(crate) struct Cache {
    /// Short‑Term Credentials cache configuration.
    pub(crate) stc: STCCache,
    /// Warehouse cache configuration.
    pub(crate) warehouse: WarehouseCache,
    /// Namespace cache configuration.
    pub(crate) namespace: NamespaceCache,
    /// Secrets cache configuration.
    pub(crate) secrets: SecretsCache,
    /// Role cache configuration.
    pub(crate) role: RoleCache,
    /// User-assignments cache: `UserId → roles`.
    pub(crate) user_assignments: UserAssignmentsCache,
    /// Deprecated and ignored; see [`RoleMembersCache`].
    pub(crate) role_members: RoleMembersCache,
    /// Role-ancestors cache: `RoleId → the roles it is a member of`.
    pub(crate) role_ancestors: RoleAncestorsCache,
    /// User cache: `UserId → the user's email`, for audit email enrichment.
    pub(crate) user: UserCache,
    /// Authentication cache: token → the identity its verification returned.
    pub(crate) authentication: AuthenticationCache,
    /// Eviction of entries that another Lakekeeper instance changed.
    pub(crate) invalidation: CacheInvalidation,
}

/// Eviction of cache entries that another Lakekeeper instance changed.
///
/// Every write that changes cached data records the changed keys in the database.
#[derive(Debug, Clone, Serialize, Deserialize, PartialEq)]
#[serde(default)]
pub(crate) struct CacheInvalidation {
    /// Evict entries that other instances changed. Off, changed entries stay until their
    /// time-to-live ends.
    pub(crate) enabled: bool,
    /// Record changed keys. Off, other instances keep changed entries until their
    /// time-to-live ends. An emergency switch only.
    pub(crate) recording_enabled: bool,
    /// How often the change log is read (ISO-8601 duration, 100 ms to 60 s).
    #[serde(with = "crate::utils::time_conversion::iso8601_std_duration_serde")]
    pub(crate) poll_interval: Duration,
    /// How long after a change its entries are evicted a second time, for a read replica
    /// that had not yet replayed the change at the first eviction (ISO-8601 duration, up to
    /// 60 s).
    #[serde(with = "crate::utils::time_conversion::iso8601_std_duration_serde")]
    pub(crate) reevict_grace: Duration,
}

impl Default for CacheInvalidation {
    fn default() -> Self {
        Self {
            enabled: true,
            recording_enabled: true,
            poll_interval: Duration::from_secs(1),
            reevict_grace: Duration::from_secs(10),
        }
    }
}

#[derive(Debug, Clone, Serialize, Deserialize, PartialEq)]
#[serde(default)]
pub(crate) struct STCCache {
    pub(crate) enabled: bool,
    pub(crate) capacity: u64,
}

impl std::default::Default for STCCache {
    fn default() -> Self {
        Self {
            enabled: true,
            capacity: 10_000,
        }
    }
}

#[derive(Debug, Clone, Serialize, Deserialize, PartialEq)]
#[serde(default)]
pub(crate) struct WarehouseCache {
    pub(crate) enabled: bool,
    pub(crate) capacity: u64,
    /// Time-to-live for cache entries in seconds. Defaults to 60 seconds.
    pub(crate) time_to_live_secs: u64,
}

impl std::default::Default for WarehouseCache {
    fn default() -> Self {
        Self {
            enabled: true,
            capacity: 1000,
            time_to_live_secs: 60,
        }
    }
}

#[derive(Debug, Clone, Serialize, Deserialize, PartialEq)]
#[serde(default)]
pub(crate) struct NamespaceCache {
    pub(crate) enabled: bool,
    pub(crate) capacity: u64,
    /// Time-to-live for cache entries in seconds. Defaults to 60 seconds.
    pub(crate) time_to_live_secs: u64,
}

impl std::default::Default for NamespaceCache {
    fn default() -> Self {
        Self {
            enabled: true,
            capacity: 1000,
            time_to_live_secs: 60,
        }
    }
}

#[derive(Debug, Clone, Serialize, Deserialize, PartialEq)]
#[serde(default)]
pub(crate) struct SecretsCache {
    pub(crate) enabled: bool,
    pub(crate) capacity: u64,
    /// Time-to-live for cache entries in seconds. Defaults to 60 seconds.
    pub(crate) time_to_live_secs: u64,
}

impl std::default::Default for SecretsCache {
    fn default() -> Self {
        Self {
            enabled: true,
            capacity: 500,
            time_to_live_secs: 600,
        }
    }
}

/// Cache for `UserId → the user's email`, read when audit records carry emails.
///
/// Unlike the other caches it also keeps absence, a user without a row or without an
/// email, so principals that recur on every request cost one read per TTL.
#[derive(Debug, Clone, Serialize, Deserialize, PartialEq)]
#[serde(default)]
pub(crate) struct UserCache {
    pub(crate) enabled: bool,
    pub(crate) capacity: u64,
    /// Time-to-live for cache entries in seconds. Defaults to 600 seconds.
    pub(crate) time_to_live_secs: u64,
}

impl std::default::Default for UserCache {
    fn default() -> Self {
        Self {
            enabled: true,
            capacity: 10_000,
            time_to_live_secs: 600,
        }
    }
}

/// Cache of successful authentications: a token verified less than `time_to_live_secs` ago is
/// not verified again. Each instance keeps its own.
#[derive(Debug, Clone, Serialize, Deserialize, PartialEq)]
#[serde(default)]
pub(crate) struct AuthenticationCache {
    pub(crate) enabled: bool,
    /// How long one verification is reused, in seconds, at most 300. Defaults to 30 seconds.
    pub(crate) time_to_live_secs: u64,
    /// The memory the cache may hold, estimated, in bytes. Defaults to 64 mebibytes.
    pub(crate) memory_limit_bytes: u64,
}

impl std::default::Default for AuthenticationCache {
    fn default() -> Self {
        Self {
            enabled: true,
            time_to_live_secs: 30,
            memory_limit_bytes: 64 * 1024 * 1024,
        }
    }
}

impl AuthenticationCache {
    /// The longest `time_to_live_secs`: a deleted Kubernetes service account or pod keeps
    /// working this long on each instance.
    const MAX_TIME_TO_LIVE_SECS: u64 = 300;

    /// Whether the cache keeps verifications: it is enabled, and neither its time to live nor
    /// its memory limit is zero.
    pub(crate) fn is_active(&self) -> bool {
        self.enabled && self.time_to_live_secs > 0 && self.memory_limit_bytes > 0
    }

    /// The configuration of limes' cache. An inactive cache has a time to live of zero, which
    /// verifies every request.
    pub(crate) fn to_limes(&self) -> limes::cache::CacheConfig {
        let time_to_live = if self.is_active() {
            Duration::from_secs(self.time_to_live_secs)
        } else {
            Duration::ZERO
        };
        limes::cache::CacheConfig::builder()
            .time_to_live(time_to_live)
            .max_bytes(self.memory_limit_bytes)
            .build()
    }
}

#[derive(Debug, Clone, Serialize, Deserialize, PartialEq)]
#[serde(default)]
pub(crate) struct RoleCache {
    pub(crate) enabled: bool,
    pub(crate) capacity: u64,
    /// Time-to-live for cache entries in seconds. Defaults to 120 seconds.
    pub(crate) time_to_live_secs: u64,
}

impl std::default::Default for RoleCache {
    fn default() -> Self {
        Self {
            enabled: true,
            capacity: 10_000,
            time_to_live_secs: 120,
        }
    }
}

#[derive(Debug, Clone, Serialize, Deserialize, PartialEq)]
#[serde(default)]
pub(crate) struct Metrics {
    /// Port under which to serve metrics
    ///
    /// default: 9000
    pub(crate) port: u16,

    pub(crate) tokio: Tokio,
}

impl std::default::Default for Metrics {
    fn default() -> Self {
        Self {
            port: 9000,
            tokio: Tokio::default(),
        }
    }
}

#[derive(Debug, Clone, Serialize, Deserialize, PartialEq)]
#[serde(default)]
pub(crate) struct Tokio {
    /// Interval to report Tokio Runtime metrics
    ///
    /// Accepts a string of format "{number}{ms|s}", e. g. "30s" for 30 seconds or "500ms" for 500
    /// milliseconds
    ///
    /// default: 30s
    #[serde(
        deserialize_with = "seconds_to_std_duration",
        serialize_with = "serialize_std_duration_as_ms"
    )]
    pub(crate) report_interval: Duration,
}

impl std::default::Default for Tokio {
    fn default() -> Self {
        Tokio {
            report_interval: Duration::from_secs(30),
        }
    }
}

impl Default for DynAppConfig {
    fn default() -> Self {
        Self {
            base_uri: None,
            serve_http_api: true,
            enable_default_project: true,
            default_project_id: None,
            single_project: false,
            use_x_forwarded_headers: true,
            prefix_template: "{warehouse_id}".to_string(),
            allow_origin: None,
            reserved_namespaces: ReservedNamespaces(HashSet::from([
                "system".to_string(),
                "examples".to_string(),
            ])),
            enable_azure_system_credentials: false,
            enable_aws_system_credentials: false,
            s3_enable_direct_system_credentials: false,
            s3_require_external_id_for_system_credentials: true,
            enable_gcp_system_credentials: false,
            log_cloudevents: None,
            authz_backend: AuthZBackend::default(),
            instance_admins: HashSet::new(),
            trusted_engines: HashMap::new(),
            protected_properties: protected_properties(&HashMap::new()),
            openid_provider_uri: None,
            openid_audience: None,
            openid_additional_issuers: None,
            openid_scope: None,
            openid_required_claims: HashMap::new(),
            enable_kubernetes_authentication: false,
            kubernetes_authentication_audience: None,
            kubernetes_authentication_accept_legacy_serviceaccount: false,
            kubernetes_authentication_subject_source: KubernetesSubjectSource::default(),
            openid_subject_claim: None,
            openid_roles_claim: None,
            openid_display_name_template: None,
            openid_providers: HashMap::new(),
            listen_port: 8181,
            bind_ip: IpAddr::V4(Ipv4Addr::UNSPECIFIED),
            health_check_frequency_seconds: 10,
            secret_backend: SecretBackend::Postgres,
            task_poll_interval: Duration::from_secs(10),
            task_soft_deletion_workers: 2,
            task_tabular_purge_workers: 2,
            task_log_cleanup_workers: 2,
            task_table_health_workers: 2,
            task_drain_timeout: Duration::ZERO,
            task_idle_exit_after: None,
            task_max_lifetime: None,
            default_tabular_expiration_delay_seconds: chrono::Duration::days(7),
            pagination_size_default: 100,
            pagination_size_max: 1000,
            metrics: Metrics::default(),
            endpoint_stat_flush_interval: Duration::from_secs(30),
            serve_swagger_ui: true,
            skip_storage_validation: false,
            idempotency: IdempotencyConfig::default(),
            debug: DebugConfig::default(),
            role: RoleConfig::default(),
            scim: ScimConfig::default(),
            referenced_by: ReferencedByConfig::default(),
            cache: Cache::default(),
            max_request_body_size: 32 * 1024 * 1024, // 32 MB
            max_request_time: Duration::from_secs(30),
            audit: AuditConfig {
                tracing: AuditTracingConfig {
                    enabled: true,
                    include_user_email: false,
                    include_role_source_id: true,
                },
            },
            maintenance_mode: MaintenanceMode::Off,
        }
    }
}

impl DynAppConfig {
    pub fn warehouse_prefix(&self, warehouse_id: WarehouseId) -> String {
        self.prefix_template
            .replace("{warehouse_id}", warehouse_id.to_string().as_str())
    }

    pub fn tabular_expiration_delay(&self) -> chrono::Duration {
        self.default_tabular_expiration_delay_seconds
    }

    /// Is any authentication active? Used by /info to reject anonymous.
    pub fn authn_enabled(&self) -> bool {
        self.openid_provider_uri.is_some()
            || !self.openid_providers.is_empty()
            || self.enable_kubernetes_authentication
    }

    /// Does the UI have an SSO target? Used by the UI config.
    pub fn ui_login_enabled(&self) -> bool {
        self.openid_provider_uri.is_some()
    }

    /// Helper for common conversion of optional page size to `i64`.
    pub fn page_size_or_pagination_max(&self, page_size: Option<i64>) -> i64 {
        page_size.map_or(self.pagination_size_max.into(), |i| {
            i.clamp(1, self.pagination_size_max.into())
        })
    }

    pub fn page_size_or_pagination_default(&self, page_size: Option<i64>) -> i64 {
        page_size
            .unwrap_or(self.pagination_size_default.into())
            .clamp(1, self.pagination_size_max.into())
    }
}

#[derive(Debug, Clone, Serialize, Deserialize, PartialEq)]
pub struct ReservedNamespaces(HashSet<String>);
impl Deref for ReservedNamespaces {
    type Target = HashSet<String>;

    fn deref(&self) -> &Self::Target {
        &self.0
    }
}

impl DerefMut for ReservedNamespaces {
    fn deref_mut(&mut self) -> &mut Self::Target {
        &mut self.0
    }
}

impl FromStr for ReservedNamespaces {
    type Err = Infallible;

    fn from_str(s: &str) -> Result<Self, Self::Err> {
        Ok(ReservedNamespaces(
            s.split(',').map(str::to_string).collect(),
        ))
    }
}

fn deserialize_reserved_namespaces<'de, D>(deserializer: D) -> Result<ReservedNamespaces, D::Error>
where
    D: Deserializer<'de>,
{
    let buf = String::deserialize(deserializer)?;

    ReservedNamespaces::from_str(&buf).map_err(serde::de::Error::custom)
}

fn serialize_reserved_namespaces<S>(
    value: &ReservedNamespaces,
    serializer: S,
) -> Result<S::Ok, S::Error>
where
    S: serde::Serializer,
{
    value.0.iter().join(",").serialize(serializer)
}

/// Deserialize a comma-separated string or a sequence into `Vec<String>`.
#[cfg(test)]
#[allow(clippy::result_large_err)]
mod test {
    use std::net::Ipv6Addr;

    #[allow(unused_imports)]
    use super::*;

    #[test]
    fn test_authz_backend_default() {
        let config = get_config();
        assert_eq!(config.authz_backend, AuthZBackend::AllowAll);
    }

    #[test]
    fn test_external_authz_backend() {
        figment::Jail::expect_with(|jail| {
            jail.set_env("LAKEKEEPER_TEST__AUTHZ_BACKEND", "my-authz");
            let config = get_config();
            assert_eq!(
                config.authz_backend,
                AuthZBackend::External("my-authz".to_string())
            );
            Ok(())
        });
    }

    #[test]
    fn test_default_project_id_unset_is_none() {
        assert_eq!(get_config().default_project_id, None);
    }

    #[test]
    fn test_default_project_id_parsed_from_env() {
        figment::Jail::expect_with(|jail| {
            jail.set_env(
                "LAKEKEEPER_TEST__DEFAULT_PROJECT_ID",
                "019fc668-050d-7491-8743-55b537c7c4af",
            );
            let config = get_config();
            assert_eq!(
                config.default_project_id,
                Some(
                    ProjectId::try_new("019fc668-050d-7491-8743-55b537c7c4af".to_string()).unwrap()
                )
            );
            Ok(())
        });
    }

    #[test]
    fn single_project_is_off_by_default_and_parsed_from_env() {
        figment::Jail::expect_with(|jail| {
            assert!(!get_config().single_project);
            jail.set_env("LAKEKEEPER_TEST__SINGLE_PROJECT", "true");
            assert!(get_config().single_project);
            Ok(())
        });
    }

    #[test]
    #[should_panic(
        expected = "LAKEKEEPER__SINGLE_PROJECT is true, but LAKEKEEPER__ENABLE_DEFAULT_PROJECT is false"
    )]
    fn single_project_requires_the_default_project() {
        figment::Jail::expect_with(|jail| {
            jail.set_env("LAKEKEEPER_TEST__SINGLE_PROJECT", "true");
            jail.set_env("LAKEKEEPER_TEST__ENABLE_DEFAULT_PROJECT", "false");
            let _config = get_config();
            Ok(())
        });
    }

    #[test]
    fn test_resolve_default_project_id_falls_back_to_nil() {
        // enable_default_project=true, no explicit id -> NIL uuid (unchanged behaviour).
        let config = DynAppConfig {
            enable_default_project: true,
            default_project_id: None,
            ..Default::default()
        };
        assert_eq!(
            resolve_default_project_id(&config).map(|p| p.to_string()),
            Some(uuid::Uuid::nil().to_string())
        );
    }

    #[test]
    fn test_resolve_default_project_id_uses_configured_value() {
        let pid = ProjectId::try_new("019fc668-050d-7491-8743-55b537c7c4af".to_string()).unwrap();
        let config = DynAppConfig {
            enable_default_project: true,
            default_project_id: Some(pid.clone()),
            ..Default::default()
        };
        assert_eq!(resolve_default_project_id(&config), Some(Arc::new(pid)));
    }

    #[test]
    fn test_resolve_default_project_id_disabled_is_none() {
        // A configured id is ignored when the default project is disabled.
        let config = DynAppConfig {
            enable_default_project: false,
            default_project_id: Some(
                ProjectId::try_new("019fc668-050d-7491-8743-55b537c7c4af".to_string()).unwrap(),
            ),
            ..Default::default()
        };
        assert_eq!(resolve_default_project_id(&config), None);
    }

    #[test]
    fn scim_config_defaults() {
        figment::Jail::expect_with(|_jail| {
            let config = get_config();
            assert!(!config.scim.enabled);
            assert_eq!(config.scim.idp_id, "oidc");
            assert_eq!(config.scim.provider_id.as_str(), "scim");
            assert_eq!(
                config.scim.subject_attribute,
                ScimSubjectAttribute::ExternalId
            );
            assert_eq!(config.scim.token, None);
            assert_eq!(config.scim.token_file, None);
            assert_eq!(config.scim.project_id, None);
            Ok(())
        });
    }

    #[test]
    fn scim_config_maps_env_vars() {
        figment::Jail::expect_with(|jail| {
            jail.set_env("LAKEKEEPER_TEST__SCIM__ENABLED", "true");
            jail.set_env("LAKEKEEPER_TEST__SCIM__TOKEN", "secret");
            jail.set_env("LAKEKEEPER_TEST__SCIM__IDP_ID", "okta");
            jail.set_env("LAKEKEEPER_TEST__SCIM__PROVIDER_ID", "okta-scim");
            jail.set_env("LAKEKEEPER_TEST__SCIM__SUBJECT_ATTRIBUTE", "user_name");
            let config = get_config();
            assert!(config.scim.enabled);
            assert_eq!(config.scim.token.as_deref(), Some("secret"));
            assert_eq!(config.scim.idp_id, "okta");
            assert_eq!(config.scim.provider_id.as_str(), "okta-scim");
            assert_eq!(
                config.scim.subject_attribute,
                ScimSubjectAttribute::UserName
            );
            Ok(())
        });
    }

    #[test]
    #[should_panic(expected = "LAKEKEEPER__SCIM__TOKEN")]
    fn scim_config_requires_a_token_when_enabled() {
        figment::Jail::expect_with(|jail| {
            jail.set_env("LAKEKEEPER_TEST__SCIM__ENABLED", "true");
            let _config = get_config();
            Ok(())
        });
    }

    #[test]
    #[should_panic(
        expected = "exactly one of LAKEKEEPER__SCIM__TOKEN or LAKEKEEPER__SCIM__TOKEN_FILE"
    )]
    fn scim_config_rejects_both_token_sources() {
        figment::Jail::expect_with(|jail| {
            jail.set_env("LAKEKEEPER_TEST__SCIM__ENABLED", "true");
            jail.set_env("LAKEKEEPER_TEST__SCIM__TOKEN", "secret");
            std::fs::write("token.txt", "file-secret").unwrap();
            jail.set_env("LAKEKEEPER_TEST__SCIM__TOKEN_FILE", "token.txt");
            let _config = get_config();
            Ok(())
        });
    }

    #[test]
    #[should_panic(expected = "must not be the reserved `lakekeeper`")]
    fn scim_config_rejects_lakekeeper_provider_id() {
        figment::Jail::expect_with(|jail| {
            jail.set_env("LAKEKEEPER_TEST__SCIM__ENABLED", "true");
            jail.set_env("LAKEKEEPER_TEST__SCIM__TOKEN", "secret");
            jail.set_env("LAKEKEEPER_TEST__SCIM__PROVIDER_ID", "lakekeeper");
            let _config = get_config();
            Ok(())
        });
    }

    #[test]
    #[should_panic(expected = "must not be the reserved `system`")]
    fn scim_config_rejects_system_provider_id() {
        figment::Jail::expect_with(|jail| {
            jail.set_env("LAKEKEEPER_TEST__SCIM__ENABLED", "true");
            jail.set_env("LAKEKEEPER_TEST__SCIM__TOKEN", "secret");
            jail.set_env("LAKEKEEPER_TEST__SCIM__PROVIDER_ID", "system");
            let _config = get_config();
            Ok(())
        });
    }

    #[test]
    fn scim_config_reads_trimmed_token_file() {
        figment::Jail::expect_with(|jail| {
            std::fs::write("scim-token.txt", "  file-secret  \n").unwrap();
            jail.set_env("LAKEKEEPER_TEST__SCIM__ENABLED", "true");
            jail.set_env("LAKEKEEPER_TEST__SCIM__TOKEN_FILE", "scim-token.txt");
            let project =
                ProjectId::try_new("019fc668-050d-7491-8743-55b537c7c4af".to_string()).unwrap();
            let config = get_config();
            let runtime = config
                .scim
                .resolve_runtime(Some(Arc::new(project.clone())))
                .unwrap()
                .unwrap();
            assert_eq!(runtime.token.as_ref(), "file-secret");
            assert_eq!(runtime.project_id, Arc::new(project));
            assert_eq!(runtime.idp_id, "oidc");
            assert_eq!(runtime.provider_id.as_str(), "scim");
            assert_eq!(runtime.subject_attribute, ScimSubjectAttribute::ExternalId);
            Ok(())
        });
    }

    #[test]
    #[should_panic(expected = "must be a regular file")]
    fn scim_config_rejects_non_regular_token_file() {
        figment::Jail::expect_with(|jail| {
            std::fs::create_dir("scim-token-dir").unwrap();
            jail.set_env("LAKEKEEPER_TEST__SCIM__ENABLED", "true");
            jail.set_env("LAKEKEEPER_TEST__SCIM__TOKEN_FILE", "scim-token-dir");
            let _config = get_config();
            Ok(())
        });
    }

    #[test]
    #[should_panic(expected = "exceeds the maximum size")]
    fn scim_config_rejects_oversized_token_file() {
        figment::Jail::expect_with(|jail| {
            let oversized = "a".repeat(usize::try_from(MAX_SCIM_TOKEN_FILE_BYTES).unwrap() + 1);
            std::fs::write("scim-token-large.txt", oversized).unwrap();
            jail.set_env("LAKEKEEPER_TEST__SCIM__ENABLED", "true");
            jail.set_env("LAKEKEEPER_TEST__SCIM__TOKEN_FILE", "scim-token-large.txt");
            let _config = get_config();
            Ok(())
        });
    }

    #[test]
    #[should_panic(expected = "no target project is available for SCIM groups")]
    fn scim_config_requires_a_project_when_default_project_disabled() {
        figment::Jail::expect_with(|jail| {
            jail.set_env("LAKEKEEPER_TEST__SCIM__ENABLED", "true");
            jail.set_env("LAKEKEEPER_TEST__SCIM__TOKEN", "secret");
            jail.set_env("LAKEKEEPER_TEST__ENABLE_DEFAULT_PROJECT", "false");
            let _config = get_config();
            Ok(())
        });
    }

    #[test]
    fn scim_config_debug_redacts_token() {
        let config = ScimConfig {
            enabled: true,
            token: Some("super-secret".to_string()),
            ..ScimConfig::default()
        };
        let debug = format!("{config:?}");
        assert!(!debug.contains("super-secret"));
        assert!(debug.contains("<redacted>"));
    }

    #[test]
    fn test_allow_all_authz_backend() {
        figment::Jail::expect_with(|jail| {
            jail.set_env("LAKEKEEPER_TEST__AUTHZ_BACKEND", "allowall");
            let config = get_config();
            assert_eq!(config.authz_backend, AuthZBackend::AllowAll);
            Ok(())
        });
        figment::Jail::expect_with(|jail| {
            jail.set_env("LAKEKEEPER_TEST__AUTHZ_BACKEND", "AllowAll");
            let config = get_config();
            assert_eq!(config.authz_backend, AuthZBackend::AllowAll);
            Ok(())
        });
        figment::Jail::expect_with(|jail| {
            jail.set_env("LAKEKEEPER_TEST__AUTHZ_BACKEND", "ALLOWALL");
            let config = get_config();
            assert_eq!(config.authz_backend, AuthZBackend::AllowAll);
            Ok(())
        });
        figment::Jail::expect_with(|jail| {
            jail.set_env("LAKEKEEPER_TEST__AUTHZ_BACKEND", "allow-all");
            let config = get_config();
            assert_eq!(config.authz_backend, AuthZBackend::AllowAll);
            Ok(())
        });
    }

    #[test]
    fn test_kubernetes_subject_source() {
        assert_eq!(
            DynAppConfig::default().kubernetes_authentication_subject_source,
            KubernetesSubjectSource::Uid
        );
        figment::Jail::expect_with(|jail| {
            jail.set_env(
                "LAKEKEEPER_TEST__KUBERNETES_AUTHENTICATION_SUBJECT_SOURCE",
                "username",
            );
            assert_eq!(
                get_config().kubernetes_authentication_subject_source,
                KubernetesSubjectSource::Username
            );
            Ok(())
        });
        figment::Jail::expect_with(|jail| {
            jail.set_env(
                "LAKEKEEPER_TEST__KUBERNETES_AUTHENTICATION_SUBJECT_SOURCE",
                "uid",
            );
            assert_eq!(
                get_config().kubernetes_authentication_subject_source,
                KubernetesSubjectSource::Uid
            );
            Ok(())
        });
    }

    #[test]
    fn test_instance_admins_default_empty() {
        assert!(DynAppConfig::default().instance_admins.is_empty());
    }

    #[test]
    fn test_instance_admins_parses_json_array() {
        figment::Jail::expect_with(|jail| {
            jail.set_env(
                "LAKEKEEPER_TEST__INSTANCE_ADMINS",
                r#"["oidc~alice","kubernetes~system:serviceaccount:lk:op"]"#,
            );
            let config = get_config();
            assert_eq!(config.instance_admins.len(), 2);
            assert!(
                config
                    .instance_admins
                    .contains(&UserId::try_from("oidc~alice").unwrap())
            );
            assert!(config.instance_admins.contains(
                &UserId::try_from("kubernetes~system:serviceaccount:lk:op").unwrap(),
            ));
            Ok(())
        });
    }

    #[test]
    fn test_instance_admins_single_element() {
        figment::Jail::expect_with(|jail| {
            jail.set_env("LAKEKEEPER_TEST__INSTANCE_ADMINS", r#"["oidc~solo"]"#);
            let config = get_config();
            assert_eq!(config.instance_admins.len(), 1);
            assert!(
                config
                    .instance_admins
                    .contains(&UserId::try_from("oidc~solo").unwrap())
            );
            Ok(())
        });
    }

    #[test]
    fn test_instance_admins_accepts_whitespace_in_array() {
        figment::Jail::expect_with(|jail| {
            jail.set_env(
                "LAKEKEEPER_TEST__INSTANCE_ADMINS",
                r#"[ "oidc~alice" ,  "oidc~bob" ]"#,
            );
            let config = get_config();
            assert_eq!(config.instance_admins.len(), 2);
            Ok(())
        });
    }

    #[test]
    fn test_instance_admins_rejects_bare_string() {
        // `FOO=oidc~alice` must NOT parse as a single-element admin list:
        // figment reads it as a scalar string, not a sequence. Operators
        // must use the inline-array form (`["..."]`) even for one admin.
        figment::Jail::expect_with(|jail| {
            jail.set_env("LAKEKEEPER_TEST__INSTANCE_ADMINS", "oidc~alice");
            let defaults = figment::providers::Serialized::defaults(DynAppConfig::default());
            let env = figment::providers::Env::prefixed("LAKEKEEPER_TEST__").split("__");
            let result = figment::Figment::from(defaults)
                .merge(env)
                .extract::<DynAppConfig>();
            assert!(
                result.is_err(),
                "bare string must not be accepted as a single-element list, got {result:?}",
            );
            Ok(())
        });
    }

    #[test]
    fn test_maintenance_mode_default_off() {
        let config = get_config();
        assert_eq!(config.maintenance_mode, MaintenanceMode::Off);
        assert!(!config.maintenance_mode.is_read_only());
    }

    #[test]
    fn test_maintenance_mode_read_only_via_env() {
        figment::Jail::expect_with(|jail| {
            jail.set_env("LAKEKEEPER_TEST__MAINTENANCE_MODE", "read-only");
            let config = get_config();
            assert_eq!(config.maintenance_mode, MaintenanceMode::ReadOnly);
            assert!(config.maintenance_mode.is_read_only());
            Ok(())
        });
    }

    #[test]
    fn test_maintenance_mode_off_via_env() {
        figment::Jail::expect_with(|jail| {
            jail.set_env("LAKEKEEPER_TEST__MAINTENANCE_MODE", "off");
            let config = get_config();
            assert_eq!(config.maintenance_mode, MaintenanceMode::Off);
            Ok(())
        });
    }

    #[test]
    fn test_instance_admins_rejects_missing_idp_prefix() {
        figment::Jail::expect_with(|jail| {
            jail.set_env("LAKEKEEPER_TEST__INSTANCE_ADMINS", r#"["no-idp-prefix"]"#);
            let defaults = figment::providers::Serialized::defaults(DynAppConfig::default());
            let env = figment::providers::Env::prefixed("LAKEKEEPER_TEST__").split("__");
            let result = figment::Figment::from(defaults)
                .merge(env)
                .extract::<DynAppConfig>();
            assert!(
                result.is_err(),
                "expected parsing to fail for user id without idp prefix, got {result:?}",
            );
            Ok(())
        });
    }

    #[test]
    fn test_base_uri_trailing_slash_stripped() {
        figment::Jail::expect_with(|jail| {
            jail.set_env("LAKEKEEPER_TEST__BASE_URI", "https://localhost:8181/a/b/");
            let config = get_config();
            assert_eq!(
                config.base_uri.as_ref().unwrap().to_string(),
                "https://localhost:8181/a/b/"
            );
            assert_eq!(config.base_uri.as_ref().unwrap().path(), "/a/b/");
            Ok(())
        });
        figment::Jail::expect_with(|jail| {
            jail.set_env("LAKEKEEPER_TEST__BASE_URI", "https://localhost:8181/a/b");
            let config = get_config();
            assert_eq!(
                config.base_uri.as_ref().unwrap().to_string(),
                "https://localhost:8181/a/b/"
            );
            assert_eq!(config.base_uri.as_ref().unwrap().path(), "/a/b/");
            Ok(())
        });
        figment::Jail::expect_with(|jail| {
            jail.set_env("LAKEKEEPER_TEST__BASE_URI", "https://localhost:8181");
            let config = get_config();
            assert_eq!(
                config.base_uri.as_ref().unwrap().to_string(),
                "https://localhost:8181/"
            );
            assert_eq!(config.base_uri.as_ref().unwrap().path(), "/");
            Ok(())
        });
    }

    #[test]
    fn test_wildcard_allow_origin() {
        figment::Jail::expect_with(|jail| {
            jail.set_env("LAKEKEEPER_TEST__ALLOW_ORIGIN", "*");
            let config = get_config();
            assert_eq!(
                config.allow_origin,
                Some(vec![HeaderValue::from_str("*").unwrap()])
            );
            Ok(())
        });
    }

    #[test]
    fn test_single_audience() {
        figment::Jail::expect_with(|jail| {
            jail.set_env("LAKEKEEPER_TEST__OPENID_AUDIENCE", "abc");
            let config = get_config();
            assert_eq!(config.openid_audience, Some(vec!["abc".to_string()]));
            Ok(())
        });
    }

    #[test]
    fn test_audience_only_numbers() {
        figment::Jail::expect_with(|jail| {
            jail.set_env("LAKEKEEPER_TEST__OPENID_AUDIENCE", "123456");
            let config = get_config();
            assert_eq!(config.openid_audience, Some(vec!["123456".to_string()]));
            Ok(())
        });
    }

    #[test]
    fn test_multiple_allow_origin() {
        figment::Jail::expect_with(|jail| {
            jail.set_env(
                "LAKEKEEPER_TEST__ALLOW_ORIGIN",
                "http://localhost,http://example.com",
            );
            let config = get_config();
            assert_eq!(
                config.allow_origin,
                Some(vec![
                    HeaderValue::from_str("http://localhost").unwrap(),
                    HeaderValue::from_str("http://example.com").unwrap()
                ])
            );
            Ok(())
        });
    }

    #[test]
    fn test_default() {
        let _ = &CONFIG.base_uri;
    }

    #[test]
    fn test_queue_config() {
        figment::Jail::expect_with(|jail| {
            jail.set_env("LAKEKEEPER_TEST__TASK_POLL_INTERVAL", "5s");
            let config = get_config();
            assert_eq!(config.task_poll_interval, Duration::from_secs(5));
            Ok(())
        });
    }

    #[test]
    fn reserved_namespaces_should_contains_default_values() {
        assert!(CONFIG.reserved_namespaces.contains("system"));
        assert!(CONFIG.reserved_namespaces.contains("examples"));
    }

    #[test]
    fn task_drain_settings_default_to_off() {
        figment::Jail::expect_with(|_jail| {
            let config = get_config();
            assert_eq!(config.task_drain_timeout, Duration::ZERO);
            assert_eq!(config.task_idle_exit_after, None);
            assert_eq!(config.task_max_lifetime, None);
            Ok(())
        });
    }

    #[test]
    fn task_drain_settings_from_env() {
        figment::Jail::expect_with(|jail| {
            jail.set_env("LAKEKEEPER_TEST__SERVE_HTTP_API", "false");
            jail.set_env("LAKEKEEPER_TEST__TASK_DRAIN_TIMEOUT", "90s");
            jail.set_env("LAKEKEEPER_TEST__TASK_IDLE_EXIT_AFTER", "180s");
            jail.set_env("LAKEKEEPER_TEST__TASK_MAX_LIFETIME", "3600000ms");
            let config = get_config();
            assert_eq!(config.task_drain_timeout, Duration::from_secs(90));
            assert_eq!(config.task_idle_exit_after, Some(Duration::from_secs(180)));
            assert_eq!(config.task_max_lifetime, Some(Duration::from_secs(3600)));
            Ok(())
        });
    }

    #[test]
    #[should_panic(
        expected = "LAKEKEEPER__TASK_IDLE_EXIT_AFTER is set, but this process serves the HTTP API"
    )]
    fn task_idle_exit_is_rejected_with_the_http_api() {
        figment::Jail::expect_with(|jail| {
            jail.set_env("LAKEKEEPER_TEST__TASK_IDLE_EXIT_AFTER", "180s");
            let _config = get_config();
            Ok(())
        });
    }

    #[test]
    #[should_panic(
        expected = "LAKEKEEPER__TASK_MAX_LIFETIME is set, but this process serves the HTTP API"
    )]
    fn task_max_lifetime_is_rejected_with_the_http_api() {
        figment::Jail::expect_with(|jail| {
            jail.set_env("LAKEKEEPER_TEST__TASK_MAX_LIFETIME", "3600s");
            let _config = get_config();
            Ok(())
        });
    }

    #[test]
    #[should_panic(expected = "LAKEKEEPER__TASK_IDLE_EXIT_AFTER must be greater than 0")]
    fn task_idle_exit_of_zero_is_rejected() {
        figment::Jail::expect_with(|jail| {
            jail.set_env("LAKEKEEPER_TEST__SERVE_HTTP_API", "false");
            jail.set_env("LAKEKEEPER_TEST__TASK_IDLE_EXIT_AFTER", "0s");
            let _config = get_config();
            Ok(())
        });
    }

    #[test]
    #[should_panic(expected = "LAKEKEEPER__TASK_MAX_LIFETIME must be greater than 0")]
    fn task_max_lifetime_of_zero_is_rejected() {
        figment::Jail::expect_with(|jail| {
            jail.set_env("LAKEKEEPER_TEST__SERVE_HTTP_API", "false");
            jail.set_env("LAKEKEEPER_TEST__TASK_MAX_LIFETIME", "0ms");
            let _config = get_config();
            Ok(())
        });
    }

    #[test]
    fn test_task_queue_config_millis() {
        figment::Jail::expect_with(|jail| {
            jail.set_env("LAKEKEEPER_TEST__TASK_POLL_INTERVAL", "5ms");
            let config = get_config();
            assert_eq!(
                config.task_poll_interval,
                std::time::Duration::from_millis(5)
            );
            Ok(())
        });
    }

    #[test]
    fn test_task_queue_config_seconds() {
        figment::Jail::expect_with(|jail| {
            jail.set_env("LAKEKEEPER_TEST__TASK_POLL_INTERVAL", "5s");
            let config = get_config();
            assert_eq!(config.task_poll_interval, std::time::Duration::from_secs(5));
            Ok(())
        });
    }

    #[test]
    fn test_task_queue_config_legacy_seconds() {
        figment::Jail::expect_with(|jail| {
            jail.set_env("LAKEKEEPER_TEST__TASK_POLL_INTERVAL", "\"5\"");
            let config = get_config();
            assert_eq!(config.task_poll_interval, std::time::Duration::from_secs(5));
            Ok(())
        });
    }

    #[test]
    fn test_bind_ip_address_v4_all() {
        figment::Jail::expect_with(|jail| {
            jail.set_env("LAKEKEEPER_TEST__BIND_IP", "0.0.0.0");
            let config = get_config();
            assert_eq!(config.bind_ip, IpAddr::V4(Ipv4Addr::UNSPECIFIED));
            Ok(())
        });
    }

    #[test]
    fn test_bind_ip_address_v4_localhost() {
        figment::Jail::expect_with(|jail| {
            jail.set_env("LAKEKEEPER_TEST__BIND_IP", "127.0.0.1");
            let config = get_config();
            assert_eq!(config.bind_ip, IpAddr::V4(Ipv4Addr::LOCALHOST));
            Ok(())
        });
    }

    #[test]
    fn test_bind_ip_address_v6_loopback() {
        figment::Jail::expect_with(|jail| {
            jail.set_env("LAKEKEEPER_TEST__BIND_IP", "::1");
            let config = get_config();
            assert_eq!(config.bind_ip, IpAddr::V6(Ipv6Addr::LOCALHOST));
            Ok(())
        });
    }

    #[test]
    fn test_bind_ip_address_v6_all() {
        figment::Jail::expect_with(|jail| {
            jail.set_env("LAKEKEEPER_TEST__BIND_IP", "::");
            let config = get_config();
            assert_eq!(config.bind_ip, IpAddr::V6(Ipv6Addr::UNSPECIFIED));
            Ok(())
        });
    }

    #[test]
    fn test_legacy_service_account_acceptance() {
        figment::Jail::expect_with(|jail| {
            jail.set_env(
                "LAKEKEEPER_TEST__KUBERNETES_AUTHENTICATION_ACCEPT_LEGACY_SERVICEACCOUNT",
                "true",
            );
            let config = get_config();
            assert!(config.kubernetes_authentication_accept_legacy_serviceaccount);
            Ok(())
        });
    }

    #[test]
    fn test_s3_disable_system_credentials() {
        figment::Jail::expect_with(|jail| {
            jail.set_env("LAKEKEEPER_TEST__ENABLE_AWS_SYSTEM_CREDENTIALS", "true");
            let config = get_config();
            assert!(config.enable_aws_system_credentials);
            assert!(!config.s3_enable_direct_system_credentials);
            Ok(())
        });
    }

    #[test]
    fn test_use_x_forwarded_headers() {
        figment::Jail::expect_with(|jail| {
            jail.set_env("LAKEKEEPER_TEST__USE_X_FORWARDED_HEADERS", "true");
            let config = get_config();
            assert!(config.use_x_forwarded_headers);
            Ok(())
        });

        figment::Jail::expect_with(|jail| {
            jail.set_env("LAKEKEEPER_TEST__USE_X_FORWARDED_HEADERS", "false");
            let config = get_config();
            assert!(!config.use_x_forwarded_headers);
            Ok(())
        });
    }

    #[test]
    fn test_disable_storage_validation() {
        figment::Jail::expect_with(|jail| {
            jail.set_env("LAKEKEEPER_TEST__SKIP_STORAGE_VALIDATION", "true");
            let config = get_config();
            assert!(config.skip_storage_validation);
            Ok(())
        });

        figment::Jail::expect_with(|jail| {
            jail.set_env("LAKEKEEPER_TEST__SKIP_STORAGE_VALIDATION", "false");
            let config = get_config();
            assert!(!config.skip_storage_validation);
            Ok(())
        });
    }

    #[test]
    fn test_debug_log_request_bodies() {
        // Test default value (should be false)
        figment::Jail::expect_with(|_jail| {
            let config = get_config();
            assert!(!config.debug.log_request_bodies);
            Ok(())
        });

        // Test setting to true
        figment::Jail::expect_with(|jail| {
            jail.set_env("LAKEKEEPER_TEST__DEBUG__LOG_REQUEST_BODIES", "true");
            let config = get_config();
            assert!(config.debug.log_request_bodies);
            Ok(())
        });

        // Test setting to false explicitly
        figment::Jail::expect_with(|jail| {
            jail.set_env("LAKEKEEPER_TEST__DEBUG__LOG_REQUEST_BODIES", "false");
            let config = get_config();
            assert!(!config.debug.log_request_bodies);
            Ok(())
        });
    }

    #[test]
    fn test_debug_log_authorization_header() {
        // Test default value (should be false)
        figment::Jail::expect_with(|_jail| {
            let config = get_config();
            assert!(!config.debug.log_authorization_header);
            Ok(())
        });

        // Test setting to true
        figment::Jail::expect_with(|jail| {
            jail.set_env("LAKEKEEPER_TEST__DEBUG__LOG_AUTHORIZATION_HEADER", "true");
            let config = get_config();
            assert!(config.debug.log_authorization_header);
            Ok(())
        });

        // Test setting to false explicitly
        figment::Jail::expect_with(|jail| {
            jail.set_env("LAKEKEEPER_TEST__DEBUG__LOG_AUTHORIZATION_HEADER", "false");
            let config = get_config();
            assert!(!config.debug.log_authorization_header);
            Ok(())
        });
    }

    #[test]
    fn cache_invalidation_settings() {
        figment::Jail::expect_with(|_jail| {
            let config = get_config();
            assert!(config.cache.invalidation.enabled);
            assert!(config.cache.invalidation.recording_enabled);
            assert_eq!(
                config.cache.invalidation.poll_interval,
                Duration::from_secs(1)
            );
            assert_eq!(
                config.cache.invalidation.reevict_grace,
                Duration::from_secs(10)
            );
            Ok(())
        });

        figment::Jail::expect_with(|jail| {
            jail.set_env("LAKEKEEPER_TEST__CACHE__INVALIDATION__ENABLED", "false");
            jail.set_env(
                "LAKEKEEPER_TEST__CACHE__INVALIDATION__POLL_INTERVAL",
                "PT0.5S",
            );
            jail.set_env(
                "LAKEKEEPER_TEST__CACHE__INVALIDATION__REEVICT_GRACE",
                "PT30S",
            );
            let config = get_config();
            assert!(!config.cache.invalidation.enabled);
            assert_eq!(
                config.cache.invalidation.poll_interval,
                Duration::from_millis(500)
            );
            assert_eq!(
                config.cache.invalidation.reevict_grace,
                Duration::from_secs(30)
            );
            Ok(())
        });

        figment::Jail::expect_with(|jail| {
            jail.set_env(
                "LAKEKEEPER_TEST__CACHE__INVALIDATION__REEVICT_GRACE",
                "PT10M",
            );
            assert_eq!(
                get_config().cache.invalidation.reevict_grace,
                Duration::from_secs(60)
            );
            Ok(())
        });

        // The poll interval is kept between 100 ms and 60 s.
        for (set, expected) in [
            ("PT0.01S", Duration::from_millis(100)),
            ("PT5M", Duration::from_secs(60)),
        ] {
            figment::Jail::expect_with(|jail| {
                jail.set_env("LAKEKEEPER_TEST__CACHE__INVALIDATION__POLL_INTERVAL", set);
                assert_eq!(get_config().cache.invalidation.poll_interval, expected);
                Ok(())
            });
        }
    }

    #[test]
    fn test_authentication_cache() {
        figment::Jail::expect_with(|_jail| {
            let config = get_config();
            assert_eq!(config.cache.authentication, AuthenticationCache::default());
            let limes = config.cache.authentication.to_limes();
            assert_eq!(
                format!("{limes:?}"),
                "CacheConfig { time_to_live: 30s, max_bytes: 67108864 }"
            );
            Ok(())
        });

        figment::Jail::expect_with(|jail| {
            jail.set_env("LAKEKEEPER_TEST__CACHE__AUTHENTICATION__ENABLED", "false");
            let config = get_config();
            let limes = config.cache.authentication.to_limes();
            assert_eq!(
                format!("{limes:?}"),
                "CacheConfig { time_to_live: 0ns, max_bytes: 67108864 }"
            );
            Ok(())
        });

        figment::Jail::expect_with(|jail| {
            jail.set_env(
                "LAKEKEEPER_TEST__CACHE__AUTHENTICATION__TIME_TO_LIVE_SECS",
                "3600",
            );
            jail.set_env(
                "LAKEKEEPER_TEST__CACHE__AUTHENTICATION__MEMORY_LIMIT_BYTES",
                "16777216",
            );
            let config = get_config();
            assert_eq!(
                config.cache.authentication,
                AuthenticationCache {
                    enabled: true,
                    time_to_live_secs: 300,
                    memory_limit_bytes: 16 * 1024 * 1024,
                }
            );
            Ok(())
        });

        // A time to live or a memory limit of zero turns the cache off.
        for (key, expected) in [
            (
                "LAKEKEEPER_TEST__CACHE__AUTHENTICATION__TIME_TO_LIVE_SECS",
                "CacheConfig { time_to_live: 0ns, max_bytes: 67108864 }",
            ),
            (
                "LAKEKEEPER_TEST__CACHE__AUTHENTICATION__MEMORY_LIMIT_BYTES",
                "CacheConfig { time_to_live: 0ns, max_bytes: 0 }",
            ),
        ] {
            figment::Jail::expect_with(|jail| {
                jail.set_env(key, "0");
                let config = get_config();
                assert!(!config.cache.authentication.is_active());
                let limes = config.cache.authentication.to_limes();
                assert_eq!(format!("{limes:?}"), expected);
                Ok(())
            });
        }
    }

    #[test]
    fn test_stc_cache() {
        figment::Jail::expect_with(|_jail| {
            let config = get_config();
            assert!(config.cache.stc.enabled);
            assert_eq!(config.cache.stc.capacity, 10_000);
            Ok(())
        });

        figment::Jail::expect_with(|jail| {
            jail.set_env("LAKEKEEPER_TEST__CACHE__STC__ENABLED", "false");
            let config = get_config();
            assert!(!config.cache.stc.enabled);
            Ok(())
        });

        figment::Jail::expect_with(|jail| {
            jail.set_env("LAKEKEEPER_TEST__CACHE__STC__ENABLED", "true");
            jail.set_env("LAKEKEEPER_TEST__CACHE__STC__CAPACITY", "5000");
            let config = get_config();
            assert!(config.cache.stc.enabled);
            assert_eq!(config.cache.stc.capacity, 5000);
            Ok(())
        });
    }

    #[test]
    fn test_warehouse_cache() {
        figment::Jail::expect_with(|_jail| {
            let config = get_config();
            assert!(config.cache.warehouse.enabled);
            assert_eq!(config.cache.warehouse.capacity, 1000);
            Ok(())
        });

        figment::Jail::expect_with(|jail| {
            jail.set_env("LAKEKEEPER_TEST__CACHE__WAREHOUSE__ENABLED", "false");
            let config = get_config();
            assert!(!config.cache.warehouse.enabled);
            Ok(())
        });

        figment::Jail::expect_with(|jail| {
            jail.set_env("LAKEKEEPER_TEST__CACHE__WAREHOUSE__ENABLED", "true");
            jail.set_env("LAKEKEEPER_TEST__CACHE__WAREHOUSE__CAPACITY", "2000");
            let config = get_config();
            assert!(config.cache.warehouse.enabled);
            assert_eq!(config.cache.warehouse.capacity, 2000);
            Ok(())
        });
    }

    #[test]
    fn test_namespace_cache() {
        figment::Jail::expect_with(|_jail| {
            let config = get_config();
            assert!(config.cache.namespace.enabled);
            assert_eq!(config.cache.namespace.capacity, 1000);
            Ok(())
        });

        figment::Jail::expect_with(|jail| {
            jail.set_env("LAKEKEEPER_TEST__CACHE__NAMESPACE__ENABLED", "false");
            let config = get_config();
            assert!(!config.cache.namespace.enabled);
            Ok(())
        });

        figment::Jail::expect_with(|jail| {
            jail.set_env("LAKEKEEPER_TEST__CACHE__NAMESPACE__ENABLED", "true");
            jail.set_env("LAKEKEEPER_TEST__CACHE__NAMESPACE__CAPACITY", "2000");
            let config = get_config();
            assert!(config.cache.namespace.enabled);
            assert_eq!(config.cache.namespace.capacity, 2000);
            Ok(())
        });
    }

    #[test]
    fn test_role_cache() {
        figment::Jail::expect_with(|_jail| {
            let config = get_config();
            assert!(config.cache.role.enabled);
            assert_eq!(config.cache.role.capacity, 10_000);
            Ok(())
        });

        figment::Jail::expect_with(|jail| {
            jail.set_env("LAKEKEEPER_TEST__CACHE__ROLE__ENABLED", "false");
            let config = get_config();
            assert!(!config.cache.role.enabled);
            Ok(())
        });

        figment::Jail::expect_with(|jail| {
            jail.set_env("LAKEKEEPER_TEST__CACHE__ROLE__ENABLED", "true");
            jail.set_env("LAKEKEEPER_TEST__CACHE__ROLE__CAPACITY", "5000");
            let config = get_config();
            assert!(config.cache.role.enabled);
            assert_eq!(config.cache.role.capacity, 5000);
            Ok(())
        });
    }

    #[test]
    fn test_openid_providers_not_set() {
        figment::Jail::expect_with(|_jail| {
            let config = get_config();
            assert!(config.openid_providers.is_empty());
            Ok(())
        });
    }

    #[test]
    fn test_openid_providers_structured_env() {
        figment::Jail::expect_with(|jail| {
            jail.set_env(
                "LAKEKEEPER_TEST__OPENID_PROVIDERS__OKTA__URI",
                "https://company.okta.com",
            );
            jail.set_env(
                "LAKEKEEPER_TEST__OPENID_PROVIDERS__OKTA__AUDIENCE",
                "lakekeeper,warehouse",
            );
            jail.set_env(
                "LAKEKEEPER_TEST__OPENID_PROVIDERS__OKTA__ADDITIONAL_ISSUERS",
                "https://issuer.example.com",
            );
            jail.set_env("LAKEKEEPER_TEST__OPENID_PROVIDERS__OKTA__SCOPE", "openid");
            jail.set_env(
                "LAKEKEEPER_TEST__OPENID_PROVIDERS__OKTA__SUBJECT_CLAIMS",
                "sub,oid",
            );
            jail.set_env(
                "LAKEKEEPER_TEST__OPENID_PROVIDERS__OKTA__ROLES_CLAIM",
                "resource_access.lakekeeper.roles",
            );
            jail.set_env(
                "LAKEKEEPER_TEST__OPENID_PROVIDERS__OKTA__REQUIRE_CONNECTED_ON_STARTUP",
                "true",
            );

            let config = get_config();
            let provider = config.openid_providers.get("okta").unwrap();
            assert_eq!(provider.uri.as_str(), "https://company.okta.com/");
            assert_eq!(
                provider.audience,
                Some(vec!["lakekeeper".to_string(), "warehouse".to_string()])
            );
            assert_eq!(
                provider.additional_issuers,
                Some(vec!["https://issuer.example.com".to_string()])
            );
            assert_eq!(provider.scope, Some("openid".to_string()));
            assert_eq!(
                provider.subject_claims,
                Some(vec!["sub".to_string(), "oid".to_string()])
            );
            assert_eq!(
                provider.roles_claim,
                Some("resource_access.lakekeeper.roles".to_string())
            );
            assert!(provider.require_connected_on_startup);
            Ok(())
        });
    }

    /// Build the rule a provider's config describes, so the mapping from wire field to
    /// operator is observed rather than assumed.
    fn rule_from_env(kv: &[(&str, &str)]) -> limes::ClaimRule {
        let mut built = None;
        figment::Jail::expect_with(|jail| {
            jail.set_env(format!("{X}__URI"), "https://idp.example.com");
            set_required_claims_env(jail, X, "ORG", kv);
            built = Some(
                get_config().openid_providers["x"].required_claims["org"]
                    .to_rule()
                    .unwrap(),
            );
            Ok(())
        });
        built.unwrap()
    }

    /// The `exists` flag must reach the matcher with the polarity that was configured.
    /// Inverted, `EXISTS=false` admits exactly the tokens it was written to reject — and
    /// asserting only the parsed config field cannot see that.
    #[test]
    fn test_exists_reaches_the_matcher_with_both_polarities() {
        let present = serde_json::json!({ "grp": ["x"] });
        let absent = serde_json::json!({ "other": "y" });

        let must_exist = rule_from_env(&[("CLAIM", "grp"), ("EXISTS", "true")]);
        assert!(must_exist.matches(&present));
        assert!(!must_exist.matches(&absent));

        let must_be_absent = rule_from_env(&[("CLAIM", "grp"), ("EXISTS", "false")]);
        assert!(!must_be_absent.matches(&present));
        assert!(must_be_absent.matches(&absent));
    }

    /// A one-value list cannot tell `ANY_OF` from `ALL_OF`, so the two are pinned with a list
    /// the token only partly satisfies. Wiring `ALL_OF` to `any_of` is a fail-open.
    #[test]
    fn test_any_of_and_all_of_are_not_interchangeable() {
        let any = rule_from_env(&[("CLAIM", "grp"), ("ANY_OF", "[a, b]")]);
        let all = rule_from_env(&[("CLAIM", "grp"), ("ALL_OF", "[a, b]")]);

        let partial = serde_json::json!({ "grp": ["b"] });
        assert!(any.matches(&partial), "any_of holds on one of two");
        assert!(!all.matches(&partial), "all_of must not hold on one of two");

        let complete = serde_json::json!({ "grp": ["a", "b"] });
        assert!(any.matches(&complete));
        assert!(all.matches(&complete));

        let neither = serde_json::json!({ "grp": ["c"] });
        assert!(!any.matches(&neither));
        assert!(!all.matches(&neither));
    }

    /// `NONE_OF` denies on any listed value, not only the first.
    #[test]
    fn test_none_of_denies_every_listed_value() {
        let deny = rule_from_env(&[("CLAIM", "grp"), ("NONE_OF", "[a, b]")]);
        assert!(!deny.matches(&serde_json::json!({ "grp": ["a"] })));
        assert!(!deny.matches(&serde_json::json!({ "grp": ["b"] })));
        assert!(deny.matches(&serde_json::json!({ "grp": ["c"] })));
    }

    /// `whitespace` reaches the separator that splits on any whitespace; every other value is
    /// matched byte-exactly, so a deny split on a space is blind to a tab.
    #[test]
    fn test_separator_whitespace_sentinel() {
        figment::Jail::expect_with(|jail| {
            jail.set_env(format!("{X}__URI"), "https://idp.example.com");
            set_required_claims_env(
                jail,
                X,
                "ORG",
                &[
                    ("CLAIM", "scope"),
                    ("NONE_OF", "[admin]"),
                    ("SEPARATOR", "whitespace"),
                ],
            );
            let config = get_config();
            let rule = config.openid_providers["x"].required_claims["org"]
                .to_rule()
                .unwrap();
            // A tab, a newline and a non-breaking space all delimit.
            for delimiter in [" ", "\t", "\n", "\u{00a0}"] {
                let claims = serde_json::json!({ "scope": format!("openid{delimiter}admin") });
                assert!(!rule.matches(&claims), "{delimiter:?} must delimit");
            }
            assert!(rule.matches(&serde_json::json!({ "scope": "openid superadmin" })));
            Ok(())
        });
    }

    /// A literal separator stays literal, so the same rule written with a space is byte-exact.
    #[test]
    fn test_literal_separator_is_byte_exact() {
        // A grant may still be byte-exact: narrowing it rejects, which is the safe direction.
        let rule = rule_from_env(&[
            ("CLAIM", "scope"),
            ("ALL_OF", "[admin]"),
            ("SEPARATOR", "\" \""),
        ]);
        assert!(rule.matches(&serde_json::json!({ "scope": "openid admin" })));
        assert!(!rule.matches(&serde_json::json!({ "scope": "openid\tadmin" })));
        // A non-whitespace literal is exact in both directions.
        let deny = rule_from_env(&[("CLAIM", "g"), ("NONE_OF", "[admin]"), ("SEPARATOR", ",")]);
        assert!(!deny.matches(&serde_json::json!({ "g": "finance,admin" })));
        assert!(deny.matches(&serde_json::json!({ "g": "finance;admin" })));
    }

    /// A deny split on one whitespace character admits a value delimited by any other, so the
    /// dominated spelling is refused in favour of `SEPARATOR=whitespace`.
    #[test]
    #[should_panic(expected = "Write `SEPARATOR=whitespace`")]
    fn test_whitespace_literal_separator_is_rejected_on_a_deny() {
        figment::Jail::expect_with(|jail| {
            jail.set_env(format!("{X}__URI"), "https://idp.example.com");
            set_required_claims_env(
                jail,
                X,
                "ORG",
                &[
                    ("CLAIM", "scope"),
                    ("NONE_OF", "[admin]"),
                    ("SEPARATOR", "\" \""),
                ],
            );
            let _config = get_config();
            Ok(())
        });
    }

    /// A provider that enforces nothing may be absent at boot without weakening anything.
    #[test]
    fn test_require_connected_on_startup_false_is_allowed_when_unguarded() {
        figment::Jail::expect_with(|jail| {
            jail.set_env(format!("{X}__URI"), "https://idp.example.com");
            jail.set_env(format!("{X}__REQUIRE_CONNECTED_ON_STARTUP"), "false");
            let config = get_config();
            let provider = config.openid_providers.get("x").unwrap();
            assert!(!provider.require_connected_on_startup);
            Ok(())
        });
    }

    /// A guarded provider skipped at boot enforces nothing, and whether another provider
    /// would then admit its tokens is only knowable by connecting — so the pair is refused.
    #[test]
    #[should_panic(expected = "`require_connected_on_startup=false`")]
    fn test_guarded_provider_must_be_connected_on_startup() {
        figment::Jail::expect_with(|jail| {
            jail.set_env(format!("{X}__URI"), "https://idp.example.com");
            jail.set_env(format!("{X}__REQUIRE_CONNECTED_ON_STARTUP"), "false");
            set_required_claims_env(
                jail,
                X,
                "ORG",
                &[("CLAIM", "organizations"), ("ANY_OF", "[tenant-a]")],
            );
            let _config = get_config();
            Ok(())
        });
    }

    /// The same holds when the guard is a scope rather than a rule.
    #[test]
    #[should_panic(expected = "`require_connected_on_startup=false`")]
    fn test_scoped_provider_must_be_connected_on_startup() {
        figment::Jail::expect_with(|jail| {
            jail.set_env(format!("{X}__URI"), "https://idp.example.com");
            jail.set_env(format!("{X}__SCOPE"), "catalog");
            jail.set_env(format!("{X}__REQUIRE_CONNECTED_ON_STARTUP"), "false");
            let _config = get_config();
            Ok(())
        });
    }

    #[test]
    #[should_panic(expected = "Invalid `display_name_template` for OIDC provider 'x'")]
    fn test_malformed_display_name_template_is_refused() {
        figment::Jail::expect_with(|jail| {
            jail.set_env(format!("{X}__URI"), "https://idp.example.com");
            jail.set_env(format!("{X}__DISPLAY_NAME_TEMPLATE"), "Team {Alpha");
            let _config = get_config();
            Ok(())
        });
    }

    #[test]
    #[should_panic(expected = "Invalid `display_name_template` for OIDC provider 'oidc'")]
    fn test_malformed_legacy_display_name_template_is_refused() {
        figment::Jail::expect_with(|jail| {
            jail.set_env(
                "LAKEKEEPER_TEST__OPENID_PROVIDER_URI",
                "https://idp.example.com",
            );
            jail.set_env(
                "LAKEKEEPER_TEST__OPENID_DISPLAY_NAME_TEMPLATE",
                "Team {Alpha",
            );
            let _config = get_config();
            Ok(())
        });
    }

    #[test]
    fn test_openid_provider_require_connected_defaults_to_true() {
        figment::Jail::expect_with(|jail| {
            jail.set_env(
                "LAKEKEEPER_TEST__OPENID_PROVIDERS__OKTA__URI",
                "https://company.okta.com",
            );
            let config = get_config();
            let provider = config.openid_providers.get("okta").unwrap();
            assert!(provider.require_connected_on_startup);
            Ok(())
        });
    }

    fn set_required_claims_env(
        jail: &mut figment::Jail,
        prefix: &str,
        rule: &str,
        kv: &[(&str, &str)],
    ) {
        for (k, v) in kv {
            jail.set_env(format!("{prefix}__REQUIRED_CLAIMS__{rule}__{k}"), v);
        }
    }

    const X: &str = "LAKEKEEPER_TEST__OPENID_PROVIDERS__X";

    #[test]
    fn test_required_claims_structured_env() {
        figment::Jail::expect_with(|jail| {
            jail.set_env(format!("{X}__URI"), "https://idp.example.com");
            set_required_claims_env(
                jail,
                X,
                "ORG",
                &[("CLAIM", "organizations"), ("ANY_OF", "[f648, \"a,b\"]")],
            );
            set_required_claims_env(
                jail,
                X,
                "SCOPES",
                &[
                    ("CLAIM", "scope"),
                    ("SEPARATOR", "\" \""),
                    ("ALL_OF", "[openid]"),
                ],
            );
            set_required_claims_env(
                jail,
                X,
                "NOGRP",
                &[("CLAIM", "groups"), ("EXISTS", "false")],
            );
            // Flat provider.
            jail.set_env(
                "LAKEKEEPER_TEST__OPENID_PROVIDER_URI",
                "https://other.example.com",
            );
            jail.set_env(
                "LAKEKEEPER_TEST__OPENID_REQUIRED_CLAIMS__BLOCK__CLAIM",
                "amr",
            );
            jail.set_env(
                "LAKEKEEPER_TEST__OPENID_REQUIRED_CLAIMS__BLOCK__NONE_OF",
                "[pwd]",
            );

            let config = get_config();
            let rules = &config.openid_providers.get("x").unwrap().required_claims;
            assert_eq!(rules.len(), 3);
            assert_eq!(
                rules["org"],
                ClaimRuleConfig {
                    claim: "organizations".to_string(),
                    separator: None,
                    any_of: Some(vec!["f648".to_string(), "a,b".to_string()]),
                    all_of: None,
                    none_of: None,
                    exists: None,
                }
            );
            assert_eq!(rules["scopes"].separator, Some(" ".to_string()));
            assert_eq!(rules["scopes"].all_of, Some(vec!["openid".to_string()]));
            assert_eq!(rules["nogrp"].exists, Some(false));
            assert_eq!(
                config.openid_required_claims["block"].none_of,
                Some(vec!["pwd".to_string()])
            );
            Ok(())
        });
    }

    #[test]
    #[should_panic(expected = "`separator` has no effect on `exists`")]
    fn test_required_claims_rejects_separator_on_exists() {
        figment::Jail::expect_with(|jail| {
            jail.set_env(format!("{X}__URI"), "https://idp.example.com");
            set_required_claims_env(
                jail,
                X,
                "G",
                &[("CLAIM", "groups"), ("EXISTS", "true"), ("SEPARATOR", ",")],
            );
            let _config = get_config();
            Ok(())
        });
    }

    /// A typo in the container key silently produced zero rules before
    /// `deny_unknown_fields` was set on the provider.
    #[test]
    #[should_panic(expected = "unknown field: found `requiredclaims`")]
    fn test_provider_rejects_unknown_container_key() {
        figment::Jail::expect_with(|jail| {
            jail.set_env(format!("{X}__URI"), "https://idp.example.com");
            jail.set_env(format!("{X}__REQUIREDCLAIMS__ORG__CLAIM"), "organizations");
            let _config = get_config();
            Ok(())
        });
    }

    #[test]
    #[should_panic(expected = "no token could ever satisfy 'read write'")]
    fn test_multi_word_scope_is_rejected_at_startup() {
        figment::Jail::expect_with(|jail| {
            jail.set_env(format!("{X}__URI"), "https://idp.example.com");
            jail.set_env(format!("{X}__SCOPE"), "read write");
            let _config = get_config();
            Ok(())
        });
    }

    #[test]
    #[should_panic(expected = "the rules would never apply")]
    fn test_required_claims_without_primary_provider_are_rejected() {
        figment::Jail::expect_with(|jail| {
            jail.set_env(
                "LAKEKEEPER_TEST__OPENID_REQUIRED_CLAIMS__ORG__CLAIM",
                "organizations",
            );
            jail.set_env(
                "LAKEKEEPER_TEST__OPENID_REQUIRED_CLAIMS__ORG__ANY_OF",
                "[a]",
            );
            let _config = get_config();
            Ok(())
        });
    }

    /// figment types a bare `[0644]` as a number, so rendering it back would not reproduce
    /// what was written. Such values must be quoted rather than silently renormalized.
    #[test]
    #[should_panic(expected = "expected a string, found 644")]
    fn test_required_claims_rejects_unquoted_numeric_value() {
        figment::Jail::expect_with(|jail| {
            jail.set_env(format!("{X}__URI"), "https://idp.example.com");
            set_required_claims_env(jail, X, "T", &[("CLAIM", "tenant"), ("ANY_OF", "[0644]")]);
            let _config = get_config();
            Ok(())
        });
    }

    #[test]
    fn test_required_claims_accepts_quoted_numeric_value() {
        figment::Jail::expect_with(|jail| {
            jail.set_env(format!("{X}__URI"), "https://idp.example.com");
            set_required_claims_env(
                jail,
                X,
                "T",
                &[("CLAIM", "tenant"), ("ANY_OF", "[\"0644\", \"true\"]")],
            );
            let config = get_config();
            assert_eq!(
                config.openid_providers["x"].required_claims["t"].any_of,
                Some(vec!["0644".to_string(), "true".to_string()])
            );
            Ok(())
        });
    }

    #[test]
    #[should_panic(expected = "invalid type: found string \"a\", expected a sequence")]
    fn test_required_claims_rejects_unbracketed_list() {
        figment::Jail::expect_with(|jail| {
            jail.set_env(format!("{X}__URI"), "https://idp.example.com");
            set_required_claims_env(jail, X, "ORG", &[("CLAIM", "org"), ("ANY_OF", "a")]);
            let _config = get_config();
            Ok(())
        });
    }

    #[test]
    #[should_panic(expected = "unknown field: found `anyof`")]
    fn test_required_claims_rejects_unknown_field() {
        figment::Jail::expect_with(|jail| {
            jail.set_env(format!("{X}__URI"), "https://idp.example.com");
            set_required_claims_env(jail, X, "ORG", &[("CLAIM", "org"), ("ANYOF", "[a]")]);
            let _config = get_config();
            Ok(())
        });
    }

    #[test]
    #[should_panic(expected = "exactly one of `any_of`, `all_of`, `none_of`, `exists`")]
    fn test_required_claims_rejects_two_operators() {
        figment::Jail::expect_with(|jail| {
            jail.set_env(format!("{X}__URI"), "https://idp.example.com");
            set_required_claims_env(
                jail,
                X,
                "ORG",
                &[("CLAIM", "org"), ("ANY_OF", "[a]"), ("NONE_OF", "[b]")],
            );
            let _config = get_config();
            Ok(())
        });
    }

    #[test]
    #[should_panic(expected = "exactly one of `any_of`, `all_of`, `none_of`, `exists`")]
    fn test_required_claims_rejects_no_operator() {
        figment::Jail::expect_with(|jail| {
            jail.set_env(format!("{X}__URI"), "https://idp.example.com");
            set_required_claims_env(jail, X, "ORG", &[("CLAIM", "org")]);
            let _config = get_config();
            Ok(())
        });
    }

    #[test]
    #[should_panic(expected = "any_of must not be empty")]
    fn test_required_claims_rejects_empty_list() {
        figment::Jail::expect_with(|jail| {
            jail.set_env(format!("{X}__URI"), "https://idp.example.com");
            set_required_claims_env(jail, X, "ORG", &[("CLAIM", "org"), ("ANY_OF", "[]")]);
            let _config = get_config();
            Ok(())
        });
    }

    #[test]
    #[should_panic(expected = "SEPARATOR='\" \"'")]
    fn test_required_claims_rejects_trimmed_separator_with_hint() {
        figment::Jail::expect_with(|jail| {
            jail.set_env(format!("{X}__URI"), "https://idp.example.com");
            set_required_claims_env(
                jail,
                X,
                "S",
                &[
                    ("CLAIM", "scope"),
                    ("SEPARATOR", " "),
                    ("ALL_OF", "[openid]"),
                ],
            );
            let _config = get_config();
            Ok(())
        });
    }

    #[test]
    #[should_panic(expected = "claim path")]
    fn test_required_claims_rejects_empty_path_segment() {
        figment::Jail::expect_with(|jail| {
            jail.set_env(format!("{X}__URI"), "https://idp.example.com");
            set_required_claims_env(jail, X, "ORG", &[("CLAIM", "a..b"), ("ANY_OF", "[a]")]);
            let _config = get_config();
            Ok(())
        });
    }

    #[test]
    #[should_panic(expected = "rule name must match `[a-z0-9-]+`")]
    fn test_required_claims_rejects_rule_name_with_underscore() {
        figment::Jail::expect_with(|jail| {
            jail.set_env(format!("{X}__URI"), "https://idp.example.com");
            set_required_claims_env(jail, X, "MY_RULE", &[("CLAIM", "org"), ("ANY_OF", "[a]")]);
            let _config = get_config();
            Ok(())
        });
    }

    #[test]
    #[should_panic(expected = "IdP ID must match `[a-z0-9-]+`")]
    fn test_openid_provider_id_rejects_separator() {
        figment::Jail::expect_with(|jail| {
            jail.set_env(
                "LAKEKEEPER_TEST__OPENID_PROVIDERS__OKTA~PROD__URI",
                "https://company.okta.com",
            );
            let _config = get_config();
            Ok(())
        });
    }

    #[test]
    #[should_panic(expected = "IdP ID must match `[a-z0-9-]+`")]
    fn test_openid_provider_id_rejects_underscore() {
        // Underscores were tolerated by the old check but excluded by the new
        // grammar — pin that behavior since the doc still mentioned `my_provider`
        // before the grammar was tightened.
        figment::Jail::expect_with(|jail| {
            jail.set_env(
                "LAKEKEEPER_TEST__OPENID_PROVIDERS__MY_PROVIDER__URI",
                "https://example.com",
            );
            let _config = get_config();
            Ok(())
        });
    }

    #[test]
    #[should_panic(expected = "IdP ID 'kubernetes' is reserved")]
    fn test_openid_provider_id_rejects_kubernetes() {
        figment::Jail::expect_with(|jail| {
            jail.set_env(
                "LAKEKEEPER_TEST__OPENID_PROVIDERS__KUBERNETES__URI",
                "https://company.okta.com",
            );
            let _config = get_config();
            Ok(())
        });
    }

    #[test]
    #[should_panic(expected = "IdP ID 'oidc' is reserved")]
    fn test_openid_provider_id_rejects_oidc() {
        figment::Jail::expect_with(|jail| {
            jail.set_env(
                "LAKEKEEPER_TEST__OPENID_PROVIDERS__OIDC__URI",
                "https://company.okta.com",
            );
            let _config = get_config();
            Ok(())
        });
    }

    #[test]
    fn test_user_assignments_cache() {
        figment::Jail::expect_with(|_jail| {
            let config = get_config();
            assert!(config.cache.user_assignments.enabled);
            assert_eq!(config.cache.user_assignments.capacity, 50_000);
            assert_eq!(config.cache.user_assignments.time_to_live_secs, 120);
            Ok(())
        });

        figment::Jail::expect_with(|jail| {
            jail.set_env("LAKEKEEPER_TEST__CACHE__USER_ASSIGNMENTS__ENABLED", "false");
            let config = get_config();
            assert!(!config.cache.user_assignments.enabled);
            Ok(())
        });

        figment::Jail::expect_with(|jail| {
            jail.set_env("LAKEKEEPER_TEST__CACHE__USER_ASSIGNMENTS__ENABLED", "true");
            jail.set_env(
                "LAKEKEEPER_TEST__CACHE__USER_ASSIGNMENTS__CAPACITY",
                "100000",
            );
            jail.set_env(
                "LAKEKEEPER_TEST__CACHE__USER_ASSIGNMENTS__TIME_TO_LIVE_SECS",
                "60",
            );
            let config = get_config();
            assert!(config.cache.user_assignments.enabled);
            assert_eq!(config.cache.user_assignments.capacity, 100_000);
            assert_eq!(config.cache.user_assignments.time_to_live_secs, 60);
            Ok(())
        });
    }

    #[test]
    #[tracing_test::traced_test]
    fn deprecated_role_members_cache_options_are_accepted_and_ignored() {
        figment::Jail::expect_with(|_jail| {
            let config = get_config();
            assert!(!config.cache.role_members.is_set());
            Ok(())
        });
        assert!(!logs_contain("ROLE_MEMBERS"));

        figment::Jail::expect_with(|jail| {
            jail.set_env("LAKEKEEPER_TEST__CACHE__ROLE_MEMBERS__ENABLED", "true");
            jail.set_env("LAKEKEEPER_TEST__CACHE__ROLE_MEMBERS__CAPACITY", "5000");
            jail.set_env(
                "LAKEKEEPER_TEST__CACHE__ROLE_MEMBERS__TIME_TO_LIVE_SECS",
                "30",
            );
            let config = get_config();
            assert!(config.cache.role_members.is_set());
            Ok(())
        });
        assert!(logs_contain(
            "LAKEKEEPER__CACHE__ROLE_MEMBERS__* (or ICEBERG_REST__CACHE__ROLE_MEMBERS__*) is \
             deprecated and has no effect"
        ));
    }

    /// A deployment predating the role-ancestors cache still starts.
    ///
    /// Lowering the role TTL has always required lowering `user_assignments` with it, so
    /// that pair is the configuration this cache arrived into. It carries no ancestors
    /// setting, and the one it inherits must not outlive the roles its entries name.
    #[test]
    fn role_ancestors_ttl_follows_a_lower_role_ttl() {
        figment::Jail::expect_with(|jail| {
            jail.set_env("LAKEKEEPER_TEST__CACHE__ROLE__TIME_TO_LIVE_SECS", "60");
            jail.set_env(
                "LAKEKEEPER_TEST__CACHE__USER_ASSIGNMENTS__TIME_TO_LIVE_SECS",
                "60",
            );
            let config = get_config();
            assert_eq!(config.cache.role.time_to_live_secs, 60);
            assert_eq!(config.cache.role_ancestors.time_to_live_secs, 60);
            Ok(())
        });
    }

    #[test]
    #[should_panic(expected = "user_assignments.time_to_live_secs")]
    fn test_user_assignments_ttl_exceeds_role_ttl_is_rejected() {
        figment::Jail::expect_with(|jail| {
            jail.set_env(
                "LAKEKEEPER_TEST__CACHE__USER_ASSIGNMENTS__TIME_TO_LIVE_SECS",
                "300",
            );
            jail.set_env("LAKEKEEPER_TEST__CACHE__ROLE__TIME_TO_LIVE_SECS", "60");
            let _config = get_config(); // must panic – user_assignments TTL > role TTL
            Ok(())
        });
    }

    #[test]
    fn openid_subject_claims() {
        figment::Jail::expect_with(|_jail| {
            let config = get_config();
            assert!(config.openid_subject_claim.is_none());
            Ok(())
        });

        figment::Jail::expect_with(|jail| {
            jail.set_env("LAKEKEEPER_TEST__OPENID_SUBJECT_CLAIM", "custom_sub");
            let config = get_config();
            assert_eq!(
                config.openid_subject_claim,
                Some(vec!["custom_sub".to_string()])
            );
            Ok(())
        });

        figment::Jail::expect_with(|jail| {
            jail.set_env("LAKEKEEPER_TEST__OPENID_SUBJECT_CLAIM", "custom_sub,oid");
            let config = get_config();
            assert_eq!(
                config.openid_subject_claim,
                Some(vec!["custom_sub".to_string(), "oid".to_string()])
            );
            Ok(())
        });
    }

    #[test]
    fn test_audit_tracing_enabled() {
        // Test default value is true
        figment::Jail::expect_with(|_jail| {
            let config = get_config();
            assert!(config.audit.tracing.enabled);
            Ok(())
        });

        // Test can be disabled
        figment::Jail::expect_with(|jail| {
            jail.set_env("LAKEKEEPER_TEST__AUDIT__TRACING__ENABLED", "false");
            let config = get_config();
            assert!(!config.audit.tracing.enabled);
            Ok(())
        });

        // Test can be explicitly enabled
        figment::Jail::expect_with(|jail| {
            jail.set_env("LAKEKEEPER_TEST__AUDIT__TRACING__ENABLED", "true");
            let config = get_config();
            assert!(config.audit.tracing.enabled);
            Ok(())
        });
    }

    #[test]
    fn trino_engines_with_another_owner_property_are_reported() {
        let trino = |owner_property: &str| {
            TrustedEngine::Trino(TrinoEngineConfig {
                owner_property: owner_property.to_string(),
                identities: HashMap::new(),
            })
        };
        let engines = HashMap::from([
            ("trino".to_string(), trino("trino.run-as-owner")),
            ("trino_b".to_string(), trino("custom.run-as-owner")),
            ("trino_a".to_string(), trino("Trino.Run-As-Owner")),
        ]);
        assert_eq!(
            trino_engines_with_other_owner_property(&engines),
            vec![
                ("trino_a", "Trino.Run-As-Owner"),
                ("trino_b", "custom.run-as-owner"),
            ]
        );
    }

    #[test]
    fn test_trusted_engine_configuration() {
        // Engine owner properties are protected without any trusted engine.
        figment::Jail::expect_with(|_jail| {
            let config = get_config();
            assert!(config.trusted_engines.is_empty());
            assert_eq!(
                config.protected_properties,
                HashSet::from(["trino.run-as-owner".to_string()])
            );
            Ok(())
        });

        // The default configuration protects the built-in keys too.
        assert_eq!(
            DynAppConfig::default().protected_properties,
            HashSet::from(["trino.run-as-owner".to_string()])
        );

        // A trusted engine with another owner property adds it to the built-in ones.
        figment::Jail::expect_with(|jail| {
            jail.set_env("LAKEKEEPER_TEST__TRUSTED_ENGINES__CUSTOM__TYPE", "trino");
            jail.set_env(
                "LAKEKEEPER_TEST__TRUSTED_ENGINES__CUSTOM__OWNER_PROPERTY",
                "custom.run-as-owner",
            );
            jail.set_env(
                "LAKEKEEPER_TEST__TRUSTED_ENGINES__CUSTOM__IDENTITIES__OIDC__AUDIENCES",
                "[custom]",
            );
            let config = get_config();
            assert_eq!(
                config.protected_properties,
                HashSet::from([
                    "trino.run-as-owner".to_string(),
                    "custom.run-as-owner".to_string()
                ])
            );
            Ok(())
        });

        // Verify full env var configuration including identities
        figment::Jail::expect_with(|jail| {
            jail.set_env("LAKEKEEPER_TEST__TRUSTED_ENGINES__TRINO__TYPE", "trino");
            jail.set_env(
                "LAKEKEEPER_TEST__TRUSTED_ENGINES__TRINO__OWNER_PROPERTY",
                "trino.run-as-owner",
            );
            jail.set_env(
                "LAKEKEEPER_TEST__TRUSTED_ENGINES__TRINO__IDENTITIES__OIDC__AUDIENCES",
                "[trino_dev, trino_prod]",
            );
            jail.set_env(
                "LAKEKEEPER_TEST__TRUSTED_ENGINES__TRINO__IDENTITIES__KUBERNETES__SUBJECTS",
                "[trino-sa, trino-sa-2]",
            );

            let config = get_config();
            let engine = config.trusted_engines.get("trino").unwrap();
            let TrustedEngine::Trino(c) = engine;
            assert_eq!(c.owner_property, "trino.run-as-owner");
            assert_eq!(c.identities.len(), 2);

            let oidc = c.identities.get("oidc").unwrap();
            assert_eq!(oidc.audiences(), &["trino_dev", "trino_prod"]);
            assert!(oidc.subjects().is_empty());

            let k8s = c.identities.get("kubernetes").unwrap();
            assert!(k8s.audiences().is_empty());
            assert_eq!(k8s.subjects(), &["trino-sa", "trino-sa-2"]);

            // protected_properties should be pre-computed
            assert!(config.protected_properties.contains("trino.run-as-owner"));

            Ok(())
        });

        // Single-value audiences still require bracket syntax
        figment::Jail::expect_with(|jail| {
            jail.set_env("LAKEKEEPER_TEST__TRUSTED_ENGINES__TRINO__TYPE", "trino");
            jail.set_env(
                "LAKEKEEPER_TEST__TRUSTED_ENGINES__TRINO__OWNER_PROPERTY",
                "trino.run-as-owner",
            );
            jail.set_env(
                "LAKEKEEPER_TEST__TRUSTED_ENGINES__TRINO__IDENTITIES__OIDC__AUDIENCES",
                "[trino]",
            );
            let config = get_config();
            let engine = config.trusted_engines.get("trino").unwrap();
            let TrustedEngine::Trino(c) = engine;
            let oidc = c.identities.get("oidc").unwrap();
            assert_eq!(oidc.audiences(), &["trino"]);
            Ok(())
        });
    }

    #[test]
    fn test_role_defaults() {
        figment::Jail::expect_with(|_jail| {
            let config = get_config();
            assert_eq!(config.role.max_nesting_depth, 10);
            Ok(())
        });
    }

    #[test]
    fn test_role_max_nesting_depth_env_override() {
        figment::Jail::expect_with(|jail| {
            jail.set_env("LAKEKEEPER_TEST__ROLE__MAX_NESTING_DEPTH", "3");
            let config = get_config();
            assert_eq!(config.role.max_nesting_depth, 3);
            Ok(())
        });
    }

    #[test]
    fn test_referenced_by_defaults() {
        figment::Jail::expect_with(|_jail| {
            let config = get_config();
            assert_eq!(config.referenced_by.max_nesting_depth, 10);
            Ok(())
        });
    }

    #[test]
    fn test_referenced_by_max_nesting_depth_env_override() {
        figment::Jail::expect_with(|jail| {
            jail.set_env("LAKEKEEPER_TEST__REFERENCED_BY__MAX_NESTING_DEPTH", "3");
            let config = get_config();
            assert_eq!(config.referenced_by.max_nesting_depth, 3);
            Ok(())
        });
    }

    #[test]
    fn test_idempotency_defaults() {
        figment::Jail::expect_with(|_jail| {
            let config = get_config();
            assert!(config.idempotency.enabled);
            assert_eq!(config.idempotency.lifetime, Duration::from_mins(30));
            assert_eq!(config.idempotency.grace_period, Duration::from_mins(5));
            assert_eq!(config.idempotency.lifetime_iso8601(), "PT30M");
            assert_eq!(
                config.idempotency.total_retention(),
                Duration::from_mins(35)
            );
            Ok(())
        });
    }

    /// A week-multiple lifetime must not go out as `P<n>W`. That form is legal
    /// ISO 8601, but the Iceberg Java client runs this field through
    /// `java.time.Duration.parse`, which rejects the weeks designator and fails
    /// the *entire* `GET /v1/config` response — so every Java/Spark/Trino client
    /// would die at `RESTCatalog.initialize()` rather than merely lose the field.
    #[test]
    fn test_idempotency_lifetime_never_advertises_weeks() {
        for (configured, expected) in [
            ("P7D", "P7D"),
            ("P1W", "P7D"),
            ("P14D", "P14D"),
            ("PT168H", "P7D"),
        ] {
            figment::Jail::expect_with(|jail| {
                jail.set_env("LAKEKEEPER_TEST__IDEMPOTENCY__LIFETIME", configured);
                let advertised = get_config().idempotency.lifetime_iso8601();
                assert_eq!(advertised, expected, "configured as {configured}");
                Ok(())
            });
        }
    }

    #[test]
    fn test_idempotency_env_vars() {
        figment::Jail::expect_with(|jail| {
            jail.set_env("LAKEKEEPER_TEST__IDEMPOTENCY__ENABLED", "false");
            jail.set_env("LAKEKEEPER_TEST__IDEMPOTENCY__LIFETIME", "PT1H");
            jail.set_env("LAKEKEEPER_TEST__IDEMPOTENCY__GRACE_PERIOD", "PT10M");
            let config = get_config();
            assert!(!config.idempotency.enabled);
            assert_eq!(config.idempotency.lifetime, Duration::from_hours(1));
            assert_eq!(config.idempotency.grace_period, Duration::from_mins(10));
            assert_eq!(config.idempotency.lifetime_iso8601(), "PT1H");
            assert_eq!(
                config.idempotency.total_retention(),
                Duration::from_mins(70)
            );
            Ok(())
        });
    }

    #[test]
    fn test_idempotency_partial_override() {
        figment::Jail::expect_with(|jail| {
            jail.set_env("LAKEKEEPER_TEST__IDEMPOTENCY__LIFETIME", "PT15M");
            let config = get_config();
            // lifetime overridden, grace_period keeps default
            assert!(config.idempotency.enabled);
            assert_eq!(config.idempotency.lifetime, Duration::from_mins(15));
            assert_eq!(config.idempotency.grace_period, Duration::from_mins(5));
            Ok(())
        });
    }

    #[test]
    fn test_metrics_default_values_as_expected() {
        figment::Jail::expect_with(|_| {
            let config = get_config();
            assert_eq!(config.metrics.port, 9000);
            assert_eq!(
                config.metrics.tokio.report_interval,
                Duration::from_secs(30),
            );
            Ok(())
        });
    }

    #[test]
    fn test_metrics_env_vars() {
        figment::Jail::expect_with(|jail| {
            jail.set_env("LAKEKEEPER_TEST__METRICS__PORT", "2");
            jail.set_env("LAKEKEEPER_TEST__METRICS__TOKIO__REPORT_INTERVAL", "100ms");
            let config = get_config();
            assert_eq!(config.metrics.port, 2);
            assert_eq!(
                config.metrics.tokio.report_interval,
                Duration::from_millis(100),
            );
            Ok(())
        });
    }

    #[test]
    fn test_flat_metrics_port_config_is_mapped() {
        figment::Jail::expect_with(|jail| {
            jail.set_env("LAKEKEEPER_TEST__METRICS_PORT", "1");
            let config = get_config();
            assert_eq!(config.metrics.port, 1);
            Ok(())
        });
    }

    #[test]
    fn test_nested_metrics_port_config_takes_precedence() {
        figment::Jail::expect_with(|jail| {
            jail.set_env("LAKEKEEPER_TEST__METRICS_PORT", "1");
            jail.set_env("LAKEKEEPER_TEST__METRICS__PORT", "2");
            let config = get_config();
            assert_eq!(config.metrics.port, 2);
            Ok(())
        });
    }

    fn test_engine(property: &str) -> TrustedEngine {
        TrustedEngine::Trino(TrinoEngineConfig {
            owner_property: property.to_string(),
            identities: HashMap::new(),
        })
    }

    #[test]
    fn test_determine_security_model_returns_definer_when_property_set() {
        let config = TrinoEngineConfig {
            owner_property: "trino.run-as-owner".to_string(),
            identities: HashMap::new(),
        };
        let properties = HashMap::from([("trino.run-as-owner".to_string(), "alice".to_string())]);
        assert_eq!(
            config.determine_security_model(&properties),
            SecurityModel::Definer("alice".to_string())
        );
    }

    #[test]
    fn test_determine_security_model_returns_invoker_when_property_absent() {
        let config = TrinoEngineConfig {
            owner_property: "trino.run-as-owner".to_string(),
            identities: HashMap::new(),
        };
        assert_eq!(
            config.determine_security_model(&HashMap::new()),
            SecurityModel::Invoker
        );
    }

    #[test]
    fn test_determine_security_model_ignores_unrelated_properties() {
        let config = TrinoEngineConfig {
            owner_property: "trino.run-as-owner".to_string(),
            identities: HashMap::new(),
        };
        let properties = HashMap::from([("some.other.property".to_string(), "value".to_string())]);
        assert_eq!(
            config.determine_security_model(&properties),
            SecurityModel::Invoker
        );
    }

    #[test]
    fn test_trusted_engine_delegates_to_trino_config() {
        let engine = test_engine("trino.run-as-owner");
        assert_eq!(engine.owner_property(), "trino.run-as-owner");

        let properties = HashMap::from([("trino.run-as-owner".to_string(), "bob".to_string())]);
        assert_eq!(
            engine.determine_security_model(&properties),
            SecurityModel::Definer("bob".to_string())
        );
    }

    #[test]
    fn test_matched_engines_default_is_not_trusted() {
        let m = MatchedEngines::default();
        assert!(!m.is_trusted());
        assert!(!m.owns_property("anything"));
        assert_eq!(
            m.determine_security_model(&HashMap::new()).unwrap(),
            SecurityModel::Invoker
        );
    }

    #[test]
    fn test_matched_engines_single() {
        let m = MatchedEngines::single(test_engine("trino.run-as-owner"));
        assert!(m.is_trusted());
        assert!(m.owns_property("trino.run-as-owner"));
        assert!(!m.owns_property("spark.run-as-owner"));
    }

    #[test]
    fn test_matched_engines_multiple_determine_security_model() {
        let m = MatchedEngines::new(vec![
            test_engine("trino.run-as-owner"),
            test_engine("spark.run-as-owner"),
        ]);

        let props = HashMap::from([("spark.run-as-owner".to_string(), "alice".to_string())]);
        assert_eq!(
            m.determine_security_model(&props).unwrap(),
            SecurityModel::Definer("alice".to_string())
        );

        assert!(m.owns_property("trino.run-as-owner"));
        assert!(m.owns_property("spark.run-as-owner"));
        assert!(!m.owns_property("other.property"));
    }

    #[test]
    fn test_matched_engines_invoker_when_no_property_matches() {
        let m = MatchedEngines::single(test_engine("trino.run-as-owner"));
        let props = HashMap::from([("unrelated".to_string(), "value".to_string())]);
        assert_eq!(
            m.determine_security_model(&props).unwrap(),
            SecurityModel::Invoker
        );
    }

    #[test]
    fn test_matched_engines_same_owner_across_engines_is_ok() {
        let m = MatchedEngines::new(vec![
            test_engine("trino.run-as-owner"),
            test_engine("spark.run-as-owner"),
        ]);
        let props = HashMap::from([
            ("trino.run-as-owner".to_string(), "alice".to_string()),
            ("spark.run-as-owner".to_string(), "alice".to_string()),
        ]);
        assert_eq!(
            m.determine_security_model(&props).unwrap(),
            SecurityModel::Definer("alice".to_string())
        );
    }

    #[test]
    fn test_matched_engines_different_owners_is_ambiguous() {
        let m = MatchedEngines::new(vec![
            test_engine("trino.run-as-owner"),
            test_engine("spark.run-as-owner"),
        ]);
        let props = HashMap::from([
            ("trino.run-as-owner".to_string(), "alice".to_string()),
            ("spark.run-as-owner".to_string(), "bob".to_string()),
        ]);
        assert!(m.determine_security_model(&props).is_err());
    }

    fn engine_identity(config: EngineIdentityConfig) -> EngineIdentity {
        EngineIdentity::try_from(config).unwrap()
    }

    fn any_of_claim(claim: &str, values: &[&str]) -> ClaimRuleConfig {
        ClaimRuleConfig {
            claim: claim.to_string(),
            separator: None,
            any_of: Some(values.iter().map(ToString::to_string).collect()),
            all_of: None,
            none_of: None,
            exists: None,
        }
    }

    fn engine_token(
        subject: &str,
        audiences: &[&str],
        claims: serde_json::Value,
    ) -> limes::Authentication {
        limes::Authentication::builder()
            .subject(limes::Subject::new(
                Some("oidc".to_string()),
                subject.to_string(),
            ))
            .identity(limes::VerifiedClaims::try_from(claims).unwrap())
            .audiences(audiences.iter().map(ToString::to_string).collect())
            .build()
    }

    #[test]
    fn test_identities_accessor() {
        let engine = TrustedEngine::Trino(TrinoEngineConfig {
            owner_property: "trino.run-as-owner".to_string(),
            identities: HashMap::from([
                (
                    "oidc".to_string(),
                    engine_identity(EngineIdentityConfig {
                        audiences: vec!["trino_dev".to_string()],
                        ..Default::default()
                    }),
                ),
                (
                    "kubernetes".to_string(),
                    engine_identity(EngineIdentityConfig {
                        subjects: vec!["trino-sa".to_string()],
                        ..Default::default()
                    }),
                ),
            ]),
        });
        assert_eq!(engine.identities().len(), 2);
        assert!(engine.identities().contains_key("oidc"));
        assert!(engine.identities().contains_key("kubernetes"));
    }

    #[test]
    fn test_engine_identity_matches_audience() {
        let id = engine_identity(EngineIdentityConfig {
            audiences: vec!["trino".to_string()],
            ..Default::default()
        });
        let empty = serde_json::json!({});
        assert!(id.matches(&engine_token("any", &["trino"], empty.clone())));
        assert!(!id.matches(&engine_token("any", &[], empty)));
    }

    #[test]
    fn test_engine_identity_matches_subject() {
        let id = engine_identity(EngineIdentityConfig {
            subjects: vec!["trino-sa".to_string()],
            ..Default::default()
        });
        let empty = serde_json::json!({});
        assert!(id.matches(&engine_token("trino-sa", &[], empty.clone())));
        assert!(!id.matches(&engine_token("other", &[], empty)));
    }

    /// Audiences and subjects are two conditions, not alternatives: an identity that lists
    /// both matches only a token that meets both.
    #[test]
    fn test_engine_identity_requires_audience_and_subject() {
        let id = engine_identity(EngineIdentityConfig {
            audiences: vec!["trino".to_string()],
            subjects: vec!["admin-sa".to_string()],
            ..Default::default()
        });
        let empty = serde_json::json!({});
        assert!(id.matches(&engine_token("admin-sa", &["trino"], empty.clone())));
        assert!(!id.matches(&engine_token("admin-sa", &["other"], empty.clone())));
        assert!(!id.matches(&engine_token("other", &["trino"], empty)));
    }

    #[test]
    fn test_engine_identity_requires_every_claim_rule() {
        let id = engine_identity(EngineIdentityConfig {
            subjects: vec!["engine-sa".to_string()],
            claims: HashMap::from([
                (
                    "role".to_string(),
                    any_of_claim("realm_access.roles", &["engine"]),
                ),
                ("app".to_string(), any_of_claim("idtyp", &["app"])),
            ]),
            ..Default::default()
        });
        let all = serde_json::json!({ "realm_access": { "roles": ["engine"] }, "idtyp": "app" });
        assert!(id.matches(&engine_token("engine-sa", &[], all.clone())));
        assert!(!id.matches(&engine_token("other", &[], all)));

        let without_role = serde_json::json!({ "realm_access": { "roles": [] }, "idtyp": "app" });
        assert!(!id.matches(&engine_token("engine-sa", &[], without_role)));
        let without_app = serde_json::json!({ "realm_access": { "roles": ["engine"] } });
        assert!(!id.matches(&engine_token("engine-sa", &[], without_app)));
    }

    #[test]
    fn test_engine_identity_with_claim_rules_only() {
        let id = engine_identity(EngineIdentityConfig {
            claims: HashMap::from([(
                "role".to_string(),
                any_of_claim("realm_access.roles", &["engine"]),
            )]),
            ..Default::default()
        });
        let engine = serde_json::json!({ "realm_access": { "roles": ["reader", "engine"] } });
        assert!(id.matches(&engine_token("anyone", &["any"], engine)));
        let user = serde_json::json!({ "realm_access": { "roles": ["reader"] } });
        assert!(!id.matches(&engine_token("anyone", &["any"], user)));
    }

    #[test]
    fn test_engine_identity_refuses_invalid_configuration() {
        let error = |config: EngineIdentityConfig| {
            EngineIdentity::try_from(config).unwrap_err().to_string()
        };
        assert!(
            error(EngineIdentityConfig::default())
                .contains("needs at least one audience, subject or claim rule")
        );
        assert!(
            error(EngineIdentityConfig {
                subjects: vec![" ".to_string()],
                ..Default::default()
            })
            .contains("subjects must not contain empty strings")
        );
        assert!(
            error(EngineIdentityConfig {
                claims: HashMap::from([(
                    "Role_Name".to_string(),
                    any_of_claim("roles", &["engine"])
                )]),
                ..Default::default()
            })
            .contains("rule name must match `[a-z0-9-]+`")
        );
        let mut two_operators = any_of_claim("roles", &["engine"]);
        two_operators.exists = Some(true);
        assert!(
            error(EngineIdentityConfig {
                claims: HashMap::from([("role".to_string(), two_operators)]),
                ..Default::default()
            })
            .contains("invalid engine claim rule `role`")
        );
    }

    const TRINO_OIDC: &str = "LAKEKEEPER_TEST__TRUSTED_ENGINES__TRINO__IDENTITIES__OIDC";

    fn set_trino_engine_env(jail: &mut figment::Jail) {
        jail.set_env("LAKEKEEPER_TEST__TRUSTED_ENGINES__TRINO__TYPE", "trino");
        jail.set_env(
            "LAKEKEEPER_TEST__TRUSTED_ENGINES__TRINO__OWNER_PROPERTY",
            "trino.run-as-owner",
        );
    }

    #[test]
    fn test_trusted_engine_claim_rules_from_env() {
        figment::Jail::expect_with(|jail| {
            set_trino_engine_env(jail);
            jail.set_env(
                format!("{TRINO_OIDC}__CLAIMS__ROLE__CLAIM"),
                "realm_access.roles",
            );
            jail.set_env(format!("{TRINO_OIDC}__CLAIMS__ROLE__ANY_OF"), "[engine]");
            jail.set_env(format!("{TRINO_OIDC}__CLAIMS__APP-ONLY__CLAIM"), "idtyp");
            jail.set_env(format!("{TRINO_OIDC}__CLAIMS__APP-ONLY__ANY_OF"), "[app]");
            let config = get_config();
            let oidc = &config.trusted_engines["trino"].identities()["oidc"];
            assert_eq!(oidc.claims().len(), 2);
            assert!(oidc.audiences().is_empty() && oidc.subjects().is_empty());

            let engine =
                serde_json::json!({ "realm_access": { "roles": ["engine"] }, "idtyp": "app" });
            assert!(oidc.matches(&engine_token("engine", &[], engine)));
            let user =
                serde_json::json!({ "realm_access": { "roles": ["engine"] }, "idtyp": "user" });
            assert!(!oidc.matches(&engine_token("user", &[], user)));
            Ok(())
        });
    }

    /// A misspelt condition must stop startup: dropped silently, it would widen the match.
    #[test]
    #[should_panic(expected = "unknown field: found `claim`")]
    fn test_trusted_engine_identity_refuses_unknown_fields() {
        figment::Jail::expect_with(|jail| {
            set_trino_engine_env(jail);
            jail.set_env(format!("{TRINO_OIDC}__SUBJECTS"), "[engine]");
            jail.set_env(format!("{TRINO_OIDC}__CLAIM__ROLE__CLAIM"), "roles");
            let _config = get_config();
            Ok(())
        });
    }

    #[test]
    #[should_panic(expected = "invalid engine claim rule `role`")]
    fn test_trusted_engine_invalid_claim_rule_stops_startup() {
        figment::Jail::expect_with(|jail| {
            set_trino_engine_env(jail);
            jail.set_env(format!("{TRINO_OIDC}__CLAIMS__ROLE__CLAIM"), "roles");
            let _config = get_config();
            Ok(())
        });
    }

    #[test]
    fn test_openid_providers_single() {
        figment::Jail::expect_with(|jail| {
            jail.set_env(
                "LAKEKEEPER_TEST__OPENID_PROVIDERS__OKTA__URI",
                "https://okta.example.com",
            );
            let config = get_config();
            let provider = config.openid_providers.get("okta").unwrap();
            assert_eq!(config.openid_providers.len(), 1);
            assert_eq!(provider.uri.as_str(), "https://okta.example.com/");
            Ok(())
        });
    }

    #[test]
    fn test_openid_providers_multiple() {
        figment::Jail::expect_with(|jail| {
            jail.set_env(
                "LAKEKEEPER_TEST__OPENID_PROVIDERS__OKTA__URI",
                "https://company.okta.com",
            );
            jail.set_env(
                "LAKEKEEPER_TEST__OPENID_PROVIDERS__OKTA__AUDIENCE",
                "https://company.okta.com",
            );
            jail.set_env(
                "LAKEKEEPER_TEST__OPENID_PROVIDERS__OKTA__SUBJECT_CLAIMS",
                "sub",
            );
            jail.set_env(
                "LAKEKEEPER_TEST__OPENID_PROVIDERS__EKS-PROD__URI",
                "https://oidc.eks.us-east-1.amazonaws.com/id/ABC123",
            );
            jail.set_env(
                "LAKEKEEPER_TEST__OPENID_PROVIDERS__EKS-PROD__AUDIENCE",
                "sts.amazonaws.com",
            );

            let config = get_config();
            assert_eq!(config.openid_providers.len(), 2);

            let okta = config.openid_providers.get("okta").unwrap();
            assert_eq!(
                okta.audience,
                Some(vec!["https://company.okta.com".to_string()])
            );
            assert_eq!(okta.subject_claims, Some(vec!["sub".to_string()]));

            let eks = config.openid_providers.get("eks-prod").unwrap();
            assert_eq!(eks.audience, Some(vec!["sts.amazonaws.com".to_string()]));

            Ok(())
        });
    }

    #[test]
    fn test_openid_providers_with_all_fields() {
        figment::Jail::expect_with(|jail| {
            jail.set_env(
                "LAKEKEEPER_TEST__OPENID_PROVIDERS__ENTRA__URI",
                "https://login.microsoftonline.com/tenant-id/v2.0",
            );
            jail.set_env(
                "LAKEKEEPER_TEST__OPENID_PROVIDERS__ENTRA__AUDIENCE",
                "api://my-app,second-audience",
            );
            jail.set_env(
                "LAKEKEEPER_TEST__OPENID_PROVIDERS__ENTRA__ADDITIONAL_ISSUERS",
                "https://sts.windows.net/tenant-id/",
            );
            jail.set_env(
                "LAKEKEEPER_TEST__OPENID_PROVIDERS__ENTRA__SCOPE",
                "lakekeeper",
            );
            jail.set_env(
                "LAKEKEEPER_TEST__OPENID_PROVIDERS__ENTRA__SUBJECT_CLAIMS",
                "oid,sub",
            );
            jail.set_env(
                "LAKEKEEPER_TEST__OPENID_PROVIDERS__ENTRA__ROLES_CLAIM",
                "groups",
            );
            jail.set_env(
                "LAKEKEEPER_TEST__OPENID_PROVIDERS__ENTRA__DISPLAY_NAME_TEMPLATE",
                "Service Account {email}",
            );

            let config = get_config();
            assert_eq!(config.openid_providers.len(), 1);

            let provider = config.openid_providers.get("entra").unwrap();
            assert_eq!(
                provider.audience,
                Some(vec![
                    "api://my-app".to_string(),
                    "second-audience".to_string()
                ])
            );
            assert_eq!(
                provider.additional_issuers,
                Some(vec!["https://sts.windows.net/tenant-id/".to_string()])
            );
            assert_eq!(provider.scope, Some("lakekeeper".to_string()));
            assert_eq!(
                provider.subject_claims,
                Some(vec!["oid".to_string(), "sub".to_string()])
            );
            assert_eq!(provider.roles_claim, Some("groups".to_string()));
            assert_eq!(
                provider.display_name_template,
                Some("Service Account {email}".to_string())
            );

            Ok(())
        });
    }

    #[test]
    fn test_authn_enabled_with_openid_providers() {
        figment::Jail::expect_with(|jail| {
            jail.set_env(
                "LAKEKEEPER_TEST__OPENID_PROVIDERS__OKTA__URI",
                "https://okta.example.com",
            );
            let config = get_config();
            assert!(config.authn_enabled());
            Ok(())
        });
    }

    #[test]
    fn test_authn_enabled_with_kubernetes_only() {
        figment::Jail::expect_with(|jail| {
            jail.set_env("LAKEKEEPER_TEST__ENABLE_KUBERNETES_AUTHENTICATION", "true");
            let config = get_config();
            assert!(config.authn_enabled());
            Ok(())
        });
    }

    #[test]
    fn test_authn_enabled_with_single_provider() {
        figment::Jail::expect_with(|jail| {
            jail.set_env(
                "LAKEKEEPER_TEST__OPENID_PROVIDER_URI",
                "https://keycloak.example.com/realms/test",
            );
            let config = get_config();
            assert!(config.authn_enabled());
            Ok(())
        });
    }

    #[test]
    fn test_authn_disabled_by_default() {
        figment::Jail::expect_with(|_jail| {
            let config = get_config();
            assert!(!config.authn_enabled());
            Ok(())
        });
    }
}
