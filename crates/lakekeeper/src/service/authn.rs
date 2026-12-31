#[cfg(feature = "router")]
use std::sync::Arc;
use std::{collections::HashMap, fmt::Debug};

#[cfg(feature = "router")]
use axum::{
    extract::{Request, State},
    middleware::Next,
    response::{IntoResponse, Response},
};
#[cfg(feature = "router")]
use axum_extra::{
    TypedHeader,
    headers::{Authorization, authorization::Bearer},
};
#[cfg(feature = "router")]
use http::HeaderMap;
use iceberg_ext::catalog::rest::ErrorModel;
use limes::{AuthenticatorEnum, Subject, cache::CachedAuthenticator};
use serde::{Deserialize, Serialize};

use crate::{CONFIG, api, service::ArcRole};
#[cfg(feature = "router")]
use crate::{
    WarehouseId, XXHashSet,
    request_metadata::RequestMetadata,
    service::{
        ArcProjectId, ArcRoleIdent, ArcRoleProviderId, RoleIdent,
        admission::{
            AdmissionContext, AdmissionGates, AdmissionTrigger, RejectionKind, TokenClaims,
        },
        authz::InstanceAdminMembership,
        events::EventDispatcher,
    },
};

mod display_name_template;
mod principal_details;

use display_name_template::{DisplayNameTemplate, DisplayNameTemplateError};
pub use principal_details::PrincipalDetails;

pub const IDP_SEPARATOR: char = '~';
pub const ASSUME_ROLE_BY_ID_HEADER: &str = "x-assume-role";

#[derive(Debug, Clone, PartialEq, Eq, strum_macros::Display)]
pub enum Actor {
    Anonymous,
    #[strum(to_string = "Principal({0})")]
    Principal(UserId),
    #[strum(to_string = "AssumedRole({assumed_role}) by Principal({principal})")]
    Role {
        principal: UserId,
        assumed_role: ArcRole,
    },
}

#[derive(Debug, Clone, PartialEq, Eq, derive_more::From, strum_macros::Display)]
pub(crate) enum InternalActor {
    LakekeeperInternal,
    External(Actor),
}

#[cfg(feature = "router")]
#[derive(Debug, Clone)]
pub(crate) struct AuthMiddlewareState<
    C: super::CatalogStore,
    T: limes::Authenticator,
    A: super::Authorizer,
> {
    pub authenticator: T,
    pub authorizer: A,
    pub events: EventDispatcher,
    pub catalog_state: C::State,
    /// Source of instance-admin membership, resolved once per request into the
    /// binary `RequestMetadata::is_instance_admin` flag. Defaults to
    /// [`ConfiguredInstanceAdmins`](super::authz::ConfiguredInstanceAdmins).
    pub instance_admin_membership: Arc<dyn InstanceAdminMembership>,
    /// Post-authentication admission gates, evaluated once per authenticated
    /// request before the assume-role check and before the request reaches any
    /// handler. Empty by default (admits everything).
    pub admission_gates: AdmissionGates,
    /// What Lakekeeper needs to read the tokens of each configured OIDC provider.
    pub token_settings: Arc<TokenSettingsByProvider>,
}

#[derive(Hash, Debug, Clone, PartialEq, Eq)]
pub struct UserId(Subject);

/// Reference to [`UserId`] that can be cheaply cloned and shared.
pub type ArcUserId = std::sync::Arc<UserId>;

pub(crate) const OIDC_IDP_ID: &str = "oidc";
pub(crate) const K8S_IDP_ID: &str = "kubernetes";

/// Default subject-claim preference order applied when a provider does not set
/// `subject_claims` explicitly. Kept in sync with the `subject_claims` doc on
/// [`OidcProviderConfig`].
///
/// `oid` is preferred so Entra-ID gets the stable per-tenant identifier
/// out-of-the-box; everything else falls through to `sub`.
const DEFAULT_SUBJECT_CLAIMS: &[&str] = &["oid", "sub"];
/// The `separator` value that means "any whitespace" rather than a literal to match.
pub(crate) const WHITESPACE_SEPARATOR: &str = "whitespace";

/// Configuration for a single OIDC provider in multi-provider mode.
///
/// Lives next to the rest of the OIDC machinery (`build_oidc_authenticator`,
/// the chain assembly, the IdP-ID constants) so the type and its consumers
/// share one module. `DynAppConfig` only holds a `HashMap<String, _>` of these.
///
/// Each provider fetches its own JWKS keys independently, allowing
/// authentication from multiple identity sources (e.g., Okta for users + EKS
/// OIDC for Kubernetes service accounts).
///
/// # Example Environment Variables
/// ```bash
/// LAKEKEEPER__OPENID_PROVIDERS__OKTA__URI=https://company.okta.com
/// LAKEKEEPER__OPENID_PROVIDERS__OKTA__AUDIENCE=https://company.okta.com
/// LAKEKEEPER__OPENID_PROVIDERS__OKTA__SUBJECT_CLAIMS=sub
/// ```
#[derive(Clone, Deserialize, Serialize, Debug, PartialEq, Eq)]
#[serde(deny_unknown_fields)]
pub struct OidcProviderConfig {
    /// The OIDC provider URI (must expose .well-known/openid-configuration)
    pub uri: url::Url,
    /// Expected audience(s) for tokens from this provider.
    /// Specify multiple audiences as a comma-separated list.
    #[serde(
        default,
        deserialize_with = "crate::config::deserialize_comma_separated",
        serialize_with = "crate::config::serialize_comma_separated"
    )]
    pub audience: Option<Vec<String>>,
    /// Additional issuers to trust for this provider.
    #[serde(
        default,
        deserialize_with = "crate::config::deserialize_comma_separated",
        serialize_with = "crate::config::serialize_comma_separated"
    )]
    pub additional_issuers: Option<Vec<String>>,
    /// A scope that must be present in tokens from this provider.
    #[serde(default)]
    pub scope: Option<String>,
    /// Claim paths to use as the subject (user ID), in order of preference.
    /// Supports nested claims using dot notation, as for `roles_claim`.
    /// Defaults to `oid`, then `sub` if not specified.
    #[serde(
        default,
        deserialize_with = "crate::config::deserialize_comma_separated",
        serialize_with = "crate::config::serialize_comma_separated"
    )]
    pub subject_claims: Option<Vec<String>>,
    /// Claim to use in provided JWT tokens to extract roles.
    /// The field should contain a single string claim path.
    /// Supports nested claims using dot notation, e.g., `resource_access.account.roles`
    #[serde(default)]
    pub roles_claim: Option<String>,
    /// Template for a user's display name when the token carries no name claim
    /// (e.g. a machine / service-account token). Placeholders of the form
    /// `{claim.path}` are substituted from the token's claims using dot notation;
    /// `{email}` and `{sub}` are the common cases. Example: `Service Account {email}`.
    /// Write a literal brace by doubling it (`{{`/`}}`). If any referenced claim is
    /// absent or not a string, the template is skipped and the user keeps the
    /// default placeholder name. A real name claim always takes precedence.
    /// Validated at startup: a structurally malformed template (unbalanced braces
    /// or an empty `{}`) aborts boot. Unset by default.
    #[serde(default)]
    pub display_name_template: Option<String>,
    /// If true, fail startup when this provider's OIDC/JWKS configuration cannot be loaded.
    #[serde(default = "default_true")]
    pub require_connected_on_startup: bool,
    /// Rules a verified token must satisfy, keyed by rule name (`[a-z0-9-]+`). All rules must
    /// hold; a missing claim fails. Rejected tokens get a generic 401.
    ///
    /// ```bash
    /// LAKEKEEPER__OPENID_PROVIDERS__OKTA__REQUIRED_CLAIMS__ORG__CLAIM=organizations
    /// LAKEKEEPER__OPENID_PROVIDERS__OKTA__REQUIRED_CLAIMS__ORG__ANY_OF=[tenant-a, tenant-b]
    /// ```
    #[serde(default)]
    pub required_claims: HashMap<String, ClaimRuleConfig>,
}

/// One required-claim rule as written in configuration; see
/// [`OidcProviderConfig::required_claims`]. Exactly one of `any_of`, `all_of`, `none_of`,
/// `exists` must be set; converted to a validated [`limes::ClaimRule`] at startup.
#[derive(Clone, Deserialize, Serialize, Debug, PartialEq, Eq)]
#[serde(deny_unknown_fields)]
pub struct ClaimRuleConfig {
    /// Dotted claim path, e.g. `organizations` or `realm_access.roles`.
    pub claim: String,
    /// Split a string claim on this literal before matching. Env values are trimmed, so a
    /// space must be quoted: `SEPARATOR='" "'`.
    #[serde(default)]
    pub separator: Option<String>,
    /// At least one claim value is in the list.
    #[serde(default, deserialize_with = "crate::config::deserialize_string_list")]
    pub any_of: Option<Vec<String>>,
    /// Every listed value is a claim value.
    #[serde(default, deserialize_with = "crate::config::deserialize_string_list")]
    pub all_of: Option<Vec<String>>,
    /// No claim value is in the list; a missing claim fails.
    #[serde(default, deserialize_with = "crate::config::deserialize_string_list")]
    pub none_of: Option<Vec<String>>,
    /// `true`: the claim is populated — it holds a value that is not blank, or, for an
    /// object, a member; `false`: absent or `null`. These are not opposites: a claim that is
    /// present but empty (`[]`, `""`, `"   "`, `{}`) satisfies neither.
    #[serde(default)]
    pub exists: Option<bool>,
}

impl OidcProviderConfig {
    /// The parsed `display_name_template`. An empty template is none.
    pub(crate) fn to_display_name_template(
        &self,
    ) -> Result<Option<DisplayNameTemplate>, DisplayNameTemplateError> {
        self.display_name_template
            .as_deref()
            .filter(|t| !t.is_empty())
            .map(DisplayNameTemplate::parse)
            .transpose()
    }

    /// Whether this provider rejects tokens a bare signature check would admit.
    ///
    /// The one definition, shared by startup validation and the routing check, so a third
    /// kind of guard cannot be added to one and forgotten in the other.
    pub(crate) fn is_guarded(&self) -> bool {
        !self.required_claims.is_empty() || self.scope.is_some()
    }
}

impl ClaimRuleConfig {
    /// Build the validated rule. Every check a rule gets is made here, so a
    /// configuration that reuses this grammar refuses the same rules.
    ///
    /// # Errors
    /// If not exactly one operator is set, or the rule is structurally invalid.
    pub fn to_rule(&self) -> anyhow::Result<limes::ClaimRule> {
        type Build = fn(&str, &[String]) -> Result<limes::ClaimRule, limes::ClaimRuleError>;
        let list: [(&Option<Vec<String>>, Build); 3] = [
            (&self.any_of, |c, v| limes::ClaimRule::any_of(c, v)),
            (&self.all_of, |c, v| limes::ClaimRule::all_of(c, v)),
            (&self.none_of, |c, v| limes::ClaimRule::none_of(c, v)),
        ];
        let mut builders: Vec<_> = list
            .into_iter()
            .filter_map(|(values, build)| values.as_ref().map(|v| (v, build)))
            .map(|(values, build)| build(&self.claim, values))
            .collect();
        if let Some(exists) = self.exists {
            builders.push(limes::ClaimRule::exists(&self.claim, exists));
        }
        let [rule] = <[_; 1]>::try_from(builders).map_err(|found| {
            anyhow::anyhow!(
                "exactly one of `any_of`, `all_of`, `none_of`, `exists` must be set, found {}",
                found.len()
            )
        })?;
        let mut rule = rule?;
        if let Some(separator) = &self.separator {
            anyhow::ensure!(
                self.exists.is_none(),
                "`separator` has no effect on `exists`; remove one of them"
            );
            // A literal separator is byte-exact, so a deny written for space-delimited scopes
            // is blind to a tab. `whitespace` reaches the separator that splits on any of them.
            let separator = if separator.eq_ignore_ascii_case(WHITESPACE_SEPARATOR) {
                limes::Separator::Whitespace
            } else {
                limes::Separator::Literal(separator.clone())
            };
            rule = rule.with_separator(separator).map_err(|e| match e {
                limes::ClaimRuleError::EmptySeparator => anyhow::anyhow!(
                    "{e}; environment values are trimmed, quote a space as SEPARATOR='\" \"'"
                ),
                limes::ClaimRuleError::WhitespaceLiteralOnDeny => anyhow::anyhow!(
                    "a whitespace `separator` on `none_of` reads only that exact character, so \
                     a value delimited by any other whitespace is admitted. Write \
                     `SEPARATOR=whitespace`."
                ),
                e => anyhow::anyhow!("{e}"),
            })?;
        }
        Ok(rule)
    }
}

/// Validated rules for one provider, in deterministic (name) order.
///
/// Rules are named `<idp_id>/<rule>` so a rejection identifies the provider as well as the
/// rule; rule names are only unique within a provider.
fn required_claim_rules(
    idp_id: &str,
    rules: &HashMap<String, ClaimRuleConfig>,
) -> anyhow::Result<Vec<(String, limes::ClaimRule)>> {
    let mut names: Vec<&String> = rules.keys().collect();
    names.sort();
    names
        .into_iter()
        .map(|name| {
            let rule = rules[name].to_rule().map_err(|e| {
                anyhow::anyhow!(
                    "invalid required claim rule `{name}` for OIDC provider `{idp_id}`: {e}"
                )
            })?;
            Ok((format!("{idp_id}/{name}"), rule))
        })
        .collect()
}

const fn default_true() -> bool {
    true
}

/// The authenticators Lakekeeper builds from its configuration, behind the authentication cache
/// (`LAKEKEEPER__CACHE__AUTHENTICATION__*`).
pub type BuiltInAuthenticators = CachedAuthenticator<AuthenticatorDispatch>;

/// Sends a token to the authenticators Lakekeeper builds from its configuration.
///
/// A single authenticator checks every token. Several form a chain, which sends a token to the
/// first authenticator that can handle it.
#[derive(Debug, Clone)]
pub enum AuthenticatorDispatch {
    Single(AuthenticatorEnum),
    Chain(limes::AuthenticatorChain<AuthenticatorEnum>),
}

impl limes::Authenticator for AuthenticatorDispatch {
    async fn authenticate(
        &self,
        token: &limes::Token<'_>,
    ) -> limes::error::Result<limes::Authentication> {
        match self {
            Self::Single(authenticator) => authenticator.authenticate(token).await,
            Self::Chain(chain) => chain.authenticate(token).await,
        }
    }

    fn can_handle_token(&self, token: &limes::Token<'_>) -> bool {
        match self {
            Self::Single(authenticator) => authenticator.can_handle_token(token),
            Self::Chain(chain) => chain.can_handle_token(token),
        }
    }

    fn idp_id(&self) -> Option<&str> {
        match self {
            Self::Single(authenticator) => authenticator.idp_id(),
            Self::Chain(chain) => chain.idp_id(),
        }
    }

    fn idp_ids(&self) -> Vec<Option<&str>> {
        match self {
            Self::Single(authenticator) => authenticator.idp_ids(),
            Self::Chain(chain) => chain.idp_ids(),
        }
    }
}

/// How often the authentication cache removes ended entries and its statistics reach the
/// metrics.
const AUTHENTICATION_CACHE_REPORT_INTERVAL: std::time::Duration =
    std::time::Duration::from_secs(10);

/// Wraps `authenticator` in the authentication cache. While the cache is active, a task
/// removes its ended entries, which hold the claims of tokens, and copies its statistics into
/// the cache metrics with `cache_type="authentication"`.
fn cached<A>(
    authenticator: A,
    config: &crate::config::AuthenticationCache,
) -> CachedAuthenticator<A>
where
    A: limes::Authenticator + 'static,
{
    let cache = CachedAuthenticator::new(authenticator, config.to_limes());
    if config.is_active() {
        let reported = cache.clone();
        tokio::spawn(async move {
            let mut interval = tokio::time::interval(AUTHENTICATION_CACHE_REPORT_INTERVAL);
            loop {
                interval.tick().await;
                reported.remove_expired();
                let stats = reported.stats();
                crate::service::cache_metrics::set_cache_totals(
                    "authentication",
                    stats.hits,
                    stats.misses,
                    stats.evicted,
                    stats.entries,
                );
            }
        });
    }
    cache
}

/// Get the default authenticator configuration from the environment.
///
/// Supports both single-provider mode (via `OPENID_PROVIDER_URI`) and
/// multi-provider mode (via `OPENID_PROVIDERS` map). Multi-provider mode
/// is additive and extends the single-provider configuration.
///
/// # Errors
/// If the authenticator cannot be created, or if the configuration is invalid.
#[allow(clippy::too_many_lines)]
pub async fn get_default_authenticator_from_config() -> anyhow::Result<Option<BuiltInAuthenticators>>
{
    // K8s has no `require_connected_on_startup` analog: there's only ever one
    // cluster, so a failure here is always fatal. Unlike OIDC (where N
    // independent providers can each be marked optional), an unavailable K8s
    // API at boot means we can't authenticate service-account tokens at all,
    // which would silently degrade authn — so we fail closed via `?` below.
    let authn_k8s_audience = if CONFIG.enable_kubernetes_authentication {
        let mut authenticator =
            limes::kubernetes::KubernetesAuthenticator::try_new_with_default_client(
                Some(K8S_IDP_ID),
                CONFIG
                    .kubernetes_authentication_audience
                    .clone()
                    .unwrap_or_default(),
            )
            .await
            .inspect_err(|e| tracing::error!("Failed to create K8s authorizer: {e}"))?;
        authenticator
            .set_subject_source(CONFIG.kubernetes_authentication_subject_source.to_limes());
        tracing::info!("K8s authorizer created {authenticator:?}");
        Some(authenticator)
    } else {
        tracing::info!("Running without Kubernetes authentication.");
        None
    };

    let authn_k8s_legacy = if CONFIG.enable_kubernetes_authentication
        && CONFIG.kubernetes_authentication_accept_legacy_serviceaccount
    {
        let mut authenticator =
            limes::kubernetes::KubernetesAuthenticator::try_new_with_default_client(
                Some(K8S_IDP_ID),
                vec![],
            )
            .await
            .inspect_err(|e| tracing::error!("Failed to create K8s authorizer: {e}"))?;
        authenticator.set_issuers(vec![
            "kubernetes/serviceaccount".to_string(),
            "https://kubernetes.default.svc.cluster.local".to_string(),
        ]);
        authenticator
            .set_subject_source(CONFIG.kubernetes_authentication_subject_source.to_limes());
        tracing::info!(
            "K8s authorizer for legacy service account tokens created {:?}",
            authenticator
        );

        Some(authenticator)
    } else {
        tracing::info!("Running without Kubernetes authentication for legacy service accounts.");
        None
    };

    assemble_authenticator_chain(
        &CONFIG,
        authn_k8s_audience.map(AuthenticatorEnum::from),
        authn_k8s_legacy.map(AuthenticatorEnum::from),
    )
    .await
}

/// Build the OIDC list, apply the fail-closed guard, then assemble the
/// final chain with any pre-built K8s authenticators. Shared by the
/// production entry point and tests so the fail-closed error message
/// has exactly one source of truth.
async fn assemble_authenticator_chain(
    config: &crate::config::DynAppConfig,
    authn_k8s_audience: Option<AuthenticatorEnum>,
    authn_k8s_legacy: Option<AuthenticatorEnum>,
) -> anyhow::Result<Option<BuiltInAuthenticators>> {
    let oidc_provider_configs = oidc_provider_configs_from_config(config);
    let configured_provider_count = oidc_provider_configs.len();
    let authn_oidc_list = if oidc_provider_configs.is_empty() {
        tracing::info!("Running without OIDC authentication.");
        vec![]
    } else {
        tracing::info!("Configuring {configured_provider_count} OIDC provider(s)");
        build_oidc_authenticators(oidc_provider_configs).await?
    };

    // `require_connected_on_startup=false` gates only THIS provider's boot-time
    // failure; it must not allow the whole auth system to silently disable
    // itself. If every configured provider was skipped, refuse to boot.
    if configured_provider_count > 0 && authn_oidc_list.is_empty() {
        return Err(anyhow::anyhow!(
            "All {configured_provider_count} configured OIDC provider(s) failed to initialize. \
             Refusing to start with authentication disabled. Fix the providers' OIDC discovery \
             endpoints, or remove `REQUIRE_CONNECTED_ON_STARTUP=false` from at least one to \
             surface the underlying error."
        ));
    }

    // Collect all authenticators into a chain: OIDC first (priority), then any additional
    let mut all_authenticators: Vec<AuthenticatorEnum> = authn_oidc_list;
    if let Some(authn) = authn_k8s_audience {
        all_authenticators.push(authn);
    }
    if let Some(authn) = authn_k8s_legacy {
        all_authenticators.push(authn);
    }

    let dispatch = match all_authenticators.len() {
        0 => {
            tracing::warn!("Authentication is disabled. This is not suitable for production!");
            return Ok(None);
        }
        1 => AuthenticatorDispatch::Single(all_authenticators.remove(0)),
        _ => {
            let mut chain_builder = limes::AuthenticatorChain::<AuthenticatorEnum>::builder();
            for auth in all_authenticators {
                chain_builder = chain_builder.add_authenticator(auth);
            }
            AuthenticatorDispatch::Chain(chain_builder.build())
        }
    };
    Ok(Some(cached(dispatch, &config.cache.authentication)))
}

pub(crate) fn oidc_provider_configs_from_config(
    config: &crate::config::DynAppConfig,
) -> Vec<(String, OidcProviderConfig)> {
    let mut providers = Vec::new();

    if let Some(uri) = config.openid_provider_uri.clone() {
        providers.push((
            OIDC_IDP_ID.to_string(),
            OidcProviderConfig {
                uri,
                audience: config.openid_audience.clone(),
                additional_issuers: config.openid_additional_issuers.clone(),
                scope: config.openid_scope.clone(),
                subject_claims: config.openid_subject_claim.clone(),
                roles_claim: config.openid_roles_claim.clone(),
                display_name_template: config.openid_display_name_template.clone(),
                require_connected_on_startup: true,
                required_claims: config.openid_required_claims.clone(),
            },
        ));
    }

    if !config.openid_providers.is_empty() {
        let mut extras = config
            .openid_providers
            .iter()
            .map(|(idp_id, provider)| (idp_id.clone(), provider.clone()))
            .collect::<Vec<_>>();
        extras.sort_by(|(left, _), (right, _)| left.cmp(right));
        providers.extend(extras);
    }

    providers
}

/// Build authenticators for configured OIDC providers.
///
/// `providers` must be supplied in the order they should appear in the
/// authenticator chain — sort upstream (see `oidc_provider_configs_from_config`).
/// `Vec` is used over `HashMap` precisely to carry this ordering.
async fn build_oidc_authenticators(
    providers: Vec<(String, OidcProviderConfig)>,
) -> anyhow::Result<Vec<AuthenticatorEnum>> {
    // Build every provider's required-claim rules before any network work. A malformed rule
    // is a static config bug: it aborts startup before any JWKS is fetched, and never takes
    // the "skip this provider" path below, which is for connectivity failures only.
    let mut validated = Vec::with_capacity(providers.len());
    for (idp_id, provider) in providers {
        let required_claims = required_claim_rules(&idp_id, &provider.required_claims)?;
        validated.push((idp_id, provider, required_claims));
    }

    let mut authenticators = Vec::new();
    let mut routing = Vec::new();
    for (idp_id, provider, required_claims) in validated {
        tracing::info!(
            "Creating OIDC authenticator for {} ({})",
            idp_id,
            provider.uri
        );

        match build_oidc_authenticator(&idp_id, &provider, required_claims).await {
            Ok(authenticator) => {
                routing.push(AuthenticatorRouting {
                    idp_id: idp_id.clone(),
                    // The first issuer is the one published by the provider's discovery
                    // document, which is not derivable from configuration.
                    issuers: authenticator.issuers().to_vec(),
                    audiences: authenticator.audiences().to_vec(),
                    guarded: provider.is_guarded(),
                });
                authenticators.push(AuthenticatorEnum::from(authenticator));
                tracing::info!("Successfully added OIDC authenticator: {}", idp_id);
            }
            Err(e) => {
                if provider.require_connected_on_startup {
                    return Err(anyhow::anyhow!(
                        "Failed to create required OIDC authenticator for {idp_id} ({uri}): {e}",
                        uri = provider.uri
                    ));
                }
                tracing::error!(
                    "Failed to create OIDC authenticator for {} ({}): {}. Skipping this provider.",
                    idp_id,
                    provider.uri,
                    e
                );
            }
        }
    }

    validate_authenticator_routing(&routing)?;

    Ok(authenticators)
}

/// How a built authenticator is selected for a token.
#[derive(Debug)]
struct AuthenticatorRouting {
    idp_id: String,
    issuers: Vec<String>,
    audiences: Vec<String>,
    /// The provider enforces a scope or required-claim rules, so it matters that its own
    /// tokens actually reach it.
    guarded: bool,
}

/// Reject provider combinations whose tokens cannot be routed as configured.
///
/// A token goes to the first authenticator whose issuer set contains its `iss` and whose
/// audience set intersects its `aud` (an empty audience set matches anything); there is no
/// fallthrough. Two providers publishing the same issuer therefore compete, and a token
/// naming both audiences reaches only the first — which is why disjoint audiences are not
/// enough to protect a provider that enforces a scope or required claims.
///
/// This runs on the issuers each provider actually published, so it also catches one identity
/// provider reached through two URLs (an in-cluster and a public hostname, say).
fn validate_authenticator_routing(providers: &[AuthenticatorRouting]) -> anyhow::Result<()> {
    for (i, a) in providers.iter().enumerate() {
        for b in &providers[i + 1..] {
            if !a.issuers.iter().any(|issuer| b.issuers.contains(issuer)) {
                continue;
            }
            let (first, second) = (&a.idp_id, &b.idp_id);
            // Disjoint audience lists do not separate the providers: one token may name both
            // audiences, and it reaches `{first}` alone. Only the second provider loses its
            // rules — when `{first}` is the guarded one it still enforces them on everything
            // it takes, which is strict rather than permissive.
            anyhow::ensure!(
                !b.guarded,
                "OIDC providers `{first}` and `{second}` publish the same issuer, and \
                 `{second}` enforces a scope or required claims. A token naming both \
                 audiences reaches only `{first}`, so the rules of `{second}` would not be \
                 enforced. Configure the same rules on `{first}`, or serve them from separate \
                 issuers."
            );
            if a.audiences.is_empty()
                || b.audiences.is_empty()
                || a.audiences.iter().any(|aud| b.audiences.contains(aud))
            {
                tracing::warn!(
                    "OIDC providers `{first}` and `{second}` publish the same issuer and accept \
                     overlapping audiences. Tokens matching both reach only `{first}`, so the \
                     settings of `{second}` may never apply."
                );
            } else if a.guarded {
                // Disjoint audiences do not make this safe: `{first}` enforces its rules only
                // on tokens it takes, and the issuer's other tokens reach `{second}`, which
                // enforces nothing.
                tracing::warn!(
                    "OIDC provider `{first}` publishes the same issuer as `{second}` and \
                     enforces a scope or required claims, but `{second}` does not. Tokens of \
                     that issuer carrying only `{second}`'s audience are admitted without \
                     `{first}`'s rules."
                );
            }
        }
    }
    Ok(())
}

async fn build_oidc_authenticator(
    idp_id: &str,
    provider: &OidcProviderConfig,
    required_claims: Vec<(String, limes::ClaimRule)>,
) -> anyhow::Result<limes::jwks::JWKSWebAuthenticator> {
    let mut authenticator = limes::jwks::JWKSWebAuthenticator::new(
        provider.uri.as_ref(),
        Some(std::time::Duration::from_hours(1)),
    )
    .await?
    .set_idp_id(idp_id);

    if let Some(audiences) = &provider.audience {
        tracing::debug!("Setting accepted audiences for {idp_id}: {audiences:?}");
        authenticator = authenticator.set_accepted_audiences(audiences.clone());
    }

    if let Some(issuers) = &provider.additional_issuers {
        tracing::debug!("Setting additional issuers for {idp_id}: {issuers:?}");
        authenticator = authenticator.add_additional_issuers(issuers.clone());
    }

    if let Some(scope) = &provider.scope {
        tracing::debug!("Setting scope for {idp_id}: {scope}");
        // Unreachable when config validation ran (`validate_required_claims`); kept as a
        // guard for programmatic configs.
        authenticator = authenticator
            .set_scope(scope.clone())
            .map_err(|e| anyhow::anyhow!("invalid `scope` for OIDC provider `{idp_id}`: {e}"))?;
    }

    if let Some(claims) = &provider.subject_claims {
        tracing::debug!("Setting subject claims for {idp_id}: {claims:?}");
        authenticator = authenticator.with_subject_claims(claims.clone());
    } else {
        tracing::debug!(
            "Defaulting subject claims for {idp_id} to: {DEFAULT_SUBJECT_CLAIMS:?}. \
             We prefer `oid` for Entra-ID (where `sub` differs per application); other IdPs \
             fall through to `sub`. Set `subject_claims` explicitly in production."
        );
        authenticator = authenticator.with_subject_claims(
            DEFAULT_SUBJECT_CLAIMS
                .iter()
                .map(|s| (*s).to_string())
                .collect(),
        );
    }

    // At info, and unconditionally: an operator needs boot-time confirmation that the rules
    // they configured are active, and a count of zero is how a misspelled `REQUIRED_CLAIMS`
    // container shows up — the spelling that reaches no field is silently dropped, so the
    // line that would be missing is exactly the one worth reading. Names only, never values.
    let names: Vec<&str> = required_claims.iter().map(|(n, _)| n.as_str()).collect();
    tracing::info!(
        "Requiring {} claim rule(s) for OIDC provider {idp_id}: {names:?}",
        names.len()
    );
    if !required_claims.is_empty() {
        authenticator = authenticator.with_required_claims(required_claims);
    }

    Ok(authenticator)
}

/// What Lakekeeper needs to read the tokens of one OIDC provider.
#[cfg(feature = "router")]
#[derive(Debug)]
struct TokenSettings {
    roles_claim: Option<String>,
    display_name_template: Option<DisplayNameTemplate>,
    /// The provider of the roles in `roles_claim`.
    role_provider_id: ArcRoleProviderId,
}

/// The [`TokenSettings`] of every configured OIDC provider, by `idp_id`.
#[cfg(feature = "router")]
#[derive(Debug)]
pub(crate) struct TokenSettingsByProvider(HashMap<String, TokenSettings>);

#[cfg(feature = "router")]
impl TokenSettingsByProvider {
    /// The settings of the OIDC providers `config` configures. An empty `roles_claim` reads
    /// no roles.
    ///
    /// # Errors
    /// A display-name template that does not parse. Config load refuses such a template.
    pub(crate) fn from_config(config: &crate::config::DynAppConfig) -> anyhow::Result<Self> {
        oidc_provider_configs_from_config(config)
            .into_iter()
            .map(|(idp_id, provider)| {
                let display_name_template = provider.to_display_name_template().map_err(|e| {
                    anyhow::anyhow!(
                        "invalid `display_name_template` for OIDC provider `{idp_id}`: {e}"
                    )
                })?;
                let settings = TokenSettings {
                    roles_claim: provider.roles_claim.filter(|claim| !claim.is_empty()),
                    display_name_template,
                    role_provider_id: Arc::new(crate::service::RoleProviderId::new_unchecked(
                        idp_id.clone(),
                    )),
                };
                Ok((idp_id, settings))
            })
            .collect::<anyhow::Result<_>>()
            .map(Self)
    }

    /// The settings of the OIDC provider whose id is the token's `idp_id`.
    fn of_token(&self, authentication: &limes::Authentication) -> Option<&TokenSettings> {
        self.0.get(authentication.subject().idp_id()?)
    }
}

/// The response for a token the authenticator did not accept (401), or could not check: 503
/// if the identity provider or the Kubernetes API could not be reached or too many Kubernetes
/// `TokenReview`s are running, 500 if this server is misconfigured. The cause is attached for
/// server-side logging only; the body never names a rule, claim or expected value.
#[cfg(feature = "router")]
fn authentication_failed_response(cause: limes::error::Error) -> Response {
    let kind = cause.kind();
    let source: Option<Box<dyn std::error::Error + Send + Sync>> = Some(Box::new(cause));
    match kind {
        limes::error::ErrorKind::Unauthenticated => {
            ErrorModel::unauthorized("Authentication failed", "AuthenticationFailed", source)
        }
        limes::error::ErrorKind::Unavailable => ErrorModel::service_unavailable(
            "Authentication service unavailable",
            "AuthenticationUnavailable",
            source,
        ),
        limes::error::ErrorKind::Internal => ErrorModel::internal(
            "Authentication failed with internal error",
            "AuthenticationInternalError",
            source,
        ),
    }
    .into_response()
}

#[cfg(feature = "router")]
/// Use a limes [`Authenticator`] to Authenticate a request.
///
/// This middleware needs to run after [`create_request_metadata_with_trace_and_project_fn`](crate::request_metadata::create_request_metadata_with_trace_and_project_fn).
pub(crate) async fn auth_middleware_fn<
    C: super::CatalogStore,
    T: limes::Authenticator,
    A: super::authz::Authorizer,
>(
    State(state): State<AuthMiddlewareState<C, T, A>>,
    authorization: Option<TypedHeader<Authorization<Bearer>>>,
    headers: HeaderMap,
    mut request: Request,
    next: Next,
) -> Response {
    let authenticator = &state.authenticator;
    let authorizer = &state.authorizer;
    let catalog_state = state.catalog_state;
    let Some(authorization) = authorization else {
        return ErrorModel::unauthorized(
            "Missing Authorization Header",
            "MissingAuthorizationHeader",
            None,
        )
        .into_response();
    };

    let token = limes::Token::new(authorization.token());
    let authentication = match authenticator.authenticate(&token).await {
        Ok(principal) => principal,
        Err(e) => return authentication_failed_response(e),
    };
    let user_id = match UserId::try_new(authentication.subject().clone()) {
        Ok(user_id) => user_id,
        Err(e) => {
            return e.into_response();
        }
    };
    let role_id = match extract_role_id(&headers) {
        Ok(role_id) => role_id,
        Err(e) => return e.into_response(),
    };
    let actor = match resolve_actor::<C>(user_id, role_id, catalog_state.clone()).await {
        Ok(actor) => actor,
        Err(e) => return e,
    };

    // A catalog request that names no project is about the project of the warehouse it
    // addresses. Resolved here: after the token is verified, so only an authenticated
    // caller can make the server look a warehouse up, and before anything below reads
    // the request's project. A lookup failure is left to the handler, whose audit record
    // for it names the handler's own action, which this generic step does not know.
    let warehouse_project = warehouse_project_for_request(&mut request, |warehouse_id| async move {
        use crate::service::{CatalogWarehouseOps as _, WarehouseStatus};
        match C::get_warehouse_by_id(
            warehouse_id,
            WarehouseStatus::active_and_inactive(),
            catalog_state,
        )
        .await
        {
            Ok(warehouse) => warehouse.map(|warehouse| warehouse.project_id.clone()),
            Err(error) => {
                tracing::debug!(?error, %warehouse_id, "warehouse lookup for the request's project failed");
                None
            }
        }
    })
    .await;

    if let Some(request_metadata) = request.extensions_mut().get_mut::<RequestMetadata>() {
        if let Some(project_id) = warehouse_project {
            request_metadata.set_warehouse_project_id(project_id);
        }
        if let Some(engines) = matched_engines(&authentication) {
            request_metadata.set_engines(engines);
        }
        if let Err(e) = record_authentication(
            &state.token_settings,
            authentication,
            actor.clone(),
            request_metadata,
        ) {
            return e.into_response();
        }

        // Instance-admin membership is only ever consulted for an authenticated
        // principal. Assumed-roles (`Actor::Role`) and anonymous callers never
        // inherit instance-admin — role assumption is an explicit opt-in to a
        // narrower scope — so we extract the `UserId` here and never reach the
        // membership source for non-principal actors.
        if let Actor::Principal(user_id) = &actor
            && state
                .instance_admin_membership
                .is_instance_admin(user_id)
                .await
        {
            request_metadata.set_instance_admin(true);
        }

        if let Some(refusal) = admit_then_check_actor(
            &state.admission_gates,
            authorizer,
            &state.events,
            &actor,
            role_id,
            request_metadata,
        )
        .await
        {
            return refusal;
        }
    }

    next.run(request).await
}

/// The trusted engines the token acts as. Each engine configures, per identity provider, the
/// conditions a token must meet to act as that engine. Several engines may match one token.
#[cfg(feature = "router")]
fn matched_engines(
    authentication: &limes::Authentication,
) -> Option<crate::config::MatchedEngines> {
    let token_idp = authentication.subject().idp_id()?;
    let matching_engines: Vec<_> = CONFIG
        .trusted_engines
        .values()
        .filter(|engine| {
            engine
                .identities()
                .get(token_idp)
                .is_some_and(|identity| identity.matches(authentication))
        })
        .cloned()
        .collect();
    if matching_engines.is_empty() {
        return None;
    }
    tracing::debug!(
        count = matching_engines.len(),
        "Identified trusted engine(s) from token identity"
    );
    Some(crate::config::MatchedEngines::new(matching_engines))
}

/// Records the verified token on the request: its roles, the principal's details and the
/// authentication itself.
#[cfg(feature = "router")]
fn record_authentication(
    token_settings: &TokenSettingsByProvider,
    authentication: limes::Authentication,
    actor: Actor,
    request_metadata: &mut RequestMetadata,
) -> Result<(), ErrorModel> {
    let settings = token_settings.of_token(&authentication);
    apply_token_roles(&authentication, settings, request_metadata)?;
    let principal_details = PrincipalDetails::of(
        &authentication,
        settings.and_then(|s| s.display_name_template.as_ref()),
    );
    request_metadata.set_authentication(actor, authentication, principal_details);
    Ok(())
}

/// Admission gates, then the assume-role check. `Some` is the refusal the request gets.
///
/// The gates run first, so a caller a gate rejects is refused before anything else
/// resolves roles for them, and the assume-role decision sees the caller's admission
/// roles, like every other decision. A caller refused by both gets the gate's refusal.
#[cfg(feature = "router")]
async fn admit_then_check_actor<A: super::authz::Authorizer>(
    admission_gates: &AdmissionGates,
    authorizer: &A,
    events: &EventDispatcher,
    actor: &Actor,
    role_id: Option<super::RoleId>,
    request_metadata: &mut RequestMetadata,
) -> Option<Response> {
    use crate::service::authz::AuthZServerOps;

    if let Some(refusal) = run_admission_gates(admission_gates, events, request_metadata).await {
        return Some(refusal);
    }

    let check_result = if let Some(role_id) = role_id {
        use crate::service::{
            authz::{ActionDescriptor, EventAction},
            events::{
                APIEventContext, Authorization,
                context::{AuthnAction, ENTITY_TYPE_ROLE, EntityDescriptor, FIELD_NAME_ROLE_ID},
            },
        };

        #[derive(Debug)]
        struct AssumeRoleAction;
        impl EventAction for AssumeRoleAction {
            fn action_descriptor(&self) -> ActionDescriptor {
                ActionDescriptor::builder()
                    .action_name(AuthnAction::AssumeRole.as_wire())
                    .build()
            }
        }

        let mut event_ctx = APIEventContext::for_role(
            std::sync::Arc::new(request_metadata.clone()),
            events.clone(),
            role_id,
            AssumeRoleAction,
        );

        let (decision, result) = authorizer.check_actor(actor, request_metadata).await;
        if let Some(decision) = decision {
            event_ctx.set_authorizations(vec![Authorization {
                id: None,
                for_principal: None,
                action: AssumeRoleAction.action_descriptor(),
                entity: EntityDescriptor::new(ENTITY_TYPE_ROLE).field(FIELD_NAME_ROLE_ID, &role_id),
                allowed: Some(decision.allowed),
                determined_by: decision.determined_by,
                evaluation_errors: decision.evaluation_errors,
            }]);
        }
        event_ctx.record_authorization_result(result).map(|_| ())
    } else {
        let (_, result) = authorizer.check_actor(actor, request_metadata).await;
        result.map_err(crate::service::events::context::authz_to_error_no_audit)
    };

    // Ensure assume role, if present, is allowed
    check_result.err().map(IntoResponse::into_response)
}

/// Post-authentication admission gates: a coarse, pluggable rejection of an
/// already-authenticated user that must not be admitted to this instance at all
/// (e.g. an external control-plane permission service). A gate decides about the
/// request's user and sees nothing of the request but whether its token satisfies a
/// claim rule. `Some` is the refusal the request gets. No-op unless the host binary
/// registered at least one gate.
#[cfg(feature = "router")]
async fn run_admission_gates(
    admission_gates: &AdmissionGates,
    events: &EventDispatcher,
    request_metadata: &mut RequestMetadata,
) -> Option<Response> {
    if admission_gates.is_empty() {
        return None;
    }
    // Authentication has run, so the request has a user; a request without one
    // cannot be admitted.
    let Some(user_id) = request_metadata.user_id() else {
        return Some(
            ErrorModel::internal(
                "Admission cannot be decided for a request without a user",
                "AdmissionWithoutUser",
                None,
            )
            .into_response(),
        );
    };
    match admission_gates
        .admit(
            AdmissionContext::new(
                user_id,
                AdmissionTrigger::from_request(request_metadata),
                events,
            )
            .with_token_claims(TokenClaims::from_request(request_metadata)),
        )
        .await
    {
        // On admit, fold any roles the gate(s) resolved into the request
        // metadata for downstream authorization and audit.
        Ok(admission) => {
            if let Some(roles) = admission.resolved_roles {
                request_metadata.set_admission_roles(roles);
            }
            None
        }
        // The rejection variant carries its own HTTP semantics: an
        // authoritative deny is a plain 403, while a fail-closed
        // `Unavailable` is a 503 with the gate's chosen `Retry-After`.
        Err(rejection) => {
            let retry_after = match rejection.kind() {
                RejectionKind::Forbidden => None,
                // `Retry-After` is whole seconds; any sub-second remainder
                // rounds up, so a sub-second Duration still asks for at
                // least 1s of backoff and never for 0 ("retry immediately").
                RejectionKind::Unavailable { retry_after } => {
                    Some(retry_after.as_secs() + u64::from(retry_after.subsec_nanos() > 0))
                }
            };
            let mut response = rejection.into_error().into_response();
            if let Some(secs) = retry_after {
                response.headers_mut().insert(
                    axum::http::header::RETRY_AFTER,
                    axum::http::HeaderValue::from(secs),
                );
            }
            Some(response)
        }
    }
}

#[cfg(feature = "router")]
fn extract_role_id(
    headers: &HeaderMap,
) -> Result<Option<super::RoleId>, iceberg_ext::catalog::rest::IcebergErrorResponse> {
    if let Some(role_id) = headers.get(ASSUME_ROLE_BY_ID_HEADER) {
        let role_id = role_id.to_str().map_err(|e| {
            ErrorModel::bad_request(
                "Failed to parse Role-ID",
                "InvalidRoleIdError",
                Some(Box::new(e)),
            )
        })?;
        Ok(Some(super::RoleId::from_str_or_bad_request(role_id)?))
    } else {
        Ok(None)
    }
}

#[cfg(feature = "router")]
// The error is axum's own `Response`, so its size is not ours to change.
#[allow(clippy::result_large_err)]
async fn resolve_actor<C: super::CatalogStore>(
    user_id: UserId,
    role_id: Option<super::RoleId>,
    catalog_state: C::State,
) -> Result<Actor, Response> {
    use crate::service::CatalogRoleOps;

    match role_id {
        Some(role_id) => {
            match C::get_role_by_id_across_projects_cache_aware(
                role_id,
                crate::service::CachePolicy::Use,
                catalog_state,
            )
            .await
            {
                Ok(role) => Ok(Actor::Role {
                    principal: user_id,
                    assumed_role: role,
                }),
                Err(e) => Err(ErrorModel::bad_request(
                    format!("Failed to resolve role with id {role_id} presented in header {ASSUME_ROLE_BY_ID_HEADER}"),
                    "InvalidAssumeRoleId",
                    Some(Box::new(e)),
                )
                .into_response()),
            }
        }
        None => Ok(Actor::Principal(user_id)),
    }
}

#[cfg(feature = "router")]
/// The project of the warehouse a request addresses, for a request that sent no
/// `x-project-id`. `None` when it sent one, when its route addresses no warehouse, or
/// when `lookup` finds no such warehouse — the handler then answers as it does today.
async fn warehouse_project_for_request<F, Fut>(
    request: &mut Request,
    lookup: F,
) -> Option<ArcProjectId>
where
    F: FnOnce(WarehouseId) -> Fut,
    Fut: std::future::Future<Output = Option<ArcProjectId>>,
{
    use axum::{
        RequestExt as _,
        extract::{MatchedPath, RawPathParams},
    };

    use crate::service::request_project::{WarehouseReference, warehouse_reference};

    let names_a_project = request
        .extensions()
        .get::<RequestMetadata>()
        .is_none_or(|metadata| metadata.requested_project_id().is_some());
    if names_a_project {
        return None;
    }
    let method = request.method().clone();
    let matched_path = request
        .extensions()
        .get::<MatchedPath>()?
        .as_str()
        .to_owned();
    let prefix = request
        .extract_parts::<RawPathParams>()
        .await
        .ok()
        .and_then(|params| {
            params
                .iter()
                .find(|(key, _)| *key == "prefix")
                .map(|(_, value)| value.to_owned())
        });
    match warehouse_reference(
        &method,
        &matched_path,
        prefix.as_deref(),
        request.uri().query(),
    )? {
        WarehouseReference::Project(project_id) => Some(Arc::new(project_id)),
        WarehouseReference::Warehouse(warehouse_id) => lookup(warehouse_id).await,
    }
}

/// Set the roles the token carries on the request. A token without roles leaves the
/// request without token roles. The roles hold in every project.
#[cfg(feature = "router")]
fn apply_token_roles(
    authentication: &limes::Authentication,
    settings: Option<&TokenSettings>,
    request_metadata: &mut RequestMetadata,
) -> Result<(), ErrorModel> {
    if let Some(token_roles) = extract_token_roles(authentication, settings)? {
        request_metadata.set_token_roles(token_roles);
    }
    Ok(())
}

/// The roles the token carries in its identity provider's roles claim, as role idents
/// of that provider. `None` when the token carries no roles. They hold in every project.
#[cfg(feature = "router")]
fn extract_token_roles(
    authentication: &limes::Authentication,
    settings: Option<&TokenSettings>,
) -> Result<Option<XXHashSet<ArcRoleIdent>>, ErrorModel> {
    use crate::service::RoleSourceId;

    let Some((settings, roles_claim)) = settings.and_then(|s| Some((s, s.roles_claim.as_deref()?)))
    else {
        return Ok(None);
    };
    let Some(roles) = principal_details::token_roles(authentication, roles_claim) else {
        return Ok(None);
    };

    let role_idents = roles
        .into_iter()
        .map(|source_id| {
            let source_id = RoleSourceId::try_new(source_id).map_err(|e| {
                ErrorModel::bad_request(
                    format!("Invalid Role in token: {e}"),
                    "RoleSourceIdError",
                    None,
                )
                .append_detail("Could not build Request Metadata")
            })?;
            Ok(Arc::new(RoleIdent::new(
                Arc::clone(&settings.role_provider_id),
                source_id,
            )))
        })
        .collect::<Result<XXHashSet<_>, ErrorModel>>()?;

    Ok(Some(role_idents))
}

impl std::fmt::Display for UserId {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        // `<idp_id>~<sub>`; a subject without an IdP id displays as `~<sub>`.
        let idp_id = self.0.idp_id().unwrap_or("");
        let sub = self.0.subject_in_idp();
        write!(f, "{idp_id}{IDP_SEPARATOR}{sub}")
    }
}

impl UserId {
    /// Create a new `UserId` from a `Subject`.
    ///
    /// # Errors
    /// Returns an error if the subject is invalid, e.g. empty or too long.
    pub fn try_new(subject: Subject) -> Result<Self, ErrorModel> {
        Self::validate_subject(subject.subject_in_idp())?;
        if subject.idp_id().is_none() {
            return Err(ErrorModel::bad_request(
                "User ID must contain an IdP ID.",
                "InvalidUserIdError",
                None,
            ));
        }
        Ok(Self(subject))
    }

    #[must_use]
    pub fn idp_id(&self) -> Option<&str> {
        self.0.idp_id()
    }

    #[must_use]
    pub fn subject_in_idp(&self) -> &str {
        self.0.subject_in_idp()
    }

    #[cfg(feature = "test-utils")]
    #[must_use]
    pub fn new_unchecked(idp_id: &str, sub: &str) -> Self {
        Self(Subject::new(Some(idp_id.to_string()), sub.to_string()))
    }

    fn validate_subject(subject: &str) -> Result<(), ErrorModel> {
        Self::validate_len(subject)?;
        Self::no_illegal_chars(subject)?;
        Ok(())
    }

    fn validate_len(subject: &str) -> Result<(), ErrorModel> {
        // Check for empty subject
        if subject.is_empty() {
            return Err(ErrorModel::bad_request(
                "user id cannot be empty",
                "EmptyUserIdError",
                None,
            ));
        }
        if subject.len() >= 128 {
            return Err(ErrorModel::bad_request(
                "user id must be shorter than 128 chars",
                "UserIdTooLongError",
                None,
            ));
        }
        Ok(())
    }

    fn no_illegal_chars(subject: &str) -> Result<(), ErrorModel> {
        // Check for control characters
        if subject.chars().any(char::is_control) {
            return Err(ErrorModel::bad_request(
                "User ID cannot contain control characters.",
                "InvalidUserIdError",
                None,
            ));
        }
        Ok(())
    }
}

impl Actor {
    #[must_use]
    pub fn is_authenticated(&self) -> bool {
        match self {
            Actor::Anonymous => false,
            Actor::Principal(_) | Actor::Role { .. } => true,
        }
    }
}

impl InternalActor {
    #[must_use]
    #[inline]
    pub(crate) fn is_authenticated(&self) -> bool {
        match self {
            InternalActor::LakekeeperInternal => true,
            InternalActor::External(actor) => actor.is_authenticated(),
        }
    }
}

impl TryFrom<String> for UserId {
    type Error = ErrorModel;

    fn try_from(s: String) -> Result<Self, Self::Error> {
        UserId::try_from(s.as_str())
    }
}

impl<'a> TryFrom<&'a str> for UserId {
    type Error = ErrorModel;

    fn try_from(s: &'a str) -> Result<Self, Self::Error> {
        let (idp_id, sub) = s.split_once(IDP_SEPARATOR).ok_or_else(|| {
            ErrorModel::bad_request(
                format!("Invalid user id: `{s}`. Expected format: `<idp_id>~<user-id>`"),
                "InvalidUserId",
                None,
            )
        })?;
        UserId::try_new(Subject::new(Some(idp_id.to_string()), sub.to_string()))
    }
}

impl TryFrom<Subject> for UserId {
    type Error = ErrorModel;

    fn try_from(subject: Subject) -> Result<Self, Self::Error> {
        UserId::try_new(subject)
    }
}

impl From<UserId> for Subject {
    fn from(user_id: UserId) -> Self {
        user_id.0
    }
}

impl<'de> Deserialize<'de> for UserId {
    fn deserialize<D>(deserializer: D) -> api::Result<UserId, D::Error>
    where
        D: serde::Deserializer<'de>,
    {
        let s = String::deserialize(deserializer)?;
        UserId::try_from(s).map_err(|e| serde::de::Error::custom(e.message))
    }
}

impl Serialize for UserId {
    fn serialize<S>(&self, serializer: S) -> api::Result<S::Ok, S::Error>
    where
        S: serde::Serializer,
    {
        serializer.collect_str(self)
    }
}

#[cfg(test)]
// `figment::Jail::expect_with` closures return `Result<(), figment::Error>`.
#[allow(clippy::result_large_err)]
mod tests {
    use std::{
        sync::{
            Arc,
            atomic::{AtomicUsize, Ordering},
        },
        time::Duration,
    };

    use axum::{Json, Router, routing::get};
    use limes::Authenticator;
    use serde_json::json;
    use tokio::{net::TcpListener, task::JoinHandle};
    use url::Url;
    use uuid::Uuid;

    use super::*;
    use crate::{config::DynAppConfig, service::RoleId};

    async fn spawn_oidc_test_server() -> (Url, Url, JoinHandle<()>) {
        spawn_oidc_test_server_with_keys(json!({ "keys": [] })).await
    }

    async fn spawn_oidc_test_server_with_keys(
        jwks: serde_json::Value,
    ) -> (Url, Url, JoinHandle<()>) {
        let listener = TcpListener::bind("127.0.0.1:0")
            .await
            .expect("bind oidc test server");
        let addr = listener.local_addr().expect("oidc test server addr");
        let base = Url::parse(&format!("http://{addr}")).expect("oidc test server base url");
        let good_base = base.join("good/").expect("good base url");
        let bad_base = base.join("bad/").expect("bad base url");

        let good_config = json!({
            "issuer": good_base.as_str(),
            "jwks_uri": format!("{good_base}jwks"),
        });
        let bad_config = json!({
            "issuer": bad_base.as_str(),
        });

        let app = Router::new()
            .route(
                "/good/.well-known/openid-configuration",
                get({
                    let good_config = good_config.clone();
                    move || async move { Json(good_config) }
                }),
            )
            .route(
                "/bad/.well-known/openid-configuration",
                get({
                    let bad_config = bad_config.clone();
                    move || async move { Json(bad_config) }
                }),
            )
            .route(
                "/good/jwks",
                get({
                    let jwks = jwks.clone();
                    move || async move { Json(jwks) }
                }),
            );

        let handle = tokio::spawn(async move {
            axum::serve(listener, app)
                .await
                .expect("oidc test server failed");
        });

        (good_base, bad_base, handle)
    }

    fn any_of_rule(claim: &str, values: &[&str]) -> ClaimRuleConfig {
        ClaimRuleConfig {
            claim: claim.to_string(),
            separator: None,
            any_of: Some(values.iter().map(ToString::to_string).collect()),
            all_of: None,
            none_of: None,
            exists: None,
        }
    }

    fn provider(
        uri: &Url,
        required_claims: HashMap<String, ClaimRuleConfig>,
    ) -> OidcProviderConfig {
        OidcProviderConfig {
            uri: uri.clone(),
            audience: Some(vec![TEST_AUD.to_string()]),
            additional_issuers: None,
            scope: None,
            subject_claims: None,
            roles_claim: None,
            display_name_template: None,
            require_connected_on_startup: true,
            required_claims,
        }
    }

    const TEST_AUD: &str = "lakekeeper";

    struct Signer {
        key: jsonwebtoken::EncodingKey,
        jwks: serde_json::Value,
    }

    impl Signer {
        fn ed25519() -> Self {
            use base64::Engine as _;
            let key_pair = aws_lc_rs::signature::Ed25519KeyPair::generate().unwrap();
            let pkcs8 = key_pair.to_pkcs8().unwrap();
            let x = base64::engine::general_purpose::URL_SAFE_NO_PAD
                .encode(aws_lc_rs::signature::KeyPair::public_key(&key_pair).as_ref());
            Self {
                key: jsonwebtoken::EncodingKey::from_ed_der(pkcs8.as_ref()),
                jwks: json!({ "keys": [
                    { "kty": "OKP", "crv": "Ed25519", "alg": "EdDSA", "kid": "k1", "x": x }
                ]}),
            }
        }

        fn sign(&self, issuer: &Url, mut claims: serde_json::Value) -> String {
            let exp = std::time::SystemTime::now()
                .duration_since(std::time::UNIX_EPOCH)
                .unwrap()
                .as_secs()
                + 3600;
            claims["exp"] = json!(exp);
            claims["iss"] = json!(issuer.as_str());
            claims["aud"] = json!(TEST_AUD);
            let mut header = jsonwebtoken::Header::new(jsonwebtoken::Algorithm::EdDSA);
            header.kid = Some("k1".to_string());
            jsonwebtoken::encode(&header, &claims, &self.key).unwrap()
        }
    }

    async fn authenticate(
        chain: &BuiltInAuthenticators,
        token: &str,
    ) -> Result<limes::Authentication, limes::error::Error> {
        chain.authenticate(&limes::Token::new(token)).await
    }

    /// `to_rule` itself refuses the rules startup refuses, so a configuration that reuses
    /// the grammar outside `openid_providers` cannot accept them.
    #[test]
    fn to_rule_refuses_separator_on_exists() {
        let rule = ClaimRuleConfig {
            claim: "groups".to_string(),
            separator: Some(",".to_string()),
            any_of: None,
            all_of: None,
            none_of: None,
            exists: Some(true),
        };
        assert_eq!(
            rule.to_rule().unwrap_err().to_string(),
            "`separator` has no effect on `exists`; remove one of them"
        );
    }

    #[test]
    fn to_rule_refuses_a_whitespace_literal_on_a_deny() {
        let deny = ClaimRuleConfig {
            claim: "scope".to_string(),
            separator: Some("\t".to_string()),
            any_of: None,
            all_of: None,
            none_of: Some(vec!["admin".to_string()]),
            exists: None,
        };
        assert_eq!(
            deny.to_rule().unwrap_err().to_string(),
            "a whitespace `separator` on `none_of` reads only that exact character, so a value \
             delimited by any other whitespace is admitted. Write `SEPARATOR=whitespace`."
        );

        // Narrowing a grant rejects, which is the safe direction, so a grant may keep it.
        let grant = ClaimRuleConfig {
            none_of: None,
            all_of: Some(vec!["admin".to_string()]),
            ..deny
        };
        assert!(grant.to_rule().is_ok());
    }

    fn routing(
        idp_id: &str,
        issuers: &[&str],
        audiences: &[&str],
        guarded: bool,
    ) -> AuthenticatorRouting {
        AuthenticatorRouting {
            idp_id: idp_id.to_string(),
            issuers: issuers.iter().map(ToString::to_string).collect(),
            audiences: audiences.iter().map(ToString::to_string).collect(),
            guarded,
        }
    }

    /// One identity provider reached through two URLs publishes one issuer, which no
    /// configuration-time check can see. Disjoint audiences do not rescue it: a token naming
    /// both reaches only the first provider.
    #[test]
    fn shared_published_issuer_is_rejected_when_the_shadowed_provider_is_guarded() {
        let err = validate_authenticator_routing(&[
            routing(
                "oidc",
                &["https://sso.example.com/realms/x"],
                &["internal"],
                false,
            ),
            routing(
                "corp",
                &["https://sso.example.com/realms/x"],
                &["lakekeeper"],
                true,
            ),
        ])
        .unwrap_err();
        let msg = format!("{err:#}");
        assert!(msg.contains("publish the same issuer"), "{msg}");
        assert!(msg.contains("`oidc`") && msg.contains("`corp`"), "{msg}");
    }

    #[test]
    fn shared_published_issuer_is_allowed_when_no_provider_is_guarded() {
        validate_authenticator_routing(&[
            routing("oidc", &["https://idp.example.com"], &["a"], false),
            routing("corp", &["https://idp.example.com"], &["b"], false),
        ])
        .unwrap();
    }

    /// The provider that wins routing enforces its own rules on everything it takes, so
    /// guarding it and not the one it shadows leaves nothing under-enforced.
    #[test]
    fn shared_published_issuer_is_allowed_when_only_the_first_provider_is_guarded() {
        validate_authenticator_routing(&[
            routing("oidc", &["https://idp.example.com"], &["a"], true),
            routing("corp", &["https://idp.example.com"], &["b"], false),
        ])
        .unwrap();
    }

    /// Only a shared issuer creates competition; different issuers never do, whatever the
    /// audiences are.
    #[test]
    fn distinct_issuers_never_compete() {
        validate_authenticator_routing(&[
            routing("oidc", &["https://a.example.com"], &["lakekeeper"], true),
            routing("corp", &["https://b.example.com"], &["lakekeeper"], true),
        ])
        .unwrap();
    }

    /// An issuer shared through `additional_issuers` competes just as much as a primary one.
    #[test]
    fn additional_issuers_are_compared_too() {
        let err = validate_authenticator_routing(&[
            routing(
                "oidc",
                &["https://a.example.com", "https://sts.example.com"],
                &["a"],
                false,
            ),
            routing(
                "corp",
                &["https://b.example.com", "https://sts.example.com"],
                &["b"],
                true,
            ),
        ])
        .unwrap_err();
        assert!(format!("{err:#}").contains("publish the same issuer"));
    }

    /// The routing check is unit-tested; what feeds it is not. A hardcoded `guarded: false`
    /// would make the check dead in production while every routing test stayed green.
    #[tokio::test]
    async fn routing_inputs_are_wired_from_the_built_authenticators() {
        let signer = Signer::ed25519();
        let (issuer, _bad, server) = spawn_oidc_test_server_with_keys(signer.jwks.clone()).await;
        let mut config = DynAppConfig::default();
        // Alphabetical order puts the unguarded provider first, so the guarded one is shadowed.
        config
            .openid_providers
            .insert("aaa".to_string(), provider(&issuer, HashMap::new()));
        config.openid_providers.insert(
            "bbb".to_string(),
            provider(
                &issuer,
                HashMap::from([(
                    "org".to_string(),
                    any_of_rule("organizations", &["tenant-a"]),
                )]),
            ),
        );
        let err = assemble_authenticator_chain(&config, None, None)
            .await
            .unwrap_err();
        let msg = format!("{err:#}");
        assert!(msg.contains("publish the same issuer"), "{msg}");
        assert!(msg.contains("`bbb`"), "{msg}");
        server.abort();
    }

    /// Every rule of a provider must hold, and the alphabetically first failure is reported.
    #[tokio::test]
    async fn all_rules_of_a_provider_are_enforced_in_name_order() {
        let signer = Signer::ed25519();
        let (issuer, _bad, server) = spawn_oidc_test_server_with_keys(signer.jwks.clone()).await;
        let mut config = DynAppConfig::default();
        config.openid_providers.insert(
            "x".to_string(),
            provider(
                &issuer,
                HashMap::from([
                    (
                        "aaa".to_string(),
                        any_of_rule("organizations", &["tenant-a"]),
                    ),
                    ("zzz".to_string(), any_of_rule("department", &["eng"])),
                ]),
            ),
        );
        let chain = assemble_authenticator_chain(&config, None, None)
            .await
            .unwrap()
            .unwrap();

        let both = json!({ "sub": "u", "organizations": ["tenant-a"], "department": "eng" });
        assert!(
            authenticate(&chain, &signer.sign(&issuer, both))
                .await
                .is_ok()
        );

        // Satisfying only the first rule is not enough: the second is reported.
        let only_first = json!({ "sub": "u", "organizations": ["tenant-a"] });
        assert_eq!(
            authenticate(&chain, &signer.sign(&issuer, only_first))
                .await
                .unwrap_err()
                .rejection(),
            Some(&limes::RejectionReason::ClaimRuleFailed {
                rule: "x/zzz".to_string(),
            })
        );
        // Failing both names the alphabetically first one only.
        let neither = json!({ "sub": "u" });
        assert_eq!(
            authenticate(&chain, &signer.sign(&issuer, neither))
                .await
                .unwrap_err()
                .rejection(),
            Some(&limes::RejectionReason::ClaimRuleFailed {
                rule: "x/aaa".to_string(),
            })
        );
        server.abort();
    }

    /// Environment variables through to a signed token, the seam config tests and
    /// token tests each stop short of.
    #[tokio::test]
    async fn env_configured_required_claims_are_enforced() {
        let signer = Signer::ed25519();
        let (issuer, _bad, server) = spawn_oidc_test_server_with_keys(signer.jwks.clone()).await;
        let mut captured = None;
        figment::Jail::expect_with(|jail| {
            jail.set_env("LAKEKEEPER_TEST__OPENID_PROVIDERS__X__URI", &issuer);
            jail.set_env(
                "LAKEKEEPER_TEST__OPENID_PROVIDERS__X__REQUIRED_CLAIMS__ORG__CLAIM",
                "organizations",
            );
            jail.set_env(
                "LAKEKEEPER_TEST__OPENID_PROVIDERS__X__REQUIRED_CLAIMS__ORG__ANY_OF",
                "[tenant-a]",
            );
            captured = Some(crate::config::get_config());
            Ok(())
        });
        let config = captured.unwrap();
        assert_eq!(config.openid_providers["x"].required_claims.len(), 1);

        let chain = assemble_authenticator_chain(&config, None, None)
            .await
            .unwrap()
            .unwrap();
        let ok = signer.sign(
            &issuer,
            json!({ "sub": "u", "organizations": ["tenant-a"] }),
        );
        assert_eq!(
            authenticate(&chain, &ok)
                .await
                .unwrap()
                .subject()
                .subject_in_idp(),
            "u"
        );
        let wrong = signer.sign(
            &issuer,
            json!({ "sub": "u", "organizations": ["tenant-b"] }),
        );
        assert_eq!(
            authenticate(&chain, &wrong).await.unwrap_err().rejection(),
            Some(&limes::RejectionReason::ClaimRuleFailed {
                rule: "x/org".to_string(),
            })
        );
        server.abort();
    }

    /// The flat container takes any spelling the environment offers, so a misspelt one reaches
    /// no field and the rules simply vanish — every token from that provider is then admitted.
    /// Nothing at parse time can catch it, which is why the rule count is logged at boot even
    /// when it is zero: the missing confirmation is the only signal an operator gets.
    #[tokio::test]
    #[tracing_test::traced_test]
    async fn a_misspelt_required_claims_container_leaves_no_rules() {
        let signer = Signer::ed25519();
        let (issuer, _bad, server) = spawn_oidc_test_server_with_keys(signer.jwks.clone()).await;
        let load = |key: &str| {
            let mut captured = None;
            let (issuer, key) = (issuer.clone(), key.to_string());
            figment::Jail::expect_with(|jail| {
                jail.set_env("LAKEKEEPER_TEST__OPENID_PROVIDER_URI", &issuer);
                jail.set_env(
                    format!("LAKEKEEPER_TEST__{key}__ORG__CLAIM"),
                    "organizations",
                );
                jail.set_env(format!("LAKEKEEPER_TEST__{key}__ORG__ANY_OF"), "[tenant-a]");
                captured = Some(crate::config::get_config());
                Ok(())
            });
            captured.unwrap()
        };
        assert_eq!(
            load("OPENID_REQUIRED_CLAIMS").openid_required_claims.len(),
            1
        );
        // Singular, and transposed: both are silently dropped.
        for misspelt in ["OPENID_REQUIRED_CLAIM", "OPENID_REQUIRED_CLAMIS"] {
            let config = load(misspelt);
            assert!(
                config.openid_required_claims.is_empty(),
                "{misspelt} must reach no field"
            );
            let chain = assemble_authenticator_chain(&config, None, None)
                .await
                .unwrap()
                .unwrap();
            let unwanted = signer.sign(
                &issuer,
                json!({ "sub": "u", "organizations": ["tenant-b"] }),
            );
            assert!(
                authenticate(&chain, &unwanted).await.is_ok(),
                "{misspelt}: no rule is enforced"
            );
            // The zero count is the operator's only signal that the rules never arrived, so
            // it must be logged rather than skipped as uninteresting.
            assert!(
                logs_contain("Requiring 0 claim rule(s) for OIDC provider oidc: []"),
                "{misspelt}: the zero rule count must be logged"
            );
        }
        server.abort();
    }

    #[tokio::test]
    async fn required_claims_admit_and_reject_signed_tokens() {
        let signer = Signer::ed25519();
        let (issuer, _bad, server) = spawn_oidc_test_server_with_keys(signer.jwks.clone()).await;
        let mut config = DynAppConfig::default();
        config.openid_providers.insert(
            "x".to_string(),
            provider(
                &issuer,
                HashMap::from([(
                    "org".to_string(),
                    any_of_rule("organizations", &["tenant-a"]),
                )]),
            ),
        );
        let chain = assemble_authenticator_chain(&config, None, None)
            .await
            .unwrap()
            .unwrap();

        let ok = signer.sign(
            &issuer,
            json!({ "sub": "u", "organizations": ["tenant-a"] }),
        );
        let auth = authenticate(&chain, &ok).await.unwrap();
        assert_eq!(auth.subject().subject_in_idp(), "u");

        let wrong = signer.sign(
            &issuer,
            json!({ "sub": "u", "organizations": ["tenant-b"] }),
        );
        let err = authenticate(&chain, &wrong).await.unwrap_err();
        assert_eq!(
            err.rejection(),
            Some(&limes::RejectionReason::ClaimRuleFailed {
                // Rules are reported as `<idp_id>/<rule>`.
                rule: "x/org".to_string(),
            })
        );
        let rendered = format!("{err} {err:?}");
        assert!(!rendered.contains("tenant-"), "{rendered}");

        let missing = signer.sign(&issuer, json!({ "sub": "u" }));
        assert_eq!(
            authenticate(&chain, &missing)
                .await
                .unwrap_err()
                .rejection(),
            Some(&limes::RejectionReason::ClaimRuleFailed {
                rule: "x/org".to_string(),
            })
        );

        server.abort();
    }

    /// `SCOPE=x` and an explicit whitespace-separated `all_of` rule on `scope` reject the
    /// same token the same way.
    #[tokio::test]
    async fn scope_sugar_is_equivalent_to_explicit_scope_rule() {
        let signer = Signer::ed25519();
        let (issuer, _bad, server) = spawn_oidc_test_server_with_keys(signer.jwks.clone()).await;

        let mut sugar = DynAppConfig::default();
        let mut p = provider(&issuer, HashMap::new());
        p.scope = Some("admin".to_string());
        sugar.openid_providers.insert("x".to_string(), p);

        let mut explicit = DynAppConfig::default();
        let rule = ClaimRuleConfig {
            claim: "scope".to_string(),
            separator: Some(" ".to_string()),
            any_of: None,
            all_of: Some(vec!["admin".to_string()]),
            none_of: None,
            exists: None,
        };
        explicit.openid_providers.insert(
            "x".to_string(),
            provider(&issuer, HashMap::from([("scopes".to_string(), rule)])),
        );

        let token_ok = signer.sign(&issuer, json!({ "sub": "u", "scope": "openid admin" }));
        let token_bad = signer.sign(&issuer, json!({ "sub": "u", "scope": "openid" }));
        // Where the two intentionally diverge: the sugar splits on any whitespace and falls
        // back to `scp`; an explicit rule splits only on its literal separator and reads
        // only the named claim.
        let token_tab = signer.sign(&issuer, json!({ "sub": "u", "scope": "openid\tadmin" }));
        let token_scp = signer.sign(&issuer, json!({ "sub": "u", "scp": ["admin"] }));
        for (config, rejection) in [
            (sugar, limes::RejectionReason::ScopeMissing),
            (
                explicit,
                limes::RejectionReason::ClaimRuleFailed {
                    rule: "x/scopes".to_string(),
                },
            ),
        ] {
            let chain = assemble_authenticator_chain(&config, None, None)
                .await
                .unwrap()
                .unwrap();
            authenticate(&chain, &token_ok).await.unwrap();
            let err = authenticate(&chain, &token_bad).await.unwrap_err();
            assert_eq!(err.rejection(), Some(&rejection));

            let tab = authenticate(&chain, &token_tab).await;
            let scp = authenticate(&chain, &token_scp).await;
            if rejection == limes::RejectionReason::ScopeMissing {
                tab.unwrap();
                scp.unwrap();
            } else {
                assert_eq!(tab.unwrap_err().rejection(), Some(&rejection));
                assert_eq!(scp.unwrap_err().rejection(), Some(&rejection));
            }
        }
        server.abort();
    }

    #[tokio::test]
    async fn rejected_token_response_is_a_generic_401() {
        use http_body_util::BodyExt as _;
        let cause = limes::error::Error::rejected(limes::RejectionReason::ClaimRuleFailed {
            rule: "org".to_string(),
        });
        let response = authentication_failed_response(cause);
        assert_eq!(response.status(), http::StatusCode::UNAUTHORIZED);
        let body = response.into_body().collect().await.unwrap().to_bytes();
        let body: serde_json::Value = serde_json::from_slice(&body).unwrap();
        assert_eq!(body["error"]["type"], "AuthenticationFailed");
        assert_eq!(body["error"]["message"], "Authentication failed");
        assert_eq!(body["error"]["code"], 401);
        let stack = body["error"]["stack"].as_array().unwrap();
        assert_eq!(stack.len(), 1);
        assert!(stack[0].as_str().unwrap().starts_with("Error ID: "));
        let text = body.to_string();
        assert!(!text.contains("org"), "{text}");
        assert!(!text.contains("rule"), "{text}");
    }

    /// A token that could not be checked is not the client's fault: 503 while the identity
    /// provider cannot be reached, 500 for a server fault. The body names neither.
    #[tokio::test]
    async fn unchecked_token_response_follows_the_error_kind() {
        use http_body_util::BodyExt as _;
        let unavailable = limes::error::Error::FetchJwksError {
            url: "https://idp.example/jwks".to_string(),
            source: std::sync::Arc::new(std::io::Error::other("connection refused")),
        };
        let internal = limes::error::Error::internal("Failed to build the client", "no TLS");
        for (cause, code, error_type, message) in [
            (
                unavailable,
                503,
                "AuthenticationUnavailable",
                "Authentication service unavailable",
            ),
            (
                internal,
                500,
                "AuthenticationInternalError",
                "Authentication failed with internal error",
            ),
        ] {
            let response = authentication_failed_response(cause);
            assert_eq!(response.status().as_u16(), code);
            let body = response.into_body().collect().await.unwrap().to_bytes();
            let body: serde_json::Value = serde_json::from_slice(&body).unwrap();
            assert_eq!(body["error"]["type"], error_type);
            assert_eq!(body["error"]["message"], message);
            assert_eq!(body["error"]["code"], code);
            let stack = body["error"]["stack"].as_array().unwrap();
            assert_eq!(stack.len(), 1);
            assert!(stack[0].as_str().unwrap().starts_with("Error ID: "));
        }
    }

    #[tokio::test]
    async fn invalid_required_claim_fails_startup_before_network() {
        let (_good, bad_base, server) = spawn_oidc_test_server().await;
        let mut rule = any_of_rule("org", &[]);
        rule.any_of = Some(vec![]);
        let providers = vec![(
            "acme".to_string(),
            provider(&bad_base, HashMap::from([("org".to_string(), rule)])),
        )];
        let err = build_oidc_authenticators(providers).await.unwrap_err();
        let msg = format!("{err:#}");
        assert!(msg.contains("required claim rule `org`"), "{msg}");
        assert!(msg.contains("acme"), "{msg}");
        server.abort();
    }

    #[test]
    fn oidc_provider_configs_from_config_uses_legacy_provider_id_and_roles_claim() {
        let mut config = DynAppConfig::default();
        config.openid_provider_uri = Some(url::Url::parse("https://issuer.example.com").unwrap());
        config.openid_audience = Some(vec!["lakekeeper".to_string()]);
        config.openid_additional_issuers = Some(vec!["https://sts.example.com".to_string()]);
        config.openid_scope = Some("openid".to_string());
        config.openid_subject_claim = Some(vec!["sub".to_string()]);
        config.openid_roles_claim = Some("roles".to_string());
        config.openid_display_name_template = Some("Service Account {email}".to_string());
        config.openid_required_claims.insert(
            "org".to_string(),
            any_of_rule("organizations", &["tenant-a"]),
        );

        let providers = oidc_provider_configs_from_config(&config);

        assert_eq!(providers.len(), 1);
        assert_eq!(providers[0].0, OIDC_IDP_ID);
        assert_eq!(
            providers[0].1.required_claims,
            config.openid_required_claims
        );
        assert_eq!(
            providers[0].1.audience,
            Some(vec!["lakekeeper".to_string()])
        );
        assert_eq!(
            providers[0].1.additional_issuers,
            Some(vec!["https://sts.example.com".to_string()])
        );
        assert_eq!(providers[0].1.scope, Some("openid".to_string()));
        assert_eq!(providers[0].1.subject_claims, Some(vec!["sub".to_string()]));
        assert_eq!(providers[0].1.roles_claim, Some("roles".to_string()));
        assert_eq!(
            providers[0].1.display_name_template,
            Some("Service Account {email}".to_string())
        );
        assert!(providers[0].1.require_connected_on_startup);
    }

    #[test]
    fn oidc_provider_configs_from_config_adds_multi_provider_config() {
        let mut config = DynAppConfig::default();
        config.openid_provider_uri = Some(url::Url::parse("https://legacy.example.com").unwrap());
        config.openid_providers.insert(
            "okta".to_string(),
            OidcProviderConfig {
                uri: url::Url::parse("https://company.okta.com").unwrap(),
                audience: None,
                additional_issuers: None,
                scope: None,
                subject_claims: None,
                roles_claim: Some("groups".to_string()),
                display_name_template: None,
                require_connected_on_startup: false,
                required_claims: HashMap::new(),
            },
        );

        let providers = oidc_provider_configs_from_config(&config);

        assert_eq!(providers.len(), 2);
        assert_eq!(providers[0].0, OIDC_IDP_ID);
        // Primary's `require_connected_on_startup` is hardcoded `true` in
        // `oidc_provider_configs_from_config` and must stay that way even when
        // optional extras are also configured. Pinning the invariant.
        assert!(providers[0].1.require_connected_on_startup);
        assert_eq!(providers[1].0, "okta");
        assert_eq!(providers[1].1.roles_claim, Some("groups".to_string()));
        assert!(!providers[1].1.require_connected_on_startup);
    }

    /// Multiple extras are returned in deterministic alphabetical order of
    /// `idp_id`. This is operator-visible (chain order ⇒ which provider gets
    /// tried first for an ambiguous token) and `HashMap`'s iteration order is
    /// non-deterministic, so the explicit sort must hold.
    #[test]
    fn oidc_provider_configs_from_config_sorts_extras_alphabetically() {
        let mut config = DynAppConfig::default();
        // Insert in a non-alphabetical order so a naive "iteration order" sort
        // would still produce the wrong result.
        for name in ["zapier", "entra", "okta"] {
            config.openid_providers.insert(
                name.to_string(),
                OidcProviderConfig {
                    uri: url::Url::parse(&format!("https://{name}.example.com")).unwrap(),
                    audience: None,
                    additional_issuers: None,
                    scope: None,
                    subject_claims: None,
                    roles_claim: None,
                    display_name_template: None,
                    require_connected_on_startup: true,
                    required_claims: HashMap::new(),
                },
            );
        }

        let providers = oidc_provider_configs_from_config(&config);
        let ids: Vec<&str> = providers.iter().map(|(id, _)| id.as_str()).collect();

        // No primary URI → just the extras, alphabetically.
        assert_eq!(ids, vec!["entra", "okta", "zapier"]);
    }

    fn provider_with_template(template: Option<&str>) -> (String, OidcProviderConfig) {
        (
            "acme".to_string(),
            OidcProviderConfig {
                uri: url::Url::parse("https://issuer.example.com").unwrap(),
                audience: None,
                additional_issuers: None,
                scope: None,
                subject_claims: None,
                roles_claim: None,
                display_name_template: template.map(str::to_string),
                require_connected_on_startup: true,
                required_claims: HashMap::new(),
            },
        )
    }

    /// Config load refuses a malformed template; the settings report it too, naming the
    /// provider.
    #[test]
    fn token_settings_reject_a_malformed_display_name_template() {
        let (idp_id, provider) = provider_with_template(Some("Service Account {email"));
        let mut config = DynAppConfig::default();
        config.openid_providers.insert(idp_id, provider);
        let err = TokenSettingsByProvider::from_config(&config).unwrap_err();
        assert_eq!(
            err.to_string(),
            "invalid `display_name_template` for OIDC provider `acme`: unmatched `{` in \
             display-name template (write a literal brace as `{{`)"
        );
    }

    #[tokio::test]
    async fn get_default_authenticator_from_config_chain_order_primary_additional_k8s() {
        let (good_base, _bad_base, server) = spawn_oidc_test_server().await;
        let mut config = DynAppConfig::default();
        config.openid_provider_uri = Some(good_base.clone());
        config.openid_providers.insert(
            "okta".to_string(),
            OidcProviderConfig {
                uri: good_base.clone(),
                audience: None,
                additional_issuers: None,
                scope: None,
                subject_claims: None,
                roles_claim: None,
                display_name_template: None,
                require_connected_on_startup: true,
                required_claims: HashMap::new(),
            },
        );

        let k8s_stub = limes::jwks::JWKSWebAuthenticator::new(
            good_base.as_str(),
            Some(Duration::from_hours(1)),
        )
        .await
        .expect("k8s stub authenticator")
        .set_idp_id(K8S_IDP_ID);

        let authenticator =
            assemble_authenticator_chain(&config, Some(AuthenticatorEnum::from(k8s_stub)), None)
                .await
                .expect("build authenticators")
                .expect("authn enabled");

        let idp_ids = authenticator
            .idp_ids()
            .into_iter()
            .map(|id| id.map(str::to_string))
            .collect::<Vec<_>>();
        assert_eq!(
            idp_ids,
            vec![
                Some(OIDC_IDP_ID.to_string()),
                Some("okta".to_string()),
                Some(K8S_IDP_ID.to_string()),
            ]
        );

        server.abort();
    }

    #[tokio::test]
    async fn get_default_authenticator_from_config_skips_optional_provider() {
        let (good_base, bad_base, server) = spawn_oidc_test_server().await;
        let mut config = DynAppConfig::default();
        config.openid_provider_uri = Some(good_base);
        config.openid_providers.insert(
            "bad".to_string(),
            OidcProviderConfig {
                uri: bad_base,
                audience: None,
                additional_issuers: None,
                scope: None,
                subject_claims: None,
                roles_claim: None,
                display_name_template: None,
                require_connected_on_startup: false,
                required_claims: HashMap::new(),
            },
        );

        let authenticator = assemble_authenticator_chain(&config, None, None)
            .await
            .expect("build authenticators")
            .expect("authn enabled");

        let idp_ids = authenticator
            .idp_ids()
            .into_iter()
            .map(|id| id.map(str::to_string))
            .collect::<Vec<_>>();
        assert_eq!(idp_ids, vec![Some(OIDC_IDP_ID.to_string())]);

        server.abort();
    }

    #[tokio::test]
    async fn get_default_authenticator_from_config_fails_required_provider() {
        let (good_base, bad_base, server) = spawn_oidc_test_server().await;
        let mut config = DynAppConfig::default();
        config.openid_provider_uri = Some(good_base);
        config.openid_providers.insert(
            "bad".to_string(),
            OidcProviderConfig {
                uri: bad_base,
                audience: None,
                additional_issuers: None,
                scope: None,
                subject_claims: None,
                roles_claim: None,
                display_name_template: None,
                require_connected_on_startup: true,
                required_claims: HashMap::new(),
            },
        );

        let result = assemble_authenticator_chain(&config, None, None).await;
        assert!(result.is_err());

        server.abort();
    }

    /// `require_connected_on_startup=false` must not let the whole auth system
    /// silently disable itself: when every configured provider is optional and
    /// all of them fail, refuse to boot.
    #[tokio::test]
    async fn get_default_authenticator_refuses_when_all_optional_providers_fail() {
        let (_good_base, bad_base, server) = spawn_oidc_test_server().await;
        let mut config = DynAppConfig::default();
        // No primary URI, no K8s — only an optional provider that will fail discovery.
        config.openid_providers.insert(
            "bad".to_string(),
            OidcProviderConfig {
                uri: bad_base,
                audience: None,
                additional_issuers: None,
                scope: None,
                subject_claims: None,
                roles_claim: None,
                display_name_template: None,
                require_connected_on_startup: false,
                required_claims: HashMap::new(),
            },
        );

        let result = assemble_authenticator_chain(&config, None, None).await;
        let err = result.expect_err(
            "must refuse to boot when every configured provider failed, even if all optional",
        );
        let chain = format!("{err:#}");
        assert!(
            chain.contains("Refusing to start with authentication disabled"),
            "error must explain the refusal, got: {chain}",
        );

        server.abort();
    }

    /// EKS-only shape: no primary `OPENID_PROVIDER_URI`, one extra OIDC provider
    /// for Kubernetes workloads, and `enable_kubernetes_authentication` for
    /// in-cluster service accounts. The chain must contain exactly the extra
    /// provider followed by the K8s authenticator — no `OIDC_IDP_ID` link.
    #[tokio::test]
    async fn get_default_authenticator_from_config_k8s_and_provider_no_primary() {
        let (good_base, _bad_base, server) = spawn_oidc_test_server().await;
        let mut config = DynAppConfig::default();
        // Intentionally no `openid_provider_uri` — only an extra provider + K8s.
        config.openid_providers.insert(
            "ekscluster".to_string(),
            OidcProviderConfig {
                uri: good_base.clone(),
                audience: None,
                additional_issuers: None,
                scope: None,
                subject_claims: None,
                roles_claim: None,
                display_name_template: None,
                require_connected_on_startup: true,
                required_claims: HashMap::new(),
            },
        );

        let k8s_stub = limes::jwks::JWKSWebAuthenticator::new(
            good_base.as_str(),
            Some(Duration::from_hours(1)),
        )
        .await
        .expect("k8s stub authenticator")
        .set_idp_id(K8S_IDP_ID);

        let authenticator =
            assemble_authenticator_chain(&config, Some(AuthenticatorEnum::from(k8s_stub)), None)
                .await
                .expect("build authenticators")
                .expect("authn enabled");

        let idp_ids = authenticator
            .idp_ids()
            .into_iter()
            .map(|id| id.map(str::to_string))
            .collect::<Vec<_>>();
        assert_eq!(
            idp_ids,
            vec![Some("ekscluster".to_string()), Some(K8S_IDP_ID.to_string()),],
            "chain must be extra-provider then K8s, with no primary `oidc` link",
        );

        server.abort();
    }

    const TEST_K8S_UID: &str = "dddddddd-0000-0000-0000-000000000001";

    /// A Kubernetes authenticator whose API server authenticates every token it reviews, and
    /// counts the reviews in `reviews`.
    fn kubernetes_authenticator_accepting_all(reviews: Arc<AtomicUsize>) -> AuthenticatorEnum {
        let api = tower::service_fn(move |_: http::Request<kube::client::Body>| {
            reviews.fetch_add(1, Ordering::SeqCst);
            let review = json!({
                "apiVersion": "authentication.k8s.io/v1",
                "kind": "TokenReview",
                "metadata": {},
                "spec": {},
                "status": {
                    "authenticated": true,
                    "user": {
                        "username": "system:serviceaccount:test-ns:test-sa",
                        "uid": TEST_K8S_UID,
                    },
                },
            });
            std::future::ready(Ok::<_, std::io::Error>(http::Response::new(
                http_body_util::Full::new(bytes::Bytes::from(review.to_string())),
            )))
        });
        limes::kubernetes::KubernetesAuthenticator::new_with_client(
            Some(K8S_IDP_ID),
            vec![],
            kube::client::Client::new(api, "default"),
        )
        .expect("kubernetes authenticator")
        .into()
    }

    /// The only authenticator checks every token, also one its routing check declines: the
    /// Kubernetes API server can accept tokens that are not JWTs.
    #[tokio::test]
    async fn a_single_authenticator_checks_tokens_that_routing_declines() {
        let reviews = Arc::new(AtomicUsize::new(0));
        let authenticator = assemble_authenticator_chain(
            &DynAppConfig::default(),
            Some(kubernetes_authenticator_accepting_all(reviews.clone())),
            None,
        )
        .await
        .expect("build authenticators")
        .expect("authn enabled");

        let token = limes::Token::new("test-token-that-is-not-a-jwt");
        assert!(!authenticator.can_handle_token(&token));
        let authentication = authenticator
            .authenticate(&token)
            .await
            .expect("accepted by the TokenReview");

        assert_eq!(authentication.subject().idp_id(), Some(K8S_IDP_ID));
        assert_eq!(authentication.subject().subject_in_idp(), TEST_K8S_UID);
        assert_eq!(reviews.load(Ordering::SeqCst), 1);
    }

    /// In a chain, a token that no authenticator's routing check accepts is rejected without a
    /// `TokenReview`.
    #[tokio::test]
    async fn a_chain_rejects_tokens_that_routing_declines() {
        let (good_base, _bad_base, server) = spawn_oidc_test_server().await;
        let mut config = DynAppConfig::default();
        config.openid_provider_uri = Some(good_base);
        let reviews = Arc::new(AtomicUsize::new(0));
        let authenticator = assemble_authenticator_chain(
            &config,
            Some(kubernetes_authenticator_accepting_all(reviews.clone())),
            None,
        )
        .await
        .expect("build authenticators")
        .expect("authn enabled");

        let err = authenticate(&authenticator, "test-token-that-is-not-a-jwt")
            .await
            .expect_err("no authenticator can handle the token");

        assert!(
            matches!(err, limes::error::Error::NoAuthenticatorCanHandleToken),
            "{err}"
        );
        assert_eq!(reviews.load(Ordering::SeqCst), 0);

        server.abort();
    }

    #[test]
    fn user_id_displays_as_idp_id_separator_subject() {
        for (subject, expected) in [
            (
                Subject::new(Some("oidc".to_string()), "123".to_string()),
                "oidc~123",
            ),
            (
                Subject::new(Some("kubernetes".to_string()), "a~b".to_string()),
                "kubernetes~a~b",
            ),
            (Subject::new(None, "123".to_string()), "~123"),
        ] {
            assert_eq!(UserId(subject).to_string(), expected);
        }
    }

    #[test]
    fn test_user_id() {
        let user_id = UserId::try_from("oidc~123".to_string()).unwrap();
        assert_eq!(
            user_id,
            UserId(Subject::new(Some("oidc".to_string()), "123".to_string()))
        );
        assert_eq!(user_id.to_string(), "oidc~123");

        let user_id = UserId::try_from("kubernetes~1234".to_string()).unwrap();
        assert_eq!(
            user_id,
            UserId(Subject::new(
                Some("kubernetes".to_string()),
                "1234".to_string()
            ))
        );
        assert_eq!(user_id.to_string(), "kubernetes~1234");

        // ------ Serde ------
        let user_id: UserId = serde_json::from_str(r#""oidc~123""#).unwrap();
        assert_eq!(
            user_id,
            UserId(Subject::new(Some("oidc".to_string()), "123".to_string()))
        );

        let user_id: UserId = serde_json::from_str(r#""kubernetes~123""#).unwrap();
        assert_eq!(
            user_id,
            UserId(Subject::new(
                Some("kubernetes".to_string()),
                "123".to_string()
            ))
        );
    }

    #[test]
    /// Test special cases:
    /// * empty idp (must not work)
    /// * empty sub (must not work)
    /// * sub with control characters (must not work)
    fn test_invalid_user_ids() {
        // empty idp
        let user_id = UserId::try_from("~123");
        assert!(user_id.is_err());

        // empty sub
        let user_id = UserId::try_from("oidc~");
        assert!(user_id.is_err());

        // sub with control characters
        let user_id = UserId::try_from("oidc~123\n");
        assert!(user_id.is_err());
    }

    #[test]
    /// Test UTF-8
    /// * user-id contains UTF-8 character (non-ASCII)
    /// * user-id starts with separator
    /// * user-id ends with separator
    /// * user-id contains separator
    fn test_user_ids_utf8() {
        // user-id contains UTF-8 character (non-ASCII)
        let user_id = UserId::try_from("oidc~1234é").unwrap();
        assert_eq!(
            user_id,
            UserId(Subject::new(Some("oidc".to_string()), "1234é".to_string()))
        );

        // user-id starts with separator
        let user_id = UserId::try_from("oidc~~1234").unwrap();
        assert_eq!(
            user_id,
            UserId(Subject::new(Some("oidc".to_string()), "~1234".to_string()))
        );

        // user-id ends with separator
        let user_id = UserId::try_from("oidc~1234~").unwrap();
        assert_eq!(
            user_id,
            UserId(Subject::new(Some("oidc".to_string()), "1234~".to_string()))
        );

        // user-id contains separator
        let user_id = UserId::try_from("oidc~1234~5678").unwrap();
        assert_eq!(
            user_id,
            UserId(Subject::new(
                Some("oidc".to_string()),
                "1234~5678".to_string()
            ))
        );

        // e-mail address as user-id
        let user_id = UserId::try_from("oidc~foo.bar@lakekeeper.io").unwrap();
        assert_eq!(
            user_id,
            UserId(Subject::new(
                Some("oidc".to_string()),
                "foo.bar@lakekeeper.io".to_string()
            ))
        );

        // e-mail with separator
        let user_id = UserId::try_from("oidc~foo~bar@lakekeeper.io").unwrap();
        assert_eq!(
            user_id,
            UserId(Subject::new(
                Some("oidc".to_string()),
                "foo~bar@lakekeeper.io".to_string()
            ))
        );
    }

    #[test]
    fn test_extract_role_id_case_insensitivity() {
        let headers = HeaderMap::new();
        let role_id = extract_role_id(&headers).unwrap();
        assert_eq!(role_id, None);

        let mut headers = HeaderMap::new();
        let this_role_id = Uuid::now_v7();
        headers.insert("X-Assume-Role", this_role_id.to_string().parse().unwrap());
        let role_id = extract_role_id(&headers).unwrap().unwrap();
        assert_eq!(role_id, RoleId::new(this_role_id));

        let mut headers = HeaderMap::new();
        headers.insert(
            ASSUME_ROLE_BY_ID_HEADER,
            this_role_id.to_string().parse().unwrap(),
        );
        let role_id = extract_role_id(&headers).unwrap().unwrap();
        assert_eq!(role_id, RoleId::new(this_role_id));
    }

    mod warehouse_project {
        use std::{
            str::FromStr as _,
            sync::{
                Arc,
                atomic::{AtomicUsize, Ordering},
            },
        };

        use axum::{
            Router,
            body::Body,
            extract::Request,
            http::{Method, StatusCode},
            middleware::{Next, from_fn},
            routing::{get, post},
        };
        use tower::ServiceExt as _;

        use super::super::warehouse_project_for_request;
        use crate::{
            ProjectId, WarehouseId,
            request_metadata::RequestMetadata,
            service::{ArcProjectId, UserId},
        };

        const WAREHOUSE: &str = "01970000-0000-7000-8000-00000000000a";
        const WAREHOUSE_PROJECT: &str = "01970000-0000-7000-8000-00000000000b";
        const HEADER_PROJECT: &str = "01970000-0000-7000-8000-00000000000c";

        /// Runs one request through a router shaped like the real one: the metadata
        /// is attached outside, the step runs in a route-level layer, and the handler
        /// answers with the project the metadata ends up with. Returns that project
        /// and how often the warehouse lookup ran.
        async fn project_after(
            method: Method,
            uri: &str,
            header_project: Option<&str>,
        ) -> (String, usize) {
            let lookups = Arc::new(AtomicUsize::new(0));
            let counted = lookups.clone();
            let step = move |mut request: Request, next: Next| {
                let counted = counted.clone();
                async move {
                    let project = warehouse_project_for_request(&mut request, |id| {
                        counted.fetch_add(1, Ordering::SeqCst);
                        async move {
                            (id == WarehouseId::from(uuid::Uuid::parse_str(WAREHOUSE).unwrap()))
                                .then(|| {
                                    Arc::new(ProjectId::from_str(WAREHOUSE_PROJECT).unwrap())
                                        as ArcProjectId
                                })
                        }
                    })
                    .await;
                    if let (Some(project), Some(metadata)) = (
                        project,
                        request.extensions_mut().get_mut::<RequestMetadata>(),
                    ) {
                        metadata.set_warehouse_project_id(project);
                    }
                    next.run(request).await
                }
            };
            let echo = |request: Request| async move {
                request
                    .extensions()
                    .get::<RequestMetadata>()
                    .and_then(RequestMetadata::requested_project_id)
                    .map_or_else(|| "none".to_string(), ToString::to_string)
            };
            // `/config` also answers `DELETE`, a method the endpoint registry does not
            // know for that path, so a request through it exercises the "known path,
            // unlisted method" case without axum's own 405 masking the result.
            let catalog = Router::new()
                .route("/{prefix}/namespaces", get(echo))
                .route("/config", get(echo).delete(echo))
                .route("/aws/s3/sign", post(echo));
            let app = Router::new()
                .nest("/catalog/v1", catalog)
                .route("/management/v1/project-list", get(echo))
                .layer(from_fn(step));
            let header_project = header_project.map(|p| ProjectId::from_str(p).unwrap());
            let app = app.layer(from_fn(move |mut request: Request, next: Next| {
                let header_project = header_project.clone();
                async move {
                    // `test_user` starts without a project, like a request without the header.
                    let mut metadata =
                        RequestMetadata::test_user(UserId::new_unchecked("oidc", "test-user-one"));
                    if let Some(project) = header_project {
                        metadata.with_project_id(project);
                    }
                    request.extensions_mut().insert(metadata);
                    next.run(request).await
                }
            }));
            let response = app
                .oneshot(
                    Request::builder()
                        .method(method)
                        .uri(uri)
                        .body(Body::empty())
                        .unwrap(),
                )
                .await
                .unwrap();
            assert_eq!(response.status(), StatusCode::OK);
            let body = axum::body::to_bytes(response.into_body(), usize::MAX)
                .await
                .unwrap();
            (
                String::from_utf8(body.to_vec()).unwrap(),
                lookups.load(Ordering::SeqCst),
            )
        }

        #[tokio::test]
        async fn a_header_less_catalog_request_takes_its_warehouses_project() {
            let (project, lookups) = project_after(
                Method::GET,
                &format!("/catalog/v1/{WAREHOUSE}/namespaces"),
                None,
            )
            .await;
            assert_eq!(project, WAREHOUSE_PROJECT);
            assert_eq!(lookups, 1);
        }

        #[tokio::test]
        async fn a_sent_header_wins_and_skips_the_lookup() {
            let (project, lookups) = project_after(
                Method::GET,
                &format!("/catalog/v1/{WAREHOUSE}/namespaces"),
                Some(HEADER_PROJECT),
            )
            .await;
            assert_eq!(project, HEADER_PROJECT);
            assert_eq!(lookups, 0);
        }

        #[tokio::test]
        async fn config_takes_the_project_its_argument_names_without_a_lookup() {
            let (project, lookups) = project_after(
                Method::GET,
                &format!("/catalog/v1/config?warehouse={WAREHOUSE_PROJECT}%2Fmy-warehouse"),
                None,
            )
            .await;
            assert_eq!(project, WAREHOUSE_PROJECT);
            assert_eq!(lookups, 0);
        }

        #[tokio::test]
        async fn an_unknown_warehouse_leaves_the_project_alone() {
            let (project, lookups) = project_after(
                Method::GET,
                "/catalog/v1/01970000-0000-7000-8000-0000000000ff/namespaces",
                None,
            )
            .await;
            assert_eq!(project, "none");
            assert_eq!(lookups, 1);
        }

        #[tokio::test]
        async fn routes_without_a_warehouse_are_left_alone() {
            for (method, uri) in [
                (Method::GET, "/management/v1/project-list"),
                (Method::POST, "/catalog/v1/aws/s3/sign"),
                (Method::GET, "/catalog/v1/not-a-uuid/namespaces"),
            ] {
                let (project, lookups) = project_after(method, uri, None).await;
                assert_eq!(project, "none", "{uri}");
                assert_eq!(lookups, 0, "{uri}");
            }
        }

        /// The registry knows `GET /catalog/v1/config`, not `DELETE` on the same path —
        /// a route the test router still serves 200 for. Project resolution matches on
        /// the request's actual method, so the `DELETE` resolves no project and looks
        /// nothing up.
        #[tokio::test]
        async fn a_known_path_with_a_method_the_registry_does_not_list_is_left_alone() {
            let (project, lookups) =
                project_after(Method::DELETE, "/catalog/v1/config", None).await;
            assert_eq!(project, "none");
            assert_eq!(lookups, 0);
        }
    }

    mod token_roles {
        use std::{collections::HashMap, sync::Arc};

        use axum::{
            Router,
            body::Body,
            extract::Request,
            http::StatusCode,
            middleware::{Next, from_fn},
            response::IntoResponse as _,
            routing::get,
        };
        use tower::ServiceExt as _;

        use super::super::{
            Actor, OIDC_IDP_ID, OidcProviderConfig, TokenSettings, TokenSettingsByProvider,
            apply_token_roles, extract_token_roles, record_authentication,
        };
        use crate::{
            config::DynAppConfig,
            request_metadata::RequestMetadata,
            service::{RoleProviderId, UserId},
        };

        /// A token of the `oidc` provider with `roles` in its `roles` claim.
        fn authentication(roles: Option<&[&str]>) -> limes::Authentication {
            let claims = roles.map_or_else(
                || serde_json::json!({}),
                |roles| serde_json::json!({ "roles": roles }),
            );
            limes::Authentication::builder()
                .subject(limes::Subject::new(
                    Some(OIDC_IDP_ID.to_string()),
                    "test-user-one".to_string(),
                ))
                .identity(limes::VerifiedClaims::try_from(claims).unwrap())
                .build()
        }

        /// The settings of the `oidc` provider: its roles claim is `roles`.
        fn oidc_settings() -> TokenSettings {
            TokenSettings {
                roles_claim: Some("roles".to_string()),
                display_name_template: None,
                role_provider_id: Arc::new(RoleProviderId::new_unchecked(OIDC_IDP_ID)),
            }
        }

        /// Runs one request through a router shaped like the real one: the metadata
        /// is attached outside, the auth middleware's token-role step
        /// ([`apply_token_roles`]) runs in a route-level layer, and the handler answers
        /// with the request's project and the token roles the metadata ends up with.
        async fn respond(authentication: limes::Authentication) -> (StatusCode, String) {
            let step = move |mut request: Request, next: Next| {
                let authentication = authentication.clone();
                async move {
                    if let Some(metadata) = request.extensions_mut().get_mut::<RequestMetadata>()
                        && let Err(e) =
                            apply_token_roles(&authentication, Some(&oidc_settings()), metadata)
                    {
                        return e.into_response();
                    }
                    next.run(request).await
                }
            };
            let echo = |request: Request| async move {
                let metadata = request.extensions().get::<RequestMetadata>().unwrap();
                let project = metadata
                    .requested_project_id()
                    .map_or_else(|| "none".to_string(), ToString::to_string);
                let roles = metadata.token_roles().map_or_else(
                    || "none".to_string(),
                    |roles| {
                        let mut roles: Vec<String> =
                            roles.iter().map(ToString::to_string).collect();
                        roles.sort();
                        roles.join(",")
                    },
                );
                format!("{project}|{roles}")
            };
            let app = Router::new()
                .route("/management/v1/project-list", get(echo))
                .layer(from_fn(step))
                .layer(from_fn(|mut request: Request, next: Next| async move {
                    // `test_user` starts without a project, like a request without the header.
                    request.extensions_mut().insert(RequestMetadata::test_user(
                        UserId::new_unchecked("oidc", "test-user-one"),
                    ));
                    next.run(request).await
                }));
            let response = app
                .oneshot(
                    Request::builder()
                        .uri("/management/v1/project-list")
                        .body(Body::empty())
                        .unwrap(),
                )
                .await
                .unwrap();
            let status = response.status();
            let body = axum::body::to_bytes(response.into_body(), usize::MAX)
                .await
                .unwrap();
            (status, String::from_utf8(body.to_vec()).unwrap())
        }

        /// The token-role step takes no project, so a request that names none is never
        /// refused for it. The test configuration always has a default project, which is
        /// process-global, so a run without one is not possible in-process.
        #[tokio::test]
        async fn a_header_less_request_with_token_roles_reaches_the_handler() {
            let (status, body) =
                respond(authentication(Some(&["test-readers", "test-writers"]))).await;
            assert_eq!(status, StatusCode::OK, "{body}");
            assert_eq!(body, "none|oidc~test-readers,oidc~test-writers");
        }

        #[tokio::test]
        async fn a_token_without_roles_sets_none() {
            let (status, body) = respond(authentication(None)).await;
            assert_eq!(status, StatusCode::OK, "{body}");
            assert_eq!(body, "none|none");
        }

        #[tokio::test]
        async fn an_invalid_role_in_the_token_is_a_bad_request() {
            let (status, body) = respond(authentication(Some(&["test-readers", ""]))).await;
            assert_eq!(status, StatusCode::BAD_REQUEST, "{body}");
            assert!(body.contains("RoleSourceIdError"), "{body}");
        }

        /// The settings of the provider that issued the token apply, and an empty
        /// `roles_claim` reads no roles.
        #[test]
        fn roles_come_from_the_issuing_providers_roles_claim() {
            let mut config = DynAppConfig::default();
            config.openid_provider_uri =
                Some(url::Url::parse("https://issuer.example.com").unwrap());
            config.openid_roles_claim = Some("roles".to_string());
            let token = authentication(Some(&["test-readers"]));

            let settings = TokenSettingsByProvider::from_config(&config).unwrap();
            let roles = extract_token_roles(&token, settings.of_token(&token))
                .unwrap()
                .unwrap();
            assert_eq!(
                roles.iter().map(ToString::to_string).collect::<Vec<_>>(),
                ["oidc~test-readers"]
            );

            config.openid_roles_claim = Some(String::new());
            let settings = TokenSettingsByProvider::from_config(&config).unwrap();
            assert_eq!(
                extract_token_roles(&token, settings.of_token(&token)).unwrap(),
                None
            );
        }

        /// With several providers, a token gets the roles and the display name of the
        /// provider that issued it, and a token of an identity provider without OIDC
        /// settings gets neither.
        #[test]
        fn each_token_gets_the_roles_and_name_of_its_own_provider() {
            fn provider(roles_claim: &str, display_name_template: &str) -> OidcProviderConfig {
                OidcProviderConfig {
                    uri: url::Url::parse("https://issuer.example.com").unwrap(),
                    audience: None,
                    additional_issuers: None,
                    scope: None,
                    subject_claims: None,
                    roles_claim: Some(roles_claim.to_string()),
                    display_name_template: Some(display_name_template.to_string()),
                    require_connected_on_startup: true,
                    required_claims: HashMap::new(),
                }
            }

            let mut config = DynAppConfig::default();
            config
                .openid_providers
                .insert("test-a".to_string(), provider("groups", "A {team}"));
            config
                .openid_providers
                .insert("test-b".to_string(), provider("realm_roles", "B {team}"));
            let settings = TokenSettingsByProvider::from_config(&config).unwrap();

            for (idp_id, expected_roles, expected_name) in [
                (
                    "test-a",
                    Some(vec!["test-a~test-group"]),
                    Some("A test-team"),
                ),
                (
                    "test-b",
                    Some(vec!["test-b~test-realm-role"]),
                    Some("B test-team"),
                ),
                ("kubernetes", None, None),
            ] {
                let user_id = UserId::new_unchecked(idp_id, "test-user-one");
                let token = limes::Authentication::builder()
                    .subject(limes::Subject::new(
                        Some(idp_id.to_string()),
                        "test-user-one".to_string(),
                    ))
                    .identity(
                        limes::VerifiedClaims::try_from(serde_json::json!({
                            "team": "test-team",
                            "groups": ["test-group"],
                            "realm_roles": ["test-realm-role"],
                        }))
                        .unwrap(),
                    )
                    .build();
                let mut metadata = RequestMetadata::test_user(user_id.clone());

                record_authentication(&settings, token, Actor::Principal(user_id), &mut metadata)
                    .unwrap();

                let roles = metadata
                    .token_roles()
                    .map(|roles| roles.iter().map(ToString::to_string).collect::<Vec<_>>());
                assert_eq!(
                    roles,
                    expected_roles.map(|r| r.into_iter().map(String::from).collect()),
                    "{idp_id}"
                );
                assert_eq!(
                    metadata.principal_details().name(),
                    expected_name,
                    "{idp_id}"
                );
            }
        }
    }

    mod admission_order {
        use std::sync::Arc;

        use async_trait::async_trait;
        use http::StatusCode;

        use super::super::admit_then_check_actor;
        use crate::{
            request_metadata::RequestMetadata,
            service::{
                ArcRoleIdent, RoleId, RoleIdent, UserId,
                admission::{
                    AdmissionContext, AdmissionGate, AdmissionGates, AdmissionRejection,
                    GateDecision,
                },
                authz::{
                    AuthorizationDecision, DeterminingFactor, PolicyEffect, PolicyEvaluationError,
                    PolicyEvaluationErrorKind, tests::HidingAuthorizer,
                },
                events::{
                    Authorization, AuthorizationFailedEvent, AuthorizationSucceededEvent,
                    EventDispatcher, EventListener, context::EntityType,
                },
            },
        };

        #[derive(Debug)]
        struct DenyGate;
        #[async_trait]
        impl AdmissionGate for DenyGate {
            fn name(&self) -> &'static str {
                "deny"
            }
            async fn admit(
                &self,
                _: AdmissionContext<'_>,
            ) -> Result<GateDecision, AdmissionRejection> {
                Err(AdmissionRejection::forbidden("not admitted", "TestDenied"))
            }
        }

        fn granted_role() -> ArcRoleIdent {
            Arc::new(RoleIdent::new_unchecked("test", "test-granted-role"))
        }

        #[derive(Debug)]
        struct RolesGate;
        #[async_trait]
        impl AdmissionGate for RolesGate {
            fn name(&self) -> &'static str {
                "roles"
            }
            async fn admit(
                &self,
                _: AdmissionContext<'_>,
            ) -> Result<GateDecision, AdmissionRejection> {
                Ok(GateDecision::with_roles(
                    std::iter::once(granted_role()).collect(),
                ))
            }
        }

        /// A caller who sent `x-assume-role`, after actor resolution.
        fn assuming_caller() -> (RoleId, RequestMetadata) {
            let role_id = RoleId::new_random();
            let metadata = RequestMetadata::test_user_assumed_role(
                UserId::new_unchecked("oidc", "test-user-one"),
                role_id,
            );
            (role_id, metadata)
        }

        #[tokio::test]
        async fn a_gate_refusal_wins_before_the_assume_role_check() {
            let (role_id, mut metadata) = assuming_caller();
            let actor = metadata.actor().clone();
            let authorizer = HidingAuthorizer::new();

            let response = admit_then_check_actor(
                &AdmissionGates::new(vec![Arc::new(DenyGate)]),
                &authorizer,
                &EventDispatcher::new(vec![]),
                &actor,
                Some(role_id),
                &mut metadata,
            )
            .await
            .expect("the gate refuses");

            assert_eq!(response.status(), StatusCode::FORBIDDEN);
            let body = axum::body::to_bytes(response.into_body(), usize::MAX)
                .await
                .unwrap();
            let body = String::from_utf8(body.to_vec()).unwrap();
            assert!(body.contains("TestDenied"), "{body}");
            assert!(
                authorizer.assume_role_checks().is_empty(),
                "the assume-role check ran for a refused caller"
            );
        }

        #[tokio::test]
        async fn the_assume_role_check_sees_the_admission_roles() {
            let (role_id, mut metadata) = assuming_caller();
            let actor = metadata.actor().clone();
            let authorizer = HidingAuthorizer::new();

            let refusal = admit_then_check_actor(
                &AdmissionGates::new(vec![Arc::new(RolesGate)]),
                &authorizer,
                &EventDispatcher::new(vec![]),
                &actor,
                Some(role_id),
                &mut metadata,
            )
            .await;
            assert!(
                refusal.is_none(),
                "the gate admits and the role may be assumed"
            );

            assert_eq!(
                authorizer.assume_role_checks(),
                vec![Some(vec![granted_role().to_string()])]
            );
        }

        /// Every authorization event, as `(succeeded, entries)`.
        #[derive(Debug, Default)]
        struct RecordedChecks(std::sync::Mutex<Vec<(bool, Vec<Authorization>)>>);
        impl std::fmt::Display for RecordedChecks {
            fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
                f.write_str("recorded-checks")
            }
        }
        #[async_trait]
        impl EventListener for RecordedChecks {
            async fn authorization_succeeded(
                &self,
                event: AuthorizationSucceededEvent,
            ) -> anyhow::Result<()> {
                let entries = event.authorizations.to_vec();
                self.0.lock().unwrap().push((true, entries));
                Ok(())
            }
            async fn authorization_failed(
                &self,
                event: AuthorizationFailedEvent,
            ) -> anyhow::Result<()> {
                let entries = event.authorizations.to_vec();
                self.0.lock().unwrap().push((false, entries));
                Ok(())
            }
        }

        /// The one entry of the record names the role, the authorizer's answer and its
        /// policies. Without an answer the entry has no verdict.
        #[tokio::test]
        async fn the_record_of_an_assume_role_check_names_the_policies() {
            let decision = |allowed, effect| AuthorizationDecision {
                allowed,
                determined_by: vec![DeterminingFactor::Policy {
                    policy_id: "assume-role-policy".to_string(),
                    name: None,
                    effect,
                    source: None,
                }],
                evaluation_errors: vec![PolicyEvaluationError {
                    policy_id: "broken-policy".to_string(),
                    name: None,
                    effect: PolicyEffect::Forbid,
                    source: None,
                    kind: PolicyEvaluationErrorKind::TypeError,
                }],
            };
            for (answer, refusal_status) in [
                (Some(decision(true, PolicyEffect::Permit)), None),
                (
                    Some(decision(false, PolicyEffect::Forbid)),
                    Some(StatusCode::FORBIDDEN),
                ),
                (None, Some(StatusCode::SERVICE_UNAVAILABLE)),
            ] {
                let (role_id, mut metadata) = assuming_caller();
                let actor = metadata.actor().clone();
                let recorded = Arc::new(RecordedChecks::default());

                let refusal = admit_then_check_actor(
                    &AdmissionGates::default(),
                    &HidingAuthorizer::new().with_assume_role_answer(answer.clone()),
                    &EventDispatcher::new(vec![recorded.clone()]),
                    &actor,
                    Some(role_id),
                    &mut metadata,
                )
                .await;
                assert_eq!(refusal.map(|refusal| refusal.status()), refusal_status);

                let records = recorded.0.lock().unwrap();
                let [(succeeded, entries)] = &records[..] else {
                    panic!("expected one record, got {records:?}");
                };
                assert_eq!(*succeeded, refusal_status.is_none());
                let [entry] = &entries[..] else {
                    panic!("expected one entry, got {entries:?}");
                };
                assert_eq!(entry.id, None);
                assert_eq!(entry.for_principal, None);
                assert_eq!(entry.action.action_name.text(), "assume_role");
                assert_eq!(entry.entity.entity_type, EntityType::Role);
                let fields: Vec<_> = entry.entity.fields.iter().map(|f| &f.value).collect();
                assert_eq!(fields, [&role_id.to_string()]);
                assert_eq!(entry.allowed, answer.as_ref().map(|answer| answer.allowed));
                let (determined_by, evaluation_errors) = answer
                    .map(|answer| (answer.determined_by, answer.evaluation_errors))
                    .unwrap_or_default();
                assert_eq!(entry.determined_by, determined_by);
                assert_eq!(entry.evaluation_errors, evaluation_errors);
            }
        }

        /// Admits exactly the requests whose token is in group `data-team`.
        #[derive(Debug)]
        struct GroupGate(limes::ClaimRule);
        #[async_trait]
        impl AdmissionGate for GroupGate {
            fn name(&self) -> &'static str {
                "group"
            }
            async fn admit(
                &self,
                ctx: AdmissionContext<'_>,
            ) -> Result<GateDecision, AdmissionRejection> {
                if ctx.token_claims.satisfy(&self.0) {
                    Ok(GateDecision::admit())
                } else {
                    Err(AdmissionRejection::forbidden("not admitted", "TestDenied"))
                }
            }
        }

        #[tokio::test]
        async fn a_gate_tests_the_claims_of_the_request_token() {
            let gates = AdmissionGates::new(vec![Arc::new(GroupGate(
                limes::ClaimRule::any_of("groups", ["data-team"]).unwrap(),
            ))]);
            let authorizer = HidingAuthorizer::new();
            let user_id = UserId::new_unchecked("oidc", "test-user-one");

            for (groups, expected) in [
                (["data-team"], None),
                (["finance"], Some(StatusCode::FORBIDDEN)),
            ] {
                let mut metadata = RequestMetadata::test_user_with_claims(
                    user_id.clone(),
                    serde_json::json!({ "groups": groups }),
                );
                let actor = metadata.actor().clone();
                let refusal = admit_then_check_actor(
                    &gates,
                    &authorizer,
                    &EventDispatcher::new(vec![]),
                    &actor,
                    None,
                    &mut metadata,
                )
                .await;
                assert_eq!(refusal.map(|r| r.status()), expected, "{groups:?}");
            }
        }
    }
}
