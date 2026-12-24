#[cfg(feature = "router")]
use std::str::FromStr;
use std::sync::Arc;

#[cfg(feature = "router")]
use axum::{
    extract::MatchedPath,
    middleware::Next,
    response::{IntoResponse, Response},
};
use http::{HeaderMap, HeaderName, Method, StatusCode};
use iceberg::TableIdent;
use iceberg_ext::catalog::rest::{ErrorModel, IcebergErrorResponse};
use limes::Authentication;
use uuid::Uuid;

use crate::{
    CONFIG, DEFAULT_PROJECT_ID, ProjectId, WarehouseId, XXHashSet,
    api::{endpoints::Endpoint, iceberg::v1::namespace::NamespaceIdentUrl},
    config::MatchedEngines,
    service::{
        ArcProjectId, ArcRoleIdent, TabularId,
        authn::{Actor, InternalActor, PrincipalDetails},
        authz::{InstanceAdminAuthorizer, UserOrRole},
        events::{AuthorizationFailureReason, AuthorizationFailureSource},
        idempotency::IdempotencyKey,
    },
};

#[cfg(feature = "router")]
const PROJECT_ID_HEADER_DEPRECATED: &str = "x-project-ident";
pub const X_PROJECT_ID_HEADER: &str = "x-project-id";
pub const X_REQUEST_ID_HEADER: &str = "x-request-id";

/// Request header by which a caller explicitly marks a request as an emergency
/// override attempt. Captured only: it is recorded on [`RequestMetadata`] and
/// offered to the [`Authorizer`](crate::service::authz::Authorizer), which
/// decides whether it means anything at all. The built-in authorizers ignore
/// it, so on its own the header changes no decision. Any value that is non-empty
/// after trimming sets the flag and is retained, truncated, as the caller's stated
/// reason for the audit record — send a ticket reference, e.g.
/// `x-break-glass: INC-1234 undoing lockout forbid`.
pub const X_BREAK_GLASS_HEADER: &str = "x-break-glass";

pub const X_FORWARDED_HOST_HEADER: &str = "x-forwarded-host";
pub const X_FORWARDED_PROTO_HEADER: &str = "x-forwarded-proto";
pub const X_FORWARDED_PORT_HEADER: &str = "x-forwarded-port";
pub const X_FORWARDED_PREFIX_HEADER: &str = "x-forwarded-prefix";

pub const X_PROJECT_ID_HEADER_NAME: HeaderName = HeaderName::from_static(X_PROJECT_ID_HEADER);
pub const X_REQUEST_ID_HEADER_NAME: HeaderName = HeaderName::from_static(X_REQUEST_ID_HEADER);
pub const X_BREAK_GLASS_HEADER_NAME: HeaderName = HeaderName::from_static(X_BREAK_GLASS_HEADER);

const ANONYMOUS_ACTOR: &Actor = &Actor::Anonymous;

/// The `User-Agent` request header, recorded as the caller sent it.
///
/// Deliberately not parsed into a client taxonomy. The value is surfaced in the
/// audit log, where a normalised form would be a reconstruction rather than
/// evidence, and where classifying it would mean maintaining a parser against
/// strings the caller chooses. Consumers classify; Lakekeeper records.
#[derive(Debug, Clone)]
pub struct UserAgent(String);

/// Truncate `value` to at most `max_len` bytes without splitting a UTF-8 code
/// point — a partial character would not survive JSON encoding.
#[cfg(any(feature = "router", test))]
fn truncate_at_char_boundary(value: &str, max_len: usize) -> &str {
    let mut end = value.len().min(max_len);
    while !value.is_char_boundary(end) {
        end -= 1;
    }
    &value[..end]
}

impl UserAgent {
    /// Longest header value retained. The header is caller-controlled and is
    /// recorded on every audit event, so it is bounded at capture.
    #[cfg(any(feature = "router", test))]
    const MAX_LEN: usize = 256;

    #[cfg(any(feature = "router", test))]
    pub(crate) fn parse(user_agent: &str) -> Self {
        Self(truncate_at_char_boundary(user_agent, Self::MAX_LEN).to_string())
    }

    /// The header value, truncated at capture to a bounded length.
    ///
    /// Caller-supplied and unverified — see the audit-log documentation.
    #[must_use]
    pub fn as_str(&self) -> &str {
        &self.0
    }

    /// The version from a `PyIceberg/<version>` user agent, if this is one.
    #[must_use]
    pub fn pyiceberg_version(&self) -> Option<&str> {
        self.0.strip_prefix("PyIceberg/")
    }
}

/// Source of an authorization decision, surfaced in audit events as
/// `privilege_source`.
#[crate::audit::audit_part(field = "privilege_source")]
#[derive(Debug, Clone, Copy, PartialEq, Eq, strum_macros::VariantArray)]
pub enum PrivilegeSource {
    /// A call the catalog made to itself, with no client request behind it. Full bypass,
    /// including data-plane actions.
    Internal,
    /// Principal listed in `LAKEKEEPER__INSTANCE_ADMINS`. Control-plane bypass
    /// only; data-plane actions still route through the configured authorizer.
    InstanceAdmin,
    /// A trusted engine configured with `skip_authorization` sent the request to a catalog
    /// endpoint. Full bypass on that endpoint, including data-plane actions: the engine
    /// enforces access itself.
    TrustedEngine,
    /// Decision came from the configured authorizer (OpenFGA, Cedar, allow-all, ...).
    Authorizer,
}

/// The id of one request, as everything that names the request carries it: the response's
/// `x-request-id`, the log lines written while serving it, its audit records and its events.
///
/// The client's `x-request-id` when it sent one, whatever its form; otherwise a UUIDv7
/// generated for the request.
// Set once by the router's `SetRequestId` layer and read from there, so every layer names
// the request the same way.
#[derive(Clone, Debug, PartialEq, Eq, Hash, serde::Serialize, schemars::JsonSchema)]
#[serde(transparent)]
pub struct RequestId(Arc<str>);

impl RequestId {
    /// A fresh id, for a request no client named.
    #[must_use]
    pub fn generate() -> Self {
        Uuid::now_v7().into()
    }

    /// The id as text.
    #[must_use]
    pub fn as_str(&self) -> &str {
        &self.0
    }
}

impl From<Uuid> for RequestId {
    fn from(id: Uuid) -> Self {
        Self(id.to_string().into())
    }
}

impl std::fmt::Display for RequestId {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str(&self.0)
    }
}

/// Reference to [`RequestMetadata`] that can be cheaply cloned and shared.
pub type ArcRequestMetadata = Arc<RequestMetadata>;

/// A struct to hold metadata about a request.
#[derive(Debug, Clone)]
pub struct RequestMetadata {
    request_id: RequestId,
    /// When the request reached Lakekeeper's middleware.
    received_at: tokio::time::Instant,
    project_id: Option<ArcProjectId>,
    authentication: Option<Authentication>,
    /// What the caller's token says about its principal. Empty without a token.
    principal_details: PrincipalDetails,
    /// Roles the caller's token carries in the identity provider's roles claim. They
    /// hold in every project.
    token_roles: Option<XXHashSet<ArcRoleIdent>>,
    /// Roles resolved by a post-authentication admission gate (see
    /// [`AdmissionGate`](crate::service::admission::AdmissionGate)) — e.g. from
    /// an external entitlement service. Kept separate from `token_roles` so the
    /// provenance (token claim vs externally resolved) stays explicit. They hold in
    /// every project.
    admission_roles: Option<XXHashSet<ArcRoleIdent>>,
    base_url: String,
    actor: InternalActor,
    matched_path: Option<Arc<str>>,
    request_method: Method,
    user_agent: Option<UserAgent>,
    engines: MatchedEngines,
    idempotency_key: Option<IdempotencyKey>,
    is_instance_admin: bool,
    /// The reason the caller stated in [`X_BREAK_GLASS_HEADER`]: `Some` iff the
    /// header was sent and held something after trimming, truncated to a bounded
    /// length. Captured as sent, save for undecodable bytes; whether an emergency
    /// override is permitted, and for what, is the authorizer's business.
    break_glass: Option<String>,
}

#[derive(Debug, Clone, thiserror::Error)]
#[error(
    "This endpoint requires a project ID to be specified, but none was provided. Please set the x-project-id header."
)]
pub struct ProjectIdMissing;
impl AuthorizationFailureSource for ProjectIdMissing {
    fn to_failure_reason(&self) -> AuthorizationFailureReason {
        AuthorizationFailureReason::InvalidRequestData
    }

    fn into_error_model(self) -> ErrorModel {
        self.into()
    }
}
impl From<ProjectIdMissing> for iceberg_ext::catalog::rest::ErrorModel {
    fn from(e: ProjectIdMissing) -> Self {
        ErrorModel::builder()
            .message(e.to_string())
            .r#type("ProjectIdMissing")
            .code(StatusCode::BAD_REQUEST.as_u16())
            .build()
    }
}

impl From<ProjectIdMissing> for iceberg_ext::catalog::rest::IcebergErrorResponse {
    fn from(e: ProjectIdMissing) -> Self {
        IcebergErrorResponse::from(ErrorModel::from(e))
    }
}

impl RequestMetadata {
    /// Set authentication information for the request: the verified token, and what
    /// Lakekeeper reads from it about its principal.
    pub fn set_authentication(
        &mut self,
        actor: Actor,
        authentication: Authentication,
        principal_details: PrincipalDetails,
    ) -> &mut Self {
        self.actor = actor.into();
        self.authentication = Some(authentication);
        self.principal_details = principal_details;
        self
    }

    /// Mark the request as originating from an instance admin (principal listed in
    /// `LAKEKEEPER__INSTANCE_ADMINS`). Set by the authn middleware after the actor
    /// has been resolved; never flipped after request entry.
    #[cfg_attr(not(feature = "router"), allow(dead_code))]
    pub(crate) fn set_instance_admin(&mut self, is_instance_admin: bool) -> &mut Self {
        self.is_instance_admin = is_instance_admin;
        self
    }

    /// Whether the authenticated principal is an instance admin. Instance admins are
    /// configured via `LAKEKEEPER__INSTANCE_ADMINS` and bypass authorization for all
    /// control-plane actions (but not for `CatalogTableAction::ReadData` /
    /// `WriteData`). Only ever `true` for `Actor::Principal`; role-assumed requests
    /// do not inherit this.
    #[must_use]
    pub fn is_instance_admin(&self) -> bool {
        self.is_instance_admin
    }

    /// Whether the caller sent [`X_BREAK_GLASS_HEADER`] with a value that was
    /// non-empty after trimming.
    #[must_use]
    pub fn break_glass_requested(&self) -> bool {
        self.break_glass.is_some()
    }

    /// The reason the caller stated when marking the request as an emergency
    /// override, for audit records. `Some("true")` is a caller who sent the bare
    /// conventional value rather than a reason.
    #[must_use]
    pub fn break_glass_reason(&self) -> Option<&str> {
        self.break_glass.as_deref()
    }

    /// Set the matched trusted engines for this request.
    pub fn set_engines(&mut self, engines: MatchedEngines) -> &mut Self {
        self.engines = engines;
        self
    }

    /// Trusted engines matched for this request.
    #[must_use]
    pub fn engines(&self) -> &MatchedEngines {
        &self.engines
    }

    /// Whether a trusted engine configured with `skip_authorization` sent this request to a
    /// catalog endpoint: an Iceberg REST, generic table or signer route. The caller's actions
    /// in such a request are allowed without asking the authorizer, including actions that
    /// read or write data. A request to a management endpoint never qualifies.
    #[must_use]
    pub fn trusted_engine_skips_authorization(&self) -> bool {
        self.engines.skips_authorization() && self.is_catalog_request()
    }

    /// Whether the request matched an Iceberg REST, generic table or signer route.
    fn is_catalog_request(&self) -> bool {
        self.matched_path().is_some_and(|path| {
            matches!(
                Endpoint::from_method_and_matched_path(&self.request_method, path),
                Some(Endpoint::CatalogV1(_) | Endpoint::GenericTableV1(_) | Endpoint::Sign(_))
            )
        })
    }

    /// Idempotency key from the `Idempotency-Key` request header, if present.
    #[must_use]
    pub fn idempotency_key(&self) -> Option<&IdempotencyKey> {
        self.idempotency_key.as_ref()
    }

    /// Set the roles the caller's token carries. Written by the auth middleware
    /// after the token is verified.
    pub fn set_token_roles(&mut self, roles: XXHashSet<ArcRoleIdent>) -> &mut Self {
        self.token_roles = Some(roles);
        self
    }

    /// Set the roles resolved by a post-authentication admission gate. Written
    /// by the auth middleware after the gates run; kept separate from
    /// [`set_token_roles`](Self::set_token_roles) to preserve provenance.
    #[cfg_attr(not(feature = "router"), allow(dead_code))]
    pub(crate) fn set_admission_roles(&mut self, roles: XXHashSet<ArcRoleIdent>) -> &mut Self {
        self.admission_roles = Some(roles);
        self
    }

    /// Set the request's project to the project of the warehouse a catalog request
    /// addresses. Written by the auth middleware, only for a request that sent no
    /// `x-project-id`, before anything reads the request's project.
    #[cfg_attr(not(feature = "router"), allow(dead_code))]
    pub(crate) fn set_warehouse_project_id(&mut self, project_id: ArcProjectId) -> &mut Self {
        self.project_id = Some(project_id);
        self
    }

    /// Roles resolved by a post-authentication admission gate, if any. They hold in
    /// every project.
    #[must_use]
    pub fn admission_roles(&self) -> Option<&XXHashSet<ArcRoleIdent>> {
        self.admission_roles.as_ref()
    }

    #[must_use]
    pub fn user_agent(&self) -> Option<&UserAgent> {
        self.user_agent.as_ref()
    }

    /// ID of the user performing the request.
    /// This returns the underlying user-id, even if a role is assumed.
    /// Please use `actor()` to get the full actor for `AuthZ` decisions.
    #[must_use]
    pub fn user_id(&self) -> Option<&crate::service::UserId> {
        match &self.actor {
            InternalActor::External(Actor::Principal(user_id)) => Some(user_id),
            InternalActor::External(Actor::Role { principal, .. }) => Some(principal),
            InternalActor::External(Actor::Anonymous) | InternalActor::LakekeeperInternal => None,
        }
    }

    #[must_use]
    pub(crate) fn matched_path(&self) -> Option<&str> {
        self.matched_path.as_deref()
    }

    pub(crate) fn request_method(&self) -> &Method {
        &self.request_method
    }

    /// Roles the caller's token carries, if any. They hold in every project.
    #[must_use]
    pub fn token_roles(&self) -> Option<&XXHashSet<ArcRoleIdent>> {
        self.token_roles.as_ref()
    }

    #[must_use]
    pub fn new_lakekeeper_internal(request_id: Uuid) -> Self {
        Self {
            received_at: tokio::time::Instant::now(),
            request_id: request_id.into(),
            project_id: None,
            authentication: None,
            principal_details: PrincipalDetails::default(),
            base_url: "http://localhost:8181".to_string(),
            actor: InternalActor::LakekeeperInternal,
            matched_path: None,
            request_method: Method::default(),
            user_agent: None,
            engines: MatchedEngines::default(),
            token_roles: None,
            admission_roles: None,
            idempotency_key: None,
            is_instance_admin: false,
            break_glass: None,
        }
    }

    // If this grants admin-level privileges:
    #[must_use]
    #[inline]
    pub fn is_lakekeeper_internal(&self) -> bool {
        matches!(self.actor, InternalActor::LakekeeperInternal)
    }

    /// Source of the authz decision for this request, for audit logging.
    #[must_use]
    pub fn privilege_source(&self) -> PrivilegeSource {
        if self.is_lakekeeper_internal() {
            PrivilegeSource::Internal
        } else if self.trusted_engine_skips_authorization() {
            PrivilegeSource::TrustedEngine
        } else if self.is_instance_admin {
            PrivilegeSource::InstanceAdmin
        } else {
            PrivilegeSource::Authorizer
        }
    }

    /// Whether this request should bypass control-plane authorization checks
    /// against the given target. Returns `true` when:
    ///
    /// * the caller holds bypass privileges — in-process
    ///   (`LakekeeperInternal`) or a configured instance admin, **and**
    /// * `for_user` is `None`, i.e. the request is not being made *on behalf
    ///   of* a different principal.
    ///
    /// Callers that query "what can user X do?" pass `Some(&X)` so that the
    /// bypass does not incorrectly auto-approve delegated checks. Callers
    /// should first normalize `for_user` to `None` when it resolves to the
    /// acting principal itself (see existing pattern at the `_vec` call
    /// sites).
    ///
    /// Data-plane actions (`CatalogTableAction::ReadData` / `WriteData`) are
    /// NOT covered by this for instance admins — those checks must route
    /// through the configured authorizer even when this returns `true`. Use
    /// `is_lakekeeper_internal()` for the in-process variant (which
    /// additionally bypasses data-plane) and `is_instance_admin()` to detect
    /// the instance-admin case specifically.
    #[must_use]
    #[inline]
    pub fn bypasses_control_plane_authz(&self, for_user: Option<&UserOrRole>) -> bool {
        for_user.is_none() && InstanceAdminAuthorizer::has_bypass(self)
    }

    #[cfg(any(test, feature = "test-utils"))]
    #[must_use]
    pub fn new_unauthenticated() -> Self {
        Self {
            received_at: tokio::time::Instant::now(),
            request_id: RequestId::generate(),
            project_id: None,
            authentication: None,
            principal_details: PrincipalDetails::default(),
            base_url: "http://localhost:8181".to_string(),
            actor: Actor::Anonymous.into(),
            matched_path: None,
            request_method: Method::default(),
            user_agent: None,
            engines: MatchedEngines::default(),
            token_roles: None,
            admission_roles: None,
            idempotency_key: None,
            is_instance_admin: false,
            break_glass: None,
        }
    }

    #[cfg(any(test, feature = "test-utils"))]
    pub fn with_project_id(&mut self, project_id: ProjectId) -> &mut Self {
        self.project_id = Some(Arc::new(project_id));
        self
    }

    #[cfg(any(test, feature = "test-utils"))]
    pub fn with_idempotency_key(
        &mut self,
        key: crate::service::idempotency::IdempotencyKey,
    ) -> &mut Self {
        self.idempotency_key = Some(key);
        self
    }

    /// Set the stated reason, as if [`X_BREAK_GLASS_HEADER`] had been sent with
    /// this value. Lets tests exercise an authorizer's handling of the flag
    /// without going through header parsing.
    #[cfg(any(test, feature = "test-utils"))]
    pub fn with_break_glass(&mut self, reason: Option<String>) -> &mut Self {
        self.break_glass = reason;
        self
    }

    /// Set the request id, as if the request had arrived carrying it. Lets a test pin the id
    /// a record names.
    #[cfg(any(test, feature = "test-utils"))]
    pub fn with_request_id(&mut self, request_id: impl Into<RequestId>) -> &mut Self {
        self.request_id = request_id.into();
        self
    }

    /// The project the request itself names, before any default is applied.
    ///
    /// [`Self::preferred_project_id`] answers "which project should this request read", folding
    /// in the configured default. This answers the narrower question "did the caller say which
    /// project" — which is what an authorizer needs to tell a caller who named the wrong
    /// project apart from one who named none and got the default.
    ///
    /// The two cannot be told apart from `preferred_project_id` alone: a request naming the
    /// default project and a request naming nothing return the same value.
    #[must_use]
    pub fn requested_project_id(&self) -> Option<&ArcProjectId> {
        self.project_id.as_ref()
    }

    #[must_use]
    pub fn preferred_project_id(&self) -> Option<ArcProjectId> {
        self.project_id.clone().or(DEFAULT_PROJECT_ID.clone())
    }

    /// Build an [`Authentication`] for a user with the given optional `name`
    /// claim and otherwise-empty claims. Test-only — used by the named test
    /// helpers below and reachable from tests that need a custom shape.
    #[cfg(any(test, feature = "test-utils"))]
    #[must_use]
    pub fn test_authentication(
        user_id: crate::service::UserId,
        name: Option<String>,
    ) -> Authentication {
        let claims = name.map_or_else(
            || serde_json::json!({}),
            |name| serde_json::json!({ "name": name }),
        );
        Self::test_authentication_with_claims(user_id, claims)
    }

    #[cfg(any(test, feature = "test-utils"))]
    fn test_authentication_with_claims(
        user_id: crate::service::UserId,
        claims: serde_json::Value,
    ) -> Authentication {
        Authentication::builder()
            .subject(user_id.into())
            .identity(
                limes::VerifiedClaims::try_from(claims).expect("test claims are a JSON object"),
            )
            .build()
    }

    #[cfg(any(test, feature = "test-utils"))]
    #[must_use]
    pub fn test_user(user_id: crate::service::UserId) -> Self {
        RequestMetadataTestBuilder::builder()
            .actor(Actor::Principal(user_id.clone()))
            .authentication(Self::test_authentication(
                user_id,
                Some("Test User".to_string()),
            ))
            .build()
    }

    /// Like [`Self::test_user`] but the token carries `email`.
    #[cfg(any(test, feature = "test-utils"))]
    #[must_use]
    pub fn test_user_with_email(user_id: crate::service::UserId, email: &str) -> Self {
        RequestMetadataTestBuilder::builder()
            .actor(Actor::Principal(user_id.clone()))
            .authentication(Self::test_authentication_with_claims(
                user_id,
                serde_json::json!({ "name": "Test User", "email": email }),
            ))
            .build()
    }

    /// A user whose token carries exactly `claims`.
    #[cfg(any(test, feature = "test-utils"))]
    #[must_use]
    pub fn test_user_with_claims(
        user_id: crate::service::UserId,
        claims: serde_json::Value,
    ) -> Self {
        RequestMetadataTestBuilder::builder()
            .actor(Actor::Principal(user_id.clone()))
            .authentication(Self::test_authentication_with_claims(user_id, claims))
            .build()
    }

    /// Like [`Self::test_user`] but the token carries no `name` claim — exercises
    /// the nameless-token path (e.g. the role-provider stub backfill gate, which
    /// must NOT downgrade a row from a token that provides no name).
    #[cfg(any(test, feature = "test-utils"))]
    #[must_use]
    pub fn test_user_without_name(user_id: crate::service::UserId) -> Self {
        RequestMetadataTestBuilder::builder()
            .actor(Actor::Principal(user_id.clone()))
            .authentication(Self::test_authentication(user_id, None))
            .build()
    }

    #[cfg(any(test, feature = "test-utils"))]
    #[must_use]
    pub fn test_instance_admin(user_id: crate::service::UserId) -> Self {
        RequestMetadataTestBuilder::builder()
            .actor(Actor::Principal(user_id.clone()))
            .authentication(Self::test_authentication(
                user_id,
                Some("Test User".to_string()),
            ))
            .is_instance_admin(true)
            .build()
    }

    /// A request that `user_id` sent to `endpoint` with a token that matched `engine`.
    #[cfg(any(test, feature = "test-utils"))]
    #[must_use]
    pub fn test_trusted_engine(
        user_id: crate::service::UserId,
        endpoint: Endpoint,
        engine: crate::config::TrustedEngine,
    ) -> Self {
        let mut metadata = RequestMetadataTestBuilder::builder()
            .actor(Actor::Principal(user_id.clone()))
            .authentication(Self::test_authentication(
                user_id,
                Some("Test User".to_string()),
            ))
            .matched_path(Some(Arc::from(endpoint.path())))
            .request_method(endpoint.method())
            .build();
        metadata.set_engines(MatchedEngines::single(engine));
        metadata
    }

    #[cfg(any(test, feature = "test-utils"))]
    #[must_use]
    pub fn test_user_assumed_role(
        user_id: crate::service::UserId,
        role_id: crate::service::RoleId,
    ) -> Self {
        use crate::service::Role;
        RequestMetadataTestBuilder::builder()
            .actor(Actor::Role {
                principal: user_id.clone(),
                assumed_role: Arc::new(Role::new_random_with_id(role_id)),
            })
            .authentication(Self::test_authentication(
                user_id,
                Some("Test User".to_string()),
            ))
            .build()
    }

    #[must_use]
    pub fn actor(&self) -> &Actor {
        match &self.actor {
            InternalActor::External(actor) => actor,
            InternalActor::LakekeeperInternal => ANONYMOUS_ACTOR,
        }
    }

    #[must_use]
    pub(crate) fn internal_actor(&self) -> &InternalActor {
        &self.actor
    }

    #[must_use]
    pub fn authentication(&self) -> Option<&Authentication> {
        self.authentication.as_ref()
    }

    /// What the caller's token says about its principal: a display name, an email and a
    /// user type. Empty without a token.
    #[must_use]
    pub fn principal_details(&self) -> &PrincipalDetails {
        &self.principal_details
    }

    #[must_use]
    pub fn request_id(&self) -> &RequestId {
        &self.request_id
    }

    #[must_use]
    pub fn is_authenticated(&self) -> bool {
        self.actor.is_authenticated()
    }

    /// Determine the Project ID, return an error if none is provided.
    ///
    /// Resolution order:
    /// 1. User-provided project ID
    /// 2. Project ID from headers
    /// 3. Default project ID
    ///
    /// # Errors
    /// Fails if none of the above methods provide a project ID.
    pub fn require_project_id(
        &self,
        user_project: Option<ProjectId>,
    ) -> Result<ArcProjectId, ProjectIdMissing> {
        user_project
            .map(Arc::new)
            .or(self.preferred_project_id())
            .ok_or(ProjectIdMissing)
    }

    /// When the request reached Lakekeeper's middleware. Time limits that must
    /// fit inside `LAKEKEEPER__MAX_REQUEST_TIME` count from here.
    #[must_use]
    pub fn received_at(&self) -> tokio::time::Instant {
        self.received_at
    }

    #[cfg(any(test, feature = "test-utils"))]
    #[must_use]
    pub fn with_received_at(mut self, received_at: tokio::time::Instant) -> Self {
        self.received_at = received_at;
        self
    }

    /// Get the host that the request was made to.
    ///
    /// Contains the value of `CONFIG.base_uri` if configered, else the
    /// (`x-forward-proto`|https)://`x-forwarded-host`:`x-forwarded-port` headers if present,
    /// otherwise the `host` header.
    #[must_use]
    pub fn base_url(&self) -> &str {
        self.base_url.as_str().trim_end_matches('/')
    }

    #[must_use]
    pub fn s3_signer_uri(&self, _warehouse_id: WarehouseId) -> String {
        format!("{}/", self.base_uri_catalog())
    }

    #[must_use]
    pub fn s3_signer_endpoint_for_table(
        &self,
        warehouse_id: WarehouseId,
        table_id: TabularId,
    ) -> String {
        format!("v1/signer/{warehouse_id}/tabular-id/{table_id}/v1/aws/s3/sign")
    }

    #[must_use]
    pub fn refresh_client_credentials_endpoint_for_table(
        &self,
        warehouse_id: WarehouseId,
        table_ident: &TableIdent,
    ) -> String {
        format!(
            "{}/v1/{warehouse_id}/namespaces/{}/tables/{}/credentials",
            self.base_uri_catalog(),
            NamespaceIdentUrl::from(table_ident.namespace().clone()).to_url_string(),
            percent_encoding::utf8_percent_encode(
                &table_ident.name,
                percent_encoding::NON_ALPHANUMERIC
            ),
        )
    }

    #[must_use]
    pub fn base_uri_catalog(&self) -> String {
        format!("{}/catalog", self.base_url())
    }

    #[must_use]
    pub fn base_uri_management(&self) -> String {
        format!("{}/management", self.base_url())
    }
}

/// Test-only builder for [`RequestMetadata`]. Anonymous actor, no project, GET
/// method, not an instance admin by default — override only what your test
/// needs. Prefer the named helpers on [`RequestMetadata`] for common shapes
/// ([`RequestMetadata::test_user`], [`RequestMetadata::test_instance_admin`],
/// [`RequestMetadata::test_user_assumed_role`]); reach for this builder when
/// no named helper fits.
#[cfg(any(test, feature = "test-utils"))]
#[derive(Debug, typed_builder::TypedBuilder)]
#[builder(build_method(into = RequestMetadata))]
pub struct RequestMetadataTestBuilder {
    #[builder(default = Actor::Anonymous)]
    pub actor: Actor,
    #[builder(default, setter(strip_option))]
    pub authentication: Option<Authentication>,
    /// What the caller's token says about its principal. When unset, read from
    /// `authentication` with the rules the auth middleware applies, without a provider's
    /// display-name template. Token roles are never read from the claims; set `token_roles`.
    #[builder(default, setter(strip_option))]
    pub principal_details: Option<PrincipalDetails>,
    #[builder(default = "http://localhost:8181".to_string(), setter(into))]
    pub base_url: String,
    #[builder(default, setter(into))]
    pub project_id: Option<ArcProjectId>,
    #[builder(default, setter(into))]
    pub matched_path: Option<Arc<str>>,
    #[builder(default = Method::default())]
    pub request_method: Method,
    #[builder(default = false)]
    pub is_instance_admin: bool,
    /// Roles the caller's token carries. In production only the auth middleware
    /// sets these; this builder field lets tests construct a request that carries
    /// them.
    #[builder(default, setter(strip_option))]
    pub token_roles: Option<XXHashSet<ArcRoleIdent>>,
    /// Roles a post-authentication admission gate resolved for the caller. In
    /// production only the auth middleware sets these (via the `pub(crate)`
    /// [`RequestMetadata::set_admission_roles`]); this builder field lets tests
    /// construct a request that carries them.
    #[builder(default, setter(strip_option))]
    pub admission_roles: Option<XXHashSet<ArcRoleIdent>>,
    /// The `User-Agent` header the caller sent, as captured by the request
    /// middleware. Lets tests exercise the audit log's `user_agent` field.
    #[builder(default, setter(strip_option))]
    pub user_agent: Option<UserAgent>,
    /// Fixed request id. Random by default, as in production; set it where a
    /// test compares a whole emitted record against a committed one, which a
    /// fresh uuid per run would make impossible.
    #[builder(default = RequestId::generate(), setter(into))]
    pub request_id: RequestId,
}

#[cfg(any(test, feature = "test-utils"))]
impl From<RequestMetadataTestBuilder> for RequestMetadata {
    fn from(b: RequestMetadataTestBuilder) -> Self {
        let principal_details = b.principal_details.unwrap_or_else(|| {
            b.authentication
                .as_ref()
                .map(|authentication| PrincipalDetails::of(authentication, None))
                .unwrap_or_default()
        });
        Self {
            received_at: tokio::time::Instant::now(),
            request_id: b.request_id,
            authentication: b.authentication,
            principal_details,
            base_url: b.base_url,
            actor: b.actor.into(),
            project_id: b.project_id,
            matched_path: b.matched_path,
            request_method: b.request_method,
            user_agent: b.user_agent,
            engines: MatchedEngines::default(),
            token_roles: b.token_roles,
            admission_roles: b.admission_roles,
            idempotency_key: None,
            is_instance_admin: b.is_instance_admin,
            break_glass: None,
        }
    }
}

/// Extract the project id from [`X_PROJECT_ID_HEADER`] (or its deprecated alias
/// `x-project-ident`), if either was sent with a value that is non-empty after
/// trimming. `Ok(None)` when neither header was sent, or when the value sent was
/// empty or whitespace-only after trimming — such a request is treated the same as
/// one that sent no header at all.
#[cfg(any(feature = "router", test))]
fn project_id_from_headers(headers: &HeaderMap) -> Result<Option<ProjectId>, ErrorModel> {
    headers
        .get(X_PROJECT_ID_HEADER)
        .or(headers.get(PROJECT_ID_HEADER_DEPRECATED))
        .and_then(|hv| hv.to_str().ok())
        .map(str::trim)
        .filter(|s| !s.is_empty())
        .map(ProjectId::from_str)
        .transpose()
        .map_err(|e| e.append_detail(format!("Invalid {X_PROJECT_ID_HEADER} header value.")))
}

#[cfg(feature = "router")]
/// Initializes request metadata with a random request ID as an axum Extension.
/// Does not authenticate the request.
///
/// Run this middleware before running [`auth_middleware_fn`](crate::service::authn::auth_middleware_fn).
pub(crate) async fn create_request_metadata_with_trace_and_project_fn(
    headers: HeaderMap,
    mut request: axum::extract::Request,
    next: Next,
) -> Response {
    // The router's `SetRequestId` layer has already chosen the id (the client's, or a
    // generated one). Reading it from there keeps one id for the span, the response header
    // and every record of this request.
    let request_id = request
        .extensions()
        .get::<tower_http::request_id::RequestId>()
        .and_then(|id| id.header_value().to_str().ok())
        .filter(|id| !id.is_empty())
        .map_or_else(RequestId::generate, |id| RequestId(id.into()));

    let Some(base_uri) = determine_base_uri(&headers) else {
        return iceberg_ext::catalog::rest::IcebergErrorResponse::from(ErrorModel::bad_request(
            "base_uri is not set and neither x-forwarded-host nor host header are set. Either send the appropriate headers or configure the base_uri according to the documentation.".to_string(),
            "NoHostHeader",
            None,
        ))
        .into_response();
    };

    let project_id = match project_id_from_headers(&headers) {
        Ok(ident) => ident,
        Err(err) => {
            return err.into_response();
        }
    };

    let matched_path = request
        .extensions()
        .get::<MatchedPath>()
        .cloned()
        .map(|mp| Arc::from(mp.as_str()));
    let request_method = request.method().clone();

    let user_agent = headers
        .get(http::header::USER_AGENT)
        .and_then(|hv| hv.to_str().ok())
        .map(UserAgent::parse);

    let break_glass = break_glass_from_headers(&headers);

    let idempotency_key = if CONFIG.idempotency.enabled {
        match IdempotencyKey::from_headers(&headers) {
            Ok(key) => key,
            Err(err) => return err.into_response(),
        }
    } else {
        None
    };

    request.extensions_mut().insert(RequestMetadata {
        received_at: tokio::time::Instant::now(),
        request_id,
        authentication: None,
        principal_details: PrincipalDetails::default(),
        token_roles: None,
        admission_roles: None,
        base_url: base_uri,
        actor: Actor::Anonymous.into(),
        project_id: project_id.map(Arc::new),
        matched_path,
        request_method,
        user_agent,
        engines: MatchedEngines::default(),
        idempotency_key,
        is_instance_admin: false,
        break_glass,
    });
    next.run(request).await
}

#[must_use]
/// Determines the forwarded prefix from the request headers, if configured to use x-forwarded headers.
/// Returns `None` if the prefix is not set or if the configuration does not use x-forwarded headers.
/// Skips leading and trailing slashes from the prefix.
pub fn determine_forwarded_prefix(headers: &HeaderMap) -> Option<&str> {
    if CONFIG.use_x_forwarded_headers {
        headers
            .get(X_FORWARDED_PREFIX_HEADER)
            .and_then(|hv| hv.to_str().ok())
            .map(|s| s.trim_matches('/'))
            .filter(|s| !s.is_empty())
    } else {
        None
    }
}

/// Extract the break-glass justification from [`X_BREAK_GLASS_HEADER`], if
/// any non-empty value was sent. Bounded to the same length as the
/// `User-Agent` capture, for the same reason: caller-controlled and recorded
/// on every audit event.
#[cfg(any(feature = "router", test))]
fn break_glass_from_headers(headers: &HeaderMap) -> Option<String> {
    // Read as bytes, not `to_str`: that accepts only visible ASCII, so a reason
    // carrying an umlaut or a dash the sender's keyboard produced would drop the
    // whole claim — flag included — and the event would not record that an override
    // was requested at all. Losing the evidence is worse than mangling one
    // character, so undecodable bytes are replaced rather than rejected.
    let value = String::from_utf8_lossy(headers.get(X_BREAK_GLASS_HEADER)?.as_bytes());
    let value = value.trim();
    if value.is_empty() {
        return None;
    }
    Some(truncate_at_char_boundary(value, UserAgent::MAX_LEN).to_string())
}

pub fn determine_base_uri(headers: &HeaderMap) -> Option<String> {
    if let Some(uri) = CONFIG.base_uri.as_ref() {
        return Some(uri.to_string());
    }

    let host_header = headers
        .get(http::header::HOST)
        .and_then(|hv| hv.to_str().ok());

    if CONFIG.use_x_forwarded_headers {
        let any_x_forwarded_header_present = headers
            .get(X_FORWARDED_HOST_HEADER)
            .or(headers.get(X_FORWARDED_PROTO_HEADER))
            .or(headers.get(X_FORWARDED_PORT_HEADER))
            .is_some();

        let host = headers
            .get(X_FORWARDED_HOST_HEADER)
            .and_then(|hv| hv.to_str().ok())
            .or(host_header)?;

        let x_forwarded_proto = headers
            .get(X_FORWARDED_PROTO_HEADER)
            .and_then(|hv| hv.to_str().ok());
        let x_forwarded_port = headers
            .get(X_FORWARDED_PORT_HEADER)
            .and_then(|hv| hv.to_str().ok());
        let x_forwarded_prefix = headers
            .get(X_FORWARDED_PREFIX_HEADER)
            .and_then(|hv| hv.to_str().ok())
            .map(|s| s.trim_matches('/'));

        let mut base_uri = String::new();
        let proto = x_forwarded_proto.unwrap_or({
            if any_x_forwarded_header_present {
                // In the unlikely case that x-forwarded headers are present, but the proto header
                // is missing, we assume https.
                "https"
            } else {
                "http"
            }
        });
        base_uri.push_str(proto);
        base_uri.push_str("://");
        base_uri.push_str(host);

        // Skip port if it's in the forwarded host header or it's the default port for the protocol
        if let Some(port) = x_forwarded_port
            && !(host.parse::<http::uri::Authority>().map_or_else(
                |_| host.contains(':'),
                |authority| authority.port().is_some(),
            ) || proto == "https" && port == "443"
                || proto == "http" && port == "80")
        {
            base_uri.push(':');
            base_uri.push_str(port);
        }

        // Append the x-forwarded prefix if present
        if let Some(prefix) = x_forwarded_prefix {
            base_uri.push('/');
            base_uri.push_str(prefix);
        }

        Some(base_uri)
    } else {
        // If no BASE_URI is set and no x-forwarded headers are present, the encryption is unencrypted,
        // as lakekeeper does not terminate TLS. Any external entity that terminates TLS should set the x-forwarded headers.
        host_header.map(|host| format!("http://{host}"))
    }
}

#[cfg(test)]
#[allow(clippy::result_large_err)]
mod test {
    use http::{HeaderMap, header::HeaderValue};

    use super::*;

    /// The audit log records the user agent as the caller sent it, so the
    /// header must survive capture byte-for-byte. A parsed representation that
    /// only kept the version would make the recorded value a reconstruction
    /// rather than evidence.
    #[test]
    fn a_user_agent_is_captured_verbatim() {
        for raw in [
            "PyIceberg/0.9.1",
            "Trino/476",
            "Apache-Spark/3.5.1 (Scala/2.12)",
            "",
        ] {
            assert_eq!(UserAgent::parse(raw).as_str(), raw);
        }
    }

    /// The two project accessors answer different questions, and the difference is the
    /// whole reason the narrower one exists: a request that names no project still has a
    /// preferred one when a default is configured, and a consumer that cannot tell those
    /// apart cannot report "you named the wrong project" without also rejecting callers who
    /// named nothing at all.
    #[test]
    fn a_requested_project_is_distinct_from_a_preferred_one() {
        let named = ProjectId::from(uuid::Uuid::from_u128(1));
        let mut with_header = RequestMetadata::new_unauthenticated();
        with_header.with_project_id(named.clone());
        assert_eq!(
            with_header.requested_project_id().map(AsRef::as_ref),
            Some(&named)
        );
        assert_eq!(with_header.preferred_project_id().as_deref(), Some(&named));

        let without_header = RequestMetadata::new_unauthenticated();
        assert_eq!(
            without_header.requested_project_id(),
            None,
            "a request that names no project must say so, whatever the default is"
        );
        assert_eq!(
            without_header.preferred_project_id(),
            DEFAULT_PROJECT_ID.clone(),
            "while the preferred project still falls back to the configured default"
        );
    }

    /// A caller who sends `x-project-id` but leaves it empty or whitespace-only has
    /// named no project — same as sending no header at all. Feeds
    /// [`RequestMetadata::requested_project_id`] via `project_id.map(Arc::new)`, so
    /// `None` here means `requested_project_id()` is `None` too.
    #[test]
    fn a_project_id_header_that_is_empty_or_whitespace_only_is_treated_as_absent() {
        for raw in ["", "   ", "\t \t"] {
            let mut headers = HeaderMap::new();
            headers.insert(
                X_PROJECT_ID_HEADER_NAME,
                HeaderValue::from_str(raw).unwrap(),
            );
            assert_eq!(project_id_from_headers(&headers).unwrap(), None, "{raw:?}");
        }
        assert_eq!(project_id_from_headers(&HeaderMap::new()).unwrap(), None);
    }

    /// The header is caller-controlled and lands on every audit record, so its
    /// length is bounded at capture rather than at emit.
    #[test]
    fn an_overlong_user_agent_is_truncated() {
        let raw = "x".repeat(UserAgent::MAX_LEN * 2);
        let captured = UserAgent::parse(&raw);
        assert_eq!(captured.as_str().len(), UserAgent::MAX_LEN);
        assert!(raw.starts_with(captured.as_str()));
    }

    /// Truncation must not split a multi-byte character — a partial code point
    /// would render as invalid JSON in the audit log.
    #[test]
    fn truncation_respects_char_boundaries() {
        // 'ä' is two bytes, so a 256-byte cut lands mid-character.
        let raw = "ä".repeat(UserAgent::MAX_LEN);
        let captured = UserAgent::parse(&raw);
        assert!(captured.as_str().len() <= UserAgent::MAX_LEN);
        assert!(raw.starts_with(captured.as_str()));
    }

    /// The ADLS SAS-property workaround needs the `PyIceberg` version; it is
    /// derived from the raw header rather than stored separately.
    #[test]
    fn a_pyiceberg_version_is_derived_from_the_raw_header() {
        assert_eq!(
            UserAgent::parse("PyIceberg/0.9.1").pyiceberg_version(),
            Some("0.9.1")
        );
        assert_eq!(UserAgent::parse("Trino/476").pyiceberg_version(), None);
        // Case-sensitive prefix: a different product is not PyIceberg.
        assert_eq!(
            UserAgent::parse("pyiceberg/0.9.1").pyiceberg_version(),
            None
        );
    }

    #[test]
    fn test_bypass_matrix() {
        use crate::service::{UserId, authz::UserOrRole};

        let alice = UserId::try_from("oidc~alice").unwrap();
        let bob = UserOrRole::User(UserId::try_from("oidc~bob").unwrap());

        // Anonymous: no bypass.
        let md = RequestMetadata::new_unauthenticated();
        assert!(!md.is_lakekeeper_internal());
        assert!(!md.is_instance_admin());
        assert!(!md.bypasses_control_plane_authz(None));
        assert!(!md.bypasses_control_plane_authz(Some(&bob)));

        // Lakekeeper-internal: full bypass when acting as self …
        let md = RequestMetadata::new_lakekeeper_internal(Uuid::now_v7());
        assert!(md.is_lakekeeper_internal());
        assert!(!md.is_instance_admin());
        assert!(md.bypasses_control_plane_authz(None));
        // … but NOT when querying on behalf of another principal.
        assert!(!md.bypasses_control_plane_authz(Some(&bob)));

        // Normal authenticated user: no bypass regardless of for_user.
        let md = RequestMetadata::test_user(alice.clone());
        assert!(!md.is_lakekeeper_internal());
        assert!(!md.is_instance_admin());
        assert!(!md.bypasses_control_plane_authz(None));
        assert!(!md.bypasses_control_plane_authz(Some(&bob)));

        // Instance admin: control-plane bypass when acting as self, no bypass
        // when querying on behalf of another principal. Data-plane still
        // routes through the configured authorizer — the caller is
        // responsible for excluding data-plane actions.
        let md = RequestMetadata::test_instance_admin(alice);
        assert!(!md.is_lakekeeper_internal());
        assert!(md.is_instance_admin());
        assert!(md.bypasses_control_plane_authz(None));
        assert!(!md.bypasses_control_plane_authz(Some(&bob)));
    }

    #[test]
    fn test_a_trusted_engine_skips_authorization_only_on_catalog_endpoints() {
        use crate::{
            api::endpoints::{
                CatalogV1Endpoint, GenericTableV1Endpoint, ManagementV1Endpoint, SignEndpoint,
            },
            config::{TrinoEngineConfig, TrustedEngine},
            service::UserId,
        };

        let request = |endpoint: Endpoint, skip_authorization| {
            RequestMetadata::test_trusted_engine(
                UserId::try_from("oidc~engine").unwrap(),
                endpoint,
                TrustedEngine::Trino(TrinoEngineConfig {
                    owner_property: "trino.run-as-owner".to_string(),
                    identities: std::collections::HashMap::new(),
                    skip_authorization,
                }),
            )
        };

        // (endpoint, the engine is configured to skip authorization, the request skips it)
        let cases: [(Endpoint, bool, bool); 7] = [
            (CatalogV1Endpoint::LoadTable.into(), true, true),
            (CatalogV1Endpoint::TableExists.into(), true, true),
            (GenericTableV1Endpoint::LoadGenericTable.into(), true, true),
            (SignEndpoint::S3RequestGlobal.into(), true, true),
            (ManagementV1Endpoint::ServerInfo.into(), true, false),
            (ManagementV1Endpoint::CreateUser.into(), true, false),
            (CatalogV1Endpoint::LoadTable.into(), false, false),
        ];
        for (endpoint, skip_authorization, expected) in cases {
            let md = request(endpoint, skip_authorization);
            assert_eq!(
                md.trusted_engine_skips_authorization(),
                expected,
                "endpoint: {endpoint:?}, skip_authorization: {skip_authorization}"
            );
            let expected_source = if expected {
                PrivilegeSource::TrustedEngine
            } else {
                PrivilegeSource::Authorizer
            };
            assert_eq!(
                md.privilege_source(),
                expected_source,
                "endpoint: {endpoint:?}, skip_authorization: {skip_authorization}"
            );
        }

        // A request that matched no route skips nothing.
        let mut md = RequestMetadata::test_user(UserId::try_from("oidc~engine").unwrap());
        md.set_engines(request(CatalogV1Endpoint::LoadTable.into(), true).engines);
        assert!(!md.trusted_engine_skips_authorization());
    }

    #[test]
    fn test_determine_host_without_host_header_with_config_provided_base_uri() {
        figment::Jail::expect_with(|jail| {
            jail.set_env("LAKEKEEPER_TEST__BASE_URI", "https://localhost:8181/a/b/");
            let host = determine_base_uri(&HeaderMap::new());
            assert_eq!(host, Some("https://localhost:8181/a/b/".to_string()));
            Ok(())
        });
        figment::Jail::expect_with(|jail| {
            jail.set_env("LAKEKEEPER_TEST__BASE_URI", "https://localhost:8181/a/b");
            let host = determine_base_uri(&HeaderMap::new());
            assert_eq!(host, Some("https://localhost:8181/a/b/".to_string()));
            Ok(())
        });
    }

    #[test]
    fn test_443_port_is_skipped_for_https() {
        let mut headers = HeaderMap::new();
        headers.insert(
            X_FORWARDED_HOST_HEADER,
            HeaderValue::from_static("example.com"),
        );
        headers.insert(X_FORWARDED_PROTO_HEADER, HeaderValue::from_static("https"));
        headers.insert(X_FORWARDED_PORT_HEADER, HeaderValue::from_static("443"));

        let result = determine_base_uri(&headers);
        assert_eq!(result, Some("https://example.com".to_string()));
    }

    #[test]
    fn test_80_port_is_skipped_for_http() {
        let mut headers = HeaderMap::new();
        headers.insert(
            X_FORWARDED_HOST_HEADER,
            HeaderValue::from_static("example.com"),
        );
        headers.insert(X_FORWARDED_PROTO_HEADER, HeaderValue::from_static("http"));
        headers.insert(X_FORWARDED_PORT_HEADER, HeaderValue::from_static("80"));

        let result = determine_base_uri(&headers);
        assert_eq!(result, Some("http://example.com".to_string()));
    }

    #[test]
    fn test_determine_host_with_host_header_with_config_provided_base_uri() {
        figment::Jail::expect_with(|jail| {
            jail.set_env("LAKEKEEPER_TEST__BASE_URI", "https://localhost:8181/a/b/");
            let mut headers = HeaderMap::new();
            headers.insert(http::header::HOST, HeaderValue::from_static("example.com"));
            let host = determine_base_uri(&headers);
            assert_eq!(host, Some("https://localhost:8181/a/b/".to_string()));
            Ok(())
        });
        figment::Jail::expect_with(|jail| {
            jail.set_env("LAKEKEEPER_TEST__BASE_URI", "https://localhost:8181/a/b");
            let mut headers = HeaderMap::new();
            headers.insert(http::header::HOST, HeaderValue::from_static("example.com"));
            let host = determine_base_uri(&headers);
            assert_eq!(host, Some("https://localhost:8181/a/b/".to_string()));
            Ok(())
        });
    }

    #[test]
    fn test_determine_host_with_x_forwarded_for_with_config_provided_base_uri() {
        figment::Jail::expect_with(|jail| {
            jail.set_env("LAKEKEEPER_TEST__BASE_URI", "https://localhost:8181/a/b/");
            let mut headers = HeaderMap::new();
            headers.insert(
                X_FORWARDED_HOST_HEADER,
                HeaderValue::from_static("example.com"),
            );
            let host = determine_base_uri(&headers);
            assert_eq!(host, Some("https://localhost:8181/a/b/".to_string()));
            Ok(())
        });
        figment::Jail::expect_with(|jail| {
            jail.set_env("LAKEKEEPER_TEST__BASE_URI", "https://localhost:8181/a/b");
            let mut headers = HeaderMap::new();
            headers.insert(
                X_FORWARDED_HOST_HEADER,
                HeaderValue::from_static("example.com"),
            );
            let host = determine_base_uri(&headers);
            assert_eq!(host, Some("https://localhost:8181/a/b/".to_string()));
            Ok(())
        });
    }

    #[test]
    fn test_determine_host_with_x_forwarded_https() {
        let mut headers = HeaderMap::new();
        headers.insert(
            X_FORWARDED_HOST_HEADER,
            HeaderValue::from_static("example.com"),
        );
        headers.insert(X_FORWARDED_PROTO_HEADER, HeaderValue::from_static("https"));
        headers.insert(X_FORWARDED_PORT_HEADER, HeaderValue::from_static("8080"));

        let result = determine_base_uri(&headers);
        assert_eq!(result, Some("https://example.com:8080".to_string()));
    }

    #[test]
    fn test_determine_host_with_x_forwarded_http() {
        let mut headers = HeaderMap::new();
        headers.insert(
            X_FORWARDED_HOST_HEADER,
            HeaderValue::from_static("example.com"),
        );
        headers.insert(X_FORWARDED_PROTO_HEADER, HeaderValue::from_static("http"));
        headers.insert(X_FORWARDED_PORT_HEADER, HeaderValue::from_static("8080"));

        let result = determine_base_uri(&headers);
        assert_eq!(result, Some("http://example.com:8080".to_string()));
    }

    #[test]
    fn test_determine_host_with_x_forwarded_no_port() {
        let mut headers = HeaderMap::new();
        headers.insert(
            X_FORWARDED_HOST_HEADER,
            HeaderValue::from_static("example.com"),
        );
        headers.insert(X_FORWARDED_PROTO_HEADER, HeaderValue::from_static("https"));

        let result = determine_base_uri(&headers);
        assert_eq!(result, Some("https://example.com".to_string()));
    }

    #[test]
    fn test_determine_host_with_x_forwarded_host_and_port_with_port_in_header() {
        let mut headers = HeaderMap::new();
        headers.insert(
            X_FORWARDED_HOST_HEADER,
            HeaderValue::from_static("example.com:8443"),
        );
        headers.insert(X_FORWARDED_PROTO_HEADER, HeaderValue::from_static("https"));
        headers.insert(X_FORWARDED_PORT_HEADER, HeaderValue::from_static("8443"));

        let result = determine_base_uri(&headers);
        assert_eq!(result, Some("https://example.com:8443".to_string()));
    }

    #[test]
    fn test_determine_host_with_forwarded_ipv6() {
        for (host, proto, port, expected) in [
            (
                "[2001:db8::1]",
                "https",
                "8443",
                "https://[2001:db8::1]:8443",
            ),
            ("[::1]", "http", "8080", "http://[::1]:8080"),
            ("[::1]", "https", "443", "https://[::1]"),
            ("[::1]", "http", "80", "http://[::1]"),
            ("[::1]:9443", "https", "8443", "https://[::1]:9443"),
        ] {
            let mut headers = HeaderMap::new();
            headers.insert(
                X_FORWARDED_HOST_HEADER,
                HeaderValue::from_str(host).unwrap(),
            );
            headers.insert(
                X_FORWARDED_PROTO_HEADER,
                HeaderValue::from_str(proto).unwrap(),
            );
            headers.insert(
                X_FORWARDED_PORT_HEADER,
                HeaderValue::from_str(port).unwrap(),
            );
            assert_eq!(determine_base_uri(&headers).as_deref(), Some(expected));
        }

        let mut headers = HeaderMap::new();
        headers.insert(http::header::HOST, HeaderValue::from_static("[::1]"));
        headers.insert(X_FORWARDED_PORT_HEADER, HeaderValue::from_static("8443"));
        assert_eq!(
            determine_base_uri(&headers).as_deref(),
            Some("https://[::1]:8443")
        );
    }

    #[test]
    fn test_determine_host_with_x_forwarded_no_proto() {
        let mut headers = HeaderMap::new();
        headers.insert(
            X_FORWARDED_HOST_HEADER,
            HeaderValue::from_static("example.com"),
        );
        headers.insert("x-forwarded-port", HeaderValue::from_static("8080"));

        let result = determine_base_uri(&headers);
        assert_eq!(result, Some("https://example.com:8080".to_string()));
    }

    #[test]
    fn test_determine_host_with_only_x_forwarded_for() {
        let mut headers = HeaderMap::new();
        headers.insert(
            X_FORWARDED_HOST_HEADER,
            HeaderValue::from_static("example.com"),
        );

        let result = determine_base_uri(&headers);
        assert_eq!(result, Some("https://example.com".to_string()));
    }

    #[test]
    fn test_determine_host_with_host_header() {
        let mut headers = HeaderMap::new();
        headers.insert(http::header::HOST, HeaderValue::from_static("example.com"));

        let result = determine_base_uri(&headers);
        assert_eq!(result, Some("http://example.com".to_string()));
    }

    #[test]
    fn test_determine_host_empty_headers() {
        let headers = HeaderMap::new();
        let result = determine_base_uri(&headers);
        assert_eq!(result, None);
    }

    #[test]
    fn test_determine_host_invalid_header_values() {
        let mut headers = HeaderMap::new();
        // Insert an invalid UTF-8 sequence as header value
        headers.insert(
            X_FORWARDED_HOST_HEADER,
            HeaderValue::from_bytes(&[0xFF]).unwrap(),
        );

        let result = determine_base_uri(&headers);
        assert_eq!(result, None);
    }

    #[test]
    fn test_determine_host_prefers_x_forwarded() {
        let mut headers = HeaderMap::new();
        headers.insert(
            X_FORWARDED_HOST_HEADER,
            HeaderValue::from_static("forwarded.example.com"),
        );
        headers.insert(X_FORWARDED_PROTO_HEADER, HeaderValue::from_static("https"));
        headers.insert(
            http::header::HOST,
            HeaderValue::from_static("host.example.com"),
        );

        let result = determine_base_uri(&headers);
        assert_eq!(result, Some("https://forwarded.example.com".to_string()));
    }

    #[test]
    fn test_determine_host_with_port_in_host_header() {
        let mut headers = HeaderMap::new();
        headers.insert(
            http::header::HOST,
            HeaderValue::from_static("example.com:8080"),
        );

        let result = determine_base_uri(&headers);
        assert_eq!(result, Some("http://example.com:8080".to_string()));
    }

    #[test]
    fn test_determine_host_with_prefix_clean() {
        let mut headers = HeaderMap::new();
        headers.insert(
            X_FORWARDED_HOST_HEADER,
            HeaderValue::from_static("example.com"),
        );
        headers.insert(X_FORWARDED_PROTO_HEADER, HeaderValue::from_static("https"));
        headers.insert(
            X_FORWARDED_PREFIX_HEADER,
            HeaderValue::from_static("/lakekeeper"),
        );

        let result = determine_base_uri(&headers);
        assert_eq!(result, Some("https://example.com/lakekeeper".to_string()));
    }

    #[test]
    fn test_determine_host_with_prefix_no_prefix_slash() {
        let mut headers = HeaderMap::new();
        headers.insert(
            X_FORWARDED_HOST_HEADER,
            HeaderValue::from_static("example.com"),
        );
        headers.insert(X_FORWARDED_PROTO_HEADER, HeaderValue::from_static("https"));
        headers.insert(
            X_FORWARDED_PREFIX_HEADER,
            HeaderValue::from_static("lakekeeper"),
        );

        let result = determine_base_uri(&headers);
        assert_eq!(result, Some("https://example.com/lakekeeper".to_string()));
    }

    #[test]
    fn test_determine_host_with_prefix_trailing_slash() {
        let mut headers = HeaderMap::new();
        headers.insert(
            X_FORWARDED_HOST_HEADER,
            HeaderValue::from_static("example.com"),
        );
        headers.insert(X_FORWARDED_PROTO_HEADER, HeaderValue::from_static("https"));
        headers.insert(
            X_FORWARDED_PREFIX_HEADER,
            HeaderValue::from_static("api/lakekeeper/"),
        );

        let result = determine_base_uri(&headers);
        assert_eq!(
            result,
            Some("https://example.com/api/lakekeeper".to_string())
        );
    }

    #[test]
    fn break_glass_header_nonempty_value_activates_and_is_retained() {
        let mut headers = HeaderMap::new();
        headers.insert(X_BREAK_GLASS_HEADER, HeaderValue::from_static("true"));
        assert_eq!(break_glass_from_headers(&headers).as_deref(), Some("true"));
        headers.insert(
            X_BREAK_GLASS_HEADER,
            HeaderValue::from_static("INC-1234 undoing lockout forbid"),
        );
        assert_eq!(
            break_glass_from_headers(&headers).as_deref(),
            Some("INC-1234 undoing lockout forbid")
        );
    }

    #[test]
    fn break_glass_header_absent_or_empty_is_inactive() {
        let headers = HeaderMap::new();
        assert!(break_glass_from_headers(&headers).is_none());
        let mut headers = HeaderMap::new();
        headers.insert(X_BREAK_GLASS_HEADER, HeaderValue::from_static(""));
        assert!(break_glass_from_headers(&headers).is_none());
    }

    /// A reason is free-form prose an operator types under pressure, so it routinely
    /// carries a non-ASCII character. `HeaderValue::to_str` accepts only visible
    /// ASCII, and rejecting on that basis would discard the claim itself, not just
    /// the wording — leaving no record that an override was requested.
    #[test]
    fn break_glass_reason_survives_non_ascii_and_whitespace() {
        let mut headers = HeaderMap::new();
        headers.insert(
            X_BREAK_GLASS_HEADER,
            HeaderValue::from_bytes("INC-1234 Störfall behoben".as_bytes()).unwrap(),
        );
        assert_eq!(
            break_glass_from_headers(&headers).as_deref(),
            Some("INC-1234 Störfall behoben")
        );

        // Whitespace-only is no reason at all, and must not set the flag.
        let mut headers = HeaderMap::new();
        headers.insert(X_BREAK_GLASS_HEADER, HeaderValue::from_static("   "));
        assert!(break_glass_from_headers(&headers).is_none());

        // Undecodable bytes are replaced, never dropped: the claim still records.
        let mut headers = HeaderMap::new();
        headers.insert(
            X_BREAK_GLASS_HEADER,
            HeaderValue::from_bytes(&[b'I', b'N', b'C', 0xFF]).unwrap(),
        );
        assert!(break_glass_from_headers(&headers).is_some_and(|reason| reason.starts_with("INC")));
    }

    #[test]
    fn break_glass_reason_is_bounded() {
        let long = "x".repeat(10_000);
        let mut headers = HeaderMap::new();
        headers.insert(X_BREAK_GLASS_HEADER, HeaderValue::from_str(&long).unwrap());
        let reason = break_glass_from_headers(&headers).unwrap();
        assert!(reason.len() < long.len());
        assert_eq!(reason.len(), UserAgent::MAX_LEN);
    }

    #[test]
    fn break_glass_default_inactive_on_test_metadata() {
        let metadata = RequestMetadata::new_unauthenticated();
        assert!(!metadata.break_glass_requested());
        assert!(metadata.break_glass_reason().is_none());
    }

    #[test]
    fn test_determine_forwarded_prefix() {
        // Case 1: No prefix header
        let headers = HeaderMap::new();
        assert_eq!(determine_forwarded_prefix(&headers), None);

        // Case 2: Normal prefix
        let mut headers = HeaderMap::new();
        headers.insert(
            X_FORWARDED_PREFIX_HEADER,
            HeaderValue::from_static("lakekeeper"),
        );
        assert_eq!(determine_forwarded_prefix(&headers), Some("lakekeeper"));

        // Case 3: Prefix with leading slash
        let mut headers = HeaderMap::new();
        headers.insert(
            X_FORWARDED_PREFIX_HEADER,
            HeaderValue::from_static("/lakekeeper"),
        );
        assert_eq!(determine_forwarded_prefix(&headers), Some("lakekeeper"));

        // Case 4: Prefix with trailing slash
        let mut headers = HeaderMap::new();
        headers.insert(
            X_FORWARDED_PREFIX_HEADER,
            HeaderValue::from_static("lakekeeper/"),
        );
        assert_eq!(determine_forwarded_prefix(&headers), Some("lakekeeper"));

        // Case 5: Prefix with both leading and trailing slashes
        let mut headers = HeaderMap::new();
        headers.insert(
            X_FORWARDED_PREFIX_HEADER,
            HeaderValue::from_static("/lakekeeper/"),
        );
        assert_eq!(determine_forwarded_prefix(&headers), Some("lakekeeper"));

        // Case 6: Multi-segment prefix
        let mut headers = HeaderMap::new();
        headers.insert(
            X_FORWARDED_PREFIX_HEADER,
            HeaderValue::from_static("/api/lakekeeper"),
        );
        assert_eq!(determine_forwarded_prefix(&headers), Some("api/lakekeeper"));

        // Case 7: Empty prefix should return None
        let mut headers = HeaderMap::new();
        headers.insert(X_FORWARDED_PREFIX_HEADER, HeaderValue::from_static(""));
        assert_eq!(determine_forwarded_prefix(&headers), None);
    }
}
