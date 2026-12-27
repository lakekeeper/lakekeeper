use std::sync::Arc;

use chrono::{DateTime, Utc};
use iceberg_ext::catalog::rest::ErrorModel;
use serde::{Deserialize, Serialize};
use typed_builder::TypedBuilder;

use super::user::{CreateUserRequest, UserLastUpdatedWith, UserType, parse_create_user_request};
use crate::{
    CONFIG, DEFAULT_PROJECT_ID,
    api::{ApiContext, IcebergErrorResponse, management::v1::ApiServer},
    audit::ResourceSnapshotRecord,
    request_metadata::RequestMetadata,
    service::{
        Actor, ArcProjectId, CatalogStore, Result, SecretStore, ServerId, State, Transaction,
        UserUpsertMode,
        authz::{
            Authorizer, GrantResource, InstanceAdminAction, InstanceAdminAuthorizer,
            emit_bootstrap_grants_async, write_bootstrap_grants,
        },
        events::{
            APIEventContext, AuthorizationFailureReason, AuthorizationFailureSource,
            EventDispatcher,
            context::{AuthzChecked, ServerActionBootstrap, Unresolved},
        },
        maintenance_mode::{MAINTENANCE, MaintenanceMode},
        tasks::task_log_cleanup_queue,
    },
};

#[derive(Debug, Deserialize, TypedBuilder)]
#[cfg_attr(feature = "open-api", derive(utoipa::ToSchema))]
#[serde(rename_all = "kebab-case")]
pub struct BootstrapRequest {
    /// Set to true if you accept LAKEKEEPER terms of use.
    #[builder(setter(strip_bool))]
    pub accept_terms_of_use: bool,
    /// If set to true, the calling user is treated as an operator and obtain
    /// a corresponding role. If not specified, the user is treated as a human.
    #[serde(default)]
    #[builder(setter(strip_bool))]
    pub is_operator: bool,
    /// Name of the user performing bootstrap. Optional. If not provided
    /// the server will try to parse the name from the provided token.
    /// The initial user will become the global admin.
    #[serde(default)]
    #[builder(default, setter(strip_option))]
    pub user_name: Option<String>,
    /// Email of the user performing bootstrap. Optional. If not provided
    /// the server will try to parse the email from the provided token.
    #[serde(default)]
    #[builder(default, setter(strip_option))]
    pub user_email: Option<String>,
    /// Type of the user performing bootstrap. Optional. If not provided
    /// the server will try to parse the type from the provided token.
    #[serde(default)]
    #[builder(default, setter(strip_option))]
    pub user_type: Option<UserType>,
}

pub static APACHE_LICENSE_STATUS: std::sync::LazyLock<LicenseStatus> =
    std::sync::LazyLock::new(|| LicenseStatus {
        issuer: None,
        audience: Some("lakekeeper-core".to_string()),
        license_type: "Apache-2.0".to_string(),
        valid: true,
        customer: None,
        expiration: None,
        error: None,
        license_id: None,
    });

/// Default `BuildInfo` used when a binary does not inject one.
///
/// Callers that want to surface commit SHAs, an enterprise edition version, or
/// console information via the `/management/v1/info` endpoint must provide a
/// custom `BuildInfo` via `ServeConfiguration::build_info`.
pub static DEFAULT_BUILD_INFO: std::sync::LazyLock<BuildInfo> =
    std::sync::LazyLock::new(BuildInfo::default);

/// Information about the UI (console) shipped with this binary.
#[derive(Debug, Clone, Serialize, Deserialize)]
#[cfg_attr(feature = "open-api", derive(utoipa::ToSchema))]
#[serde(rename_all = "kebab-case")]
pub struct ConsoleInfo {
    /// Edition / crate name of the bundled console.
    /// e.g. `lakekeeper-console` for the OSS console or
    /// `lakekeeper-console-plus` for the enterprise console.
    pub edition: String,
    /// SemVer of the console crate.
    pub version: String,
    /// Git commit SHA of the console source, if known.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub commit_sha: Option<String>,
}

/// Build-time information injected by the binary.
///
/// All fields are optional: the OSS `lakekeeper` binary leaves them empty, while
/// downstream distributions populate them from their
/// build scripts to expose upstream + enterprise versions, commit SHAs, and
/// console details via the server-info endpoint.
#[derive(Debug, Clone, Default)]
pub struct BuildInfo {
    /// Git commit SHA of the upstream `lakekeeper` dependency, if known.
    pub lakekeeper_commit_sha: Option<String>,
    /// SemVer of the enterprise binary, if this is an
    /// enterprise build.
    pub lakekeeper_enterprise_version: Option<String>,
    /// Git commit SHA of the enterprise binary, if known.
    pub lakekeeper_enterprise_commit_sha: Option<String>,
    /// Bundled console, if any.
    pub console: Option<ConsoleInfo>,
}

/// Status of license validation
#[derive(Debug, Clone, Serialize, Deserialize)]
#[cfg_attr(feature = "open-api", derive(utoipa::ToSchema))]
#[serde(rename_all = "kebab-case")]
pub struct LicenseStatus {
    /// Organization or entity that issued the license for Lakekeeper
    pub issuer: Option<String>,
    /// Audience or entity the license is issued to
    pub audience: Option<String>,
    /// License type (e.g., "Apache-2.0", "Vakamo-Enterprise", etc.)
    pub license_type: String,
    /// If the license is valid and active
    pub valid: bool,
    /// Customer name the license is issued to (None for open source)
    #[serde(skip_serializing_if = "Option::is_none")]
    pub customer: Option<String>,
    /// License expiration date (None for perpetual licenses like Apache)
    #[serde(skip_serializing_if = "Option::is_none")]
    pub expiration: Option<DateTime<Utc>>,
    /// Any validation error that occurred
    #[serde(skip_serializing_if = "Option::is_none")]
    pub error: Option<String>,
    /// License ID or identifier
    #[serde(skip_serializing_if = "Option::is_none")]
    pub license_id: Option<String>,
}

#[derive(Debug, Serialize)]
#[cfg_attr(feature = "open-api", derive(utoipa::ToSchema))]
#[serde(rename_all = "kebab-case")]
#[allow(clippy::struct_excessive_bools)] // Each flag is its own field of the JSON response.
pub struct ServerInfo {
    /// Deprecated alias of `lakekeeper-version`. Always equal to it; kept
    /// for clients that read the plain `version` field. New clients should
    /// read `lakekeeper-version` and/or `lakekeeper-enterprise-version`.
    #[cfg_attr(feature = "open-api", schema(deprecated = true))]
    pub version: String,
    /// SemVer of the upstream `lakekeeper` crate the server was built
    /// against.
    pub lakekeeper_version: String,
    /// Git commit SHA of the upstream `lakekeeper` crate, if the binary
    /// reported it at build time.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub lakekeeper_commit_sha: Option<String>,
    /// SemVer of the enterprise binary (e.g. `lakekeeper-plus`) when this
    /// server is an enterprise build. `None` on OSS builds.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub lakekeeper_enterprise_version: Option<String>,
    /// Git commit SHA of the enterprise binary, if known.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub lakekeeper_enterprise_commit_sha: Option<String>,
    /// Information about the bundled console (UI), if any.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub console: Option<ConsoleInfo>,
    /// Whether the catalog has been bootstrapped.
    pub bootstrapped: bool,
    /// ID of the server.
    /// Returns null if the catalog has not been bootstrapped.
    pub server_id: uuid::Uuid,
    /// Default Project ID. Null if not set
    #[cfg_attr(feature = "open-api", schema(value_type = Option::<String>))]
    pub default_project_id: Option<ArcProjectId>,
    /// If true, the server creates no project other than the default project
    /// and refuses to delete the default project. Clients should hide project
    /// selection. Other projects that exist keep working and can be reached by
    /// their ID.
    pub single_project: bool,
    /// `AuthZ` backend in use.
    pub authz_backend: String,
    /// If using AWS system identities for S3 storage profiles are enabled.
    pub aws_system_identities_enabled: bool,
    /// If using Azure system identities for Azure storage profiles are enabled.
    pub azure_system_identities_enabled: bool,
    /// If using GCP system identities for GCS storage profiles are enabled.
    pub gcp_system_identities_enabled: bool,
    /// List of queues that are registered for the server.
    pub queues: Vec<String>,
    /// Role-provider namespaces whose roles are maintained by a configured role
    /// provider (LDAP/Entra/Okta/token), sorted. Roles whose `provider-id`
    /// appears here are the provider's to maintain: creating one, or renaming,
    /// re-describing or rebinding an existing one, is rejected with
    /// `ManagedRoleImmutable` so provider sync cannot be clobbered. Deleting one
    /// is allowed; if the provider still reports the group, it creates the role
    /// again on its next sync.
    ///
    /// This is live server configuration, not a property of the namespace
    /// string. A provider removed from config drops out of the list, and the
    /// roles it left behind become renamable again.
    ///
    /// Empty when no role provider is configured. Two namespaces never appear,
    /// and a client gating on this list must handle both itself: `lakekeeper`,
    /// which is always writable, and the reserved `system`: its existing roles
    /// reject the same mutations and deletion with `SystemRoleImmutable`, and
    /// naming it on create or rebind returns `RoleProviderIdReserved`. Some
    /// authorizers create and rebind roles only in `lakekeeper`; they refuse a
    /// namespace that is neither `lakekeeper`, `system` nor listed here with
    /// `RoleProviderNotApiManaged`.
    ///
    /// **Membership is gated differently — do not derive it from this list.**
    /// Adding or removing a role's members requires the `lakekeeper` namespace
    /// (or `system`, for an instance admin); every other namespace is refused
    /// with `RoleNotManuallyAssignable` whether or not it appears here. So an
    /// orphaned role from a since-removed provider is renamable and deletable
    /// but still not assignable — gate member editing on
    /// `provider-id == "lakekeeper"`, not on absence from this list.
    pub managed_role_providers: Vec<String>,
    /// License status information
    pub license_status: LicenseStatus,
}

/// The authorizer's provider-managed namespaces as a sorted list, for
/// [`ServerInfo::managed_role_providers`].
///
/// Sorted because the source is a `HashSet` with no inherent order: without this
/// the same server would emit different orderings across restarts and replicas,
/// which reads as a configuration change to any client diffing the response.
fn managed_role_providers_sorted<A: Authorizer>(authorizer: &A) -> Vec<String> {
    let mut ids: Vec<String> = authorizer
        .managed_role_provider_ids()
        .iter()
        .map(ToString::to_string)
        .collect();
    ids.sort_unstable();
    ids
}

/// Request to switch this process into or out of read-only maintenance mode.
#[derive(Debug, Clone, Copy, Deserialize, Serialize)]
#[cfg_attr(feature = "open-api", derive(utoipa::ToSchema))]
#[serde(rename_all = "kebab-case")]
pub struct SetMaintenanceModeRequest {
    /// Mode to switch to. `off` is rejected while `LAKEKEEPER__MAINTENANCE_MODE`
    /// sets `read-only`.
    pub mode: MaintenanceMode,
}

/// Maintenance mode of the process that served the request. Each process holds
/// its own mode; call every replica on its own address to change them all.
#[derive(Debug, Clone, Deserialize, Serialize)]
#[cfg_attr(feature = "open-api", derive(utoipa::ToSchema))]
#[serde(rename_all = "kebab-case")]
pub struct MaintenanceModeResponse {
    /// Mode in effect after the request.
    pub mode: MaintenanceMode,
    /// Mode set by `LAKEKEEPER__MAINTENANCE_MODE` at startup. A restart returns the
    /// process to it.
    pub startup_mode: MaintenanceMode,
    /// Host name of the serving process (the pod name on Kubernetes), if known.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub hostname: Option<String>,
}

/// A refused bootstrap, recorded with the reason of where it was refused.
#[derive(Debug)]
pub(crate) enum BootstrapRefused {
    /// [`Authorizer::can_bootstrap`] refused: a forbidden action, or an internal error when the
    /// authorizer answers with a server error.
    Authorizer(IcebergErrorResponse),
    /// The server is not open for bootstrap: a forbidden action.
    NotOpenForBootstrap(ErrorModel),
    /// The server's state could not be read: an internal error of the catalog.
    ServerInfoUnreadable(ErrorModel),
}

impl BootstrapRefused {
    /// The refusal of a server that is bootstrapped already.
    pub(crate) fn already_bootstrapped() -> Self {
        Self::NotOpenForBootstrap(ErrorModel::bad_request(
            "Catalog is not open for bootstrap",
            "CatalogAlreadyBootstrapped",
            None,
        ))
    }
}

impl AuthorizationFailureSource for BootstrapRefused {
    fn to_failure_reason(&self) -> AuthorizationFailureReason {
        match self {
            Self::Authorizer(error)
                if error.error.code >= http::StatusCode::INTERNAL_SERVER_ERROR.as_u16() =>
            {
                AuthorizationFailureReason::InternalAuthorizationError
            }
            Self::Authorizer(_) | Self::NotOpenForBootstrap(_) => {
                AuthorizationFailureReason::ActionForbidden
            }
            Self::ServerInfoUnreadable(_) => AuthorizationFailureReason::InternalCatalogError,
        }
    }

    fn into_error_model(self) -> ErrorModel {
        match self {
            Self::Authorizer(error) => error.error,
            Self::NotOpenForBootstrap(error) | Self::ServerInfoUnreadable(error) => error,
        }
    }
}

/// Records whether the caller may bootstrap the server, and refuses if not: the authorizer
/// decides, then the server's state is read, and a server that is not open for bootstrap
/// refuses a caller the authorizer allows.
async fn authorize_bootstrap<A: Authorizer, C: CatalogStore>(
    authorizer: &A,
    events: &EventDispatcher,
    request_metadata: &Arc<RequestMetadata>,
    catalog: C::State,
) -> Result<APIEventContext<ServerId, Unresolved, ServerActionBootstrap, AuthzChecked>> {
    let event_ctx = APIEventContext::for_server(
        request_metadata.clone(),
        events.clone(),
        ServerActionBootstrap {},
        authorizer.server_id(),
    );
    let authz_result = async {
        authorizer
            .can_bootstrap(event_ctx.request_metadata())
            .await
            .map_err(BootstrapRefused::Authorizer)?;
        let server_info = C::get_server_info(catalog)
            .await
            .map_err(BootstrapRefused::ServerInfoUnreadable)?;
        if server_info.is_open_for_bootstrap() {
            Ok(())
        } else {
            Err(BootstrapRefused::already_bootstrapped())
        }
    }
    .await;
    let (event_ctx, ()) = event_ctx.record_authorization_result(authz_result)?;
    Ok(event_ctx)
}

/// Creates the default project `default_project_id` if it does not exist yet.
async fn create_default_project<C: CatalogStore, A: Authorizer>(
    authorizer: &A,
    events: &EventDispatcher,
    catalog: C::State,
    request_metadata: &Arc<RequestMetadata>,
    default_project_id: &ArcProjectId,
) -> Result<()> {
    let mut t = C::Transaction::begin_write(catalog).await?;
    if C::get_project(default_project_id, t.transaction())
        .await?
        .is_some()
    {
        return Ok(());
    }
    let default_project_name = "Default Project";
    C::create_project(
        default_project_id,
        default_project_name.to_string(),
        t.transaction(),
    )
    .await?;
    task_log_cleanup_queue::create_project_schedule::<C>(
        default_project_id.clone(),
        t.transaction(),
    )
    .await?;
    authorizer
        .create_project(request_metadata, default_project_id)
        .await?;
    // Bootstrapping without authentication has no acting identity, so the
    // default project starts with no owner. The helper answers that.
    let bootstrap_grants = write_bootstrap_grants::<C, A>(
        authorizer,
        request_metadata,
        &GrantResource::Project((**default_project_id).clone()),
        t.transaction(),
    )
    .await?;
    t.commit().await?;

    emit_bootstrap_grants_async(
        events,
        request_metadata.clone(),
        bootstrap_grants,
        ResourceSnapshotRecord::from_project(
            default_project_id.as_ref(),
            Some(default_project_name),
        ),
    );
    Ok(())
}

impl<C: CatalogStore, A: Authorizer, S: SecretStore> Service<C, A, S> for ApiServer<C, A, S> {}

#[async_trait::async_trait]
pub trait Service<C: CatalogStore, A: Authorizer, S: SecretStore> {
    #[allow(clippy::too_many_lines)]
    async fn bootstrap(
        state: ApiContext<State<A, C, S>>,
        request_metadata: RequestMetadata,
        request: BootstrapRequest,
    ) -> Result<()> {
        let BootstrapRequest {
            user_name,
            user_email,
            user_type,
            accept_terms_of_use,
            is_operator,
        } = request;

        if !accept_terms_of_use {
            return Err(ErrorModel::builder()
                .code(http::StatusCode::BAD_REQUEST.into())
                .message("You must accept the terms of use to bootstrap the catalog.".to_string())
                .r#type("TermsOfUseNotAccepted".to_string())
                .build()
                .into());
        }

        // ------------------- AUTHZ -------------------
        // We check at two places if we can bootstrap: AuthZ and the catalog.
        // AuthZ just checks if the request metadata could be added as the servers
        // global admin
        let authorizer = state.v1_state.authz;
        let request_metadata = Arc::new(request_metadata);
        let event_ctx = authorize_bootstrap::<_, C>(
            &authorizer,
            &state.v1_state.events,
            &request_metadata,
            state.v1_state.catalog.clone(),
        )
        .await?;

        // ------------------- Business Logic -------------------
        let mut t = C::Transaction::begin_write(state.v1_state.catalog.clone()).await?;
        let success = C::bootstrap(accept_terms_of_use, t.transaction()).await?;
        if !success {
            let concurrent = ErrorModel::bad_request(
                "Concurrent bootstrap detected, catalog already bootstrapped",
                "ConcurrentBootstrap",
                None,
            );
            let refused = BootstrapRefused::NotOpenForBootstrap(concurrent);
            return Err(event_ctx.record_late_authorization_failure(refused).into());
        }

        // Create user in the catalog
        let mut user_write = None;
        if request_metadata.is_authenticated() {
            let (creation_user_id, name, user_type, email) = parse_create_user_request(
                &request_metadata,
                Some(CreateUserRequest {
                    name: user_name.clone(),
                    email: user_email.clone(),
                    user_type,
                    id: None,
                    update_if_exists: false, // Ignored in `parse_create_user_request`
                }),
            )?;
            user_write = C::create_or_update_user(
                &creation_user_id,
                &name,
                email.as_deref(),
                UserLastUpdatedWith::UpdateEndpoint,
                user_type,
                UserUpsertMode::Overwrite,
                t.transaction(),
            )
            .await?
            .write();
        }

        authorizer.bootstrap(&request_metadata, is_operator).await?;

        // The one grant resource nothing creates: the server comes into existence here,
        // in this transaction, and the bootstrapping user's row is written above it.
        let server_grants = write_bootstrap_grants::<C, A>(
            &authorizer,
            &request_metadata,
            &GrantResource::Server,
            t.transaction(),
        )
        .await?;
        t.commit().await?;

        state
            .v1_state
            .events
            .users_written_async(user_write, Some(&request_metadata));
        emit_bootstrap_grants_async(
            &state.v1_state.events,
            request_metadata.clone(),
            server_grants,
            ResourceSnapshotRecord::server(),
        );

        // If default project is specified, and the project does not exist, create it
        if let Some(default_project_id) = DEFAULT_PROJECT_ID.as_ref() {
            create_default_project::<C, A>(
                &authorizer,
                &state.v1_state.events,
                state.v1_state.catalog,
                &request_metadata,
                default_project_id,
            )
            .await?;
        }

        Ok(())
    }

    async fn server_info(
        state: ApiContext<State<A, C, S>>,
        request_metadata: RequestMetadata,
    ) -> Result<ServerInfo> {
        match request_metadata.actor() {
            Actor::Anonymous => {
                if CONFIG.authn_enabled() {
                    return Err(ErrorModel::unauthorized(
                        "Authentication required",
                        "AuthenticationRequired",
                        None,
                    )
                    .into());
                }
            }
            Actor::Principal(_) | Actor::Role { .. } => (),
        }

        // ------------------- Business Logic -------------------
        let lakekeeper_version = env!("CARGO_PKG_VERSION").to_string();
        let server_data = C::get_server_info(state.v1_state.catalog).await?;
        let build_info = state.v1_state.build_info;

        Ok(ServerInfo {
            version: lakekeeper_version.clone(),
            lakekeeper_version,
            lakekeeper_commit_sha: build_info.lakekeeper_commit_sha.clone(),
            lakekeeper_enterprise_version: build_info.lakekeeper_enterprise_version.clone(),
            lakekeeper_enterprise_commit_sha: build_info.lakekeeper_enterprise_commit_sha.clone(),
            console: build_info.console.clone(),
            bootstrapped: !server_data.is_open_for_bootstrap(),
            server_id: *server_data.server_id(),
            default_project_id: DEFAULT_PROJECT_ID.clone(),
            single_project: CONFIG.single_project,
            authz_backend: A::implementation_name().to_string(),
            aws_system_identities_enabled: CONFIG.enable_aws_system_credentials,
            azure_system_identities_enabled: CONFIG.enable_azure_system_credentials,
            gcp_system_identities_enabled: CONFIG.enable_gcp_system_credentials,
            queues: {
                let mut names = state.v1_state.registered_task_queues.queue_names().await;
                names.sort_unstable();
                names.into_iter().map(ToString::to_string).collect()
            },
            managed_role_providers: managed_role_providers_sorted(&state.v1_state.authz),
            license_status: state.v1_state.license_status.clone(),
        })
    }

    /// Switch this process into or out of read-only maintenance mode.
    /// Authorized solely by instance-admin privilege, never by the resource
    /// authorizer.
    async fn set_maintenance_mode(
        request: SetMaintenanceModeRequest,
        state: ApiContext<State<A, C, S>>,
        request_metadata: RequestMetadata,
    ) -> Result<MaintenanceModeResponse> {
        // ------------------- AuthZ -------------------
        let action = if request.mode.is_read_only() {
            InstanceAdminAction::SetMaintenanceModeReadOnly
        } else {
            InstanceAdminAction::SetMaintenanceModeOff
        };
        let event_ctx = APIEventContext::for_server(
            Arc::new(request_metadata),
            state.v1_state.events.clone(),
            action,
            state.v1_state.authz.server_id(),
        );
        let authz_result = InstanceAdminAuthorizer::require(event_ctx.request_metadata(), action);
        event_ctx.record_authorization_result(authz_result)?;

        // ------------------- Business Logic -------------------
        let mode = MAINTENANCE.set(request.mode).map_err(ErrorModel::from)?;
        let hostname = hostname::get().ok().and_then(|h| h.into_string().ok());
        tracing::warn!(
            maintenance_mode = ?mode,
            hostname = hostname.as_deref(),
            "Maintenance mode set at runtime"
        );

        Ok(MaintenanceModeResponse {
            mode,
            startup_mode: MAINTENANCE.startup(),
            hostname,
        })
    }
}

#[cfg(test)]
mod tests {
    use super::{
        AuthorizationFailureReason, AuthorizationFailureSource as _, BootstrapRefused, ErrorModel,
        managed_role_providers_sorted,
    };
    use crate::service::{RoleProviderId, authz::tests::HidingAuthorizer};

    /// A refused bootstrap is a forbidden action; a server error of the authorizer is an
    /// internal error of the authorizer, and a failed read of the server's state one of the
    /// catalog. The caller gets the error of the refusal.
    #[test]
    fn a_refused_bootstrap_records_what_happened() {
        let refused = BootstrapRefused::Authorizer(
            ErrorModel::unauthorized(
                "Anonymous users cannot bootstrap",
                "AnonymousBootstrap",
                None,
            )
            .into(),
        );
        assert_eq!(
            refused.to_failure_reason(),
            AuthorizationFailureReason::ActionForbidden
        );
        assert_eq!(refused.into_error_model().r#type, "AnonymousBootstrap");

        let failed = BootstrapRefused::Authorizer(
            ErrorModel::internal("The authorizer is down", "AuthorizerDown", None).into(),
        );
        assert_eq!(
            failed.to_failure_reason(),
            AuthorizationFailureReason::InternalAuthorizationError
        );

        let bootstrapped = BootstrapRefused::already_bootstrapped();
        assert_eq!(
            bootstrapped.to_failure_reason(),
            AuthorizationFailureReason::ActionForbidden
        );
        assert_eq!(
            bootstrapped.into_error_model().r#type,
            "CatalogAlreadyBootstrapped"
        );

        let unreadable = BootstrapRefused::ServerInfoUnreadable(ErrorModel::internal(
            "The catalog is down",
            "CatalogDown",
            None,
        ));
        assert_eq!(
            unreadable.to_failure_reason(),
            AuthorizationFailureReason::InternalCatalogError
        );
        assert_eq!(unreadable.into_error_model().r#type, "CatalogDown");
    }

    /// The list must mirror the authorizer's deny-set, sorted. A client gates its
    /// role-editing affordances on this, so a drift between the two would offer
    /// writes the management API then rejects.
    #[test]
    fn managed_role_providers_mirror_the_authorizer_sorted() {
        let pid = |s: &str| RoleProviderId::try_new(s).expect("valid provider id");

        // No role providers — the shape every OSS authorizer produces.
        assert!(managed_role_providers_sorted(&HidingAuthorizer::new()).is_empty());

        // Non-empty: inserted out of order, reported in order.
        let authorizer = HidingAuthorizer::new().with_managed_role_providers([
            pid("okta"),
            pid("corporate-ldap"),
            pid("entra"),
        ]);
        assert_eq!(
            managed_role_providers_sorted(&authorizer),
            vec![
                "corporate-ldap".to_string(),
                "entra".to_string(),
                "okta".to_string()
            ],
        );
    }
}
