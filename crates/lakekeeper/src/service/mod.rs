pub mod admission;
pub mod authn;
pub mod authz;
pub mod cache_invalidation;
pub mod cache_metrics;
pub(crate) mod cache_ttl;
mod catalog_store;
pub mod contract_verification;
pub mod endpoint_statistics;
pub mod events;
pub mod health;
pub mod idempotency;
pub mod maintenance;
pub mod maintenance_mode;
pub(crate) mod request_project;
pub mod requested_objects;
pub(crate) mod role_delete;
#[cfg(feature = "router")]
pub(crate) mod scim;
pub mod secrets;
pub mod storage;
pub mod table_health;
pub mod task_configs;
pub mod tasks;
pub use admission::{AdmissionGate, AdmissionGates, AdmissionRejection};
pub use authn::{Actor, UserId};
pub use catalog_store::*;
pub use endpoint_statistics::EndpointStatisticsTrackerTx;
mod post_migration_hooks;
#[allow(unused_imports)]
pub use identifier::tabular::{TabularId, TabularIdentBorrowed, TabularIdentOwned};
pub use lakekeeper_io::Location;
pub use secrets::{SecretId, SecretStore};
use tasks::RegisteredTaskQueues;

use self::authz::Authorizer;
pub use crate::api::{ErrorModel, IcebergErrorResponse};
use crate::{
    api::{
        ThreadSafe as ServiceState,
        management::v1::server::{BuildInfo, LicenseStatus},
    },
    service::{contract_verification::ContractVerifiers, events::EventDispatcher},
};

mod identifier;

pub use identifier::{entity_id::*, project::*, role::*};
#[cfg(any(test, all(feature = "test-utils", feature = "sqlx-postgres")))]
pub use post_migration_hooks::upsert_system_roles_in_all_projects;
pub use post_migration_hooks::{PostMigrationHookOptions, run_post_migration_hooks};

// ---------------- State ----------------
#[derive(Clone, Debug)]
pub struct State<A: Authorizer + Clone, C: CatalogStore, S: SecretStore> {
    pub authz: A,
    pub catalog: C::State,
    pub secrets: S,
    pub contract_verifiers: ContractVerifiers,
    pub events: EventDispatcher,
    pub registered_task_queues: RegisteredTaskQueues,
    pub license_status: &'static LicenseStatus,
    pub build_info: &'static BuildInfo,
    /// Whether this server authenticates requests. The view owner property rules apply only if
    /// it does. [`new_full_router`](crate::api::router::new_full_router) sets it from
    /// [`RouterArgs::authenticator`](crate::api::router::RouterArgs::authenticator); code that
    /// calls handlers with this state directly reads the value it set.
    pub authentication: ServerAuthentication,
    /// Active SCIM provisioning settings, set by the router from its SCIM configuration.
    pub scim_config: Option<crate::config::ScimRuntimeConfig>,
}

/// Role-provider namespaces managed by configured providers, including active SCIM.
pub(crate) fn effective_managed_provider_ids<A: Authorizer>(
    authorizer: &A,
    scim_config: Option<&crate::config::ScimRuntimeConfig>,
) -> std::collections::HashSet<RoleProviderId> {
    let mut managed = authorizer.managed_role_provider_ids().clone();
    if let Some(scim_config) = scim_config {
        managed.insert(scim_config.provider_id.clone());
    }
    managed
}

/// Whether a server authenticates requests.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum ServerAuthentication {
    /// Every request passes the authentication middleware, which also matches trusted engines.
    Enabled,
    /// No authenticator: every request is anonymous.
    Disabled,
}

impl ServerAuthentication {
    /// `Enabled` if `authenticator` is present.
    #[must_use]
    pub fn of<N>(authenticator: Option<&N>) -> Self {
        if authenticator.is_some() {
            Self::Enabled
        } else {
            Self::Disabled
        }
    }

    #[must_use]
    pub fn is_enabled(self) -> bool {
        self == Self::Enabled
    }
}

impl<A: Authorizer + Clone, C: CatalogStore, S: SecretStore> ServiceState for State<A, C, S> {}

impl<A: Authorizer + Clone, C: CatalogStore, S: SecretStore> State<A, C, S> {
    pub fn server_id(&self) -> ServerId {
        self.authz.server_id()
    }
}
