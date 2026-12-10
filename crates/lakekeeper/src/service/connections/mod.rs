//! Connections: a project's links to external databases.
//!
//! Lakekeeper discovers the schemas, relations and columns of a connected database and keeps an id
//! for each. The crate `lakekeeper-connections-postgres` reads a connected Postgres database.

mod postgres;

use chrono::{DateTime, Utc};
use http::StatusCode;
use iceberg_ext::catalog::rest::ErrorModel;
pub use postgres::*;
use serde::{Deserialize, Serialize};

use crate::{
    ProjectId, SecretId,
    audit::audit_part,
    service::{
        CatalogBackendError, ConnectionId, ProjectIdNotFoundError, define_transparent_error,
        events::context::ActionContextKey, impl_error_stack_methods, impl_from_with_detail,
        secrets::SecretInStorage,
    },
};

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Connection {
    pub connection_id: ConnectionId,
    pub project_id: ProjectId,
    pub name: String,
    pub profile: ConnectionProfile,
    pub secret_id: SecretId,
    /// Raised by every change to the connection. A sync stores nothing if it changed after the
    /// sync began.
    pub version: i64,
    pub created_at: DateTime<Utc>,
    pub updated_at: Option<DateTime<Utc>>,
}

/// The kind of database a connection reaches.
#[audit_part(field = "connection_type")]
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum ConnectionType {
    /// A Postgres database.
    Postgres,
}

/// The type of a connection, its endpoint and its settings.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[cfg_attr(feature = "open-api", derive(utoipa::ToSchema))]
#[serde(tag = "connection-type", rename_all = "kebab-case")]
pub enum ConnectionProfile {
    Postgres(PostgresConnectionProfile),
}

/// Address of a connection's database.
#[derive(Debug, Clone, PartialEq, Eq, Hash, Serialize, Deserialize)]
#[cfg_attr(feature = "open-api", derive(utoipa::ToSchema))]
#[serde(tag = "connection-type", rename_all = "kebab-case")]
pub enum ConnectionEndpoint {
    Postgres(PostgresEndpoint),
}

/// How Lakekeeper syncs a connection.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[cfg_attr(feature = "open-api", derive(utoipa::ToSchema))]
#[serde(tag = "connection-type", rename_all = "kebab-case")]
pub enum ConnectionSettings {
    Postgres(PostgresConnectionSettings),
}

impl ConnectionProfile {
    #[must_use]
    pub fn endpoint(&self) -> ConnectionEndpoint {
        let Self::Postgres(profile) = self;
        ConnectionEndpoint::Postgres(profile.endpoint.clone())
    }

    #[must_use]
    pub fn settings(&self) -> ConnectionSettings {
        let Self::Postgres(profile) = self;
        ConnectionSettings::Postgres(profile.settings.clone())
    }

    /// This profile with `endpoint`, keeping the settings.
    #[must_use]
    pub fn with_endpoint(self, endpoint: ConnectionEndpoint) -> Self {
        let (Self::Postgres(profile), ConnectionEndpoint::Postgres(endpoint)) = (self, endpoint);
        Self::Postgres(PostgresConnectionProfile {
            endpoint,
            ..profile
        })
    }

    /// This profile with `settings`, keeping the endpoint.
    #[must_use]
    pub fn with_settings(self, settings: ConnectionSettings) -> Self {
        let (Self::Postgres(profile), ConnectionSettings::Postgres(settings)) = (self, settings);
        Self::Postgres(PostgresConnectionProfile {
            settings,
            ..profile
        })
    }
}

impl ConnectionEndpoint {
    /// What the audit log records about a requested endpoint.
    #[must_use]
    pub fn context(&self) -> [ActionContextKey; 5] {
        let Self::Postgres(endpoint) = self;
        [
            ActionContextKey::ConnectionType(ConnectionType::Postgres.as_wire()),
            ActionContextKey::Host(endpoint.host.as_str().to_owned()),
            ActionContextKey::Port(i64::from(endpoint.port)),
            ActionContextKey::Database(endpoint.database.clone()),
            ActionContextKey::TlsMode(endpoint.tls_mode.as_wire()),
        ]
    }
}

/// Login for a connection's database, kept in the secret store.
#[derive(veil::Redact, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[cfg_attr(feature = "open-api", derive(utoipa::ToSchema))]
#[serde(tag = "type", rename_all = "kebab-case")]
pub enum ConnectionLogin {
    Password {
        username: String,
        #[redact]
        password: String,
    },
}

impl SecretInStorage for ConnectionLogin {}

#[derive(Debug, Clone, PartialEq, Eq, typed_builder::TypedBuilder)]
pub struct CreateConnectionRequest {
    pub project_id: ProjectId,
    pub name: String,
    pub profile: ConnectionProfile,
    pub secret_id: SecretId,
}

/// Changes to a connection; `None` keeps the stored value.
#[derive(Debug, Clone, Default, PartialEq, Eq, typed_builder::TypedBuilder)]
pub struct ConnectionUpdate {
    #[builder(default, setter(strip_option))]
    pub name: Option<String>,
    #[builder(default, setter(strip_option))]
    pub profile: Option<ConnectionProfile>,
    #[builder(default, setter(strip_option))]
    pub secret_id: Option<SecretId>,
}

#[derive(thiserror::Error, Debug, PartialEq)]
#[error("A connection with id '{connection_id}' does not exist")]
pub struct ConnectionIdNotFound {
    pub connection_id: ConnectionId,
    pub stack: Vec<String>,
}
impl ConnectionIdNotFound {
    #[must_use]
    pub fn new(connection_id: ConnectionId) -> Self {
        Self {
            connection_id,
            stack: Vec::new(),
        }
    }
}
impl_error_stack_methods!(ConnectionIdNotFound);
impl From<ConnectionIdNotFound> for ErrorModel {
    fn from(err: ConnectionIdNotFound) -> Self {
        ErrorModel::builder()
            .r#type("ConnectionNotFound")
            .code(StatusCode::NOT_FOUND.as_u16())
            .message(err.to_string())
            .stack(err.stack)
            .build()
    }
}

#[derive(thiserror::Error, Debug, PartialEq)]
#[error("A connection named '{name}' already exists in this project")]
pub struct ConnectionAlreadyExists {
    pub name: String,
    pub stack: Vec<String>,
}
impl ConnectionAlreadyExists {
    #[must_use]
    pub fn new(name: impl Into<String>) -> Self {
        Self {
            name: name.into(),
            stack: Vec::new(),
        }
    }
}
impl_error_stack_methods!(ConnectionAlreadyExists);
impl From<ConnectionAlreadyExists> for ErrorModel {
    fn from(err: ConnectionAlreadyExists) -> Self {
        ErrorModel::builder()
            .r#type("ConnectionAlreadyExists")
            .code(StatusCode::CONFLICT.as_u16())
            .message(err.to_string())
            .stack(err.stack)
            .build()
    }
}

define_transparent_error! {
    pub enum CreateConnectionError,
    stack_message: "Error creating connection in catalog",
    variants: [
        ConnectionAlreadyExists,
        ProjectIdNotFoundError,
        CatalogBackendError,
    ]
}

define_transparent_error! {
    pub enum UpdateConnectionError,
    stack_message: "Error updating connection in catalog",
    variants: [
        ConnectionIdNotFound,
        ConnectionAlreadyExists,
        CatalogBackendError,
    ]
}
