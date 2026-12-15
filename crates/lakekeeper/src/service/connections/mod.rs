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
        CONCURRENT_UPDATE_ERROR_TYPE, CatalogBackendError, ConnectionId, ProjectIdNotFoundError,
        define_transparent_error, events::context::ActionContextKey, impl_error_stack_methods,
        impl_from_with_detail, secrets::SecretInStorage,
    },
};

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Connection {
    pub connection_id: ConnectionId,
    pub project_id: ProjectId,
    pub name: String,
    pub profile: ConnectionProfile,
    pub secret_id: SecretId,
    /// Raised by every change to the connection and by every sync that stores changes. A sync
    /// stores nothing if the version changed after the sync began.
    pub version: i64,
    pub created_at: DateTime<Utc>,
    /// Set whenever [`Self::version`] is raised.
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
    pub fn context(&self) -> [ActionContextKey; 6] {
        let Self::Postgres(endpoint) = self;
        [
            ActionContextKey::ConnectionType(ConnectionType::Postgres.as_wire()),
            ActionContextKey::Host(endpoint.host.as_str().to_owned()),
            ActionContextKey::Port(i64::from(endpoint.port)),
            ActionContextKey::Database(endpoint.database.clone()),
            ActionContextKey::TlsMode(endpoint.tls_mode.as_wire()),
            ActionContextKey::RootCertificate(endpoint.root_certificate.is_some()),
        ]
    }
}

/// Login for a connection's database, kept in the secret store.
#[derive(veil::Redact, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[cfg_attr(feature = "open-api", derive(utoipa::ToSchema))]
#[serde(tag = "type", rename_all = "kebab-case")]
pub enum ConnectionLogin {
    Password {
        #[serde(deserialize_with = "username")]
        username: String,
        #[redact]
        password: String,
    },
}

impl SecretInStorage for ConnectionLogin {}

/// A NUL character would end the user name early in the database's startup message, and the rest
/// would set other parameters.
fn username<'de, D: serde::Deserializer<'de>>(deserializer: D) -> Result<String, D::Error> {
    let username = String::deserialize(deserializer)?;
    if username.contains('\0') {
        return Err(serde::de::Error::custom(
            "The user name must not contain a NUL character",
        ));
    }
    Ok(username)
}

#[derive(Debug, Clone, PartialEq, Eq, typed_builder::TypedBuilder)]
pub struct CreateConnectionRequest {
    pub project_id: ProjectId,
    pub name: String,
    pub profile: ConnectionProfile,
    pub secret_id: SecretId,
    /// The database that the login reached when Lakekeeper tested it.
    pub database: PostgresDatabaseIdentity,
}

/// A change to a connection. The store applies it with [`ConnectionUpdate::apply`] to the
/// connection as stored when the change runs, so changes to other parts of the connection that
/// were saved in the meantime are kept.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum ConnectionUpdate {
    Rename(String),
    Settings(ConnectionSettings),
    /// A new login that Lakekeeper tested against `endpoint`, where it reached `database`.
    Login {
        secret_id: SecretId,
        endpoint: ConnectionEndpoint,
        database: PostgresDatabaseIdentity,
    },
    /// A new endpoint and a login that Lakekeeper tested against it, where it reached `database`.
    Endpoint {
        endpoint: ConnectionEndpoint,
        secret_id: SecretId,
        database: PostgresDatabaseIdentity,
    },
}

/// What a [`ConnectionUpdate`] stores.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ConnectionWrite {
    pub name: String,
    /// `None` keeps the stored profile as it is.
    pub profile: Option<ConnectionProfile>,
    pub secret_id: SecretId,
    /// The login that the update replaces.
    pub previous_secret_id: Option<SecretId>,
    /// The database that a new endpoint reaches, if it is not the stored one. From then on a new
    /// login must reach it, and the next sync matches objects by name only.
    pub new_database: Option<PostgresDatabaseIdentity>,
}

impl ConnectionUpdate {
    /// Applies the change to `connection`. `stored_database` is the database that a new login must
    /// reach: the one that the login reached at creation or at the last change of the endpoint to
    /// another database, or that the last sync read.
    ///
    /// # Errors
    /// A new login fails if the endpoint changed after Lakekeeper tested the login, or if the login
    /// does not reach the stored database.
    pub fn apply(
        self,
        connection: &Connection,
        stored_database: &PostgresDatabaseIdentity,
    ) -> Result<ConnectionWrite, UpdateConnectionError> {
        let mut write = ConnectionWrite {
            name: connection.name.clone(),
            profile: None,
            secret_id: connection.secret_id,
            previous_secret_id: None,
            new_database: None,
        };
        match self {
            Self::Rename(name) => write.name = name,
            Self::Settings(settings) => {
                write.profile = Some(connection.profile.clone().with_settings(settings));
            }
            Self::Login {
                secret_id,
                endpoint,
                database,
            } => {
                if connection.profile.endpoint() != endpoint {
                    return Err(ConnectionEndpointChanged::new(connection.connection_id).into());
                }
                // Only the right to change the endpoint may move a connection to another database,
                // and a login change needs less. A sync that finds another database behind the
                // stored endpoint and login keeps it: no request chose it.
                if *stored_database != database {
                    return Err(LoginReachesAnotherDatabase::new(connection.connection_id).into());
                }
                write.secret_id = secret_id;
                write.previous_secret_id = Some(connection.secret_id);
            }
            Self::Endpoint {
                endpoint,
                secret_id,
                database,
            } => {
                write.profile = Some(connection.profile.clone().with_endpoint(endpoint));
                write.secret_id = secret_id;
                write.previous_secret_id = Some(connection.secret_id);
                write.new_database = (*stored_database != database).then_some(database);
            }
        }
        Ok(write)
    }
}

/// A connection after an update.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct UpdatedConnection {
    pub connection: Connection,
    /// The login that the update replaced. Delete it from the secret store after the commit.
    pub previous_secret_id: Option<SecretId>,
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

#[derive(thiserror::Error, Debug, PartialEq)]
#[error(
    "The endpoint of connection '{connection_id}' changed while this request was running. Send the request again."
)]
pub struct ConnectionEndpointChanged {
    pub connection_id: ConnectionId,
    pub stack: Vec<String>,
}
impl ConnectionEndpointChanged {
    #[must_use]
    pub fn new(connection_id: ConnectionId) -> Self {
        Self {
            connection_id,
            stack: Vec::new(),
        }
    }
}
impl_error_stack_methods!(ConnectionEndpointChanged);
impl From<ConnectionEndpointChanged> for ErrorModel {
    fn from(err: ConnectionEndpointChanged) -> Self {
        ErrorModel::builder()
            .r#type(CONCURRENT_UPDATE_ERROR_TYPE)
            .code(StatusCode::CONFLICT.as_u16())
            .message(err.to_string())
            .stack(err.stack)
            .build()
    }
}

#[derive(thiserror::Error, Debug, PartialEq)]
#[error(
    "The new login reaches a different database than connection '{connection_id}' reached before. The database may have been created again, restored from a dump or upgraded with pg_upgrade. Or the address may lead to another server now, for example to another node of a cluster, or through a connection pooler or proxy that routes this username to another server. To use the database that the new login reaches, set the connection's endpoint again with this login. That needs the right to change the endpoint."
)]
pub struct LoginReachesAnotherDatabase {
    pub connection_id: ConnectionId,
    pub stack: Vec<String>,
}
impl LoginReachesAnotherDatabase {
    #[must_use]
    pub fn new(connection_id: ConnectionId) -> Self {
        Self {
            connection_id,
            stack: Vec::new(),
        }
    }
}
impl_error_stack_methods!(LoginReachesAnotherDatabase);
impl From<LoginReachesAnotherDatabase> for ErrorModel {
    fn from(err: LoginReachesAnotherDatabase) -> Self {
        ErrorModel::builder()
            .r#type("ConnectionLoginReachesAnotherDatabase")
            .code(StatusCode::CONFLICT.as_u16())
            .message(err.to_string())
            .stack(err.stack)
            .build()
    }
}

define_transparent_error! {
    pub enum UpdateConnectionError,
    stack_message: "Error updating connection in catalog",
    variants: [
        ConnectionIdNotFound,
        ConnectionAlreadyExists,
        ConnectionEndpointChanged,
        LoginReachesAnotherDatabase,
        CatalogBackendError,
    ]
}

#[cfg(test)]
mod tests {
    use std::num::NonZeroU64;

    use super::*;

    const SALES: PostgresDatabaseIdentity = PostgresDatabaseIdentity {
        system_identifier: 7,
        database_oid: 16384,
    };
    const SALES_CREATED_AGAIN: PostgresDatabaseIdentity = PostgresDatabaseIdentity {
        system_identifier: 7,
        database_oid: 16390,
    };

    fn endpoint(database: &str) -> ConnectionEndpoint {
        ConnectionEndpoint::Postgres(PostgresEndpoint {
            host: PostgresHost::try_from("localhost".to_string()).unwrap(),
            port: 5432,
            database: database.to_string(),
            tls_mode: PostgresTlsMode::Disable,
            root_certificate: None,
        })
    }

    fn connection() -> Connection {
        let ConnectionEndpoint::Postgres(sales) = endpoint("sales");
        Connection {
            connection_id: ConnectionId::new_random(),
            project_id: ProjectId::new_random(),
            name: "sales".to_string(),
            profile: ConnectionProfile::Postgres(PostgresConnectionProfile {
                endpoint: sales,
                settings: PostgresConnectionSettings {
                    missing_object_grace_seconds: NonZeroU64::new(60).unwrap(),
                },
            }),
            secret_id: SecretId::from(uuid::Uuid::now_v7()),
            version: 3,
            created_at: Utc::now(),
            updated_at: None,
        }
    }

    fn new_secret_id() -> SecretId {
        SecretId::from(uuid::Uuid::now_v7())
    }

    #[test]
    fn a_new_login_must_reach_the_stored_database_through_the_stored_endpoint() {
        let connection = connection();
        let secret_id = new_secret_id();
        let login = |endpoint, database| ConnectionUpdate::Login {
            secret_id,
            endpoint,
            database,
        };

        // The endpoint changed between the login check and the update.
        let err = login(endpoint("orders"), SALES)
            .apply(&connection, &SALES)
            .unwrap_err();
        assert!(matches!(
            err,
            UpdateConnectionError::ConnectionEndpointChanged(ConnectionEndpointChanged { connection_id, .. })
                if connection_id == connection.connection_id
        ));

        let err = login(endpoint("sales"), SALES)
            .apply(&connection, &SALES_CREATED_AGAIN)
            .unwrap_err();
        assert!(matches!(
            err,
            UpdateConnectionError::LoginReachesAnotherDatabase(LoginReachesAnotherDatabase { connection_id, .. })
                if connection_id == connection.connection_id
        ));

        let write = login(endpoint("sales"), SALES)
            .apply(&connection, &SALES)
            .unwrap();
        assert_eq!(
            write,
            ConnectionWrite {
                name: connection.name.clone(),
                profile: None,
                secret_id,
                previous_secret_id: Some(connection.secret_id),
                new_database: None,
            }
        );
    }

    #[test]
    fn a_new_endpoint_stores_its_database_if_it_is_another_one() {
        let connection = connection();
        let secret_id = new_secret_id();
        let new_endpoint = |database| ConnectionUpdate::Endpoint {
            endpoint: endpoint("sales"),
            secret_id,
            database,
        };
        let profile = Some(connection.profile.clone().with_endpoint(endpoint("sales")));

        let write = new_endpoint(SALES).apply(&connection, &SALES).unwrap();
        assert_eq!(
            write,
            ConnectionWrite {
                name: connection.name.clone(),
                profile: profile.clone(),
                secret_id,
                previous_secret_id: Some(connection.secret_id),
                new_database: None,
            }
        );

        let write = new_endpoint(SALES_CREATED_AGAIN)
            .apply(&connection, &SALES)
            .unwrap();
        assert_eq!(
            write,
            ConnectionWrite {
                name: connection.name.clone(),
                profile,
                secret_id,
                previous_secret_id: Some(connection.secret_id),
                new_database: Some(SALES_CREATED_AGAIN),
            }
        );
    }

    #[test]
    fn a_user_name_with_a_nul_character_is_refused() {
        let login = |username: &str| {
            serde_json::from_value::<ConnectionLogin>(serde_json::json!({
                "type": "password", "username": username, "password": "secret"
            }))
        };
        assert!(login("alice").is_ok());
        assert!(login("alice\0options\0-c x=y").is_err());
    }
}
