//! Connections: a project's links to external databases.
//!
//! Lakekeeper discovers the schemas, relations and columns of a connected database and keeps an id
//! for each. The crate `lakekeeper-connections-postgres` reads a governed Postgres database.

mod postgres;

use http::StatusCode;
use iceberg_ext::catalog::rest::ErrorModel;
pub use postgres::*;
use serde::{Deserialize, Serialize};

use crate::{
    ProjectId, SecretId,
    service::{
        CatalogBackendError, ProjectIdNotFoundError, define_transparent_error,
        identifier::entity_id::{define_id_type, define_id_type_impl},
        impl_error_stack_methods, impl_from_with_detail,
        secrets::SecretInStorage,
    },
};

define_id_type!(ConnectionId, true);
define_id_type!(ConnectionDatabaseSchemaId, true);
define_id_type!(ConnectionRelationId, true);
define_id_type!(ConnectionColumnId, true);

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Connection {
    pub connection_id: ConnectionId,
    pub project_id: ProjectId,
    pub name: String,
    pub profile: ConnectionProfile,
    pub secret_id: Option<SecretId>,
}

/// The engine of a connection and its settings.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(tag = "engine", rename_all = "kebab-case")]
pub enum ConnectionProfile {
    Postgres(PostgresConnectionProfile),
}

/// Login for a connection's database, kept in the secret store.
#[derive(veil::Redact, Clone, PartialEq, Eq, Serialize, Deserialize)]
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
    #[builder(default)]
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
