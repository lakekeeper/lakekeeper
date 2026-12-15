//! Connections to external databases.
//!
//! **Preview.** This API may change in a backward-incompatible way in a future release.

use std::sync::Arc;

use chrono::{DateTime, Utc};
use iceberg_ext::catalog::rest::{ErrorModel, IcebergErrorResponse};
use serde::{Deserialize, Serialize};

use crate::{
    CONFIG, ProjectId, SecretId,
    api::{
        ApiContext,
        management::v1::{ApiServer, validate_name},
    },
    request_metadata::RequestMetadata,
    service::{
        COMMIT_STATE_UNKNOWN_ERROR_TYPE, CatalogStore, ConnectionId, Result, SecretStore, State,
        Transaction,
        authz::{
            AuthZConnectionOps, AuthZError, AuthZProjectOps, Authorizer, CatalogConnectionAction,
            CatalogProjectAction, RequireConnectionActionError,
        },
        connections::{
            self, ConnectionEndpoint, ConnectionLogin, ConnectionProfile, ConnectionSettings,
            ConnectionUpdate, PostgresDatabaseIdentity, PostgresLoginCheckFailed,
            UpdatedConnection, identify_postgres_database,
        },
        events::{APIEventContext, context::Unresolved},
        storage::validation::ProbeDeadlines,
    },
};

#[derive(Debug, Deserialize)]
#[cfg_attr(feature = "open-api", derive(utoipa::ToSchema))]
#[serde(rename_all = "kebab-case")]
pub struct CreateConnectionRequest {
    /// Name of the connection, up to 128 bytes long. It must be unique in the project. Names that
    /// differ only in upper and lower case count as the same name.
    pub name: String,
    pub profile: ConnectionProfile,
    /// Username and password that Lakekeeper uses to connect to the database. Lakekeeper tests
    /// them by connecting to the database before it creates the connection. The API never returns
    /// them.
    pub login: ConnectionLogin,
}

#[derive(Debug, Clone, Serialize)]
#[cfg_attr(feature = "open-api", derive(utoipa::ToSchema))]
#[serde(rename_all = "kebab-case")]
pub struct Connection {
    #[cfg_attr(feature = "open-api", schema(value_type = uuid::Uuid))]
    pub connection_id: ConnectionId,
    #[cfg_attr(feature = "open-api", schema(value_type = String))]
    pub project_id: ProjectId,
    pub name: String,
    pub profile: ConnectionProfile,
    pub created_at: DateTime<Utc>,
    /// When the connection last changed, through a request or through a sync that found changed
    /// objects in the database. Absent if it never changed.
    pub updated_at: Option<DateTime<Utc>>,
}

impl From<connections::Connection> for Connection {
    fn from(connection: connections::Connection) -> Self {
        let connections::Connection {
            connection_id,
            project_id,
            name,
            profile,
            secret_id: _,
            version: _,
            created_at,
            updated_at,
        } = connection;
        Self {
            connection_id,
            project_id,
            name,
            profile,
            created_at,
            updated_at,
        }
    }
}

#[derive(Debug, Serialize)]
#[cfg_attr(feature = "open-api", derive(utoipa::ToSchema))]
#[serde(rename_all = "kebab-case")]
pub struct ListConnectionsResponse {
    pub connections: Vec<Connection>,
}

#[derive(Debug, Deserialize)]
#[cfg_attr(feature = "open-api", derive(utoipa::ToSchema))]
#[serde(rename_all = "kebab-case")]
pub struct RenameConnectionRequest {
    /// New name of the connection, up to 128 bytes long. It must be unique in the project. Names
    /// that differ only in upper and lower case count as the same name.
    pub new_name: String,
}

#[derive(Debug, Deserialize)]
#[cfg_attr(feature = "open-api", derive(utoipa::ToSchema))]
#[serde(rename_all = "kebab-case")]
pub struct UpdateConnectionSettingsRequest {
    pub settings: ConnectionSettings,
}

#[derive(Debug, Deserialize)]
#[cfg_attr(feature = "open-api", derive(utoipa::ToSchema))]
#[serde(rename_all = "kebab-case")]
pub struct UpdateConnectionLoginRequest {
    /// New username and password. Lakekeeper tests them by connecting to the database before it
    /// saves them.
    pub login: ConnectionLogin,
}

#[derive(Debug, Deserialize)]
#[cfg_attr(feature = "open-api", derive(utoipa::ToSchema))]
#[serde(rename_all = "kebab-case")]
pub struct UpdateConnectionEndpointRequest {
    pub endpoint: ConnectionEndpoint,
    /// Username and password for the new endpoint. Lakekeeper never sends the saved password to a
    /// new endpoint, so the request must contain them.
    pub login: ConnectionLogin,
}

impl<C: CatalogStore, A: Authorizer + Clone, S: SecretStore> ConnectionService<C, A, S>
    for ApiServer<C, A, S>
{
}

#[async_trait::async_trait]
pub trait ConnectionService<C: CatalogStore, A: Authorizer, S: SecretStore> {
    async fn create_connection(
        request: CreateConnectionRequest,
        context: ApiContext<State<A, C, S>>,
        request_metadata: RequestMetadata,
    ) -> Result<Connection> {
        // -------------------- VALIDATIONS --------------------
        validate_name("Connection", &request.name)?;
        let project_id = request_metadata.require_project_id(None)?;

        // -------------------- AUTHZ --------------------
        let event_ctx = APIEventContext::for_project_arc(
            request_metadata.into(),
            context.v1_state.events.clone(),
            project_id.clone(),
            Arc::new(CatalogProjectAction::CreateConnection {
                name: Some(request.name.clone()),
                endpoint: Some(request.profile.endpoint()),
            }),
        );
        let authorizer = context.v1_state.authz;
        let authz_result = authorizer
            .require_project_action(
                event_ctx.request_metadata(),
                &project_id,
                event_ctx.action().clone(),
            )
            .await;
        let (event_ctx, ()) = event_ctx.record_authorization_result(authz_result)?;

        // -------------------- Business Logic --------------------
        let CreateConnectionRequest {
            name,
            profile,
            login,
        } = request;
        let database = check_login(
            &profile.endpoint(),
            login.clone(),
            event_ctx.request_metadata(),
        )
        .await?;
        let secrets = context.v1_state.secrets;
        let secret_id = secrets.create_secret_impl(login).await?;
        let mut connection_id = None;
        let inserted = insert_connection::<A, C>(
            context.v1_state.catalog,
            &authorizer,
            event_ctx.request_metadata(),
            connections::CreateConnectionRequest::builder()
                .project_id((*project_id).clone())
                .name(name)
                .profile(profile)
                .secret_id(secret_id)
                .database(database)
                .build(),
            &mut connection_id,
        )
        .await;
        match inserted {
            Ok(connection) => Ok(connection.into()),
            Err(error) => {
                clean_up_failed_connection_creation(
                    &authorizer,
                    &secrets,
                    event_ctx.request_metadata(),
                    connection_id,
                    secret_id,
                    &error,
                )
                .await;
                Err(error)
            }
        }
    }

    async fn list_connections(
        context: ApiContext<State<A, C, S>>,
        request_metadata: RequestMetadata,
    ) -> Result<ListConnectionsResponse> {
        // -------------------- VALIDATIONS --------------------
        let project_id = request_metadata.require_project_id(None)?;

        // -------------------- AUTHZ --------------------
        let event_ctx = APIEventContext::for_project_arc(
            request_metadata.into(),
            context.v1_state.events.clone(),
            project_id.clone(),
            Arc::new(CatalogProjectAction::ListConnections),
        );
        let authz_result = list_visible_connections::<A, C>(
            &context.v1_state.authz,
            context.v1_state.catalog,
            &event_ctx,
        )
        .await;
        let (_event_ctx, connections) = event_ctx.record_authorization_result(authz_result)?;
        Ok(ListConnectionsResponse {
            connections: connections.into_iter().map(Into::into).collect(),
        })
    }

    async fn get_connection(
        connection_id: ConnectionId,
        context: ApiContext<State<A, C, S>>,
        request_metadata: RequestMetadata,
    ) -> Result<Connection> {
        let event_ctx = APIEventContext::for_connection(
            request_metadata.into(),
            context.v1_state.events.clone(),
            connection_id,
            CatalogConnectionAction::GetMetadata,
        );
        let authz_result = authorize_connection_action::<A, C>(
            &context.v1_state.authz,
            context.v1_state.catalog,
            &event_ctx,
        )
        .await;
        let (_event_ctx, connection) = event_ctx.record_authorization_result(authz_result)?;
        Ok(connection.into())
    }

    async fn rename_connection(
        connection_id: ConnectionId,
        request: RenameConnectionRequest,
        context: ApiContext<State<A, C, S>>,
        request_metadata: RequestMetadata,
    ) -> Result<Connection> {
        validate_name("Connection", &request.new_name)?;
        let event_ctx = APIEventContext::for_connection(
            request_metadata.into(),
            context.v1_state.events.clone(),
            connection_id,
            CatalogConnectionAction::Rename,
        );
        let authz_result = authorize_connection_action::<A, C>(
            &context.v1_state.authz,
            context.v1_state.catalog.clone(),
            &event_ctx,
        )
        .await;
        let (_event_ctx, _connection) = event_ctx.record_authorization_result(authz_result)?;
        let updated = update_connection::<C>(
            context.v1_state.catalog,
            connection_id,
            ConnectionUpdate::Rename(request.new_name),
        )
        .await?;
        Ok(updated.connection.into())
    }

    async fn update_connection_settings(
        connection_id: ConnectionId,
        request: UpdateConnectionSettingsRequest,
        context: ApiContext<State<A, C, S>>,
        request_metadata: RequestMetadata,
    ) -> Result<Connection> {
        let event_ctx = APIEventContext::for_connection(
            request_metadata.into(),
            context.v1_state.events.clone(),
            connection_id,
            CatalogConnectionAction::UpdateSettings,
        );
        let authz_result = authorize_connection_action::<A, C>(
            &context.v1_state.authz,
            context.v1_state.catalog.clone(),
            &event_ctx,
        )
        .await;
        let (_event_ctx, _connection) = event_ctx.record_authorization_result(authz_result)?;
        let updated = update_connection::<C>(
            context.v1_state.catalog,
            connection_id,
            ConnectionUpdate::Settings(request.settings),
        )
        .await?;
        Ok(updated.connection.into())
    }

    async fn update_connection_login(
        connection_id: ConnectionId,
        request: UpdateConnectionLoginRequest,
        context: ApiContext<State<A, C, S>>,
        request_metadata: RequestMetadata,
    ) -> Result<Connection> {
        let event_ctx = APIEventContext::for_connection(
            request_metadata.into(),
            context.v1_state.events.clone(),
            connection_id,
            CatalogConnectionAction::UpdateConnectionLogin,
        );
        let authz_result = authorize_connection_action::<A, C>(
            &context.v1_state.authz,
            context.v1_state.catalog.clone(),
            &event_ctx,
        )
        .await;
        let (event_ctx, connection) = event_ctx.record_authorization_result(authz_result)?;
        let endpoint = connection.profile.endpoint();
        let database = check_login(
            &endpoint,
            request.login.clone(),
            event_ctx.request_metadata(),
        )
        .await?;
        replace_login::<C, S>(
            context.v1_state.catalog,
            &context.v1_state.secrets,
            &connection,
            request.login,
            |secret_id| ConnectionUpdate::Login {
                secret_id,
                endpoint,
                database,
            },
        )
        .await
    }

    async fn update_connection_endpoint(
        connection_id: ConnectionId,
        request: UpdateConnectionEndpointRequest,
        context: ApiContext<State<A, C, S>>,
        request_metadata: RequestMetadata,
    ) -> Result<Connection> {
        let UpdateConnectionEndpointRequest { endpoint, login } = request;
        let event_ctx = APIEventContext::for_connection(
            request_metadata.into(),
            context.v1_state.events.clone(),
            connection_id,
            CatalogConnectionAction::UpdateEndpoint {
                endpoint: endpoint.clone(),
            },
        );
        let authz_result = authorize_connection_action::<A, C>(
            &context.v1_state.authz,
            context.v1_state.catalog.clone(),
            &event_ctx,
        )
        .await;
        let (event_ctx, connection) = event_ctx.record_authorization_result(authz_result)?;
        let database = check_login(&endpoint, login.clone(), event_ctx.request_metadata()).await?;
        replace_login::<C, S>(
            context.v1_state.catalog,
            &context.v1_state.secrets,
            &connection,
            login,
            |secret_id| ConnectionUpdate::Endpoint {
                endpoint,
                secret_id,
                database,
            },
        )
        .await
    }
}

/// Tests `login` by connecting to the database at `endpoint`, and returns the identity of the
/// database it reached. The test ends at two thirds of `LAKEKEEPER__MAX_REQUEST_TIME`, counted from
/// the arrival of the request, so that its own error reaches the caller before the request times
/// out.
async fn check_login(
    endpoint: &ConnectionEndpoint,
    login: ConnectionLogin,
    request_metadata: &RequestMetadata,
) -> Result<PostgresDatabaseIdentity> {
    let ConnectionEndpoint::Postgres(endpoint) = endpoint;
    let deadline =
        ProbeDeadlines::from_request_limit(request_metadata.received_at(), CONFIG.max_request_time)
            .probes;
    let identity = tokio::time::timeout_at(deadline, identify_postgres_database(endpoint, login))
        .await
        .unwrap_or(Err(PostgresLoginCheckFailed::TimedOut))
        .map_err(ErrorModel::from)?;
    Ok(identity)
}

async fn authorize_connection_action<A: Authorizer, C: CatalogStore>(
    authorizer: &A,
    catalog_state: C::State,
    event_ctx: &APIEventContext<ConnectionId, Unresolved, CatalogConnectionAction>,
) -> std::result::Result<connections::Connection, AuthZError> {
    let connection_id = *event_ctx.user_provided_entity();
    let connection = C::get_connection_impl(connection_id, catalog_state).await;
    Ok(authorizer
        .require_connection_action(
            event_ctx.request_metadata(),
            connection_id,
            connection,
            event_ctx.action().clone(),
        )
        .await?)
}

async fn list_visible_connections<A: Authorizer, C: CatalogStore>(
    authorizer: &A,
    catalog_state: C::State,
    event_ctx: &APIEventContext<ProjectId, Unresolved, CatalogProjectAction>,
) -> std::result::Result<Vec<connections::Connection>, AuthZError> {
    let project_id = event_ctx.user_provided_entity_arc_ref();
    let request_metadata = event_ctx.request_metadata();
    authorizer
        .require_project_action(request_metadata, project_id, event_ctx.action().clone())
        .await?;
    let connections = C::list_connections_impl(project_id, catalog_state)
        .await
        .map_err(RequireConnectionActionError::from)?;
    let checks: Vec<_> = connections
        .iter()
        .map(|c| (c, CatalogConnectionAction::IncludeInList))
        .collect();
    let visible = authorizer
        .are_allowed_connection_actions_vec(request_metadata, None, &checks)
        .await?
        .into_allowed();
    Ok(connections
        .into_iter()
        .zip(visible)
        .filter_map(|(connection, visible)| visible.then_some(connection))
        .collect())
}

async fn update_connection<C: CatalogStore>(
    catalog_state: C::State,
    connection_id: ConnectionId,
    update: ConnectionUpdate,
) -> Result<UpdatedConnection> {
    let mut transaction = C::Transaction::begin_write(catalog_state).await?;
    let updated =
        C::update_connection_impl(connection_id, update, transaction.transaction()).await?;
    transaction.commit().await?;
    Ok(updated)
}

/// Stores `login` in the secret store and saves the update that `update` builds from the new
/// login's id. After the commit, deletes the login that the update replaced. If the update failed,
/// deletes the new login, unless the commit may have been applied. `connection` is the connection
/// as read before the update.
async fn replace_login<C: CatalogStore, S: SecretStore>(
    catalog_state: C::State,
    secrets: &S,
    connection: &connections::Connection,
    login: ConnectionLogin,
    update: impl FnOnce(SecretId) -> ConnectionUpdate,
) -> Result<Connection> {
    let connection_id = connection.connection_id;
    let secret_id = secrets.create_secret_impl(login).await?;
    match update_connection::<C>(catalog_state, connection_id, update(secret_id)).await {
        Ok(updated) => {
            if let Some(previous) = updated.previous_secret_id {
                delete_secret_best_effort(secrets, previous, Some(connection_id)).await;
            }
            Ok(updated.connection.into())
        }
        Err(error) => {
            if error.error.r#type == COMMIT_STATE_UNKNOWN_ERROR_TYPE {
                tracing::error!(
                    %connection_id,
                    new_secret_id = %secret_id,
                    old_secret_id = %connection.secret_id,
                    "Saving a new login of a connection may have been committed or not, so both logins stay in the secret store. The one that the connection does not use is orphaned."
                );
            } else {
                delete_secret_best_effort(secrets, secret_id, Some(connection_id)).await;
            }
            Err(error)
        }
    }
}

/// Deletes a login from the secret store and logs a failure. `connection_id` is `None` if the
/// connection got no id.
async fn delete_secret_best_effort<S: SecretStore>(
    secrets: &S,
    secret_id: SecretId,
    connection_id: Option<ConnectionId>,
) {
    secrets
        .delete_secret(&secret_id)
        .await
        .inspect_err(|e| {
            tracing::error!(
                ?e,
                %secret_id,
                ?connection_id,
                "Failed to delete a login of a connection; it is orphaned in the secret store: {}",
                e.error
            );
        })
        .ok();
}

/// Inserts the connection and lets the authorizer set up its relations, in one transaction. Sets
/// `connection_id` once the authorizer has written them.
async fn insert_connection<A: Authorizer, C: CatalogStore>(
    catalog_state: C::State,
    authorizer: &A,
    request_metadata: &RequestMetadata,
    request: connections::CreateConnectionRequest,
    connection_id: &mut Option<ConnectionId>,
) -> Result<connections::Connection> {
    let mut transaction = C::Transaction::begin_write(catalog_state).await?;
    let staged: Result<connections::Connection> = async {
        let connection = C::create_connection_impl(request, transaction.transaction()).await?;
        authorizer
            .create_connection(
                request_metadata,
                connection.connection_id,
                Arc::new(connection.project_id.clone()),
            )
            .await?;
        *connection_id = Some(connection.connection_id);
        Ok(connection)
    }
    .await;
    match staged {
        Ok(connection) => transaction.commit().await.map(|()| connection),
        Err(error) => {
            transaction
                .rollback()
                .await
                .inspect_err(|e| {
                    tracing::error!(?e, "Failed to roll back a failed connection creation");
                })
                .ok();
            Err(error)
        }
    }
}

/// Removes what a failed connection creation wrote outside its transaction, unless the commit may
/// have been applied.
async fn clean_up_failed_connection_creation<A: Authorizer, S: SecretStore>(
    authorizer: &A,
    secrets: &S,
    request_metadata: &RequestMetadata,
    connection_id: Option<ConnectionId>,
    secret_id: SecretId,
    error: &IcebergErrorResponse,
) {
    if error.error.r#type == COMMIT_STATE_UNKNOWN_ERROR_TYPE {
        tracing::error!(
            ?connection_id,
            %secret_id,
            "Creation of a connection may have been committed, skipping cleanup"
        );
        return;
    }
    if let Some(connection_id) = connection_id {
        authorizer
            .delete_connection(request_metadata, connection_id)
            .await
            .inspect_err(|e| {
                tracing::error!(
                    ?e,
                    %connection_id,
                    "Failed to remove the authorization relations of a connection that was not created: {}",
                    e.error
                );
            })
            .ok();
    }
    delete_secret_best_effort(secrets, secret_id, connection_id).await;
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::service::connections::{PostgresEndpoint, PostgresHost, PostgresTlsMode};

    #[tokio::test(start_paused = true)]
    async fn a_login_check_fails_in_time_if_the_database_never_answers() {
        // Accepts the connection and never answers.
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let port = listener.local_addr().unwrap().port();
        tokio::spawn(async move {
            let (_socket, _) = listener.accept().await.unwrap();
            std::future::pending::<()>().await;
        });
        let endpoint = ConnectionEndpoint::Postgres(PostgresEndpoint {
            host: PostgresHost::try_from("127.0.0.1".to_string()).unwrap(),
            port,
            database: "sales".to_string(),
            tls_mode: PostgresTlsMode::Disable,
            root_certificate: None,
        });
        let login = ConnectionLogin::Password {
            username: "lakekeeper".to_string(),
            password: "secret".to_string(),
        };

        let error = check_login(&endpoint, login, &RequestMetadata::new_unauthenticated())
            .await
            .unwrap_err()
            .error;
        assert_eq!(error.code, 400);
        assert_eq!(error.r#type, "PostgresLoginCheckFailed");
        assert_eq!(
            error.message,
            PostgresLoginCheckFailed::TimedOut.to_string()
        );
    }
}
