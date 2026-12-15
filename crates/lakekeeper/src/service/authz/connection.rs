use iceberg_ext::catalog::rest::ErrorModel;

use crate::{
    api::RequestMetadata,
    audit::audit_part,
    service::{
        CatalogBackendError, ConnectionId,
        authz::{
            ActionDescriptor, AuthorizationBackendUnavailable, AuthorizationCountMismatch,
            AuthorizationDecision, AuthorizationInternalError, Authorizer, AuthzBadRequest,
            BackendUnavailableOrCountMismatch, CannotInspectPermissions, EventAction,
            IsAllowedActionError, MustUse, UserOrRole,
            access_check::{AccessCheckFacts, ActingPrincipal, are_allowed_actions},
            hiding_rules::{ObjectAccessOutcome, ReadsGrants, conclude_require, require_asks},
        },
        connections::{Connection, ConnectionEndpoint, ConnectionIdNotFound},
        events::{
            AuthorizationFailureReason, AuthorizationFailureSource,
            delegate_authorization_failure_source,
        },
    },
};

/// An action on a connection to an external database.
#[audit_part(field = "action_name")]
#[derive(Debug, Hash, Clone, Eq, PartialEq)]
pub enum CatalogConnectionAction {
    /// See the connection: its name, type, endpoint and settings.
    GetMetadata,
    /// See the connection in the list of its project's connections.
    IncludeInList,
    /// Change the connection's name.
    Rename,
    /// Change how Lakekeeper syncs the connection.
    UpdateSettings,
    /// Replace the login Lakekeeper uses for the database.
    UpdateConnectionLogin,
    /// Change the connection's endpoint, and replace its login with one for the new endpoint.
    UpdateEndpoint {
        #[audit(expands_to = "connection_type, host, port, database, tls_mode, root_certificate")]
        endpoint: ConnectionEndpoint,
    },
}

impl EventAction for CatalogConnectionAction {
    // A wildcard arm would accept a future variant and emit no context for it.
    #[deny(clippy::wildcard_enum_match_arm)]
    fn action_descriptor(&self) -> ActionDescriptor {
        let mut b = ActionDescriptor::builder().action_name(self.as_wire());
        match self {
            Self::UpdateEndpoint { endpoint } => {
                b = b.contexts(endpoint.context());
            }
            // Contribute no audit context. Listed, not `_`, so a new variant cannot be missed.
            Self::GetMetadata
            | Self::IncludeInList
            | Self::Rename
            | Self::UpdateSettings
            | Self::UpdateConnectionLogin => {}
        }
        b.build()
    }
}

pub trait ConnectionAction
where
    Self: std::fmt::Display
        + std::fmt::Debug
        + Send
        + Sync
        + 'static
        + Clone
        + From<CatalogConnectionAction>
        + PartialEq
        + ReadsGrants,
{
}

impl ConnectionAction for CatalogConnectionAction {}

impl ReadsGrants for CatalogConnectionAction {
    // A connection has no grants to read.
    fn reads_grants(&self) -> bool {
        false
    }
}

// --------------------------- Errors ---------------------------

#[derive(Debug, PartialEq, Eq)]
pub struct AuthZCannotSeeConnection {
    connection_id: ConnectionId,
    /// Whether the connection was confirmed not to exist, for the audit log. The response does
    /// not tell.
    internal_resource_not_found: bool,
}
impl AuthZCannotSeeConnection {
    #[must_use]
    pub fn new_not_found(connection_id: ConnectionId) -> Self {
        Self {
            connection_id,
            internal_resource_not_found: true,
        }
    }
    #[must_use]
    pub fn new_forbidden(connection_id: ConnectionId) -> Self {
        Self {
            connection_id,
            internal_resource_not_found: false,
        }
    }
}
impl AuthorizationFailureSource for AuthZCannotSeeConnection {
    fn into_error_model(self) -> ErrorModel {
        ConnectionIdNotFound::new(self.connection_id)
            .append_detail("Connection not found or access denied")
            .into()
    }
    fn to_failure_reason(&self) -> AuthorizationFailureReason {
        if self.internal_resource_not_found {
            AuthorizationFailureReason::ResourceNotFound
        } else {
            AuthorizationFailureReason::CannotSeeResource
        }
    }
}

#[derive(Debug, PartialEq, Eq)]
pub struct AuthZConnectionActionForbidden {
    connection_id: ConnectionId,
    action: String,
}
impl AuthZConnectionActionForbidden {
    #[must_use]
    pub fn new(connection_id: ConnectionId, action: &impl ConnectionAction) -> Self {
        Self {
            connection_id,
            action: action.to_string(),
        }
    }
}
impl AuthorizationFailureSource for AuthZConnectionActionForbidden {
    fn into_error_model(self) -> ErrorModel {
        let AuthZConnectionActionForbidden {
            connection_id,
            action,
        } = self;
        ErrorModel::forbidden(
            format!("Connection action `{action}` forbidden on connection `{connection_id}`"),
            "ConnectionActionForbidden",
            None,
        )
    }
    fn to_failure_reason(&self) -> AuthorizationFailureReason {
        AuthorizationFailureReason::ActionForbidden
    }
}

#[derive(Debug, derive_more::From)]
pub enum RequireConnectionActionError {
    AuthZConnectionActionForbidden(AuthZConnectionActionForbidden),
    AuthorizationBackendUnavailable(AuthorizationBackendUnavailable),
    CannotInspectPermissions(CannotInspectPermissions),
    AuthorizationCountMismatch(AuthorizationCountMismatch),
    AuthorizationInternalError(AuthorizationInternalError),
    AuthorizerValidationFailed(AuthzBadRequest),
    // Hides whether the connection exists.
    AuthZCannotSeeConnection(AuthZCannotSeeConnection),
    CatalogBackendError(CatalogBackendError),
}
impl From<BackendUnavailableOrCountMismatch> for RequireConnectionActionError {
    fn from(err: BackendUnavailableOrCountMismatch) -> Self {
        match err {
            BackendUnavailableOrCountMismatch::AuthorizationBackendUnavailable(e) => e.into(),
            BackendUnavailableOrCountMismatch::AuthorizationCountMismatch(e) => e.into(),
        }
    }
}
impl From<IsAllowedActionError> for RequireConnectionActionError {
    fn from(err: IsAllowedActionError) -> Self {
        match err {
            IsAllowedActionError::AuthorizationBackendUnavailable(e) => e.into(),
            IsAllowedActionError::CannotInspectPermissions(e) => e.into(),
            IsAllowedActionError::BadRequest(e) => e.into(),
            IsAllowedActionError::CountMismatch(e) => e.into(),
            IsAllowedActionError::InternalError(e) => e.into(),
        }
    }
}
delegate_authorization_failure_source!(RequireConnectionActionError => {
    AuthZConnectionActionForbidden,
    AuthorizationBackendUnavailable,
    CannotInspectPermissions,
    AuthorizationCountMismatch,
    AuthorizationInternalError,
    AuthZCannotSeeConnection,
    CatalogBackendError,
    AuthorizerValidationFailed
});

#[async_trait::async_trait]
pub trait AuthZConnectionOps: Authorizer {
    async fn are_allowed_connection_actions_vec<
        A: Into<Self::ConnectionAction> + Send + Clone + Sync,
    >(
        &self,
        metadata: &RequestMetadata,
        for_user: Option<&UserOrRole>,
        connections_with_actions: &[(&Connection, A)],
    ) -> Result<MustUse<Vec<AuthorizationDecision>>, IsAllowedActionError> {
        let actions: Vec<((&Connection, Self::ConnectionAction), _)> = connections_with_actions
            .iter()
            .map(|(connection, action)| {
                (
                    (*connection, action.clone().into()),
                    AccessCheckFacts::CONTROL_PLANE,
                )
            })
            .collect();
        are_allowed_actions(
            metadata,
            None,
            ActingPrincipal::for_user(for_user),
            "connection",
            actions,
            |undecided, principal| {
                Box::pin(async move {
                    self.are_allowed_connection_actions_impl(
                        metadata,
                        principal.user.as_ref(),
                        &undecided,
                    )
                    .await
                })
            },
        )
        .await
        .map(MustUse::from)
    }

    /// Requires `action` on the loaded connection, and in the same call whether the caller can
    /// see it. A caller who may not see the connection gets the same answer as for a missing one.
    async fn require_connection_action(
        &self,
        metadata: &RequestMetadata,
        connection_id: ConnectionId,
        connection: Result<Option<Connection>, CatalogBackendError>,
        action: impl Into<Self::ConnectionAction> + Send,
    ) -> Result<Connection, RequireConnectionActionError> {
        let connection =
            connection?.ok_or_else(|| AuthZCannotSeeConnection::new_not_found(connection_id))?;
        let action: Self::ConnectionAction = action.into();
        let can_see: Self::ConnectionAction = CatalogConnectionAction::GetMetadata.into();
        let can_see_is_required = action == can_see;
        let asked = require_asks(&can_see, &[action]);
        let checks: Vec<_> = asked
            .iter()
            .map(|action| (&connection, action.clone()))
            .collect();
        let allowed = self
            .are_allowed_connection_actions_vec(metadata, None, &checks)
            .await?
            .into_allowed();
        match conclude_require(asked.into_iter().zip(allowed), can_see_is_required) {
            ObjectAccessOutcome::Allowed => Ok(connection),
            ObjectAccessOutcome::Forbidden(action) => {
                Err(AuthZConnectionActionForbidden::new(connection_id, &action).into())
            }
            ObjectAccessOutcome::Hidden => {
                Err(AuthZCannotSeeConnection::new_forbidden(connection_id).into())
            }
        }
    }
}

impl<T> AuthZConnectionOps for T where T: Authorizer {}

#[cfg(test)]
mod tests {
    use AuthorizationFailureReason::{ActionForbidden, CannotSeeResource, ResourceNotFound};

    use super::*;
    use crate::{
        ProjectId,
        service::{
            UserId, authz::tests::HidingAuthorizer, requested_objects::test_objects::answer,
        },
    };

    fn caller() -> RequestMetadata {
        RequestMetadata::test_user(UserId::new_unchecked("test", "caller"))
    }

    fn connection(connection_id: ConnectionId) -> Connection {
        Connection {
            connection_id,
            project_id: ProjectId::new_random(),
            name: "orders".to_string(),
            profile: serde_json::from_value(serde_json::json!({
                "connection-type": "postgres",
                "host": "db.example.com",
                "port": 5432,
                "database": "orders",
            }))
            .unwrap(),
            secret_id: crate::SecretId::from(uuid::Uuid::now_v7()),
            version: 0,
            created_at: chrono::Utc::now(),
            updated_at: None,
        }
    }

    #[tokio::test]
    async fn test_require_on_a_connection_answers_for_each_outcome() {
        let connection_id = ConnectionId::new_random();

        // (case, blocked actions, the answer; `None` if allowed)
        let cases = [
            ("allowed", vec![], None),
            (
                "hidden",
                vec!["connection:Rename", "connection:GetMetadata"],
                Some((404, "ConnectionNotFound", CannotSeeResource)),
            ),
            (
                "allowed but not visible",
                vec!["connection:GetMetadata"],
                Some((404, "ConnectionNotFound", CannotSeeResource)),
            ),
            (
                "forbidden",
                vec!["connection:Rename"],
                Some((403, "ConnectionActionForbidden", ActionForbidden)),
            ),
        ];
        for (case, blocked, expected) in cases {
            let authz = HidingAuthorizer::new();
            for action in blocked {
                authz.block_action(action);
            }
            let result = authz
                .require_connection_action(
                    &caller(),
                    connection_id,
                    Ok(Some(connection(connection_id))),
                    CatalogConnectionAction::Rename,
                )
                .await;
            let expected = expected.map(|(code, typ, reason)| (code, typ.to_string(), reason));
            assert_eq!(result.err().map(answer), expected, "case: {case}");
        }

        let error = HidingAuthorizer::new()
            .require_connection_action(
                &caller(),
                connection_id,
                Ok(None),
                CatalogConnectionAction::Rename,
            )
            .await
            .unwrap_err();
        assert_eq!(
            answer(error),
            (404, "ConnectionNotFound".to_string(), ResourceNotFound)
        );
    }
}
