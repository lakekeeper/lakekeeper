use std::sync::Arc;

use iceberg_ext::catalog::rest::ErrorModel;

use crate::{
    api::ArcRequestMetadata,
    service::{
        authz::{
            ActionDescriptor, DeterminingFactor, PolicyEvaluationError, RefusingDecisions,
            UserOrRoleId,
        },
        events::context::{EntityDescriptor, EntityType, EventEntities},
    },
};

/// One authorization decision recorded on an audit event.
///
/// Every emitted authorization event carries an `authorizations` array with at
/// least one entry. Single-check events produce a length-1 array synthesised
/// from the event's top-level fields; batch-style events (e.g.
/// `introspect_permissions`) populate one entry per inner check via
/// [`crate::service::events::context::APIEventContext::set_authorizations`].
///
/// Each entry is self-contained on purpose — log consumers should not have
/// to zip parallel arrays or fall back to top-level fields to learn what was
/// checked or what the answer was.
#[derive(Clone, Debug)]
pub struct Authorization {
    /// Optional client-supplied identifier (used by batch-check requests so
    /// callers can correlate inputs with results).
    pub id: Option<String>,
    /// Whose permission was evaluated. `None` means the request actor itself.
    pub for_principal: Option<UserOrRoleId>,
    pub action: ActionDescriptor,
    pub entity: EntityDescriptor,
    /// `Some(true)` if allowed, `Some(false)` if denied. `None` only when an
    /// upstream error prevented this entry from producing a decision (e.g. a
    /// batch failed before the inner tuples were evaluated).
    pub allowed: Option<bool>,
    /// Policies or rules that determined this decision: those of the decisions handed to the
    /// record call for this entry and, on an entry a handler gives with `set_authorizations`,
    /// the handler's own. Each factor is listed once. Empty when the authorizer produces no
    /// per-decision diagnostics (`AllowAll`, OpenFGA), for a default-deny where no policy
    /// matched, or when no decision for this entry reached the record.
    pub determined_by: Vec<DeterminingFactor>,
    /// Policies the authorizer skipped, because evaluating them failed, in the decisions handed
    /// to the record call for this entry and, on an entry a handler gives with
    /// `set_authorizations`, the handler's own: on a refusal only the decisions that refused.
    /// Each error is listed once. Empty when the authorizer reports none, or when no decision
    /// for this entry reached the record.
    pub evaluation_errors: Vec<PolicyEvaluationError>,
}

/// Trait for extracting failure reason from authorization errors
pub trait AuthorizationFailureSource: Send + Sized {
    fn to_failure_reason(&self) -> AuthorizationFailureReason;

    /// The type of the entity this failure is about, when the answer names another one, such as
    /// the warehouse of a requested namespace that is missing. `None` when the failure is about
    /// the entity the answer names.
    fn failure_entity_type(&self) -> Option<EntityType> {
        None
    }

    /// The decisions that refused, which the record's entries carry. `None` for a failure
    /// that no decision of the authorizer refused, such as a missing object or an authorizer
    /// that could not answer.
    fn refusing_decisions(&self) -> Option<&RefusingDecisions>;

    fn into_error_model(self) -> ErrorModel;
}

#[derive(Clone, Debug)]
pub struct AuthorizationError {
    pub r#type: String,
    pub code: u16,
    pub message: String,
    pub stack: Vec<String>,
    pub error_id: String,
}

impl AuthorizationError {
    #[must_use]
    pub fn clone_from_error_model(error_model: &ErrorModel) -> Self {
        Self {
            r#type: error_model.r#type.clone(),
            message: error_model.message.clone(),
            stack: error_model.stack.clone(),
            code: error_model.code,
            error_id: error_model.error_id.to_string(),
        }
    }
}

// ===== Authorization Events =====

/// Event emitted when an authorization check fails during request processing.
///
/// This event enables audit trails for security monitoring and compliance,
/// capturing who attempted what action and why it was denied.
#[derive(Clone, Debug)]
pub struct AuthorizationFailedEvent {
    /// Request metadata including the actor who attempted the action
    pub request_metadata: ArcRequestMetadata,
    /// When the event happened: when it was built, not when a listener got to it.
    pub occurred_at: chrono::DateTime<chrono::Utc>,

    /// The user-provided entities that were being accessed
    pub entities: Arc<EventEntities>,

    /// The action that was attempted, serialized from `EventAction`
    pub actions: Arc<Vec<ActionDescriptor>>,

    /// Why the authorization failed
    pub failure_reason: AuthorizationFailureReason,

    /// The type of the entity the failure is about, when the answer names another one. See
    /// [`AuthorizationFailureSource::failure_entity_type`].
    pub failure_entity_type: Option<EntityType>,

    /// Authorization Error
    pub error: Arc<AuthorizationError>,

    /// Any additional context that may be useful for debugging or auditing
    pub extra_context: Arc<
        std::collections::BTreeMap<&'static str, crate::service::events::context::ContextEntry>,
    >,

    /// Per-decision breakdown of the authorizations rolled up into this event.
    /// One synthesised entry per (entity, action) pair, or one entry per inner
    /// check for batch-style events. Empty for a request that named nothing to
    /// check, such as an empty batch.
    pub authorizations: Arc<Vec<Authorization>>,
}

/// Event emitted when an authorization check succeeds during request processing.
///
/// This event can be used for audit trails, security monitoring, and compliance,
/// capturing who performed what action successfully.
#[derive(Clone, Debug)]
pub struct AuthorizationSucceededEvent {
    /// Request metadata including the actor who attempted the action
    pub request_metadata: ArcRequestMetadata,
    /// When the event happened: when it was built, not when a listener got to it.
    pub occurred_at: chrono::DateTime<chrono::Utc>,

    /// The user-provided entities that were being accessed
    pub entities: Arc<EventEntities>,

    /// The action that was attempted, serialized from `EventAction`
    pub actions: Arc<Vec<ActionDescriptor>>,

    /// Any additional context that may be useful for debugging or auditing
    pub extra_context: Arc<
        std::collections::BTreeMap<&'static str, crate::service::events::context::ContextEntry>,
    >,

    /// Per-decision breakdown of the authorizations rolled up into this event.
    /// One synthesised entry per (entity, action) pair, or one entry per inner
    /// check for batch-style events. Empty for a request that named nothing to
    /// check, such as an empty batch.
    pub authorizations: Arc<Vec<Authorization>>,
}

// ===== Resource-Specific Authorization Failed Events =====

/// Reason why an authorization check failed
///
/// Note: HTTP responses may be deliberately ambiguous (e.g., 404 for both `ResourceNotFound`
/// and `CannotSeeResource`), but audit logs are concrete for debugging and compliance.
#[crate::audit::audit_part(field = "failure_reason")]
#[derive(Clone, Debug, PartialEq, Eq, strum_macros::VariantArray, strum_macros::VariantNames)]
pub enum AuthorizationFailureReason {
    /// Action is not allowed for the user
    ActionForbidden,

    /// Resource does not exist
    ResourceNotFound,

    /// Resource exists but user lacks permission to see it
    CannotSeeResource,

    /// Authorization backend service is unavailable
    InternalAuthorizationError,

    /// An internal Catalog error occurred before authorization check could be completed
    InternalCatalogError,

    /// Invalid data provided by the client that caused authorization to fail (e.g. malformed resource identifier)
    InvalidRequestData,
}

impl AuthorizationFailureReason {
    /// Whether the request was evaluated and refused, as opposed to never reaching a verdict:
    /// a backend failure or bad input is not a refusal.
    #[must_use]
    pub const fn is_definitive(&self) -> bool {
        match self {
            Self::ActionForbidden | Self::ResourceNotFound | Self::CannotSeeResource => true,
            Self::InternalAuthorizationError
            | Self::InternalCatalogError
            | Self::InvalidRequestData => false,
        }
    }
}

/// Delegates `AuthorizationFailureSource` to inner types of an enum.
/// All variants must be newtype variants wrapping a type that implements `AuthorizationFailureSource`.
macro_rules! delegate_authorization_failure_source {
    ($enum_type:ty => { $($variant:ident),* $(,)? }) => {
        impl $crate::service::events::AuthorizationFailureSource for $enum_type {
            fn into_error_model(self) -> iceberg_ext::catalog::rest::ErrorModel {
                match self {
                    $(Self::$variant(e) => e.into_error_model(),)*
                }
            }
            fn to_failure_reason(&self) -> $crate::service::events::AuthorizationFailureReason {
                match self {
                    $(Self::$variant(e) => e.to_failure_reason(),)*
                }
            }
            fn failure_entity_type(
                &self,
            ) -> Option<$crate::service::events::context::EntityType> {
                match self {
                    $(Self::$variant(e) => e.failure_entity_type(),)*
                }
            }
            fn refusing_decisions(
                &self,
            ) -> Option<&$crate::service::authz::RefusingDecisions> {
                match self {
                    $(Self::$variant(e) => e.refusing_decisions(),)*
                }
            }
        }
    };
}
/// Implements `AuthorizationFailureSource` for types that implement `Into<ErrorModel>`
/// with a fixed `AuthorizationFailureReason`.
macro_rules! impl_authorization_failure_source {
    ($error_type:ty => $reason:ident) => {
        impl $crate::service::events::AuthorizationFailureSource for $error_type {
            fn to_failure_reason(&self) -> $crate::service::events::AuthorizationFailureReason {
                $crate::service::events::AuthorizationFailureReason::$reason
            }
            fn refusing_decisions(&self) -> Option<&$crate::service::authz::RefusingDecisions> {
                None
            }
            fn into_error_model(self) -> iceberg_ext::catalog::rest::ErrorModel {
                iceberg_ext::catalog::rest::ErrorModel::from(self)
            }
        }
    };
}

pub(crate) use delegate_authorization_failure_source;
pub(crate) use impl_authorization_failure_source;
