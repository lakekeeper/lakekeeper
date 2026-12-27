use std::sync::Arc;

use crate::{
    api::{ArcRequestMetadata, management::v1::user::User},
    service::{UserIdentity, UserWrite},
};

// ===== User Events =====
//
// Fired after the write commits, and only when it changed `name`, `email`,
// `user_type` or whether the user is deleted. Each carries the user as of the moment of
// the write: a consumer that reads the row back may find it changed again, or, after a
// delete, scrubbed.

/// Event emitted when a user is created.
#[derive(Clone, Debug)]
pub struct UserCreatedEvent {
    pub user: Arc<User>,
    /// The raw stored identity of the new row.
    pub identity: Arc<UserIdentity>,
    /// The request that made the write; `None` for a role-provider sync, which runs
    /// without one.
    pub request_metadata: Option<ArcRequestMetadata>,
}

/// Event emitted when a user is updated, including when a deleted user is created again.
#[derive(Clone, Debug)]
pub struct UserUpdatedEvent {
    pub user: Arc<User>,
    /// The raw stored identity after the write.
    pub identity: Arc<UserIdentity>,
    /// The row as it was before the write; `None` only when another transaction created
    /// the user while this write ran.
    pub previous: Option<Arc<User>>,
    /// The raw stored identity before the write; `None` only when `previous` is.
    pub previous_identity: Option<Arc<UserIdentity>>,
    /// The request that made the write; `None` for a role-provider sync, which runs
    /// without one.
    pub request_metadata: Option<ArcRequestMetadata>,
}

/// Event emitted when a user is deleted.
#[derive(Clone, Debug)]
pub struct UserDeletedEvent {
    /// The row as it was before the delete cleared its name and email.
    pub user: Arc<User>,
    /// The raw stored identity before the delete scrubbed it.
    pub identity: Arc<UserIdentity>,
    pub request_metadata: ArcRequestMetadata,
}

/// The event a user write fires.
#[derive(Clone, Debug)]
pub enum UserWrittenEvent {
    Created(UserCreatedEvent),
    Updated(UserUpdatedEvent),
}

impl UserWrittenEvent {
    /// The event for `write`, made by the request `request_metadata`.
    #[must_use]
    pub fn new(write: UserWrite, request_metadata: Option<ArcRequestMetadata>) -> Self {
        match write {
            UserWrite::Created { user, identity } => Self::Created(UserCreatedEvent {
                user,
                identity,
                request_metadata,
            }),
            UserWrite::Updated {
                user,
                identity,
                previous,
                previous_identity,
            } => Self::Updated(UserUpdatedEvent {
                user,
                identity,
                previous,
                previous_identity,
                request_metadata,
            }),
        }
    }
}
