use std::sync::Arc;

use super::{CatalogStore, WriteTransaction};
use crate::{
    api::management::v1::user::User,
    service::{Result, RoleId, UserId, cache_invalidation::CacheKey},
};

/// What [`crate::service::CatalogStore::create_or_update_user`] did to the row.
///
/// A write changed the user when it changed any of `name`, `email`, `user_type` or
/// whether the user is deleted; `last_updated_with` moving on its own is no change.
#[derive(Debug, Clone)]
pub enum CreateOrUpdateUserResponse {
    /// No live row existed; this is the new one, with a fresh `created_at`.
    Created(User),
    /// The row changed. `previous` is the row as it was before the write, `None` only
    /// when another transaction created the user while this write ran.
    Updated { user: User, previous: Option<User> },
    /// The write left the user as it was, or the upsert mode skipped it.
    Unchanged(User),
}

impl CreateOrUpdateUserResponse {
    /// The user as it is after the write.
    #[must_use]
    pub fn user(&self) -> &User {
        match self {
            Self::Created(user) | Self::Updated { user, .. } | Self::Unchanged(user) => user,
        }
    }

    /// The user as it is after the write.
    #[must_use]
    pub fn into_user(self) -> User {
        match self {
            Self::Created(user) | Self::Updated { user, .. } | Self::Unchanged(user) => user,
        }
    }

    /// The change this write made, or `None` when it made none.
    #[must_use]
    pub fn write(&self) -> Option<UserWrite> {
        match self {
            Self::Created(user) => Some(UserWrite::Created(Arc::new(user.clone()))),
            Self::Updated { user, previous } => Some(UserWrite::Updated {
                user: Arc::new(user.clone()),
                previous: previous.clone().map(Arc::new),
            }),
            Self::Unchanged(_) => None,
        }
    }
}

/// A user row a write created or changed, as the user lifecycle events carry it.
#[derive(Debug, Clone)]
pub enum UserWrite {
    /// No live row existed before the write; a deleted row with this id counts.
    Created(Arc<User>),
    /// The row changed. `previous` is the row as it was before the write, `None` only
    /// when another transaction created the user while this write ran.
    Updated {
        user: Arc<User>,
        previous: Option<Arc<User>>,
    },
}

/// A user [`CatalogUserOps::delete_user`] deleted.
#[derive(Debug, Clone)]
pub struct DeletedUser {
    /// The row as it was before the delete cleared its name and email.
    pub user: User,
    /// The roles the user was assigned to; the delete removed those assignments.
    pub affected_roles: Vec<RoleId>,
}

/// Overwrite policy for [`crate::service::CatalogStore::create_or_update_user`].
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum UserUpsertMode {
    /// Insert, or unconditionally overwrite an existing row. Used by the explicit
    /// create- and update-user endpoints.
    Overwrite,
    /// Insert, or backfill ONLY an un-named role-provider stub (`name IS NULL`
    /// and `last_updated_with = role-provider`); any existing real name is left
    /// untouched — atomically, even against a concurrent role-provider sync.
    /// Used by the first-login (`GET /v1/config`) hook.
    BackfillUnnamedStub,
}

#[async_trait::async_trait]
pub trait CatalogUserOps
where
    Self: CatalogStore,
{
    /// Soft-deletes the user and removes their role assignments and provider sync
    /// records. Records the user's assignments. Returns `None` if no active user has
    /// this id, else the row as it was before the delete and the roles the user was
    /// assigned to.
    async fn delete_user(
        user_id: UserId,
        transaction: &mut WriteTransaction<Self>,
    ) -> Result<Option<DeletedUser>> {
        let deleted = Self::delete_user_impl(user_id.clone(), transaction.transaction()).await?;
        transaction.record(CacheKey::UserAssignments(user_id));
        Ok(deleted)
    }
}

impl<T> CatalogUserOps for T where T: CatalogStore {}
