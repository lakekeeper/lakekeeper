use std::sync::Arc;

use super::{CatalogStore, WriteTransaction};
use crate::{
    api::management::v1::user::{User, UserType},
    service::{Result, RoleId, UserId, cache_invalidation::CacheKey},
};

/// The raw stored identity of a user, carried beside the rendered [`User`].
///
/// `display_name` is `users.name` verbatim: `None` when the column is `NULL` or blank,
/// never the placeholder [`User::name`] renders for a nameless row.
#[derive(Debug, Clone, PartialEq)]
pub struct UserIdentity {
    /// The user's principal id.
    pub user_id: UserId,
    /// The raw `users.name` value, when present and not blank.
    pub display_name: Option<String>,
    /// The user's email, when present and not blank.
    pub email: Option<String>,
    /// The user's type.
    pub user_type: UserType,
}

impl UserIdentity {
    /// A [`UserIdentity`] from raw stored column values. Empty or whitespace-only values
    /// become `None`; every present value is kept verbatim.
    #[must_use]
    pub fn from_raw(
        user_id: UserId,
        name: Option<&str>,
        email: Option<&str>,
        user_type: UserType,
    ) -> Self {
        Self {
            user_id,
            display_name: name
                .filter(|name| !name.trim().is_empty())
                .map(str::to_owned),
            email: email
                .filter(|email| !email.trim().is_empty())
                .map(str::to_owned),
            user_type,
        }
    }
}

/// What [`crate::service::CatalogStore::create_or_update_user`] did to the row.
///
/// A write changed the user when it changed any of `name`, `email`, `user_type` or
/// whether the user is deleted; `last_updated_with` moving on its own is no change.
#[derive(Debug, Clone)]
pub enum CreateOrUpdateUserResponse {
    /// No row existed; this is the new one.
    Created {
        /// The new user.
        user: User,
        /// The raw stored identity of the new row.
        identity: UserIdentity,
    },
    /// The row changed. `previous` is the row as it was before the write, `None` only
    /// when another transaction created the user while this write ran.
    Updated {
        /// The user after the write.
        user: User,
        /// The user before the write.
        previous: Option<User>,
        /// The raw stored identity after the write.
        identity: UserIdentity,
        /// The raw stored identity before the write.
        previous_identity: Option<UserIdentity>,
    },
    /// The write left the user as it was, or the upsert mode skipped it.
    Unchanged(User),
}

impl CreateOrUpdateUserResponse {
    /// The user as it is after the write.
    #[must_use]
    pub fn user(&self) -> &User {
        match self {
            Self::Created { user, .. } | Self::Updated { user, .. } | Self::Unchanged(user) => user,
        }
    }

    /// The user as it is after the write.
    #[must_use]
    pub fn into_user(self) -> User {
        match self {
            Self::Created { user, .. } | Self::Updated { user, .. } | Self::Unchanged(user) => user,
        }
    }

    /// The change this write made, or `None` when it made none.
    #[must_use]
    pub fn write(&self) -> Option<UserWrite> {
        match self {
            Self::Created { user, identity } => Some(UserWrite::Created {
                user: Arc::new(user.clone()),
                identity: Arc::new(identity.clone()),
            }),
            Self::Updated {
                user,
                previous,
                identity,
                previous_identity,
            } => Some(UserWrite::Updated {
                user: Arc::new(user.clone()),
                identity: Arc::new(identity.clone()),
                previous: previous.clone().map(Arc::new),
                previous_identity: previous_identity.clone().map(Arc::new),
            }),
            Self::Unchanged(_) => None,
        }
    }
}

/// A user row a write created or changed, as the user lifecycle events carry it.
#[derive(Debug, Clone)]
pub enum UserWrite {
    /// The row did not exist before the write.
    Created {
        /// The user as of the write.
        user: Arc<User>,
        /// The raw stored identity of the row.
        identity: Arc<UserIdentity>,
    },
    /// The row changed. `previous` is the row as it was before the write, `None` only
    /// when another transaction created the user while this write ran.
    Updated {
        /// The user after the write.
        user: Arc<User>,
        /// The raw stored identity after the write.
        identity: Arc<UserIdentity>,
        /// The user before the write.
        previous: Option<Arc<User>>,
        /// The raw stored identity before the write.
        previous_identity: Option<Arc<UserIdentity>>,
    },
}

/// A user [`CatalogUserOps::delete_user`] deleted.
#[derive(Debug, Clone)]
pub struct DeletedUser {
    /// The row as it was before the delete cleared its name and email.
    pub user: User,
    /// The raw stored identity before the delete scrubbed it.
    pub identity: UserIdentity,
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
