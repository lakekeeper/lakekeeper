//! The user cache: `UserId → the user's email and display name`, read when audit records
//! carry user metadata.
//!
//! Unlike every other cache, this one keeps absence: a user without a row and a user
//! without an email or display name are cached like one with metadata, with the same TTL.
//! Audit records name the same principals over and over, and many of them have no row or
//! no metadata, service accounts above all. Without negative entries each of their records
//! would cost a database read. User metadata on an audit record is best-effort, so an
//! answer up to one TTL old is acceptable.
//!
//! The user lifecycle events keep this replica's entries current. Another replica's
//! writes reach this one only through the TTL: a user created or deleted there can
//! keep its old entry here until it expires.

use std::{
    collections::{HashMap, HashSet},
    sync::{Arc, LazyLock},
    time::Duration,
};

use moka::future::Cache;

use super::role_assignments_cache::CountedCache;
#[cfg(feature = "router")]
use crate::service::events::{self, EventListener};
use crate::{
    CONFIG,
    service::{CatalogBackendError, CatalogStore, authn::UserId, cache_ttl::JitteredTtl},
};

/// What the catalog knows about a user's email.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum UserEmail {
    /// The user's email.
    Email(Arc<str>),
    /// The user exists and has no email.
    NoEmail,
    /// No user with this id, or a deleted one.
    NoUser,
}

impl UserEmail {
    /// The email, if the user has one.
    #[must_use]
    pub fn email(&self) -> Option<&str> {
        match self {
            Self::Email(email) => Some(email),
            Self::NoEmail | Self::NoUser => None,
        }
    }

    /// The email, if the user has one, sharing the cached string.
    #[must_use]
    pub fn into_email(self) -> Option<Arc<str>> {
        match self {
            Self::Email(email) => Some(email),
            Self::NoEmail | Self::NoUser => None,
        }
    }

    fn of(email: Option<&str>) -> Self {
        email.map_or(Self::NoEmail, |email| Self::Email(Arc::from(email)))
    }
}

/// What the catalog knows about a user's email and display name.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct UserProfile {
    /// The user's email, when it has one.
    pub email: Option<Arc<str>>,
    /// The user's raw stored display name, when it is present. Never a rendered placeholder.
    pub display_name: Option<Arc<str>>,
}

/// One cached user entry: the email state and the raw stored display name.
#[derive(Debug, Clone, PartialEq, Eq)]
pub(super) struct CachedUserProfile {
    email: UserEmail,
    display_name: Option<Arc<str>>,
}

impl CachedUserProfile {
    /// The entry for a user without a row, or a deleted one.
    fn no_user() -> Self {
        Self {
            email: UserEmail::NoUser,
            display_name: None,
        }
    }

    fn of(name: Option<&str>, email: Option<&str>) -> Self {
        Self {
            email: UserEmail::of(email.filter(|email| !email.trim().is_empty())),
            display_name: name.filter(|name| !name.trim().is_empty()).map(Arc::from),
        }
    }

    fn profile(&self) -> UserProfile {
        UserProfile {
            email: self.email.clone().into_email(),
            display_name: self.display_name.clone(),
        }
    }
}

pub(super) static USER_CACHE: LazyLock<CountedCache<UserId, CachedUserProfile>> =
    LazyLock::new(|| {
        CountedCache::new(
            "user",
            ("User", "user"),
            CONFIG.cache.user.enabled,
            Cache::builder()
                .max_capacity(CONFIG.cache.user.capacity)
                .initial_capacity(1_000)
                .time_to_live(Duration::from_secs(CONFIG.cache.user.time_to_live_secs))
                .expire_after(JitteredTtl::with_default_jitter(Duration::from_secs(
                    CONFIG.cache.user.time_to_live_secs,
                )))
                .build(),
        )
    });

/// The users read in one statement.
const LOAD_CHUNK: usize = 500;

/// What the catalog knows about the email of each of `user_ids`, from the cache and
/// the read pool.
///
/// One id is loaded single-flight: concurrent misses for it share one read. Several
/// ids are loaded in one read per [`LOAD_CHUNK`] misses; concurrent misses for the same id
/// then each read it once. A read error is returned; chunks read before it stay cached.
pub async fn user_emails<'a, C: CatalogStore>(
    user_ids: &[&'a UserId],
    catalog_state: C::State,
) -> Result<HashMap<&'a UserId, UserEmail>, CatalogBackendError> {
    Ok(cached_profiles::<C>(user_ids, catalog_state)
        .await?
        .into_iter()
        .map(|(user_id, profile)| (user_id, profile.email))
        .collect())
}

/// What the catalog knows about the email and display name of each of `user_ids`, from the
/// cache and the read pool.
///
/// Reads through the same cache and statement as [`user_emails`].
pub async fn user_profiles<'a, C: CatalogStore>(
    user_ids: &[&'a UserId],
    catalog_state: C::State,
) -> Result<HashMap<&'a UserId, UserProfile>, CatalogBackendError> {
    Ok(cached_profiles::<C>(user_ids, catalog_state)
        .await?
        .into_iter()
        .map(|(user_id, profile)| (user_id, profile.profile()))
        .collect())
}

/// The cached profiles of `user_ids`, loading misses from the read pool.
async fn cached_profiles<'a, C: CatalogStore>(
    user_ids: &[&'a UserId],
    catalog_state: C::State,
) -> Result<HashMap<&'a UserId, CachedUserProfile>, CatalogBackendError> {
    let mut seen = HashSet::new();
    let unique: Vec<&UserId> = user_ids
        .iter()
        .copied()
        .filter(|id| seen.insert(*id))
        .collect();

    if let [user_id] = unique.as_slice() {
        let profile = USER_CACHE
            .get_or_load(user_id, async {
                let mut loaded = load::<C>(&[*user_id], catalog_state).await?;
                Ok(loaded
                    .remove(*user_id)
                    .unwrap_or_else(CachedUserProfile::no_user))
            })
            .await?;
        return Ok(HashMap::from([(*user_id, profile)]));
    }

    let mut profiles = HashMap::with_capacity(unique.len());
    let mut misses = Vec::new();
    for user_id in unique {
        match USER_CACHE.get(user_id).await {
            Some(profile) => {
                profiles.insert(user_id, profile);
            }
            None => misses.push(user_id),
        }
    }
    if misses.is_empty() {
        return Ok(profiles);
    }

    // Each chunk is cached as soon as it is read, so a lookup cut short keeps what it read.
    for chunk in misses.chunks(LOAD_CHUNK) {
        let counts: Vec<_> = chunk
            .iter()
            .map(|id| USER_CACHE.invalidations(id))
            .collect();
        let mut loaded = load::<C>(chunk, catalog_state.clone()).await?;
        for (user_id, count) in chunk.iter().zip(counts) {
            let profile = loaded
                .remove(*user_id)
                .unwrap_or_else(CachedUserProfile::no_user);
            USER_CACHE
                .put_unless_invalidated(user_id, profile.clone(), count)
                .await;
            profiles.insert(*user_id, profile);
        }
    }
    Ok(profiles)
}

/// What the cache holds for `user_id`'s email, without reading the database: `None` on a
/// miss.
pub async fn cached_user_email(user_id: &UserId) -> Option<UserEmail> {
    USER_CACHE.get(user_id).await.map(|profile| profile.email)
}

/// Read the users of `user_ids`, at most [`LOAD_CHUNK`] of them, in one statement. A user
/// the read does not return has no row or is deleted, and is left out.
async fn load<C: CatalogStore>(
    user_ids: &[&UserId],
    catalog_state: C::State,
) -> Result<HashMap<UserId, CachedUserProfile>, CatalogBackendError> {
    // The store reads owned ids. Only cache misses get here, each on its way to the database.
    let user_ids: Vec<UserId> = user_ids.iter().map(|&id| id.clone()).collect();
    let users = C::list_user_membership_entries(&user_ids, catalog_state)
        .await
        .map_err(|e| CatalogBackendError::new_unexpected(std::io::Error::other(e.error.message)))?;
    Ok(users
        .into_iter()
        .map(|user| {
            (
                user.user_id,
                CachedUserProfile::of(user.name.as_deref(), user.email.as_deref()),
            )
        })
        .collect())
}

#[cfg(feature = "router")]
/// Write `profile` for `user_id` after a committed user write. Fences any load that read
/// before the write, so it cannot put the old answer back.
pub(super) async fn cache_user_profile(user_id: &UserId, profile: UserProfile) {
    let cached = CachedUserProfile {
        email: profile.email.map_or(UserEmail::NoEmail, UserEmail::Email),
        display_name: profile.display_name,
    };
    cache_cached_profile(user_id, cached).await;
}

#[cfg(feature = "router")]
/// Write `profile` for `user_id` after a committed user write.
async fn cache_cached_profile(user_id: &UserId, profile: CachedUserProfile) {
    let before = USER_CACHE.invalidations(user_id);
    USER_CACHE
        .cache_after_commit(user_id, profile, before)
        .await;
}

#[cfg(feature = "router")]
/// Mark `user_id` as deleted after a committed delete.
async fn cache_deleted_user(user_id: &UserId) {
    cache_cached_profile(user_id, CachedUserProfile::no_user()).await;
}

/// Keeps the user cache current from the user lifecycle events of this replica.
#[cfg(feature = "router")]
#[derive(Debug, Clone)]
pub struct UserCacheEventListener;

#[cfg(feature = "router")]
impl std::fmt::Display for UserCacheEventListener {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(f, "UserCacheEventListener")
    }
}

#[cfg(feature = "router")]
#[async_trait::async_trait]
impl EventListener for UserCacheEventListener {
    async fn user_created(&self, event: events::UserCreatedEvent) -> anyhow::Result<()> {
        cache_user_profile(&event.user.id, user_profile_of(&event.user)).await;
        Ok(())
    }

    async fn user_updated(&self, event: events::UserUpdatedEvent) -> anyhow::Result<()> {
        cache_user_profile(&event.user.id, user_profile_of(&event.user)).await;
        Ok(())
    }

    async fn user_deleted(&self, event: events::UserDeletedEvent) -> anyhow::Result<()> {
        cache_deleted_user(&event.user.id).await;
        Ok(())
    }
}

#[cfg(feature = "router")]
/// What a user lifecycle event's `User` says before the raw identity carrier exists.
fn user_profile_of(user: &crate::api::management::v1::user::User) -> UserProfile {
    UserProfile {
        email: user
            .email
            .as_deref()
            .filter(|email| !email.is_empty())
            .map(Arc::from),
        display_name: None,
    }
}
