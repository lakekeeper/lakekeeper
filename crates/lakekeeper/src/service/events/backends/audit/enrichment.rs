//! What an audit record adds about the principals it names, beyond their ids: the email of
//! a user, and the provider and source id of a role.
//!
//! Best-effort. A user's email comes from the request's token when the token is that user's
//! and carries one; otherwise from the user cache. A role's provider and source come from the
//! role cache. Each kind is looked up once per record. A lookup that fails or times out
//! leaves its fields out; it never fails, delays or blocks a request or a record.
//!
//! Emails are off unless the operator enabled them. Roles are always looked up; their source
//! id is shown unless the operator turned it off.

use std::{
    collections::{HashMap, HashSet},
    sync::{Arc, LazyLock},
    time::Duration,
};

use axum_prometheus::metrics;

use super::parts::{ActorRecord, claims_email, claims_name, include_user_email};
use crate::{
    request_metadata::RequestMetadata,
    service::{
        ArcRoleIdent, RoleId, UserId,
        events::{EventCatalog, RoleIdentity},
        user_cache::{UserEmail, UserProfile, cached_user_email},
    },
};

/// The longest a record waits for one kind of lookup.
const LOOKUP_TIMEOUT: Duration = Duration::from_secs(2);

const METRIC_EMAIL_LOOKUPS_TOTAL: &str = "lakekeeper_audit_email_lookups_total";
const METRIC_ROLE_LOOKUPS_TOTAL: &str = "lakekeeper_audit_role_lookups_total";

static METRICS_INITIALIZED: LazyLock<()> = LazyLock::new(|| {
    metrics::describe_counter!(
        METRIC_EMAIL_LOOKUPS_TOTAL,
        "Users whose email and display name an audit record looked up, by outcome: `found` \
         (a user row with at least one of email or display name), `missing` (no user row, or \
         a row with neither), `error`, `timeout`"
    );
    metrics::describe_counter!(
        METRIC_ROLE_LOOKUPS_TOTAL,
        "Roles whose identity an audit record looked up, by outcome: `found`, \
         `missing` (no such role), `error`, `timeout`"
    );
});

fn record_lookups(metric: &'static str, outcome: &'static str, count: usize) {
    LazyLock::force(&METRICS_INITIALIZED);
    metrics::counter!(metric, "outcome" => outcome).increment(count as u64);
}

/// What one record knows about the principals it names, by principal. Borrows the ids of the
/// users it was resolved for.
#[derive(Debug, Default)]
pub(crate) struct Enrichment<'a> {
    profiles: HashMap<&'a UserId, UserProfile>,
    roles: HashMap<RoleId, RoleIdentity>,
}

impl<'a> Enrichment<'a> {
    pub(crate) fn email(&self, user_id: &UserId) -> Option<&Arc<str>> {
        self.profiles
            .get(user_id)
            .and_then(|profile| profile.email.as_ref())
    }

    pub(crate) fn display_name(&self, user_id: &UserId) -> Option<&Arc<str>> {
        self.profiles
            .get(user_id)
            .and_then(|profile| profile.display_name.as_ref())
    }

    pub(crate) fn role(&self, role_id: &RoleId) -> Option<&ArcRoleIdent> {
        self.roles.get(role_id).map(|identity| &identity.ident)
    }

    pub(crate) fn role_display_name(&self, role_id: &RoleId) -> Option<&Arc<str>> {
        self.roles
            .get(role_id)
            .and_then(|identity| identity.display_name.as_ref())
    }

    /// What a record naming `users` and `roles` adds about them, and about the request's
    /// caller: user profiles from the token or `catalog`, role identities from `catalog`.
    /// User metadata is empty when the operator left it off; both are empty without a
    /// catalog.
    pub(crate) async fn resolve(
        catalog: Option<&dyn EventCatalog>,
        request_metadata: &'a RequestMetadata,
        users: impl IntoIterator<Item = &'a UserId>,
        roles: impl IntoIterator<Item = &'a RoleId>,
    ) -> Self {
        let Some(catalog) = catalog else {
            return Self::default();
        };
        let (profiles, roles) = tokio::join!(
            profiles(catalog, request_metadata, users),
            role_identities(catalog, roles),
        );
        Self { profiles, roles }
    }
}

/// The profiles of the caller and of `users`, from the token where it covers them and
/// otherwise from `catalog`.
async fn profiles<'a>(
    catalog: &dyn EventCatalog,
    request_metadata: &'a RequestMetadata,
    users: impl IntoIterator<Item = &'a UserId>,
) -> HashMap<&'a UserId, UserProfile> {
    if !include_user_email() {
        return HashMap::new();
    }
    let caller = request_metadata.user_id();
    let token_profile = UserProfile {
        email: claims_email(request_metadata).map(Arc::from),
        display_name: claims_name(request_metadata).map(Arc::from),
    };
    let token_covers = token_profile.email.is_some() && token_profile.display_name.is_some();

    let mut seen = HashSet::new();
    let to_look_up: Vec<&UserId> = caller
        .filter(|_| !token_covers)
        .into_iter()
        .chain(users)
        .filter(|id| !token_covers || caller != Some(*id))
        .filter(|id| seen.insert(*id))
        .collect();

    let mut profiles = lookup_profiles(catalog, &to_look_up).await;
    if let Some(caller) = caller {
        let entry = profiles.entry(caller).or_insert(UserProfile {
            email: None,
            display_name: None,
        });
        if token_profile.email.is_some() {
            entry.email = token_profile.email;
        }
        if token_profile.display_name.is_some() {
            entry.display_name = token_profile.display_name;
        }
    }
    profiles
}

/// Whether `profile` carries any metadata: an email or a display name.
fn profile_has_metadata(profile: &UserProfile) -> bool {
    let present =
        |value: &Option<Arc<str>>| value.as_deref().is_some_and(|text| !text.trim().is_empty());
    present(&profile.email) || present(&profile.display_name)
}

/// `profile` with empty and blank fields removed, or `None` when none remain.
fn normalized_profile(mut profile: UserProfile) -> Option<UserProfile> {
    profile.email = profile.email.filter(|email| !email.trim().is_empty());
    profile.display_name = profile
        .display_name
        .filter(|display_name| !display_name.trim().is_empty());
    profile_has_metadata(&profile).then_some(profile)
}

/// Look up `user_ids`, best-effort: an error or a timeout gives no profiles, logged at debug.
async fn lookup_profiles<'a>(
    catalog: &dyn EventCatalog,
    user_ids: &[&'a UserId],
) -> HashMap<&'a UserId, UserProfile> {
    if user_ids.is_empty() {
        return HashMap::new();
    }
    match tokio::time::timeout(LOOKUP_TIMEOUT, catalog.user_profiles(user_ids)).await {
        Ok(Ok(found)) => {
            let profiles: HashMap<&UserId, UserProfile> = found
                .into_iter()
                .filter_map(|(id, profile)| {
                    normalized_profile(profile).map(|profile| (id, profile))
                })
                .collect();
            record_lookups(METRIC_EMAIL_LOOKUPS_TOTAL, "found", profiles.len());
            record_lookups(
                METRIC_EMAIL_LOOKUPS_TOTAL,
                "missing",
                user_ids.len().saturating_sub(profiles.len()),
            );
            profiles
        }
        Ok(Err(error)) => {
            tracing::debug!(
                "Audit records carry no user metadata: looking up users failed: {error}"
            );
            record_lookups(METRIC_EMAIL_LOOKUPS_TOTAL, "error", user_ids.len());
            HashMap::new()
        }
        Err(_) => {
            tracing::debug!(
                "Audit records carry no user metadata: looking up users took longer than \
                 {LOOKUP_TIMEOUT:?}"
            );
            record_lookups(METRIC_EMAIL_LOOKUPS_TOTAL, "timeout", user_ids.len());
            HashMap::new()
        }
    }
}

/// The identity of each of `roles`, best-effort: an error or a timeout gives none, logged at
/// debug.
async fn role_identities<'a>(
    catalog: &dyn EventCatalog,
    roles: impl IntoIterator<Item = &'a RoleId>,
) -> HashMap<RoleId, RoleIdentity> {
    let mut seen = HashSet::new();
    let role_ids: Vec<RoleId> = roles
        .into_iter()
        .filter(|id| seen.insert(**id))
        .copied()
        .collect();
    if role_ids.is_empty() {
        return HashMap::new();
    }
    match tokio::time::timeout(LOOKUP_TIMEOUT, catalog.role_identities(&role_ids)).await {
        Ok(Ok(found)) => {
            let found: HashMap<RoleId, RoleIdentity> = found
                .into_iter()
                .map(|(id, mut identity)| {
                    identity.display_name = identity
                        .display_name
                        .filter(|display_name| !display_name.trim().is_empty());
                    (id, identity)
                })
                .collect();
            record_lookups(METRIC_ROLE_LOOKUPS_TOTAL, "found", found.len());
            record_lookups(
                METRIC_ROLE_LOOKUPS_TOTAL,
                "missing",
                role_ids.len().saturating_sub(found.len()),
            );
            found
        }
        Ok(Err(error)) => {
            tracing::debug!(
                "Audit records carry no role identity: looking up roles failed: {error}"
            );
            record_lookups(METRIC_ROLE_LOOKUPS_TOTAL, "error", role_ids.len());
            HashMap::new()
        }
        Err(_) => {
            tracing::debug!(
                "Audit records carry no role identity: looking up roles took longer than \
                 {LOOKUP_TIMEOUT:?}"
            );
            record_lookups(METRIC_ROLE_LOOKUPS_TOTAL, "timeout", role_ids.len());
            HashMap::new()
        }
    }
}

/// The actor of a record about `user_id` raised outside the request's own records: a role
/// resolution, say. It carries the email known without a database read: from `request`'s
/// token when the token is `user_id`'s and has one, otherwise from the user cache. None with
/// emails disabled.
pub async fn principal_with_known_email(
    user_id: &UserId,
    request: Option<&RequestMetadata>,
) -> ActorRecord {
    let actor = ActorRecord::principal(user_id);
    if !include_user_email() {
        return actor;
    }
    let from_token = request
        .filter(|request| request.user_id() == Some(user_id))
        .and_then(claims_email)
        .map(Arc::from);
    let email = match from_token {
        Some(email) => Some(email),
        None => cached_user_email(user_id)
            .await
            .and_then(UserEmail::into_email),
    };
    actor.with_email(email)
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::service::{
        CatalogBackendError, RoleIdent,
        events::RoleIdentity,
        user_cache::{UserEmail, UserProfile},
    };

    /// A catalog that must not be read.
    #[derive(Debug)]
    struct Unreachable;

    #[async_trait::async_trait]
    impl EventCatalog for Unreachable {
        async fn user_emails<'a>(
            &self,
            _user_ids: &[&'a UserId],
        ) -> Result<HashMap<&'a UserId, UserEmail>, CatalogBackendError> {
            panic!("emails are disabled, so nothing may be looked up");
        }
    }

    /// With emails disabled, the default, a record looks up no email, even with a catalog.
    #[tokio::test]
    async fn disabled_emails_look_nothing_up() {
        let bob = UserId::new_unchecked("oidc", "bob");
        let caller = RequestMetadata::test_user(UserId::new_unchecked("oidc", "alice"));
        let enrichment = Enrichment::resolve(Some(&Unreachable), &caller, [&bob], []).await;
        assert!(enrichment.profiles.is_empty());
    }

    /// A catalog implementing only the original two reads.
    #[derive(Debug, Default)]
    struct OnlyOldMethods;

    #[async_trait::async_trait]
    impl EventCatalog for OnlyOldMethods {
        async fn user_emails<'a>(
            &self,
            user_ids: &[&'a UserId],
        ) -> Result<HashMap<&'a UserId, UserEmail>, CatalogBackendError> {
            Ok(user_ids
                .iter()
                .map(|&id| (id, UserEmail::Email(Arc::from("alice@example.com"))))
                .collect())
        }

        async fn role_sources(
            &self,
            role_ids: &[RoleId],
        ) -> Result<HashMap<RoleId, ArcRoleIdent>, CatalogBackendError> {
            let ident = Arc::new(RoleIdent::new_unchecked("okta", "group-1"));
            Ok(role_ids
                .iter()
                .map(|&id| (id, Arc::clone(&ident)))
                .collect())
        }
    }

    #[tokio::test]
    async fn default_user_profiles_delegates_to_user_emails() {
        let user = UserId::new_unchecked("oidc", "alice");
        let profiles = OnlyOldMethods::default()
            .user_profiles(&[&user])
            .await
            .unwrap();
        assert_eq!(profiles[&user].email.as_deref(), Some("alice@example.com"));
        assert_eq!(profiles[&user].display_name, None);
    }

    #[tokio::test]
    async fn default_role_identities_delegates_to_role_sources() {
        let role = RoleId::new_random();
        let identities = OnlyOldMethods::default()
            .role_identities(&[role])
            .await
            .unwrap();
        assert_eq!(
            identities[&role].ident.provider_id().as_str(),
            "okta",
            "the provider is kept"
        );
        assert_eq!(
            identities[&role].ident.source_id().as_str(),
            "group-1",
            "the source id is kept"
        );
        assert_eq!(identities[&role].display_name, None);
    }

    /// A catalog whose lookups fail.
    #[derive(Debug, Default)]
    struct FailingCatalog;

    #[async_trait::async_trait]
    impl EventCatalog for FailingCatalog {
        async fn user_profiles<'a>(
            &self,
            _user_ids: &[&'a UserId],
        ) -> Result<HashMap<&'a UserId, UserProfile>, CatalogBackendError> {
            Err(CatalogBackendError::new_unexpected(std::io::Error::other(
                "lookup failed",
            )))
        }

        async fn role_identities(
            &self,
            _role_ids: &[RoleId],
        ) -> Result<HashMap<RoleId, RoleIdentity>, CatalogBackendError> {
            Err(CatalogBackendError::new_unexpected(std::io::Error::other(
                "lookup failed",
            )))
        }
    }

    #[tokio::test]
    async fn failed_lookup_leaves_display_names_absent() {
        let bob = UserId::new_unchecked("oidc", "bob");
        let role = RoleId::new_random();
        let profiles = lookup_profiles(&FailingCatalog, &[&bob]).await;
        assert!(profiles.is_empty());
        assert!(!profile_has_metadata(&UserProfile {
            email: None,
            display_name: None,
        }));

        let caller = RequestMetadata::test_user(UserId::new_unchecked("oidc", "alice"));
        let enrichment = Enrichment::resolve(Some(&FailingCatalog), &caller, [&bob], [&role]).await;
        assert!(enrichment.email(&bob).is_none());
        assert!(enrichment.display_name(&bob).is_none());
        assert!(enrichment.role(&role).is_none());
        assert!(enrichment.role_display_name(&role).is_none());
    }

    #[test]
    fn profile_with_only_a_display_name_counts_as_found() {
        assert!(profile_has_metadata(&UserProfile {
            email: None,
            display_name: Some("Alice".into())
        }));
        assert!(!profile_has_metadata(&UserProfile {
            email: None,
            display_name: None
        }));
    }
}
