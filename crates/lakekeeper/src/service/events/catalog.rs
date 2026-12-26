//! Read access to the catalog for event listeners.
//!
//! A listener is a trait object, registered as `Arc<dyn EventListener>`, so it is not generic
//! over the catalog store and cannot call it directly. A listener that needs to read the
//! catalog holds an `Arc<dyn EventCatalog>` instead, given at startup.
//!
//! Add the read you need as a method here, with a default body, and implement it on
//! [`CatalogStoreReader`]. A crate outside Lakekeeper can put its own extension trait on
//! [`CatalogStoreReader`] through [`CatalogStoreReader::state`].

use std::{collections::HashMap, sync::Arc};

use crate::{
    CONFIG,
    api::iceberg::v1::PaginationQuery,
    service::{
        ArcRoleIdent, CatalogBackendError, CatalogListRolesByIdFilter, CatalogRoleOps as _,
        CatalogStore, RoleId, UserId,
        user_cache::{self, UserEmail, UserProfile},
    },
};

/// What the catalog knows about a role's identity.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct RoleIdentity {
    /// The provider and source id of the role.
    pub ident: ArcRoleIdent,
    /// The role's display name, when it has a non-empty stored name.
    pub display_name: Option<Arc<str>>,
}

/// Reads from the catalog that event listeners need.
///
/// Every method has a default body that reports the read as unsupported, so a test double
/// implements only the reads it is used for. [`CatalogStoreReader`] implements all of them.
#[async_trait::async_trait]
pub trait EventCatalog: Send + Sync + std::fmt::Debug {
    /// What the catalog knows about the email of each of `user_ids`, through the user
    /// cache.
    async fn user_emails<'a>(
        &self,
        user_ids: &[&'a UserId],
    ) -> Result<HashMap<&'a UserId, UserEmail>, CatalogBackendError> {
        let _ = user_ids;
        Err(unsupported("user_emails"))
    }

    /// What the catalog knows about the email and display name of each of `user_ids`,
    /// through the user cache.
    ///
    /// Defaults to [`Self::user_emails`] with no display names, so a catalog implementing
    /// only the older read keeps its email enrichment.
    async fn user_profiles<'a>(
        &self,
        user_ids: &[&'a UserId],
    ) -> Result<HashMap<&'a UserId, UserProfile>, CatalogBackendError> {
        Ok(self
            .user_emails(user_ids)
            .await?
            .into_iter()
            .map(|(user_id, email)| {
                (
                    user_id,
                    UserProfile {
                        email: email.into_email(),
                        display_name: None,
                    },
                )
            })
            .collect())
    }

    /// The provider and source id of each of `role_ids` that exists, through the role
    /// cache. A role that does not exist is left out.
    async fn role_sources(
        &self,
        role_ids: &[RoleId],
    ) -> Result<HashMap<RoleId, ArcRoleIdent>, CatalogBackendError> {
        let _ = role_ids;
        Err(unsupported("role_sources"))
    }

    /// The identity of each of `role_ids` that exists, through the role cache. A role that
    /// does not exist is left out.
    ///
    /// Defaults to [`Self::role_sources`] with no display names, so a catalog implementing
    /// only the older read keeps its role enrichment.
    async fn role_identities(
        &self,
        role_ids: &[RoleId],
    ) -> Result<HashMap<RoleId, RoleIdentity>, CatalogBackendError> {
        Ok(self
            .role_sources(role_ids)
            .await?
            .into_iter()
            .map(|(role_id, ident)| {
                (
                    role_id,
                    RoleIdentity {
                        ident,
                        display_name: None,
                    },
                )
            })
            .collect())
    }
}

fn unsupported(read: &str) -> CatalogBackendError {
    CatalogBackendError::new_unexpected(std::io::Error::other(format!(
        "this event catalog does not support `{read}`"
    )))
}

/// The catalog store, as event listeners read it.
pub struct CatalogStoreReader<C: CatalogStore> {
    state: C::State,
}

impl<C: CatalogStore> CatalogStoreReader<C> {
    #[must_use]
    pub fn new(state: C::State) -> Self {
        Self { state }
    }

    /// The store's state, for an extension trait outside Lakekeeper.
    #[must_use]
    pub fn state(&self) -> &C::State {
        &self.state
    }

    /// The identity of each of `role_ids` that exists.
    async fn role_identities_by_id(
        &self,
        role_ids: &[RoleId],
    ) -> Result<HashMap<RoleId, RoleIdentity>, CatalogBackendError> {
        // One query per page of ids. A page whose ids are all cached is answered from the
        // cache; otherwise the query loads the page and caches what it finds. An id is the
        // role's primary key, so a page returns at most one role per id and never more than
        // its `LIMIT`.
        let page_size = usize::try_from(CONFIG.pagination_size_max)
            .unwrap_or(usize::MAX)
            .max(1);
        let mut identities = HashMap::with_capacity(role_ids.len());
        for page in role_ids.chunks(page_size) {
            let roles = C::list_roles_across_projects(
                CatalogListRolesByIdFilter::builder()
                    .role_ids(Some(page))
                    .build(),
                PaginationQuery::new_with_page_size(i64::try_from(page.len()).unwrap_or(i64::MAX)),
                self.state.clone(),
            )
            .await
            .map_err(|error| {
                CatalogBackendError::new_unexpected(std::io::Error::other(error.to_string()))
            })?;
            identities.extend(roles.roles.iter().map(|role| {
                (
                    role.id,
                    RoleIdentity {
                        ident: role.ident_arc(),
                        display_name: (!role.name.trim().is_empty())
                            .then(|| Arc::from(role.name.as_str())),
                    },
                )
            }));
        }
        Ok(identities)
    }
}

impl<C: CatalogStore> std::fmt::Debug for CatalogStoreReader<C> {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str("CatalogStoreReader")
    }
}

#[async_trait::async_trait]
impl<C: CatalogStore> EventCatalog for CatalogStoreReader<C> {
    async fn user_emails<'a>(
        &self,
        user_ids: &[&'a UserId],
    ) -> Result<HashMap<&'a UserId, UserEmail>, CatalogBackendError> {
        user_cache::user_emails::<C>(user_ids, self.state.clone()).await
    }

    async fn user_profiles<'a>(
        &self,
        user_ids: &[&'a UserId],
    ) -> Result<HashMap<&'a UserId, UserProfile>, CatalogBackendError> {
        user_cache::user_profiles::<C>(user_ids, self.state.clone()).await
    }

    async fn role_sources(
        &self,
        role_ids: &[RoleId],
    ) -> Result<HashMap<RoleId, ArcRoleIdent>, CatalogBackendError> {
        Ok(self
            .role_identities_by_id(role_ids)
            .await?
            .into_iter()
            .map(|(role_id, identity)| (role_id, identity.ident))
            .collect())
    }

    async fn role_identities(
        &self,
        role_ids: &[RoleId],
    ) -> Result<HashMap<RoleId, RoleIdentity>, CatalogBackendError> {
        self.role_identities_by_id(role_ids).await
    }
}
