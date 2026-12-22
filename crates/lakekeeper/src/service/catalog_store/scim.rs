use async_trait::async_trait;
use chrono::{DateTime, Utc};
use uuid::Uuid;

use crate::{
    ProjectId,
    service::{
        ArcProjectId, CatalogBackendError, CatalogStore, RoleProviderId, RoleSourceId, UserId,
        WriteTransaction,
    },
};

/// A persisted SCIM user mapping together with the metadata returned by the SCIM API.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ScimUser {
    /// Server-generated SCIM resource id.
    pub id: Uuid,
    /// Lakekeeper user id derived from the configured `IdP` id and subject attribute.
    pub user_id: UserId,
    /// Unique SCIM `userName`.
    pub user_name: String,
    /// Optional unique SCIM `externalId`.
    pub external_id: Option<String>,
    /// SCIM `displayName`.
    pub display_name: String,
    /// SCIM `name.givenName`.
    pub given_name: Option<String>,
    /// SCIM `name.familyName`.
    pub family_name: Option<String>,
    /// Primary SCIM email address.
    pub email: Option<String>,
    /// Whether the mapped Lakekeeper user is active.
    pub active: bool,
    /// Creation timestamp.
    pub created_at: DateTime<Utc>,
    /// Last modification timestamp.
    pub updated_at: DateTime<Utc>,
}

/// Fields for creating a SCIM user mapping.
#[derive(Debug, Clone)]
pub struct NewScimUser<'a> {
    pub user_id: &'a UserId,
    pub user_name: &'a str,
    pub external_id: Option<&'a str>,
    pub display_name: &'a str,
    pub given_name: Option<&'a str>,
    pub family_name: Option<&'a str>,
    pub email: Option<&'a str>,
    pub active: bool,
}

/// Partial update for a SCIM user mapping. Outer `None` leaves a field unchanged;
/// `Some(None)` clears an optional field.
#[derive(Debug, Clone, Default)]
pub struct ScimUserUpdate<'a> {
    pub user_name: Option<&'a str>,
    pub external_id: Option<Option<&'a str>>,
    pub display_name: Option<&'a str>,
    pub given_name: Option<Option<&'a str>>,
    pub family_name: Option<Option<&'a str>>,
    pub email: Option<Option<&'a str>>,
    pub active: Option<bool>,
}

/// A persisted SCIM group mapping. The group's role is identified by
/// `(project_id, provider_id, source_id)`.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ScimGroup {
    pub id: Uuid,
    pub project_id: ArcProjectId,
    pub provider_id: RoleProviderId,
    pub source_id: RoleSourceId,
    pub external_id: Option<String>,
    pub display_name: String,
    pub created_at: DateTime<Utc>,
    pub updated_at: DateTime<Utc>,
}

/// Fields for creating a SCIM group mapping.
#[derive(Debug, Clone)]
pub struct NewScimGroup<'a> {
    pub id: Uuid,
    pub project_id: &'a ArcProjectId,
    pub provider_id: &'a RoleProviderId,
    pub source_id: &'a RoleSourceId,
    pub display_name: &'a str,
    pub external_id: Option<&'a str>,
}

/// A pending post-commit authorizer cleanup for a SCIM-managed user.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct PendingScimUserCleanup {
    pub user_id: UserId,
    pub scim_id: Uuid,
    /// Monotonic generation of the marker; acknowledging an older generation must not
    /// remove a newer pending cleanup recorded by another replica.
    pub generation: i64,
}

/// Filter for listing SCIM users.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum ScimUserFilter {
    Id(Uuid),
    UserName(String),
    ExternalId(String),
}

/// Filter for listing SCIM groups.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum ScimGroupFilter {
    Id(Uuid),
    DisplayName(String),
    ExternalId(String),
}

/// Errors of SCIM mapping writes.
#[derive(Debug, thiserror::Error)]
pub enum ScimStoreError {
    /// A unique constraint was violated. `field` names the conflicting value.
    #[error("SCIM resource conflict on {field}: {value}")]
    Conflict { field: &'static str, value: String },
    /// A catalog backend failure.
    #[error(transparent)]
    Backend(#[from] CatalogBackendError),
}

#[async_trait]
/// Storage operations for SCIM user and group mappings.
pub trait CatalogScimOps
where
    Self: CatalogStore,
{
    async fn scim_list_users(
        filter: Option<ScimUserFilter>,
        offset: i64,
        limit: i64,
        state: Self::State,
    ) -> Result<(Vec<ScimUser>, i64), CatalogBackendError> {
        Self::scim_list_users_impl(filter, offset, limit, state).await
    }

    async fn scim_get_user(
        id: Uuid,
        state: Self::State,
    ) -> Result<Option<ScimUser>, CatalogBackendError> {
        Self::scim_get_user_impl(id, state).await
    }

    async fn scim_get_user_in_transaction(
        id: Uuid,
        transaction: &mut WriteTransaction<Self>,
    ) -> Result<Option<ScimUser>, CatalogBackendError> {
        Self::scim_get_user_in_transaction_impl(id, transaction.transaction()).await
    }

    async fn scim_lock_user(
        id: Uuid,
        transaction: &mut WriteTransaction<Self>,
    ) -> Result<Option<ScimUser>, CatalogBackendError> {
        Self::scim_lock_user_impl(id, transaction.transaction()).await
    }

    async fn scim_get_user_by_user_id(
        user_id: &UserId,
        state: Self::State,
    ) -> Result<Option<ScimUser>, CatalogBackendError> {
        Self::scim_get_user_by_user_id_impl(user_id, state).await
    }

    async fn scim_create_user(
        new: &NewScimUser<'_>,
        transaction: &mut WriteTransaction<Self>,
    ) -> Result<ScimUser, ScimStoreError> {
        Self::scim_create_user_impl(Uuid::now_v7(), new, transaction.transaction()).await
    }

    async fn scim_update_user(
        id: Uuid,
        update: &ScimUserUpdate<'_>,
        transaction: &mut WriteTransaction<Self>,
    ) -> Result<Option<ScimUser>, ScimStoreError> {
        Self::scim_update_user_impl(id, update, transaction.transaction()).await
    }

    async fn scim_delete_user(
        id: Uuid,
        transaction: &mut WriteTransaction<Self>,
    ) -> Result<bool, CatalogBackendError> {
        Self::scim_delete_user_impl(id, transaction.transaction()).await
    }

    async fn scim_list_groups(
        project_id: &ProjectId,
        provider_id: &RoleProviderId,
        filter: Option<ScimGroupFilter>,
        offset: i64,
        limit: i64,
        state: Self::State,
    ) -> Result<(Vec<ScimGroup>, i64), CatalogBackendError> {
        Self::scim_list_groups_impl(project_id, provider_id, filter, offset, limit, state).await
    }

    async fn scim_get_group(
        id: Uuid,
        state: Self::State,
    ) -> Result<Option<ScimGroup>, CatalogBackendError> {
        Self::scim_get_group_impl(id, state).await
    }

    async fn scim_lock_group(
        id: Uuid,
        transaction: &mut WriteTransaction<Self>,
    ) -> Result<Option<ScimGroup>, CatalogBackendError> {
        Self::scim_lock_group_impl(id, transaction.transaction()).await
    }

    async fn scim_get_group_by_ident(
        project_id: &ProjectId,
        provider_id: &RoleProviderId,
        source_id: &RoleSourceId,
        state: Self::State,
    ) -> Result<Option<ScimGroup>, CatalogBackendError> {
        Self::scim_get_group_by_ident_impl(project_id, provider_id, source_id, state).await
    }

    async fn scim_create_group(
        group: &NewScimGroup<'_>,
        transaction: &mut WriteTransaction<Self>,
    ) -> Result<ScimGroup, ScimStoreError> {
        Self::scim_create_group_impl(group, transaction.transaction()).await
    }

    async fn scim_update_group(
        id: Uuid,
        display_name: &str,
        external_id: Option<&str>,
        transaction: &mut WriteTransaction<Self>,
    ) -> Result<Option<ScimGroup>, ScimStoreError> {
        Self::scim_update_group_impl(id, display_name, external_id, transaction.transaction()).await
    }

    async fn scim_delete_group(
        id: Uuid,
        transaction: &mut WriteTransaction<Self>,
    ) -> Result<bool, CatalogBackendError> {
        Self::scim_delete_group_impl(id, transaction.transaction()).await
    }

    async fn scim_group_members(
        group: &ScimGroup,
        state: Self::State,
    ) -> Result<Vec<ScimUser>, CatalogBackendError> {
        Self::scim_group_members_impl(group, state).await
    }

    async fn scim_group_members_in_transaction(
        group: &ScimGroup,
        transaction: &mut WriteTransaction<Self>,
    ) -> Result<Vec<ScimUser>, CatalogBackendError> {
        Self::scim_group_members_in_transaction_impl(group, transaction.transaction()).await
    }

    async fn scim_record_user_cleanup(
        user_id: &UserId,
        scim_id: Uuid,
        transaction: &mut WriteTransaction<Self>,
    ) -> Result<(), CatalogBackendError> {
        Self::scim_record_user_cleanup_impl(user_id, scim_id, transaction.transaction()).await
    }

    async fn scim_get_pending_user_cleanup_by_user_id(
        user_id: &UserId,
        state: Self::State,
    ) -> Result<Option<PendingScimUserCleanup>, CatalogBackendError> {
        Self::scim_get_pending_user_cleanup_by_user_id_impl(user_id, state).await
    }

    async fn scim_get_pending_user_cleanup_by_user_id_in_transaction(
        user_id: &UserId,
        transaction: &mut WriteTransaction<Self>,
    ) -> Result<Option<PendingScimUserCleanup>, CatalogBackendError> {
        Self::scim_get_pending_user_cleanup_by_user_id_in_transaction_impl(
            user_id,
            transaction.transaction(),
        )
        .await
    }

    async fn scim_get_pending_user_cleanup_by_scim_id(
        scim_id: Uuid,
        state: Self::State,
    ) -> Result<Option<PendingScimUserCleanup>, CatalogBackendError> {
        Self::scim_get_pending_user_cleanup_by_scim_id_impl(scim_id, state).await
    }

    async fn scim_delete_pending_user_cleanup(
        user_id: &UserId,
        generation: i64,
        transaction: &mut WriteTransaction<Self>,
    ) -> Result<bool, CatalogBackendError> {
        Self::scim_delete_pending_user_cleanup_impl(user_id, generation, transaction.transaction())
            .await
    }
}

impl<T> CatalogScimOps for T where T: CatalogStore {}
