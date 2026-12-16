use http::StatusCode;
use iceberg_ext::catalog::rest::ErrorModel;

use super::{CatalogStore, WriteTransaction};
use crate::{
    ProjectId,
    service::{
        ArcProjectId, Result, cache_invalidation::CacheKey,
        events::impl_authorization_failure_source, impl_error_stack_methods,
    },
};

#[derive(Debug, Clone)]
pub struct GetProjectResponse {
    /// ID of the project.
    pub project_id: ArcProjectId,
    /// Name of the project.
    pub name: String,
}

#[async_trait::async_trait]
pub trait CatalogProjectOps
where
    Self: CatalogStore,
{
    /// Delete a project. Records the assignments of the users whose role-provider sync
    /// records the delete removed.
    async fn delete_project(
        project_id: &ProjectId,
        transaction: &mut WriteTransaction<Self>,
    ) -> Result<()> {
        let synced_users = Self::delete_project_impl(project_id, transaction.transaction()).await?;
        for user_id in synced_users {
            transaction.record(CacheKey::UserAssignments(user_id));
        }
        Ok(())
    }
}

impl<T> CatalogProjectOps for T where T: CatalogStore {}

/// A single-project server creates no project other than its default project.
#[derive(thiserror::Error, PartialEq, Debug, Default)]
#[error(
    "Creating projects other than the default project is disabled in this Lakekeeper deployment"
)]
pub struct ProjectCreationDisabled {
    pub stack: Vec<String>,
}
impl ProjectCreationDisabled {
    #[must_use]
    pub fn new() -> Self {
        Self { stack: Vec::new() }
    }
}
impl_error_stack_methods!(ProjectCreationDisabled);
impl From<ProjectCreationDisabled> for ErrorModel {
    fn from(err: ProjectCreationDisabled) -> Self {
        ErrorModel::builder()
            .r#type("ProjectCreationDisabled")
            .code(StatusCode::BAD_REQUEST.as_u16())
            .message(err.to_string())
            .stack(err.stack)
            .build()
    }
}
// The server's setting is the decision that refused the action, so it is
// recorded as an authorization failure.
impl_authorization_failure_source!(ProjectCreationDisabled => ActionForbidden);

/// A single-project server keeps its default project.
#[derive(thiserror::Error, PartialEq, Debug, Default)]
#[error("The default project cannot be deleted in this Lakekeeper deployment")]
pub struct DefaultProjectDeletionDisabled {
    pub stack: Vec<String>,
}
impl DefaultProjectDeletionDisabled {
    #[must_use]
    pub fn new() -> Self {
        Self { stack: Vec::new() }
    }
}
impl_error_stack_methods!(DefaultProjectDeletionDisabled);
impl From<DefaultProjectDeletionDisabled> for ErrorModel {
    fn from(err: DefaultProjectDeletionDisabled) -> Self {
        ErrorModel::builder()
            .r#type("DefaultProjectDeletionDisabled")
            .code(StatusCode::BAD_REQUEST.as_u16())
            .message(err.to_string())
            .stack(err.stack)
            .build()
    }
}
// The server's setting is the decision that refused the action, so it is
// recorded as an authorization failure.
impl_authorization_failure_source!(DefaultProjectDeletionDisabled => ActionForbidden);
