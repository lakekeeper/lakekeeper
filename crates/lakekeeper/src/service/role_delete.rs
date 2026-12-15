use crate::service::{
    ArcProjectId, CatalogRoleAssignmentOps, CatalogRoleOps, CatalogStore, DeleteRoleError, RoleId,
    RoleProviderId, UserId, WriteTransaction,
};

/// Lock the role and count catalog-stored grants before deleting it.
///
/// Locking first keeps a concurrent sync from adding an assignee or grant between the check and
/// the delete.
pub(crate) async fn lock_role_and_count_grants<C: CatalogStore>(
    project_id: &ArcProjectId,
    role_id: RoleId,
    transaction: &mut WriteTransaction<C>,
) -> Result<u64, DeleteRoleError> {
    C::lock_role_and_count_grants_impl(project_id, role_id, transaction.transaction()).await
}

/// Delete a role and its assignments, expiring role-assignment sync records for providers that
/// use them.
pub(crate) async fn delete_role_rows<C: CatalogStore>(
    project_id: &ArcProjectId,
    provider_id: &RoleProviderId,
    role_id: RoleId,
    transaction: &mut WriteTransaction<C>,
) -> Result<Vec<UserId>, DeleteRoleError> {
    let affected_users = C::delete_role(project_id, role_id, transaction).await?;
    if !provider_id.is_lakekeeper() && !provider_id.is_system() && !affected_users.is_empty() {
        C::expire_role_assignment_syncs(project_id, provider_id, &affected_users, transaction)
            .await
            .map_err::<DeleteRoleError, _>(Into::into)?;
    }
    Ok(affected_users)
}
