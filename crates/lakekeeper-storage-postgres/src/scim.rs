use std::sync::Arc;

use chrono::{DateTime, Utc};
use lakekeeper::{
    ProjectId,
    service::{
        CatalogBackendError, DatabaseIntegrityError, NewScimGroup, NewScimUser,
        PendingScimUserCleanup, RoleProviderId, RoleSourceId, ScimGroup, ScimGroupFilter,
        ScimStoreError, ScimUser, ScimUserFilter, ScimUserUpdate, UserId,
    },
};
use sqlx::{AssertSqlSafe, Postgres};
use uuid::Uuid;

use super::{CatalogState, dbutils::DBErrorHandler};

#[derive(sqlx::FromRow, serde::Deserialize, Debug, PartialEq, Eq)]
struct ScimUserRow {
    id: Uuid,
    user_id: String,
    user_name: String,
    external_id: Option<String>,
    display_name: String,
    given_name: Option<String>,
    family_name: Option<String>,
    email: Option<String>,
    active: bool,
    created_at: DateTime<Utc>,
    updated_at: DateTime<Utc>,
}

impl ScimUserRow {
    fn try_into_scim(self) -> Result<ScimUser, CatalogBackendError> {
        let user_id = UserId::try_from(self.user_id).map_err(|e| {
            CatalogBackendError::new_unexpected(DatabaseIntegrityError::new(e.message))
        })?;
        Ok(ScimUser {
            id: self.id,
            user_id,
            user_name: self.user_name,
            external_id: self.external_id,
            display_name: self.display_name,
            given_name: self.given_name,
            family_name: self.family_name,
            email: self.email,
            active: self.active,
            created_at: self.created_at,
            updated_at: self.updated_at,
        })
    }
}

#[derive(sqlx::FromRow, serde::Deserialize, Debug, PartialEq, Eq)]
struct ScimUserCleanupRow {
    user_id: String,
    scim_id: Uuid,
    generation: i64,
}

impl ScimUserCleanupRow {
    fn try_into_pending(self) -> Result<PendingScimUserCleanup, CatalogBackendError> {
        let user_id = UserId::try_from(self.user_id).map_err(|e| {
            CatalogBackendError::new_unexpected(DatabaseIntegrityError::new(e.message))
        })?;
        Ok(PendingScimUserCleanup {
            user_id,
            scim_id: self.scim_id,
            generation: self.generation,
        })
    }
}

#[derive(sqlx::FromRow, serde::Deserialize, Debug, PartialEq, Eq)]
struct ScimGroupRow {
    id: Uuid,
    project_id: String,
    provider_id: String,
    source_id: String,
    external_id: Option<String>,
    display_name: String,
    created_at: DateTime<Utc>,
    updated_at: DateTime<Utc>,
}

impl ScimGroupRow {
    fn try_into_scim(self) -> Result<ScimGroup, CatalogBackendError> {
        let provider_id = RoleProviderId::try_new(self.provider_id)
            .map_err(CatalogBackendError::new_unexpected)?;
        let source_id =
            RoleSourceId::try_new(self.source_id).map_err(CatalogBackendError::new_unexpected)?;
        Ok(ScimGroup {
            id: self.id,
            project_id: Arc::new(ProjectId::from_db_unchecked(self.project_id)),
            provider_id,
            source_id,
            external_id: self.external_id,
            display_name: self.display_name,
            created_at: self.created_at,
            updated_at: self.updated_at,
        })
    }
}

const SCIM_USER_COLUMNS: &str = "id, user_id, user_name, external_id, display_name, given_name, \
    family_name, email, active, created_at, updated_at";

const SCIM_GROUP_COLUMNS: &str = "id, project_id, provider_id, source_id, external_id, \
    display_name, created_at, updated_at";

fn map_scim_error<F>(error: sqlx::Error, value_for: F) -> ScimStoreError
where
    F: FnOnce(&str) -> String,
{
    if let Some(db_error) = error.as_database_error()
        && db_error.is_unique_violation()
    {
        let field = match db_error.constraint() {
            Some("scim_user_user_name_key") => "user_name",
            Some("scim_user_external_id_key") => "external_id",
            Some("scim_user_user_id_key") => "user_id",
            Some("scim_group_external_id_key") => "external_id",
            Some("scim_group_ident_unique") => "source_id",
            Some("scim_group_pkey") => "id",
            _ => "resource",
        };
        return ScimStoreError::Conflict {
            field,
            value: value_for(field),
        };
    }
    ScimStoreError::Backend(error.into_catalog_backend_error())
}

fn backend(error: sqlx::Error) -> CatalogBackendError {
    error.into_catalog_backend_error()
}

pub(crate) async fn scim_create_user(
    id: Uuid,
    new: &NewScimUser<'_>,
    transaction: &mut sqlx::Transaction<'static, Postgres>,
) -> Result<ScimUser, ScimStoreError> {
    let sql = format!(
        "INSERT INTO scim_user (id, user_id, user_name, external_id, display_name, given_name, \
         family_name, email, active) VALUES ($1, $2, $3, $4, $5, $6, $7, $8, $9) \
         RETURNING {SCIM_USER_COLUMNS}"
    );
    let row = sqlx::query_as::<_, ScimUserRow>(AssertSqlSafe(sql))
        .bind(id)
        .bind(new.user_id.to_string())
        .bind(new.user_name)
        .bind(new.external_id)
        .bind(new.display_name)
        .bind(new.given_name)
        .bind(new.family_name)
        .bind(new.email)
        .bind(new.active)
        .fetch_one(&mut **transaction)
        .await
        .map_err(|error| {
            map_scim_error(error, |field| match field {
                "external_id" => new.external_id.unwrap_or_default().to_string(),
                "user_id" => new.user_id.to_string(),
                _ => new.user_name.to_string(),
            })
        })?;
    row.try_into_scim().map_err(Into::into)
}

pub(crate) async fn scim_update_user(
    id: Uuid,
    update: &ScimUserUpdate<'_>,
    transaction: &mut sqlx::Transaction<'static, Postgres>,
) -> Result<Option<ScimUser>, ScimStoreError> {
    let sql = format!(
        "UPDATE scim_user SET \
         user_name = COALESCE($2, user_name), \
         external_id = CASE WHEN $3 THEN $4 ELSE external_id END, \
         display_name = COALESCE($5, display_name), \
         given_name = CASE WHEN $6 THEN $7 ELSE given_name END, \
         family_name = CASE WHEN $8 THEN $9 ELSE family_name END, \
         email = CASE WHEN $10 THEN $11 ELSE email END, \
         active = COALESCE($12, active), \
         updated_at = now() \
         WHERE id = $1 RETURNING {SCIM_USER_COLUMNS}"
    );
    let row = sqlx::query_as::<_, ScimUserRow>(AssertSqlSafe(sql))
        .bind(id)
        .bind(update.user_name)
        .bind(update.external_id.is_some())
        .bind(update.external_id.flatten())
        .bind(update.display_name)
        .bind(update.given_name.is_some())
        .bind(update.given_name.flatten())
        .bind(update.family_name.is_some())
        .bind(update.family_name.flatten())
        .bind(update.email.is_some())
        .bind(update.email.flatten())
        .bind(update.active)
        .fetch_optional(&mut **transaction)
        .await
        .map_err(|error| {
            map_scim_error(error, |field| match field {
                "user_name" => update.user_name.unwrap_or_default().to_string(),
                "external_id" => update.external_id.flatten().unwrap_or_default().to_string(),
                "user_id" => String::new(),
                _ => String::new(),
            })
        })?;
    row.map(ScimUserRow::try_into_scim)
        .transpose()
        .map_err(Into::into)
}

pub(crate) async fn scim_delete_user(
    id: Uuid,
    transaction: &mut sqlx::Transaction<'static, Postgres>,
) -> Result<bool, CatalogBackendError> {
    let result = sqlx::query("DELETE FROM scim_user WHERE id = $1")
        .bind(id)
        .execute(&mut **transaction)
        .await
        .map_err(backend)?;
    Ok(result.rows_affected() > 0)
}

pub(crate) async fn scim_get_user(
    id: Uuid,
    state: CatalogState,
) -> Result<Option<ScimUser>, CatalogBackendError> {
    let sql = format!("SELECT {SCIM_USER_COLUMNS} FROM scim_user WHERE id = $1");
    let row = sqlx::query_as::<_, ScimUserRow>(AssertSqlSafe(sql))
        .bind(id)
        .fetch_optional(&state.read_pool())
        .await
        .map_err(backend)?;
    row.map(ScimUserRow::try_into_scim).transpose()
}

pub(crate) async fn scim_get_user_in_transaction(
    id: Uuid,
    transaction: &mut sqlx::Transaction<'static, Postgres>,
) -> Result<Option<ScimUser>, CatalogBackendError> {
    let sql = format!("SELECT {SCIM_USER_COLUMNS} FROM scim_user WHERE id = $1");
    let row = sqlx::query_as::<_, ScimUserRow>(AssertSqlSafe(sql))
        .bind(id)
        .fetch_optional(&mut **transaction)
        .await
        .map_err(backend)?;
    row.map(ScimUserRow::try_into_scim).transpose()
}

pub(crate) async fn scim_lock_user(
    id: Uuid,
    transaction: &mut sqlx::Transaction<'static, Postgres>,
) -> Result<Option<ScimUser>, CatalogBackendError> {
    let sql = format!("SELECT {SCIM_USER_COLUMNS} FROM scim_user WHERE id = $1 FOR UPDATE");
    let row = sqlx::query_as::<_, ScimUserRow>(AssertSqlSafe(sql))
        .bind(id)
        .fetch_optional(&mut **transaction)
        .await
        .map_err(backend)?;
    row.map(ScimUserRow::try_into_scim).transpose()
}

pub(crate) async fn scim_get_user_by_user_id(
    user_id: &UserId,
    state: CatalogState,
) -> Result<Option<ScimUser>, CatalogBackendError> {
    let sql = format!("SELECT {SCIM_USER_COLUMNS} FROM scim_user WHERE user_id = $1");
    let row = sqlx::query_as::<_, ScimUserRow>(AssertSqlSafe(sql))
        .bind(user_id.to_string())
        .fetch_optional(&state.read_pool())
        .await
        .map_err(backend)?;
    row.map(ScimUserRow::try_into_scim).transpose()
}

pub(crate) async fn scim_list_users(
    filter: Option<ScimUserFilter>,
    offset: i64,
    limit: i64,
    state: CatalogState,
) -> Result<(Vec<ScimUser>, i64), CatalogBackendError> {
    let (predicate, filter_value): (&str, Option<String>) = match filter {
        None => ("TRUE", None),
        Some(ScimUserFilter::Id(id)) => ("id::text = $1", Some(id.to_string())),
        Some(ScimUserFilter::UserName(user_name)) => ("user_name_key = lower($1)", Some(user_name)),
        Some(ScimUserFilter::ExternalId(external_id)) => ("external_id = $1", Some(external_id)),
    };
    let (limit_index, offset_index) = if filter_value.is_some() {
        (2, 3)
    } else {
        (1, 2)
    };
    let sql = format!(
        "WITH filtered AS (              SELECT {SCIM_USER_COLUMNS} FROM scim_user WHERE {predicate}          )          SELECT              (SELECT COUNT(*)::BIGINT FROM filtered) AS total,              COALESCE(                  (SELECT jsonb_agg(to_jsonb(page)) FROM (                      SELECT * FROM filtered ORDER BY created_at ASC, id ASC                      LIMIT ${limit_index} OFFSET ${offset_index}                  ) page),                  '[]'::jsonb              ) AS rows"
    );
    let query = sqlx::query_as::<_, (i64, sqlx::types::Json<Vec<ScimUserRow>>)>(AssertSqlSafe(sql));
    let row = if let Some(value) = filter_value {
        query
            .bind(value)
            .bind(limit)
            .bind(offset)
            .fetch_one(&state.read_pool())
            .await
    } else {
        query
            .bind(limit)
            .bind(offset)
            .fetch_one(&state.read_pool())
            .await
    }
    .map_err(backend)?;
    let users = row
        .1
        .0
        .into_iter()
        .map(ScimUserRow::try_into_scim)
        .collect::<Result<Vec<_>, _>>()?;
    Ok((users, row.0))
}

pub(crate) async fn scim_create_group(
    group: &NewScimGroup<'_>,
    transaction: &mut sqlx::Transaction<'static, Postgres>,
) -> Result<ScimGroup, ScimStoreError> {
    let sql = format!(
        "INSERT INTO scim_group (id, project_id, provider_id, source_id, external_id, \
         display_name) VALUES ($1, $2, $3, $4, $5, $6) RETURNING {SCIM_GROUP_COLUMNS}"
    );
    let row = sqlx::query_as::<_, ScimGroupRow>(AssertSqlSafe(sql))
        .bind(group.id)
        .bind(group.project_id.as_str())
        .bind(group.provider_id.as_str())
        .bind(group.source_id.as_str())
        .bind(group.external_id)
        .bind(group.display_name)
        .fetch_one(&mut **transaction)
        .await
        .map_err(|error| {
            map_scim_error(error, |field| match field {
                "external_id" => group.external_id.unwrap_or_default().to_string(),
                "source_id" => group.source_id.as_str().to_string(),
                "id" => group.id.to_string(),
                _ => group.display_name.to_string(),
            })
        })?;
    row.try_into_scim().map_err(Into::into)
}

pub(crate) async fn scim_update_group(
    id: Uuid,
    display_name: &str,
    external_id: Option<&str>,
    transaction: &mut sqlx::Transaction<'static, Postgres>,
) -> Result<Option<ScimGroup>, ScimStoreError> {
    let sql = format!(
        "UPDATE scim_group SET display_name = $2, external_id = $3, updated_at = now() \
         WHERE id = $1 RETURNING {SCIM_GROUP_COLUMNS}"
    );
    let row = sqlx::query_as::<_, ScimGroupRow>(AssertSqlSafe(sql))
        .bind(id)
        .bind(display_name)
        .bind(external_id)
        .fetch_optional(&mut **transaction)
        .await
        .map_err(|error| {
            map_scim_error(error, |field| match field {
                "external_id" => external_id.unwrap_or_default().to_string(),
                _ => display_name.to_string(),
            })
        })?;
    row.map(ScimGroupRow::try_into_scim)
        .transpose()
        .map_err(Into::into)
}

pub(crate) async fn scim_delete_group(
    id: Uuid,
    transaction: &mut sqlx::Transaction<'static, Postgres>,
) -> Result<bool, CatalogBackendError> {
    let result = sqlx::query("DELETE FROM scim_group WHERE id = $1")
        .bind(id)
        .execute(&mut **transaction)
        .await
        .map_err(backend)?;
    Ok(result.rows_affected() > 0)
}

pub(crate) async fn scim_get_group(
    id: Uuid,
    state: CatalogState,
) -> Result<Option<ScimGroup>, CatalogBackendError> {
    let sql = format!("SELECT {SCIM_GROUP_COLUMNS} FROM scim_group WHERE id = $1");
    let row = sqlx::query_as::<_, ScimGroupRow>(AssertSqlSafe(sql))
        .bind(id)
        .fetch_optional(&state.read_pool())
        .await
        .map_err(backend)?;
    row.map(ScimGroupRow::try_into_scim).transpose()
}

pub(crate) async fn scim_lock_group(
    id: Uuid,
    transaction: &mut sqlx::Transaction<'static, Postgres>,
) -> Result<Option<ScimGroup>, CatalogBackendError> {
    let sql = format!("SELECT {SCIM_GROUP_COLUMNS} FROM scim_group WHERE id = $1 FOR UPDATE");
    let row = sqlx::query_as::<_, ScimGroupRow>(AssertSqlSafe(sql))
        .bind(id)
        .fetch_optional(&mut **transaction)
        .await
        .map_err(backend)?;
    row.map(ScimGroupRow::try_into_scim).transpose()
}

pub(crate) async fn scim_get_group_by_ident(
    project_id: &ProjectId,
    provider_id: &RoleProviderId,
    source_id: &RoleSourceId,
    state: CatalogState,
) -> Result<Option<ScimGroup>, CatalogBackendError> {
    let sql = format!(
        "SELECT {SCIM_GROUP_COLUMNS} FROM scim_group \
         WHERE project_id = $1 AND provider_id = $2 AND source_id = $3"
    );
    let row = sqlx::query_as::<_, ScimGroupRow>(AssertSqlSafe(sql))
        .bind(project_id.as_str())
        .bind(provider_id.as_str())
        .bind(source_id.as_str())
        .fetch_optional(&state.read_pool())
        .await
        .map_err(backend)?;
    row.map(ScimGroupRow::try_into_scim).transpose()
}

pub(crate) async fn scim_list_groups(
    project_id: &ProjectId,
    provider_id: &RoleProviderId,
    filter: Option<ScimGroupFilter>,
    offset: i64,
    limit: i64,
    state: CatalogState,
) -> Result<(Vec<ScimGroup>, i64), CatalogBackendError> {
    let (predicate, filter_value) = match filter {
        None => ("", None),
        Some(ScimGroupFilter::Id(id)) => (" AND id::text = $3", Some(id.to_string())),
        Some(ScimGroupFilter::DisplayName(name)) => {
            (" AND lower(display_name) = lower($3)", Some(name))
        }
        Some(ScimGroupFilter::ExternalId(external_id)) => {
            (" AND external_id = $3", Some(external_id))
        }
    };
    let (limit_index, offset_index) = if filter_value.is_some() {
        (4, 5)
    } else {
        (3, 4)
    };
    let sql = format!(
        "WITH filtered AS (              SELECT {SCIM_GROUP_COLUMNS} FROM scim_group              WHERE project_id = $1 AND provider_id = $2{predicate}          )          SELECT              (SELECT COUNT(*)::BIGINT FROM filtered) AS total,              COALESCE(                  (SELECT jsonb_agg(to_jsonb(page)) FROM (                      SELECT * FROM filtered ORDER BY created_at ASC, id ASC                      LIMIT ${limit_index} OFFSET ${offset_index}                  ) page),                  '[]'::jsonb              ) AS rows"
    );
    let query =
        sqlx::query_as::<_, (i64, sqlx::types::Json<Vec<ScimGroupRow>>)>(AssertSqlSafe(sql));
    let query = query.bind(project_id.as_str()).bind(provider_id.as_str());
    let row = if let Some(value) = filter_value {
        query
            .bind(value)
            .bind(limit)
            .bind(offset)
            .fetch_one(&state.read_pool())
            .await
    } else {
        query
            .bind(limit)
            .bind(offset)
            .fetch_one(&state.read_pool())
            .await
    }
    .map_err(backend)?;
    let groups = row
        .1
        .0
        .into_iter()
        .map(ScimGroupRow::try_into_scim)
        .collect::<Result<Vec<_>, _>>()?;
    Ok((groups, row.0))
}

const SCIM_GROUP_MEMBERS_SQL: &str = "SELECT u.id, u.user_id, u.user_name, u.external_id, \
    u.display_name, u.given_name, u.family_name, u.email, u.active, u.created_at, u.updated_at \
    FROM scim_user u \
    JOIN users usr ON usr.id = u.user_id AND usr.deleted_at IS NULL \
    JOIN role_assignment ra ON ra.user_id = u.user_id \
    JOIN \"role\" r ON r.id = ra.role_id \
    WHERE r.project_id = $1 AND r.provider_id = $2 AND r.source_id = $3 \
      AND u.active \
    ORDER BY u.user_name ASC, u.id ASC";

async fn query_scim_group_members<'e, E>(
    group: &ScimGroup,
    executor: E,
) -> Result<Vec<ScimUser>, CatalogBackendError>
where
    E: sqlx::Executor<'e, Database = sqlx::Postgres>,
{
    let rows = sqlx::query_as::<_, ScimUserRow>(AssertSqlSafe(SCIM_GROUP_MEMBERS_SQL.to_string()))
        .bind(group.project_id.as_str())
        .bind(group.provider_id.as_str())
        .bind(group.source_id.as_str())
        .fetch_all(executor)
        .await
        .map_err(backend)?;
    rows.into_iter().map(ScimUserRow::try_into_scim).collect()
}

pub(crate) async fn scim_group_members(
    group: &ScimGroup,
    state: CatalogState,
) -> Result<Vec<ScimUser>, CatalogBackendError> {
    query_scim_group_members(group, &state.read_pool()).await
}

pub(crate) async fn scim_group_members_in_transaction(
    group: &ScimGroup,
    transaction: &mut sqlx::Transaction<'static, Postgres>,
) -> Result<Vec<ScimUser>, CatalogBackendError> {
    query_scim_group_members(group, &mut **transaction).await
}

pub(crate) async fn scim_record_user_cleanup(
    user_id: &UserId,
    scim_id: Uuid,
    transaction: &mut sqlx::Transaction<'static, Postgres>,
) -> Result<(), CatalogBackendError> {
    sqlx::query(
        "INSERT INTO scim_user_cleanup (user_id, scim_id) VALUES ($1, $2) \
         ON CONFLICT (user_id) DO UPDATE SET scim_id = EXCLUDED.scim_id, \
         generation = nextval('scim_user_cleanup_generation_seq'), updated_at = now()",
    )
    .bind(user_id.to_string())
    .bind(scim_id)
    .execute(&mut **transaction)
    .await
    .map_err(backend)?;
    Ok(())
}

pub(crate) async fn scim_get_pending_user_cleanup_by_user_id(
    user_id: &UserId,
    state: CatalogState,
) -> Result<Option<PendingScimUserCleanup>, CatalogBackendError> {
    let row = sqlx::query_as::<_, ScimUserCleanupRow>(
        "SELECT user_id, scim_id, generation FROM scim_user_cleanup WHERE user_id = $1",
    )
    .bind(user_id.to_string())
    .fetch_optional(&state.write_pool())
    .await
    .map_err(backend)?;
    row.map(ScimUserCleanupRow::try_into_pending).transpose()
}

pub(crate) async fn scim_get_pending_user_cleanup_by_user_id_in_transaction(
    user_id: &UserId,
    transaction: &mut sqlx::Transaction<'static, Postgres>,
) -> Result<Option<PendingScimUserCleanup>, CatalogBackendError> {
    let row = sqlx::query_as::<_, ScimUserCleanupRow>(
        "SELECT user_id, scim_id, generation FROM scim_user_cleanup WHERE user_id = $1",
    )
    .bind(user_id.to_string())
    .fetch_optional(&mut **transaction)
    .await
    .map_err(backend)?;
    row.map(ScimUserCleanupRow::try_into_pending).transpose()
}

pub(crate) async fn scim_get_pending_user_cleanup_by_scim_id(
    scim_id: Uuid,
    state: CatalogState,
) -> Result<Option<PendingScimUserCleanup>, CatalogBackendError> {
    let row = sqlx::query_as::<_, ScimUserCleanupRow>(
        "SELECT user_id, scim_id, generation FROM scim_user_cleanup WHERE scim_id = $1",
    )
    .bind(scim_id)
    .fetch_optional(&state.write_pool())
    .await
    .map_err(backend)?;
    row.map(ScimUserCleanupRow::try_into_pending).transpose()
}

pub(crate) async fn scim_delete_pending_user_cleanup(
    user_id: &UserId,
    generation: i64,
    transaction: &mut sqlx::Transaction<'static, Postgres>,
) -> Result<bool, CatalogBackendError> {
    let result =
        sqlx::query("DELETE FROM scim_user_cleanup WHERE user_id = $1 AND generation = $2")
            .bind(user_id.to_string())
            .bind(generation)
            .execute(&mut **transaction)
            .await
            .map_err(backend)?;
    Ok(result.rows_affected() > 0)
}

#[cfg(test)]
mod tests {
    use lakekeeper::{
        ProjectId,
        service::{
            CatalogScimOps, CatalogStore, PendingScimUserCleanup, RoleProviderId, RoleSourceId,
            UserUpsertMode, WriteTransaction, authn::UserId as ServiceUserId,
        },
    };
    use uuid::Uuid;

    use crate::{
        CatalogState, PostgresBackend,
        scim::{
            NewScimGroup, NewScimUser, ScimGroupFilter, ScimStoreError, ScimUserFilter,
            ScimUserUpdate,
        },
    };

    async fn create_user(state: &CatalogState, id: &ServiceUserId) {
        let mut t = WriteTransaction::<PostgresBackend>::begin(state.clone())
            .await
            .unwrap();
        PostgresBackend::create_or_update_user(
            id,
            id.subject_in_idp(),
            None,
            lakekeeper::api::management::v1::user::UserLastUpdatedWith::RoleProvider,
            lakekeeper::api::management::v1::user::UserType::Human,
            UserUpsertMode::Overwrite,
            t.transaction(),
        )
        .await
        .unwrap();
        t.commit().await.unwrap();
    }

    async fn create_project(state: &CatalogState) -> ProjectId {
        let project_id = ProjectId::new_random();
        let mut t = WriteTransaction::<PostgresBackend>::begin(state.clone())
            .await
            .unwrap();
        PostgresBackend::create_project(
            &project_id,
            format!("Project {project_id}"),
            t.transaction(),
        )
        .await
        .unwrap();
        t.commit().await.unwrap();
        project_id
    }

    #[lakekeeper_storage_postgres::db_test]
    async fn scim_user_crud_conflicts_and_listing(pool: sqlx::PgPool) {
        let state = CatalogState::from_pools(pool.clone(), pool.clone());
        let user_id = ServiceUserId::new_unchecked("oidc", "subject-1");
        create_user(&state, &user_id).await;

        let new = NewScimUser {
            user_id: &user_id,
            user_name: "alice@example.com",
            external_id: Some("subject-1"),
            display_name: "Alice",
            given_name: Some("Alice"),
            family_name: Some("Example"),
            email: Some("alice@example.com"),
            active: true,
        };
        let mut t = WriteTransaction::<PostgresBackend>::begin(state.clone())
            .await
            .unwrap();
        let created = PostgresBackend::scim_create_user(&new, &mut t)
            .await
            .unwrap();
        t.commit().await.unwrap();
        assert!(!created.id.is_nil());
        assert_eq!(created.user_id, user_id);
        assert_eq!(created.user_name, "alice@example.com");
        assert_eq!(created.external_id.as_deref(), Some("subject-1"));
        assert_eq!(created.display_name, "Alice");
        assert_eq!(created.given_name.as_deref(), Some("Alice"));
        assert_eq!(created.family_name.as_deref(), Some("Example"));
        assert_eq!(created.email.as_deref(), Some("alice@example.com"));
        assert!(created.active);

        let fetched = PostgresBackend::scim_get_user(created.id, state.clone())
            .await
            .unwrap()
            .unwrap();
        assert_eq!(fetched, created);
        let by_user_id = PostgresBackend::scim_get_user_by_user_id(&user_id, state.clone())
            .await
            .unwrap()
            .unwrap();
        assert_eq!(by_user_id, created);

        // Duplicate user_name conflicts and identifies the field.
        let other_user = ServiceUserId::new_unchecked("oidc", "subject-2");
        create_user(&state, &other_user).await;
        let dup_name = NewScimUser {
            user_id: &other_user,
            user_name: "alice@example.com",
            external_id: Some("subject-2"),
            display_name: "Other",
            given_name: None,
            family_name: None,
            email: None,
            active: true,
        };
        let mut t = WriteTransaction::<PostgresBackend>::begin(state.clone())
            .await
            .unwrap();
        let err = PostgresBackend::scim_create_user(&dup_name, &mut t)
            .await
            .unwrap_err();
        t.rollback().await.unwrap();
        assert!(matches!(
            err,
            ScimStoreError::Conflict {
                field: "user_name",
                ref value
            } if value == "alice@example.com"
        ));

        // Duplicate external_id conflicts on the other subject.
        let dup_external = NewScimUser {
            user_id: &other_user,
            user_name: "bob@example.com",
            external_id: Some("subject-1"),
            display_name: "Bob",
            given_name: None,
            family_name: None,
            email: None,
            active: true,
        };
        let mut t = WriteTransaction::<PostgresBackend>::begin(state.clone())
            .await
            .unwrap();
        let err = PostgresBackend::scim_create_user(&dup_external, &mut t)
            .await
            .unwrap_err();
        t.rollback().await.unwrap();
        assert!(matches!(
            err,
            ScimStoreError::Conflict {
                field: "external_id",
                ref value
            } if value == "subject-1"
        ));

        // Partial update: change name, clear optional fields, deactivate.
        let mut t = WriteTransaction::<PostgresBackend>::begin(state.clone())
            .await
            .unwrap();
        let updated = PostgresBackend::scim_update_user(
            created.id,
            &ScimUserUpdate {
                user_name: Some("alice2@example.com"),
                external_id: None,
                display_name: Some("Alice Two"),
                given_name: Some(None),
                family_name: Some(None),
                email: Some(None),
                active: Some(false),
            },
            &mut t,
        )
        .await
        .unwrap()
        .unwrap();
        t.commit().await.unwrap();
        assert_eq!(updated.user_name, "alice2@example.com");
        assert_eq!(updated.external_id.as_deref(), Some("subject-1"));
        assert_eq!(updated.display_name, "Alice Two");
        assert_eq!(updated.given_name, None);
        assert_eq!(updated.family_name, None);
        assert_eq!(updated.email, None);
        assert!(!updated.active);

        // Clearing external_id is represented by Some(None).
        let mut t = WriteTransaction::<PostgresBackend>::begin(state.clone())
            .await
            .unwrap();
        let cleared = PostgresBackend::scim_update_user(
            created.id,
            &ScimUserUpdate {
                user_name: None,
                external_id: Some(None),
                display_name: None,
                given_name: None,
                family_name: None,
                email: None,
                active: None,
            },
            &mut t,
        )
        .await
        .unwrap()
        .unwrap();
        t.commit().await.unwrap();
        assert_eq!(cleared.external_id, None);

        // Filters and pagination totals.
        let (users, total) = PostgresBackend::scim_list_users(
            Some(ScimUserFilter::UserName("alice2@example.com".to_string())),
            0,
            10,
            state.clone(),
        )
        .await
        .unwrap();
        assert_eq!(total, 1);
        assert_eq!(users, vec![cleared.clone()]);
        let (users, total) = PostgresBackend::scim_list_users(
            Some(ScimUserFilter::Id(created.id)),
            0,
            10,
            state.clone(),
        )
        .await
        .unwrap();
        assert_eq!(total, 1);
        assert_eq!(users, vec![cleared.clone()]);
        let (users, total) = PostgresBackend::scim_list_users(None, 0, 0, state.clone())
            .await
            .unwrap();
        assert_eq!(total, 1);
        assert!(users.is_empty());

        let mut t = WriteTransaction::<PostgresBackend>::begin(state.clone())
            .await
            .unwrap();
        assert!(
            PostgresBackend::scim_delete_user(created.id, &mut t)
                .await
                .unwrap()
        );
        t.commit().await.unwrap();
        assert!(
            PostgresBackend::scim_get_user(created.id, state)
                .await
                .unwrap()
                .is_none()
        );
    }

    #[lakekeeper_storage_postgres::db_test]
    async fn scim_user_case_insensitive_uniqueness_and_filters(pool: sqlx::PgPool) {
        let state = CatalogState::from_pools(pool.clone(), pool.clone());
        let alice_id = ServiceUserId::new_unchecked("oidc", "case-alice");
        let bob_id = ServiceUserId::new_unchecked("oidc", "case-bob");
        create_user(&state, &alice_id).await;
        create_user(&state, &bob_id).await;

        let mut t = WriteTransaction::<PostgresBackend>::begin(state.clone())
            .await
            .unwrap();
        let alice = PostgresBackend::scim_create_user(
            &NewScimUser {
                user_id: &alice_id,
                user_name: "Alice@Example.COM",
                external_id: Some("Ext-Alice"),
                display_name: "Alice",
                given_name: None,
                family_name: None,
                email: None,
                active: true,
            },
            &mut t,
        )
        .await
        .unwrap();
        t.commit().await.unwrap();
        // The submitted spelling is preserved.
        assert_eq!(alice.user_name, "Alice@Example.COM");

        // Duplicate user_name differing only in case conflicts on user_name.
        let mut t = WriteTransaction::<PostgresBackend>::begin(state.clone())
            .await
            .unwrap();
        let err = PostgresBackend::scim_create_user(
            &NewScimUser {
                user_id: &bob_id,
                user_name: "ALICE@EXAMPLE.COM",
                external_id: Some("Ext-Bob"),
                display_name: "Bob",
                given_name: None,
                family_name: None,
                email: None,
                active: true,
            },
            &mut t,
        )
        .await
        .unwrap_err();
        t.rollback().await.unwrap();
        assert!(matches!(
            err,
            ScimStoreError::Conflict {
                field: "user_name",
                ref value
            } if value == "ALICE@EXAMPLE.COM"
        ));

        let mut t = WriteTransaction::<PostgresBackend>::begin(state.clone())
            .await
            .unwrap();
        let bob = PostgresBackend::scim_create_user(
            &NewScimUser {
                user_id: &bob_id,
                user_name: "bob@example.com",
                external_id: Some("Ext-Bob"),
                display_name: "Bob",
                given_name: None,
                family_name: None,
                email: None,
                active: true,
            },
            &mut t,
        )
        .await
        .unwrap();
        t.commit().await.unwrap();

        // Updating user_name to a spelling that differs only in case conflicts on user_name.
        let mut t = WriteTransaction::<PostgresBackend>::begin(state.clone())
            .await
            .unwrap();
        let err = PostgresBackend::scim_update_user(
            bob.id,
            &ScimUserUpdate {
                user_name: Some("alice@example.com"),
                external_id: None,
                display_name: None,
                given_name: None,
                family_name: None,
                email: None,
                active: None,
            },
            &mut t,
        )
        .await
        .unwrap_err();
        t.rollback().await.unwrap();
        assert!(matches!(
            err,
            ScimStoreError::Conflict {
                field: "user_name",
                ref value
            } if value == "alice@example.com"
        ));

        // userName filter is case-insensitive and returns the stored spelling.
        for filter_value in ["alice@example.com", "ALICE@EXAMPLE.COM"] {
            let (users, total) = PostgresBackend::scim_list_users(
                Some(ScimUserFilter::UserName(filter_value.to_string())),
                0,
                10,
                state.clone(),
            )
            .await
            .unwrap();
            assert_eq!(total, 1);
            assert_eq!(users, vec![alice.clone()]);
        }

        // externalId filter stays case-sensitive.
        let (users, total) = PostgresBackend::scim_list_users(
            Some(ScimUserFilter::ExternalId("Ext-Alice".to_string())),
            0,
            10,
            state.clone(),
        )
        .await
        .unwrap();
        assert_eq!(total, 1);
        assert_eq!(users, vec![alice.clone()]);
        for filter_value in ["ext-alice", "EXT-ALICE"] {
            let (users, total) = PostgresBackend::scim_list_users(
                Some(ScimUserFilter::ExternalId(filter_value.to_string())),
                0,
                10,
                state.clone(),
            )
            .await
            .unwrap();
            assert_eq!(total, 0);
            assert!(users.is_empty());
        }

        // Total count is preserved when no rows are returned.
        let (users, total) = PostgresBackend::scim_list_users(None, 0, 0, state.clone())
            .await
            .unwrap();
        assert_eq!(total, 2);
        assert!(users.is_empty());
        let (users, total) = PostgresBackend::scim_list_users(
            Some(ScimUserFilter::UserName("alice@example.com".to_string())),
            0,
            0,
            state.clone(),
        )
        .await
        .unwrap();
        assert_eq!(total, 1);
        assert!(users.is_empty());
        let (users, total) = PostgresBackend::scim_list_users(None, 10, 10, state)
            .await
            .unwrap();
        assert_eq!(total, 2);
        assert!(users.is_empty());
    }

    #[lakekeeper_storage_postgres::db_test]
    async fn scim_cleanup_generation_rollover_and_stale_acknowledgement(pool: sqlx::PgPool) {
        let state = CatalogState::from_pools(pool.clone(), pool.clone());
        let user_id = ServiceUserId::new_unchecked("oidc", "cleanup-user");
        let first_scim_id = Uuid::now_v7();
        let second_scim_id = Uuid::now_v7();
        let third_scim_id = Uuid::now_v7();

        let mut t = WriteTransaction::<PostgresBackend>::begin(state.clone())
            .await
            .unwrap();
        PostgresBackend::scim_record_user_cleanup(&user_id, first_scim_id, &mut t)
            .await
            .unwrap();
        t.commit().await.unwrap();

        let first =
            PostgresBackend::scim_get_pending_user_cleanup_by_user_id(&user_id, state.clone())
                .await
                .unwrap()
                .unwrap();
        assert_eq!(
            first,
            PendingScimUserCleanup {
                user_id: user_id.clone(),
                scim_id: first_scim_id,
                generation: 1,
            }
        );
        assert_eq!(
            PostgresBackend::scim_get_pending_user_cleanup_by_scim_id(first_scim_id, state.clone())
                .await
                .unwrap(),
            Some(first.clone())
        );

        // Recording another cleanup replaces the marker with a new generation.
        let mut t = WriteTransaction::<PostgresBackend>::begin(state.clone())
            .await
            .unwrap();
        PostgresBackend::scim_record_user_cleanup(&user_id, second_scim_id, &mut t)
            .await
            .unwrap();
        t.commit().await.unwrap();
        let second =
            PostgresBackend::scim_get_pending_user_cleanup_by_user_id(&user_id, state.clone())
                .await
                .unwrap()
                .unwrap();
        assert_eq!(
            second,
            PendingScimUserCleanup {
                user_id: user_id.clone(),
                scim_id: second_scim_id,
                generation: 3,
            }
        );
        let mut t = WriteTransaction::<PostgresBackend>::begin(state.clone())
            .await
            .unwrap();
        assert_eq!(
            PostgresBackend::scim_get_pending_user_cleanup_by_user_id_in_transaction(
                &user_id, &mut t
            )
            .await
            .unwrap(),
            Some(second.clone())
        );
        t.rollback().await.unwrap();

        // A stale acknowledgement for generation 1 leaves the newer marker intact.
        let mut t = WriteTransaction::<PostgresBackend>::begin(state.clone())
            .await
            .unwrap();
        assert!(
            !PostgresBackend::scim_delete_pending_user_cleanup(&user_id, 1, &mut t)
                .await
                .unwrap()
        );
        t.commit().await.unwrap();
        assert_eq!(
            PostgresBackend::scim_get_pending_user_cleanup_by_user_id(&user_id, state.clone())
                .await
                .unwrap(),
            Some(second.clone())
        );

        // The matching acknowledgement removes the marker.
        let mut t = WriteTransaction::<PostgresBackend>::begin(state.clone())
            .await
            .unwrap();
        assert!(
            PostgresBackend::scim_delete_pending_user_cleanup(&user_id, 3, &mut t)
                .await
                .unwrap()
        );
        t.commit().await.unwrap();
        assert!(
            PostgresBackend::scim_get_pending_user_cleanup_by_user_id(&user_id, state.clone())
                .await
                .unwrap()
                .is_none()
        );

        // A new cleanup after removal gets a fresh generation, so an older
        // acknowledgement cannot delete it either.
        let mut t = WriteTransaction::<PostgresBackend>::begin(state.clone())
            .await
            .unwrap();
        PostgresBackend::scim_record_user_cleanup(&user_id, third_scim_id, &mut t)
            .await
            .unwrap();
        t.commit().await.unwrap();
        let third =
            PostgresBackend::scim_get_pending_user_cleanup_by_user_id(&user_id, state.clone())
                .await
                .unwrap()
                .unwrap();
        assert_eq!(
            third,
            PendingScimUserCleanup {
                user_id: user_id.clone(),
                scim_id: third_scim_id,
                generation: 4,
            }
        );
        let mut t = WriteTransaction::<PostgresBackend>::begin(state.clone())
            .await
            .unwrap();
        assert!(
            !PostgresBackend::scim_delete_pending_user_cleanup(&user_id, 3, &mut t)
                .await
                .unwrap()
        );
        t.commit().await.unwrap();
        assert_eq!(
            PostgresBackend::scim_get_pending_user_cleanup_by_user_id(&user_id, state)
                .await
                .unwrap(),
            Some(third)
        );
    }

    #[lakekeeper_storage_postgres::db_test]
    async fn scim_group_crud_conflicts_and_listing(pool: sqlx::PgPool) {
        let state = CatalogState::from_pools(pool.clone(), pool.clone());
        let project_id = create_project(&state).await;
        let other_project = create_project(&state).await;
        let project_arc = std::sync::Arc::new(project_id.clone());
        let other_project_arc = std::sync::Arc::new(other_project);
        let provider = RoleProviderId::new_unchecked("scim");
        let other_provider = RoleProviderId::new_unchecked("other");
        let source_id = RoleSourceId::try_new("group-1").unwrap();
        let other_source_id = RoleSourceId::try_new("group-2").unwrap();

        let group_id = Uuid::now_v7();
        let new = NewScimGroup {
            id: group_id,
            project_id: &project_arc,
            provider_id: &provider,
            source_id: &source_id,
            display_name: "Data Eng",
            external_id: Some("group-1"),
        };
        let mut t = WriteTransaction::<PostgresBackend>::begin(state.clone())
            .await
            .unwrap();
        let created = PostgresBackend::scim_create_group(&new, &mut t)
            .await
            .unwrap();
        t.commit().await.unwrap();
        assert_eq!(created.id, group_id);
        assert_eq!(created.project_id, project_arc);
        assert_eq!(created.provider_id, provider);
        assert_eq!(created.source_id, source_id);
        assert_eq!(created.display_name, "Data Eng");
        assert_eq!(created.external_id.as_deref(), Some("group-1"));

        let fetched = PostgresBackend::scim_get_group(group_id, state.clone())
            .await
            .unwrap()
            .unwrap();
        assert_eq!(fetched, created);
        let by_ident = PostgresBackend::scim_get_group_by_ident(
            &project_id,
            &provider,
            &source_id,
            state.clone(),
        )
        .await
        .unwrap()
        .unwrap();
        assert_eq!(by_ident, created);

        // Duplicate external id conflicts.
        let new_dup_external = NewScimGroup {
            id: Uuid::now_v7(),
            project_id: &project_arc,
            provider_id: &other_provider,
            source_id: &other_source_id,
            display_name: "Other",
            external_id: Some("group-1"),
        };
        let mut t = WriteTransaction::<PostgresBackend>::begin(state.clone())
            .await
            .unwrap();
        let err = PostgresBackend::scim_create_group(&new_dup_external, &mut t)
            .await
            .unwrap_err();
        t.rollback().await.unwrap();
        assert!(matches!(
            err,
            ScimStoreError::Conflict {
                field: "external_id",
                ..
            }
        ));

        // Duplicate ident conflicts in the same project/provider.
        let new_dup_ident = NewScimGroup {
            id: Uuid::now_v7(),
            project_id: &project_arc,
            provider_id: &provider,
            source_id: &source_id,
            display_name: "Other",
            external_id: None,
        };
        let mut t = WriteTransaction::<PostgresBackend>::begin(state.clone())
            .await
            .unwrap();
        let err = PostgresBackend::scim_create_group(&new_dup_ident, &mut t)
            .await
            .unwrap_err();
        t.rollback().await.unwrap();
        assert!(matches!(
            err,
            ScimStoreError::Conflict {
                field: "source_id",
                ..
            }
        ));

        // Same ident in another project is allowed; list is scoped.
        let new_other_project = NewScimGroup {
            id: Uuid::now_v7(),
            project_id: &other_project_arc,
            provider_id: &provider,
            source_id: &source_id,
            display_name: "Other Project",
            external_id: Some("other-group"),
        };
        let mut t = WriteTransaction::<PostgresBackend>::begin(state.clone())
            .await
            .unwrap();
        let other_created = PostgresBackend::scim_create_group(&new_other_project, &mut t)
            .await
            .unwrap();
        t.commit().await.unwrap();
        assert_eq!(other_created.project_id, other_project_arc);

        let (groups, total) =
            PostgresBackend::scim_list_groups(&project_id, &provider, None, 0, 10, state.clone())
                .await
                .unwrap();
        assert_eq!(total, 1);
        assert_eq!(groups, vec![created.clone()]);
        let (groups, total) = PostgresBackend::scim_list_groups(
            &project_id,
            &provider,
            Some(ScimGroupFilter::DisplayName("Data Eng".to_string())),
            0,
            10,
            state.clone(),
        )
        .await
        .unwrap();
        assert_eq!(total, 1);
        assert_eq!(groups, vec![created.clone()]);

        let mut t = WriteTransaction::<PostgresBackend>::begin(state.clone())
            .await
            .unwrap();
        let updated = PostgresBackend::scim_update_group(
            group_id,
            "Data Engineering",
            Some("group-1b"),
            &mut t,
        )
        .await
        .unwrap()
        .unwrap();
        t.commit().await.unwrap();
        assert_eq!(updated.display_name, "Data Engineering");
        assert_eq!(updated.external_id.as_deref(), Some("group-1b"));

        let mut t = WriteTransaction::<PostgresBackend>::begin(state.clone())
            .await
            .unwrap();
        assert!(
            PostgresBackend::scim_delete_group(group_id, &mut t)
                .await
                .unwrap()
        );
        t.commit().await.unwrap();
        assert!(
            PostgresBackend::scim_get_group(group_id, state)
                .await
                .unwrap()
                .is_none()
        );
    }

    #[lakekeeper_storage_postgres::db_test]
    async fn scim_group_case_insensitive_filters_and_totals(pool: sqlx::PgPool) {
        let state = CatalogState::from_pools(pool.clone(), pool.clone());
        let project_id = create_project(&state).await;
        let project_arc = std::sync::Arc::new(project_id.clone());
        let provider = RoleProviderId::new_unchecked("scim");

        let mut created = Vec::new();
        for (source, display_name, external_id) in [
            ("group-1", "Data Eng", "Grp-1"),
            ("group-2", "Other", "Grp-2"),
        ] {
            let source_id = RoleSourceId::try_new(source).unwrap();
            let mut t = WriteTransaction::<PostgresBackend>::begin(state.clone())
                .await
                .unwrap();
            let group = PostgresBackend::scim_create_group(
                &NewScimGroup {
                    id: Uuid::now_v7(),
                    project_id: &project_arc,
                    provider_id: &provider,
                    source_id: &source_id,
                    display_name,
                    external_id: Some(external_id),
                },
                &mut t,
            )
            .await
            .unwrap();
            t.commit().await.unwrap();
            created.push(group);
        }

        // displayName filter is case-insensitive and returns the stored spelling.
        for filter_value in ["data eng", "DATA ENG", "Data Eng"] {
            let (groups, total) = PostgresBackend::scim_list_groups(
                &project_id,
                &provider,
                Some(ScimGroupFilter::DisplayName(filter_value.to_string())),
                0,
                10,
                state.clone(),
            )
            .await
            .unwrap();
            assert_eq!(total, 1);
            assert_eq!(groups, vec![created[0].clone()]);
        }

        // externalId filter stays case-sensitive.
        let (groups, total) = PostgresBackend::scim_list_groups(
            &project_id,
            &provider,
            Some(ScimGroupFilter::ExternalId("Grp-1".to_string())),
            0,
            10,
            state.clone(),
        )
        .await
        .unwrap();
        assert_eq!(total, 1);
        assert_eq!(groups, vec![created[0].clone()]);
        for filter_value in ["grp-1", "GRP-1"] {
            let (groups, total) = PostgresBackend::scim_list_groups(
                &project_id,
                &provider,
                Some(ScimGroupFilter::ExternalId(filter_value.to_string())),
                0,
                10,
                state.clone(),
            )
            .await
            .unwrap();
            assert_eq!(total, 0);
            assert!(groups.is_empty());
        }

        // Total count is preserved when no rows are returned.
        let (groups, total) =
            PostgresBackend::scim_list_groups(&project_id, &provider, None, 0, 0, state.clone())
                .await
                .unwrap();
        assert_eq!(total, 2);
        assert!(groups.is_empty());
        let (groups, total) = PostgresBackend::scim_list_groups(
            &project_id,
            &provider,
            Some(ScimGroupFilter::DisplayName("data eng".to_string())),
            0,
            0,
            state.clone(),
        )
        .await
        .unwrap();
        assert_eq!(total, 1);
        assert!(groups.is_empty());
        let (groups, total) =
            PostgresBackend::scim_list_groups(&project_id, &provider, None, 10, 10, state)
                .await
                .unwrap();
        assert_eq!(total, 2);
        assert!(groups.is_empty());
    }

    #[lakekeeper_storage_postgres::db_test]
    async fn scim_group_members_returns_assigned_users(pool: sqlx::PgPool) {
        let state = CatalogState::from_pools(pool.clone(), pool.clone());
        let project_id = create_project(&state).await;
        let project_arc = std::sync::Arc::new(project_id.clone());
        let provider = RoleProviderId::new_unchecked("scim");
        let source_id = RoleSourceId::try_new("team").unwrap();
        let group_id = Uuid::now_v7();

        let alice_id = ServiceUserId::new_unchecked("oidc", "alice");
        let bob_id = ServiceUserId::new_unchecked("oidc", "bob");
        create_user(&state, &alice_id).await;
        create_user(&state, &bob_id).await;
        for (user_id, user_name, external_id, display) in [
            (&alice_id, "alice@example.com", "alice", "Alice"),
            (&bob_id, "bob@example.com", "bob", "Bob"),
        ] {
            let mut t = WriteTransaction::<PostgresBackend>::begin(state.clone())
                .await
                .unwrap();
            PostgresBackend::scim_create_user(
                &NewScimUser {
                    user_id,
                    user_name,
                    external_id: Some(external_id),
                    display_name: display,
                    given_name: None,
                    family_name: None,
                    email: None,
                    active: true,
                },
                &mut t,
            )
            .await
            .unwrap();
            t.commit().await.unwrap();
        }
        let mut t = WriteTransaction::<PostgresBackend>::begin(state.clone())
            .await
            .unwrap();
        let group = PostgresBackend::scim_create_group(
            &NewScimGroup {
                id: group_id,
                project_id: &project_arc,
                provider_id: &provider,
                source_id: &source_id,
                display_name: "Team",
                external_id: None,
            },
            &mut t,
        )
        .await
        .unwrap();
        let role_id = Uuid::now_v7();
        sqlx::query(
            r#"INSERT INTO "role" (id, name, description, source_id, provider_id, project_id)
               VALUES ($1, $2, NULL, $3, $4, $5)"#,
        )
        .bind(role_id)
        .bind("Team")
        .bind(source_id.as_str())
        .bind(provider.as_str())
        .bind(project_id.as_str())
        .execute(&mut **t.transaction())
        .await
        .unwrap();
        for user_id in [&alice_id, &bob_id] {
            sqlx::query(r#"INSERT INTO role_assignment (user_id, role_id) VALUES ($1, $2)"#)
                .bind(user_id.to_string())
                .bind(role_id)
                .execute(&mut **t.transaction())
                .await
                .unwrap();
        }
        t.commit().await.unwrap();

        let members = PostgresBackend::scim_group_members(&group, state.clone())
            .await
            .unwrap();
        assert_eq!(members.len(), 2);
        assert_eq!(members[0].user_name, "alice@example.com");
        assert_eq!(members[1].user_name, "bob@example.com");

        sqlx::query("UPDATE scim_user SET active = false WHERE user_id = 'oidc~bob'")
            .execute(&pool)
            .await
            .unwrap();
        let members = PostgresBackend::scim_group_members(&group, state)
            .await
            .unwrap();
        assert_eq!(members.len(), 1);
        assert_eq!(members[0].user_name, "alice@example.com");
    }
}
